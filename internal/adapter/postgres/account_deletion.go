package postgresadapter

import (
	"context"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/domain"
)

var (
	privacyTombstones = table.TaskPrivacyTombstones.FromSchema("")
	privacySync       = table.TaskPrivacySync.FromSchema("")
	journalClock      = table.OutcomeJournalClock.FromSchema("")
	outcomeJournal    = table.OutcomeJournal.FromSchema("")
	retiredAggregates = table.OutcomeRetiredAggregates.FromSchema("")
	replayAudit       = table.CodeSubmissionReplayAudit.FromSchema("")
)

func lockPrivacyActor(user jet.StringExpression) jet.SelectStatement {
	key := jet.String("tasks-user:").CONCAT(jet.CAST(user).AS_TEXT())

	return advisoryLock(hashedLockKey(key))
}

func incrementPrivacyEpoch() jet.Statement {
	c := journalClock

	return c.UPDATE(c.PrivacyEpoch).SET(c.PrivacyEpoch.ADD(jet.Int(1))).WHERE(c.Singleton)
}

// ApplyAccountDeletion обрабатывает ограниченный срез одного запроса под actor lock.
func (r *Postgres) ApplyAccountDeletion(ctx context.Context, event domain.AccountDeletion, batch int) (bool, error) {
	if event.UserID == uuid.Nil || event.EventID == uuid.Nil || event.Version < 1 || batch < 1 || batch > 100 {
		return false, domain.ErrOutcomeSnapshot
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	user := jet.UUID(event.UserID)
	if _, err = execStmt(ctx, tx, lockPrivacyActor(user)); err != nil {
		return false, err
	}
	t := privacyTombstones
	tombstone := t.INSERT(t.UserID, t.EventID, t.Version).
		VALUES(user, jet.UUID(event.EventID), event.Version).ON_CONFLICT().DO_NOTHING()
	tag, err := execStmt(ctx, tx, tombstone)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() > 0 {
		if _, err = execStmt(ctx, tx, incrementPrivacyEpoch()); err != nil {
			return false, err
		}
	}
	p := progressVisibility
	if _, err = execStmt(ctx, tx, p.DELETE().WHERE(p.UserID.EQ(user))); err != nil {
		return false, err
	}
	s := exportSnapshots
	snapshots := s.SELECT(s.ID).WHERE(s.UserID.EQ(user)).ORDER_BY(s.ID.ASC()).LIMIT(10)
	if _, err = execStmt(ctx, tx, s.DELETE().WHERE(s.ID.IN(snapshots))); err != nil {
		return false, err
	}
	if err = eraseLearnerRows(ctx, tx, user, batch); err != nil {
		return false, err
	}
	if err = eraseActorReferences(ctx, tx, user, batch); err != nil {
		return false, err
	}
	var remaining bool
	if err = queryRow(ctx, tx, remainingAccountData(user)).Scan(&remaining); err != nil {
		return false, err
	}
	if !remaining {
		done := t.UPDATE(t.Completed).SET(true).WHERE(t.UserID.EQ(user))
		if _, err = execStmt(ctx, tx, done); err != nil {
			return false, err
		}
	}

	return !remaining, tx.Commit(ctx)
}

func eraseActorReferences(ctx context.Context, tx pgx.Tx, user jet.StringExpression, batch int) error {
	c, a, o := candidatesTable, replayAudit, outcomeOutbox
	anonymous := jet.UUID(uuid.Nil)
	for _, statement := range []jet.Statement{
		tasks.UPDATE(tasks.UpdatedBy).SET(anonymous).WHERE(tasks.ID.IN(
			actorRows(tasks, tasks.ID, tasks.UpdatedBy, user, batch))),
		tasks.UPDATE(tasks.CreatedBy).SET(anonymous).WHERE(tasks.ID.IN(
			actorRows(tasks, tasks.ID, tasks.CreatedBy, user, batch))),
		taskVersions.UPDATE(taskVersions.CreatedBy).SET(anonymous).WHERE(taskVersions.ID.IN(
			actorRows(taskVersions, taskVersions.ID, taskVersions.CreatedBy, user, batch))),
		c.UPDATE(c.ReviewedBy).SET(jet.NULL).WHERE(c.ID.IN(actorRows(c, c.ID, c.ReviewedBy, user, batch))),
		a.UPDATE(a.ActorID).SET(anonymous).WHERE(a.ID.IN(actorRows(a, a.ID, a.ActorID, user, batch))),
		o.DELETE().WHERE(o.ID.IN(o.SELECT(o.ID).WHERE(isOutcomeLearner(user)).ORDER_BY(o.ID.ASC()).LIMIT(int64(batch)))),
	} {
		if _, err := execStmt(ctx, tx, statement); err != nil {
			return err
		}
	}

	return nil
}

func actorRows(relation jet.Table, id, actor jet.ColumnString, user jet.StringExpression, batch int) jet.SelectStatement {
	return relation.SELECT(id).WHERE(actor.EQ(user)).ORDER_BY(id.ASC()).LIMIT(int64(batch))
}

func isOutcomeLearner(user jet.StringExpression) jet.BoolExpression {
	// Ключи зафиксированы в выражении частичного индекса privacy learner.
	body := jet.BinaryOperator(outcomeOutbox.Payload, jet.RawString("'payload'"), "->")
	learner := jet.StringExp(jet.BinaryOperator(body, jet.RawString("'learner_id'"), "->>"))

	return learner.EQ(jet.CAST(user).AS_TEXT()).AND(outcomeOutbox.Payload.IS_NOT_NULL())
}

func remainingAccountData(user jet.StringExpression) jet.Statement {
	one := jet.Int32(1)
	cs, j, c, a, o, s := codeSubmissions, outcomeJournal, candidatesTable, replayAudit, outcomeOutbox, exportSnapshots

	return jet.SELECT(
		jet.EXISTS(submissions.SELECT(one).WHERE(submissions.UserID.EQ(user))).
			OR(jet.EXISTS(cs.SELECT(one).WHERE(cs.UserID.EQ(user)))).
			OR(jet.EXISTS(j.SELECT(one).WHERE(j.LearnerID.EQ(user)))).
			OR(jet.EXISTS(tasks.SELECT(one).WHERE(tasks.CreatedBy.EQ(user)))).
			OR(jet.EXISTS(tasks.SELECT(one).WHERE(tasks.UpdatedBy.EQ(user)))).
			OR(jet.EXISTS(taskVersions.SELECT(one).WHERE(taskVersions.CreatedBy.EQ(user)))).
			OR(jet.EXISTS(c.SELECT(one).WHERE(c.ReviewedBy.EQ(user)))).
			OR(jet.EXISTS(a.SELECT(one).WHERE(a.ActorID.EQ(user)))).
			OR(jet.EXISTS(o.SELECT(one).WHERE(isOutcomeLearner(user)))).
			OR(jet.EXISTS(s.SELECT(one).WHERE(s.UserID.EQ(user)))),
	)
}

func eraseLearnerRows(ctx context.Context, tx pgx.Tx, user jet.StringExpression, batch int) error {
	cs, s, j := codeSubmissions, submissions, outcomeJournal
	codeIDs, err := collectUUIDs(ctx, tx, actorRows(cs, cs.ID, cs.UserID, user, batch).FOR(jet.UPDATE()))
	if err != nil {
		return err
	}
	choiceIDs, err := collectUUIDs(ctx, tx, actorRows(s, s.ID, s.UserID, user, batch).FOR(jet.UPDATE()))
	if err != nil {
		return err
	}
	if _, err = execStmt(ctx, tx, retireAggregates(codeIDs, choiceIDs)); err != nil {
		return err
	}
	code := cs.ID.EQ(jet.ANY(uuidArray(codeIDs)))
	choice := jet.ANY(uuidArray(choiceIDs))
	// Сохраняем независимую editorial-проверку общего материала без actor/source/output.
	anonymize := cs.UPDATE(cs.UserID, cs.SourceCode, cs.SourceFileName, cs.RequestHash, cs.IdempotencyKey,
		cs.CompilationResult, cs.ExecutionResult, cs.TestResults, cs.ErrorCode, cs.ErrorMessage,
		cs.Verdict, cs.Status, cs.CompletedAt).
		SET(jet.UUID(uuid.Nil), jet.NULL, "removed", jet.Func("repeat", jet.Text("0"), jet.Int32(64)),
			jet.Func("gen_random_uuid"), jet.NULL, jet.NULL, jsonbParam("[]"), jet.NULL, jet.NULL,
			verdictAfterRawExpiry(), completed, jet.COALESCE(cs.CompletedAt, clockTimestamp())).
		WHERE(code.AND(cs.RunMode.EQ(editorial)))
	for _, statement := range []jet.Statement{
		deleteExecutionOutbox(codeIDs),
		anonymize,
		cs.DELETE().WHERE(code.AND(cs.RunMode.NOT_EQ(editorial))),
		submissionAnswers.DELETE().WHERE(submissionAnswers.SubmissionID.EQ(choice)),
		s.DELETE().WHERE(s.ID.EQ(choice)),
	} {
		if _, err = execStmt(ctx, tx, statement); err != nil {
			return err
		}
	}
	page := j.SELECT(j.Position).WHERE(j.LearnerID.EQ(user)).ORDER_BY(j.Position.ASC()).LIMIT(int64(batch))
	removed := jet.CTE("removed")
	deleteJournal := j.DELETE().WHERE(j.Position.IN(page)).RETURNING(j.AggregateID)
	aggregate := j.AggregateID.From(removed)
	recordRetired := retiredAggregates.INSERT(retiredAggregates.AggregateID).
		QUERY(jet.SELECT(aggregate).DISTINCT().FROM(removed)).ON_CONFLICT().DO_NOTHING()
	_, err = execStmt(ctx, tx, jet.WITH(removed.AS(deleteJournal))(recordRetired))

	return err
}

func collectUUIDs(ctx context.Context, tx pgx.Tx, statement jet.Statement) ([]uuid.UUID, error) {
	rows, err := queryRows(ctx, tx, statement)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

func deleteExecutionOutbox(aggregates []uuid.UUID) jet.Statement {
	o := executionOutbox

	return o.DELETE().WHERE(o.AggregateID.EQ(jet.ANY(uuidArray(aggregates))))
}

func retireAggregates(codeIDs, choiceIDs []uuid.UUID) jet.Statement {
	ids := append(append([]uuid.UUID{}, codeIDs...), choiceIDs...)

	return retiredAggregates.INSERT(retiredAggregates.AggregateID).
		QUERY(jet.SELECT(jet.Func("unnest", uuidArray(ids)))).ON_CONFLICT().DO_NOTHING()
}

func verdictAfterRawExpiry() jet.Expression {
	cs := codeSubmissions

	return jet.CASE().WHEN(cs.Status.EQ(queued)).THEN(jet.Text("cancelled")).ELSE(cs.Verdict) //nolint:misspell // значение закреплено CHECK в миграции
}

func (r *Postgres) PrivacyPosition(ctx context.Context) (int64, error) {
	var position int64
	statement := privacySync.SELECT(privacySync.Position).WHERE(privacySync.Singleton)
	err := queryRow(ctx, r.query, statement).Scan(&position)

	return position, err
}

func (r *Postgres) AdvancePrivacyPosition(ctx context.Context, position int64) error {
	p := privacySync
	statement := p.UPDATE(p.Position).SET(jet.GREATEST(p.Position, jet.Int64(position))).WHERE(p.Singleton)
	_, err := execStmt(ctx, r.query, statement)

	return err
}
