package postgresadapter

import (
	"context"
	"time"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/domain"
)

// ExpireLearningData получает уже выбранные usecase пороги; нулевое время отключает слой.
func (r *Postgres) ExpireLearningData(ctx context.Context, rawBefore, historyBefore time.Time, batch int) error {
	if batch < 1 || batch > 100 {
		return domain.ErrOutcomeSnapshot
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Общая граница с INSERT outcome: retired проверяется после получения clock lock.
	c := journalClock
	if _, err = execStmt(ctx, tx, c.SELECT(c.Position).WHERE(c.Singleton).FOR(jet.UPDATE())); err != nil {
		return err
	}
	var rawChanged, historyChanged bool
	if !rawBefore.IsZero() {
		rawChanged, err = expireRawLearningData(ctx, tx, rawBefore, batch)
		if err != nil {
			return err
		}
	}
	if !historyBefore.IsZero() {
		historyChanged, err = expireLearningHistory(ctx, tx, historyBefore, batch)
		if err != nil {
			return err
		}
	}
	if rawChanged || historyChanged {
		if _, err = execStmt(ctx, tx, incrementPrivacyEpoch()); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

func expireRawLearningData(ctx context.Context, tx pgx.Tx, before time.Time, batch int) (bool, error) {
	cs := codeSubmissions
	finished := jet.TimestampzExp(jet.COALESCE(cs.CompletedAt, cs.CreatedAt))
	hasRaw := cs.SourceCode.IS_NOT_NULL().OR(cs.CompilationResult.IS_NOT_NULL()).
		OR(cs.ExecutionResult.IS_NOT_NULL()).OR(cs.TestResults.NOT_EQ(jsonbParam("[]"))).OR(cs.ErrorMessage.IS_NOT_NULL())
	page := cs.SELECT(cs.ID).WHERE(finished.LT(jet.TimestampzT(before)).AND(hasRaw)).
		ORDER_BY(finished.ASC(), cs.ID.ASC()).LIMIT(int64(batch)).FOR(jet.UPDATE().SKIP_LOCKED())
	ids, err := collectUUIDs(ctx, tx, page)
	if err != nil || len(ids) == 0 {
		return false, err
	}
	if _, err = execStmt(ctx, tx, deleteExecutionOutbox(ids)); err != nil {
		return false, err
	}
	statement := cs.UPDATE(cs.SourceCode, cs.CompilationResult, cs.ExecutionResult, cs.TestResults,
		cs.ErrorMessage, cs.Verdict, cs.Status, cs.CompletedAt).
		SET(jet.NULL, jet.NULL, jet.NULL, jsonbParam("[]"), jet.NULL, verdictAfterRawExpiry(),
			completed, jet.COALESCE(cs.CompletedAt, clockTimestamp())).
		WHERE(cs.ID.EQ(jet.ANY(uuidArray(ids))))
	_, err = execStmt(ctx, tx, statement)

	return true, err
}

func expireLearningHistory(ctx context.Context, tx pgx.Tx, before time.Time, batch int) (bool, error) {
	j, cs, s := outcomeJournal, codeSubmissions, submissions
	cutoff := jet.TimestampzT(before)
	lock := jet.UPDATE().SKIP_LOCKED()
	journal := j.SELECT(j.EventID).WHERE(j.OriginalGradedAt.LT(cutoff)).
		ORDER_BY(j.Position.ASC()).LIMIT(int64(batch)).FOR(lock)
	journalIDs, err := collectUUIDs(ctx, tx, journal)
	if err != nil {
		return false, err
	}
	finished := jet.TimestampzExp(jet.COALESCE(cs.CompletedAt, cs.CreatedAt))
	code := cs.SELECT(cs.ID).WHERE(cs.RunMode.NOT_EQ(editorial).AND(finished.LT(cutoff))).
		ORDER_BY(cs.ID.ASC()).LIMIT(int64(batch)).FOR(lock)
	codeIDs, err := collectUUIDs(ctx, tx, code)
	if err != nil {
		return false, err
	}
	choice := s.SELECT(s.ID).WHERE(s.CreatedAt.LT(cutoff)).ORDER_BY(s.ID.ASC()).LIMIT(int64(batch)).FOR(lock)
	choiceIDs, err := collectUUIDs(ctx, tx, choice)
	if err != nil {
		return false, err
	}
	events := jet.ANY(uuidArray(journalIDs))
	choices := jet.ANY(uuidArray(choiceIDs))
	o := outcomeOutbox
	retireJournal := retiredAggregates.INSERT(retiredAggregates.AggregateID).
		QUERY(j.SELECT(j.AggregateID).DISTINCT().WHERE(j.EventID.EQ(events))).ON_CONFLICT().DO_NOTHING()
	for _, statement := range []jet.Statement{
		retireAggregates(codeIDs, choiceIDs), retireJournal,
		o.DELETE().WHERE(o.ID.EQ(events)),
		j.DELETE().WHERE(j.EventID.EQ(events)),
		deleteExecutionOutbox(codeIDs),
		cs.DELETE().WHERE(cs.ID.EQ(jet.ANY(uuidArray(codeIDs)))),
		submissionAnswers.DELETE().WHERE(submissionAnswers.SubmissionID.EQ(choices)),
		s.DELETE().WHERE(s.ID.EQ(choices)),
	} {
		if _, err = execStmt(ctx, tx, statement); err != nil {
			return false, err
		}
	}

	return len(journalIDs)+len(codeIDs)+len(choiceIDs) > 0, nil
}
