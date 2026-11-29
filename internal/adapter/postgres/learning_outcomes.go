package postgresadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/domain"
)

func (r *Postgres) FirstLearningOutcome(ctx context.Context, learner, task, submission uuid.UUID) (bool, error) {
	if _, ok := r.query.(pgx.Tx); !ok {
		return false, errors.New("first learning outcome requires a transaction")
	}
	// Результаты разных запусков могут прийти одновременно и в любом порядке.
	learnerID, taskID, submissionID := jet.UUID(learner), jet.UUID(task), jet.UUID(submission)
	key := jet.String("learning-outcome:").CONCAT(jet.CAST(learnerID).AS_TEXT()).
		CONCAT(jet.String(":")).CONCAT(jet.CAST(taskID).AS_TEXT())
	if _, err := execStmt(ctx, r.query, advisoryLock(hashedLockKey(key))); err != nil {
		return false, fmt.Errorf("lock learner outcome: %w", err)
	}
	author := tasks.SELECT(tasks.CreatedBy).WHERE(tasks.ID.EQ(taskID))
	versionAuthor := taskVersions.SELECT(jet.Int32(1)).
		WHERE(taskVersions.TaskID.EQ(taskID).AND(taskVersions.CreatedBy.EQ(learnerID))).LIMIT(1)
	choice := submissions.SELECT(jet.Int32(1)).
		WHERE(submissions.UserID.EQ(learnerID).AND(submissions.TaskID.EQ(taskID)).AND(submissions.ID.NOT_EQ(submissionID))).
		ORDER_BY(submissions.CreatedAt.DESC(), submissions.ID.DESC()).LIMIT(1)
	cs := codeSubmissions
	// Предикат совпадает с частичным индексом graded outcomes и при generic plan.
	attempt := cs.SELECT(jet.Int32(1)).
		WHERE(cs.UserID.EQ(learnerID).AND(cs.TaskID.EQ(taskID)).AND(cs.ID.NOT_EQ(submissionID)).
			AND(cs.Status.EQ(completed)).AND(cs.RunMode.EQ(graded)).
			AND(cs.Verdict.IN(accepted, jet.RawString("'wrong_answer'"), jet.RawString("'compilation_error'"),
				jet.RawString("'runtime_error'"), jet.RawString("'time_limit_exceeded'"),
				jet.RawString("'memory_limit_exceeded'"), jet.RawString("'output_limit_exceeded'")))).
		ORDER_BY(cs.CreatedAt.DESC(), cs.ID.DESC()).LIMIT(1)
	statement := jet.SELECT(jet.StringExp(author).NOT_EQ(learnerID).
		AND(versionAuthor.IS_NULL()).AND(choice.IS_NULL()).AND(attempt.IS_NULL()))
	var first bool
	err := queryRow(ctx, r.query, statement).Scan(&first)
	if err != nil {
		return false, fmt.Errorf("look up graded task history: %w", err)
	}

	return first, nil
}

func (r *Postgres) InsertLearningOutcome(ctx context.Context, event domain.LearningOutcome) error {
	if _, ok := r.query.(pgx.Tx); !ok {
		return errors.New("learning outcome requires a transaction")
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode learning outcome: %w", err)
	}
	o := outcomeOutbox
	statement := o.INSERT(o.ID, o.AggregateID, o.CorrectionVersion, o.Topic, o.MessageKey, o.Payload).
		VALUES(param(event.EventID), param(event.AggregateID), event.Payload.CorrectionVersion,
			domain.LearningOutcomeTopic, event.AggregateID.String(), jsonbParam(payload))
	_, err = execStmt(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("insert learning outcome: %w", err)
	}

	return nil
}
