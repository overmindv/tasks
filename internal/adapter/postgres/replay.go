package postgresadapter

import (
	"context"
	"fmt"
	"time"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
)

// ReplayCodeSubmission выполняется в транзакции вместе с admission и новым outbox.
func (r *Postgres) ReplayCodeSubmission(ctx context.Context, id, expected, next, actor uuid.UUID, at, deadline time.Time) (bool, error) {
	if r.pool != nil {
		return false, fmt.Errorf("replay requires transaction")
	}
	cs := codeSubmissions
	previous, changed := jet.CTE("previous"), jet.CTE("changed")
	retryable := cs.Status.EQ(completed).AND(cs.Verdict.IN(jet.String("infrastructure_error"), jet.String("checker_error")))
	expired := cs.Status.EQ(queued).AND(cs.NextAttemptAt.LT_EQ(jet.TimestampzT(at)))
	locked := cs.SELECT(cs.ID, cs.ExecutionID, cs.Attempts).
		WHERE(cs.ID.EQ(jet.UUID(id)).AND(cs.ExecutionID.EQ(jet.UUID(expected))).AND(retryable.OR(expired))).
		FOR(jet.UPDATE())
	reset := cs.UPDATE(cs.ExecutionID, cs.Status, cs.Verdict, cs.Attempts, cs.NextAttemptAt,
		cs.CompilationResult, cs.ExecutionResult, cs.TestResults, cs.ErrorCode, cs.ErrorMessage, cs.CompletedAt, cs.UpdatedAt).
		SET(jet.UUID(next), queued, jet.NULL, 1, param(deadline), jet.NULL, jet.NULL, jsonbParam("[]"),
			jet.NULL, jet.NULL, jet.NULL, param(at)).
		FROM(previous).WHERE(cs.ID.EQ(cs.ID.From(previous)).AND(jet.UUID(next).NOT_EQ(jet.UUID(expected)))).
		RETURNING(cs.ID, cs.ExecutionID.From(previous), cs.Attempts.From(previous))
	audit := table.CodeSubmissionReplayAudit.FromSchema("")
	writeAudit := audit.INSERT(audit.SubmissionID, audit.PreviousExecutionID, audit.NextExecutionID, audit.ActorID,
		audit.PreviousAttempts, audit.CreatedAt).
		QUERY(jet.SELECT(cs.ID.From(changed), cs.ExecutionID.From(changed), jet.UUID(next), jet.UUID(actor),
			cs.Attempts.From(changed), jet.TimestampzT(at)).FROM(changed))
	statement := jet.WITH(previous.AS(locked), changed.AS(reset))(writeAudit)
	tag, err := execStmt(ctx, r.query, materialized{Statement: statement, name: "previous"})
	if err != nil {
		return false, err
	}

	return tag.RowsAffected() == 1, nil
}
