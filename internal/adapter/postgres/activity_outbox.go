package postgresadapter

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/overmindv/parker"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
)

var (
	activityOutbox      = table.Outbox.FromSchema("")
	activityOutboxAudit = table.OutboxReplayAudit.FromSchema("")
	activityPending     = jet.String("pending")
	activityPublishing  = jet.String("publishing")
	activityExhausted   = jet.String("exhausted")
	// Частичные индексы retention и oldest unsent требуют константу даже в generic plan.
	activitySent = jet.RawString("'sent'")
)

// ActivityOutbox реализует PostgreSQL-хранилище parker dispatcher для схемы Tasks.
type ActivityOutbox struct {
	query querier
}

var _ parker.Outbox = (*ActivityOutbox)(nil)

func NewActivityOutbox(db querier) *ActivityOutbox {
	return &ActivityOutbox{
		query: db,
	}
}

func (o *ActivityOutbox) FetchPending(ctx context.Context, limit int) ([]parker.OutboxRecord, error) {
	if limit <= 0 {
		return nil, nil
	}
	q := activityOutbox
	ready := jet.CTE("ready")
	due := q.Status.EQ(activityPending).AND(q.NextAttemptAt.LT_EQ(jet.NOW()))
	expired := q.Status.EQ(activityPublishing).AND(q.LeaseUntil.LT_EQ(jet.NOW()))
	page := q.SELECT(q.ID).WHERE(due.OR(expired)).
		ORDER_BY(q.CreatedAt.ASC(), q.ID.ASC()).LIMIT(int64(min(limit, 100))).
		FOR(jet.UPDATE().SKIP_LOCKED())
	claim := q.UPDATE(q.Status, q.ClaimToken, q.LeaseUntil).
		SET(activityPublishing, jet.Func("gen_random_uuid"), jet.NOW().ADD(jet.INTERVAL(30, jet.SECOND))).
		FROM(ready).WHERE(q.ID.EQ(q.ID.From(ready))).
		RETURNING(q.ID, q.Topic, q.MessageKey, q.MessageValue, q.ClaimToken, q.LeaseUntil, q.Attempts)
	rows, err := queryRows(ctx, o.query, jet.WITH(ready.AS(page))(claim))
	if err != nil {
		return nil, fmt.Errorf("outbox claim: %w", err)
	}
	defer rows.Close()
	var records []parker.OutboxRecord
	for rows.Next() {
		var rec parker.OutboxRecord
		if err := rows.Scan(&rec.ID, &rec.Topic, &rec.Key, &rec.Value, &rec.ClaimToken, &rec.LeaseUntil, &rec.Attempts); err != nil {
			return nil, err
		}
		records = append(records, rec)
	}

	return records, rows.Err()
}

func liveActivityClaim(rec parker.OutboxRecord) jet.BoolExpression {
	q := activityOutbox

	return q.ID.EQ(jet.CAST(param(rec.ID)).AS_UUID()).
		AND(q.ClaimToken.EQ(jet.CAST(param(rec.ClaimToken)).AS_UUID())).
		AND(q.Status.EQ(activityPublishing)).AND(q.LeaseUntil.GT(jet.NOW()))
}

func (o *ActivityOutbox) MarkClaimSent(ctx context.Context, rec parker.OutboxRecord) error {
	q := activityOutbox
	statement := q.UPDATE(q.Status, q.SentAt, q.ClaimToken, q.LeaseUntil, q.Attempts).
		SET(activitySent, jet.NOW(), jet.NULL, jet.NULL, q.Attempts.ADD(jet.Int(1))).
		WHERE(liveActivityClaim(rec))
	tag, err := execStmt(ctx, o.query, statement)
	if err != nil {
		return fmt.Errorf("outbox mark claim: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("outbox claim lost")
	}

	return nil
}

func (o *ActivityOutbox) MarkSent(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	q := activityOutbox
	statement := q.UPDATE(q.Status, q.SentAt, q.Attempts).
		SET(activitySent, jet.NOW(), q.Attempts.ADD(jet.Int(1))).
		WHERE(q.ID.EQ(jet.ANY(uuidArray(ids))).AND(q.Status.EQ(activityPending)).AND(q.ClaimToken.IS_NULL()))
	tag, err := execStmt(ctx, o.query, statement)
	if err != nil {
		return fmt.Errorf("outbox mark sent: %w", err)
	}
	if tag.RowsAffected() != int64(len(ids)) {
		return fmt.Errorf("outbox requires claim acknowledgement")
	}

	return nil
}

func (o *ActivityOutbox) MarkClaimFailed(ctx context.Context, rec parker.OutboxRecord) error {
	// Расписание и предел попыток соответствуют parker v0.3.0.
	attempt := min(max(rec.Attempts+1, 1), 9)
	delay := min(time.Second<<(attempt-1), 150*time.Second)
	jitter := rand.Float64() //nolint:gosec // jitter не используется для криптографии
	next := time.Now().Add(delay + time.Duration(float64(delay)*jitter))
	q := activityOutbox
	attempts := q.Attempts.ADD(jet.Int(1))
	status := jet.CASE().WHEN(attempts.GT_EQ(jet.Int(8))).THEN(activityExhausted).ELSE(activityPending)
	statement := q.UPDATE(q.Attempts, q.Status, q.NextAttemptAt, q.ClaimToken, q.LeaseUntil).
		SET(attempts, status, param(next), jet.NULL, jet.NULL).WHERE(liveActivityClaim(rec))
	tag, err := execStmt(ctx, o.query, statement)
	if err != nil {
		return fmt.Errorf("outbox reschedule: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("outbox claim lost")
	}

	return nil
}

// ReplayExhausted сохраняет совместимость owner-операции Parker: replay и аудит атомарны.
func (o *ActivityOutbox) ReplayExhausted(ctx context.Context, id string, generation int, actor string, admin bool) error {
	if !admin || actor == "" {
		return fmt.Errorf("administrator required")
	}
	q, audit := activityOutbox, activityOutboxAudit
	replayed := jet.CTE("replayed")
	replay := q.UPDATE(q.Status, q.Attempts, q.NextAttemptAt, q.ClaimToken, q.LeaseUntil, q.ReplayGeneration).
		SET(activityPending, 0, jet.NOW(), jet.NULL, jet.NULL, q.ReplayGeneration.ADD(jet.Int(1))).
		WHERE(q.ID.EQ(jet.CAST(param(id)).AS_UUID()).AND(q.Status.EQ(activityExhausted)).
			AND(q.ReplayGeneration.EQ(jet.Int(int64(generation))))).
		RETURNING(q.ID, q.ReplayGeneration)
	record := audit.INSERT(audit.OutboxID, audit.Generation, audit.ActorID).
		QUERY(jet.SELECT(q.ID.From(replayed), q.ReplayGeneration.From(replayed), jet.CAST(param(actor)).AS_UUID()).FROM(replayed))
	tag, err := execStmt(ctx, o.query, jet.WITH(replayed.AS(replay))(record))
	if err != nil {
		return fmt.Errorf("outbox replay: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("outbox replay conflict")
	}

	return nil
}

func (o *ActivityOutbox) QueueAge(ctx context.Context) (time.Duration, error) {
	q := activityOutbox
	statement := q.SELECT(ageSeconds(jet.MIN(q.CreatedAt))).WHERE(q.Status.NOT_EQ(activitySent))
	var seconds float64
	err := queryRow(ctx, o.query, statement).Scan(&seconds)

	return time.Duration(seconds * float64(time.Second)), err
}

func (o *ActivityOutbox) CleanupSent(ctx context.Context, retention time.Duration, limit int) (int64, error) {
	if retention < 24*time.Hour {
		return 0, fmt.Errorf("retention must be at least 24 hours")
	}
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	q := activityOutbox
	stale := jet.CTE("stale")
	page := q.SELECT(q.ID).
		WHERE(q.Status.EQ(activitySent).AND(q.SentAt.LT(jet.TimestampzT(time.Now().Add(-retention))))).
		ORDER_BY(q.SentAt.ASC()).LIMIT(int64(limit)).FOR(jet.UPDATE().SKIP_LOCKED())
	remove := q.DELETE().WHERE(q.ID.IN(jet.SELECT(q.ID.From(stale)).FROM(stale)))
	tag, err := execStmt(ctx, o.query, jet.WITH(stale.AS(page))(remove))

	return tag.RowsAffected(), err
}
