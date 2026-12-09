package postgresadapter

import (
	"context"
	"fmt"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/domain"
)

var (
	activityClock   = table.TaskActivityClock.FromSchema("")
	activityChanges = table.TaskActivityChanges.FromSchema("")
)

// TaskActivityWatermark возвращает зафиксированное значение часов журнала.
// Часы обновляются в транзакции смены статуса, поэтому номер совпадает
// с порядком коммитов и читатель не пропускает ещё не подтверждённые записи.
func (r *Postgres) TaskActivityWatermark(ctx context.Context) (int64, error) {
	var revision int64
	statement := activityClock.SELECT(activityClock.Revision).WHERE(activityClock.Singleton)
	if err := queryRow(ctx, r.query, statement).Scan(&revision); err != nil {
		return 0, fmt.Errorf("read task activity watermark: %w", err)
	}

	return revision, nil
}

// TaskActivityChanges читает ограниченную страницу журнала публикаций.
func (r *Postgres) TaskActivityChanges(ctx context.Context, watermark, after int64, limit int) ([]domain.TaskActivityChange, error) {
	c := activityChanges
	statement := c.SELECT(c.Revision, c.EventID, c.OccurredAt, c.TaskID, c.TaskVersionID, c.EventType,
		c.Title, c.TopicID, c.TaskType, c.Difficulty, c.IdentityConfirmed).
		WHERE(c.Revision.GT(jet.Int64(after)).AND(c.Revision.LT_EQ(jet.Int64(watermark)))).
		ORDER_BY(c.Revision.ASC())
	rows, err := queryRows(ctx, r.query, fetchLimit(statement, limit))
	if err != nil {
		return nil, fmt.Errorf("read task activity changes: %w", err)
	}
	changes, err := pgx.CollectRows(rows, scanTaskActivityChange)
	if err != nil {
		return nil, fmt.Errorf("decode task activity change: %w", err)
	}

	return changes, nil
}

func scanTaskActivityChange(row pgx.CollectableRow) (domain.TaskActivityChange, error) {
	var change domain.TaskActivityChange
	if err := row.Scan(
		&change.Revision,
		&change.EventID,
		&change.OccurredAt,
		&change.TaskID,
		&change.TaskVersionID,
		&change.EventType,
		&change.Title,
		&change.TopicID,
		&change.TaskType,
		&change.Difficulty,
		&change.IdentityConfirmed,
	); err != nil {
		return change, err
	}

	return change, nil
}
