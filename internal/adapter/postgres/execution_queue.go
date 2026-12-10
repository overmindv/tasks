package postgresadapter

import (
	"context"
	"fmt"
	"time"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/domain"
)

// InsertOutboxMessage сохраняет Kafka-сообщение в той же транзакции, что и решение.
func (r *Postgres) InsertOutboxMessage(ctx context.Context, message domain.OutboxMessage) error {
	o := executionOutbox
	statement := o.INSERT(o.ID, o.AggregateID, o.Topic, o.MessageKey, o.Payload, o.AvailableAt).
		VALUES(param(message.ID), param(message.AggregateID), message.Topic, message.MessageKey,
			jsonbParam(message.Payload), param(message.AvailableAt))
	_, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("execute insert outbox message: %w", err)
	}

	return nil
}

var (
	executionOutbox = table.CodeSubmissionOutbox.FromSchema("")
	outcomeOutbox   = table.LearningOutcomeOutbox.FromSchema("")
	resultInbox     = table.CodeExecutionResultInbox.FromSchema("")

	executionQueueColumns = queueColumns{
		executionOutbox, executionOutbox.ID, executionOutbox.AggregateID, executionOutbox.Topic,
		executionOutbox.MessageKey, executionOutbox.Payload, executionOutbox.ClaimToken, executionOutbox.LastError,
		executionOutbox.Attempts, executionOutbox.AvailableAt, executionOutbox.CreatedAt, executionOutbox.UpdatedAt,
		executionOutbox.ClaimedUntil, executionOutbox.PublishedAt,
	}
	outcomeQueueColumns = queueColumns{
		outcomeOutbox, outcomeOutbox.ID, outcomeOutbox.AggregateID, outcomeOutbox.Topic,
		outcomeOutbox.MessageKey, outcomeOutbox.Payload, outcomeOutbox.ClaimToken, outcomeOutbox.LastError,
		outcomeOutbox.Attempts, outcomeOutbox.AvailableAt, outcomeOutbox.CreatedAt, outcomeOutbox.UpdatedAt,
		outcomeOutbox.ClaimedUntil, outcomeOutbox.PublishedAt,
	}
)

// queueColumns связывает общий протокол lease с колонками двух generated таблиц.
type queueColumns struct {
	jet.Table
	id           jet.ColumnString
	aggregateID  jet.ColumnString
	topic        jet.ColumnString
	messageKey   jet.ColumnString
	payload      jet.ColumnString
	claimToken   jet.ColumnString
	lastError    jet.ColumnString
	attempts     jet.ColumnInteger
	availableAt  jet.ColumnTimestampz
	createdAt    jet.ColumnTimestampz
	updatedAt    jet.ColumnTimestampz
	claimedUntil jet.ColumnTimestampz
	publishedAt  jet.ColumnTimestampz
}

type outboxQueue struct {
	query   querier
	columns queueColumns
}

func NewLearningOutcomeOutbox(pool querier) *outboxQueue {
	return &outboxQueue{
		query:   pool,
		columns: outcomeQueueColumns,
	}
}

func (r *Postgres) ClaimOutboxMessages(ctx context.Context, limit int, claimToken uuid.UUID, claimedUntil time.Time) ([]domain.OutboxMessage, error) {
	return (outboxQueue{
		query:   r.query,
		columns: executionQueueColumns,
	}).ClaimOutboxMessages(ctx, limit, claimToken, claimedUntil)
}

// ClaimOutboxMessages резервирует пачку, не удерживая транзакцию во время публикации.
func (q outboxQueue) ClaimOutboxMessages(ctx context.Context, limit int, claimToken uuid.UUID, claimedUntil time.Time) ([]domain.OutboxMessage, error) {
	o := q.columns
	due := jet.CTE("due")
	selectDue := o.SELECT(o.id).
		WHERE(o.publishedAt.IS_NULL().AND(o.availableAt.LT_EQ(jet.NOW())).
			AND(o.claimedUntil.IS_NULL().OR(o.claimedUntil.LT(jet.NOW())))).
		ORDER_BY(o.availableAt.ASC(), o.createdAt.ASC(), o.id.ASC()).
		FOR(jet.UPDATE().SKIP_LOCKED())
	correlation := codeSubmissions.SELECT(codeSubmissions.CorrelationID).
		WHERE(codeSubmissions.ID.EQ(o.aggregateID))
	claim := o.UPDATE(o.claimToken, o.claimedUntil, o.updatedAt).
		SET(jet.UUID(claimToken), param(claimedUntil), jet.NOW()).
		FROM(due).WHERE(o.id.EQ(o.id.From(due))).
		RETURNING(o.id, o.aggregateID, o.topic, o.messageKey, jet.CAST(o.payload).AS_TEXT(),
			o.attempts, o.claimToken, o.claimedUntil, o.availableAt, o.createdAt, correlation)
	rows, err := queryRows(ctx, q.query, jet.WITH(due.AS(fetchLimit(selectDue, limit)))(claim))
	if err != nil {
		return nil, fmt.Errorf("claim outbox messages: %w", err)
	}
	defer rows.Close()
	messages := make([]domain.OutboxMessage, 0, max(limit, 0))
	for rows.Next() {
		var message domain.OutboxMessage
		var payload string
		if err := rows.Scan(
			&message.ID,
			&message.AggregateID,
			&message.Topic,
			&message.MessageKey,
			&payload,
			&message.Attempts,
			&message.ClaimToken,
			&message.ClaimedUntil,
			&message.AvailableAt,
			&message.CreatedAt,
			&message.CorrelationID,
		); err != nil {
			return nil, fmt.Errorf("scan claimed outbox message: %w", err)
		}
		message.Payload = []byte(payload)
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed outbox messages: %w", err)
	}

	return messages, nil
}

func (r *Postgres) MarkOutboxPublished(ctx context.Context, id, claimToken uuid.UUID) error {
	return (outboxQueue{
		query:   r.query,
		columns: executionQueueColumns,
	}).MarkOutboxPublished(ctx, id, claimToken)
}

func (q outboxQueue) MarkOutboxPublished(ctx context.Context, id, claimToken uuid.UUID) error {
	o := q.columns
	statement := o.UPDATE(o.payload, o.publishedAt, o.claimToken, o.claimedUntil, o.lastError, o.updatedAt).
		SET(jet.NULL, jet.NOW(), jet.NULL, jet.NULL, jet.NULL, jet.NOW()).
		WHERE(o.id.EQ(jet.UUID(id)).AND(o.claimToken.EQ(jet.UUID(claimToken))).AND(o.publishedAt.IS_NULL()))
	tag, err := execStmt(ctx, q.query, statement)
	if err != nil {
		return fmt.Errorf("mark outbox message published: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("mark outbox message published: claim lost for %s", id)
	}

	return nil
}

func (r *Postgres) ReleaseOutboxMessage(ctx context.Context, id, claimToken uuid.UUID, availableAt time.Time, lastError string) error {
	return (outboxQueue{
		query:   r.query,
		columns: executionQueueColumns,
	}).ReleaseOutboxMessage(ctx, id, claimToken, availableAt, lastError)
}

func (q outboxQueue) ReleaseOutboxMessage(ctx context.Context, id, claimToken uuid.UUID, availableAt time.Time, lastError string) error {
	if len(lastError) > 1000 {
		lastError = lastError[:1000]
	}
	o := q.columns
	statement := o.UPDATE(o.attempts, o.availableAt, o.claimToken, o.claimedUntil, o.lastError, o.updatedAt).
		SET(o.attempts.ADD(jet.Int(1)), param(availableAt), jet.NULL, jet.NULL, lastError, jet.NOW()).
		WHERE(o.id.EQ(jet.UUID(id)).AND(o.claimToken.EQ(jet.UUID(claimToken))).AND(o.publishedAt.IS_NULL()))
	tag, err := execStmt(ctx, q.query, statement)
	if err != nil {
		return fmt.Errorf("release outbox message: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("release outbox message: claim lost for %s", id)
	}

	return nil
}

// InsertExecutionInbox регистрирует Kafka offset и event ID для идемпотентной обработки результата.
func (r *Postgres) InsertExecutionInbox(ctx context.Context, record domain.ExecutionInboxRecord) (bool, error) {
	i := resultInbox
	statement := i.INSERT(i.ID, i.EventID, i.Topic, i.Partition, i.MessageOffset,
		i.PayloadSha256, i.Status, i.ErrorCode).
		VALUES(param(record.ID), param(record.EventID), record.Topic, record.Partition, record.Offset,
			record.PayloadSHA256, record.Status, param(nullableString(record.ErrorCode))).
		ON_CONFLICT().DO_NOTHING()
	tag, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return false, fmt.Errorf("execute insert execution inbox: %w", err)
	}

	return tag.RowsAffected() == 1, nil
}

// nullableString преобразует пустую строку в SQL NULL.
func nullableString(value string) any {
	if value == "" {
		return nil
	}

	return value
}
