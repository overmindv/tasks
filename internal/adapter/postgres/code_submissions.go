package postgresadapter

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/apperror"
	"github.com/overmindv/tasks/internal/domain"
)

var (
	codeSubmissions = table.CodeSubmissions.FromSchema("")

	// Фиксированные SQL-литералы сохраняют применимость частичных индексов при generic plan.
	queued    = jet.RawString("'queued'")
	completed = jet.RawString("'completed'")
	editorial = jet.RawString("'editorial'")
	graded    = jet.RawString("'graded'")
	accepted  = jet.RawString("'accepted'")
)

func selectCodeSubmissions() jet.SelectStatement {
	cs := codeSubmissions

	return jet.SELECT(
		cs.ID, cs.UserID, cs.TaskID, cs.TaskVersionID, taskVersions.VersionNumber,
		cs.ExecutionID, cs.CorrelationID, cs.IdempotencyKey, cs.RequestHash,
		cs.Language, cs.SourceFileName, jet.COALESCE(cs.SourceCode, jet.String("")),
		cs.Status, cs.Verdict, cs.CompilationResult, cs.ExecutionResult, cs.TestResults,
		cs.ErrorCode, cs.ErrorMessage, cs.CreatedAt, cs.UpdatedAt, cs.CompletedAt,
		cs.Attempts, cs.NextAttemptAt, cs.RunMode,
	).FROM(cs.INNER_JOIN(taskVersions, taskVersions.ID.EQ(cs.TaskVersionID)))
}

// FindCodeSubmissionByIdempotency ищет программное решение пользователя по ключу запроса.
func (r *Postgres) FindCodeSubmissionByIdempotency(ctx context.Context, userID, key uuid.UUID) (*domain.CodeSubmission, error) {
	statement := selectCodeSubmissions().WHERE(codeSubmissions.UserID.EQ(jet.UUID(userID)).
		AND(codeSubmissions.IdempotencyKey.EQ(jet.UUID(key))))
	submission, err := scanCodeSubmission(queryRow(ctx, r.query, statement))
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}

		return nil, fmt.Errorf("scan code submission by idempotency: %w", err)
	}

	return &submission, nil
}

// InsertCodeSubmission сохраняет решение до постановки события в outbox.
func (r *Postgres) InsertCodeSubmission(ctx context.Context, submission domain.CodeSubmission) error {
	if submission.RunMode == "" {
		submission.RunMode = domain.RunModeSamples
	}
	cs := codeSubmissions
	mode := jet.String(string(submission.RunMode))
	order := jet.CASE().WHEN(mode.EQ(editorial)).
		THEN(jet.Func("nextval", jet.RawString("'editorial_run_order'"))).ELSE(jet.NULL)
	statement := cs.INSERT(
		cs.ID, cs.UserID, cs.TaskID, cs.TaskVersionID, cs.ExecutionID, cs.CorrelationID,
		cs.IdempotencyKey, cs.RequestHash, cs.Language, cs.SourceFileName, cs.SourceCode,
		cs.Status, cs.Attempts, cs.NextAttemptAt, cs.RunMode, cs.EditorialSequence,
	).VALUES(
		param(submission.ID), param(submission.UserID), param(submission.TaskID),
		param(submission.TaskVersionID), param(submission.ExecutionID), param(submission.CorrelationID),
		param(submission.IdempotencyKey), submission.RequestHash, submission.Language,
		submission.SourceFileName, submission.SourceCode, submission.Status, submission.Attempts,
		param(submission.NextAttemptAt), mode, order,
	)
	_, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("execute insert code submission: %w", err)
	}

	return nil
}

// GetCodeSubmission возвращает программное решение и полученный результат sandbox.
func (r *Postgres) GetCodeSubmission(ctx context.Context, id uuid.UUID) (domain.CodeSubmission, error) {
	statement := selectCodeSubmissions().WHERE(codeSubmissions.ID.EQ(jet.UUID(id)))
	submission, err := scanCodeSubmission(queryRow(ctx, r.query, statement))
	if err != nil {
		return domain.CodeSubmission{}, notFound(err, apperror.CodeSubmissionNotFound, "результат запуска не найден")
	}

	return submission, nil
}

// GetCodeSubmissionForUpdate сериализует переходы попытки внутри транзакции.
func (r *Postgres) GetCodeSubmissionForUpdate(ctx context.Context, id uuid.UUID) (domain.CodeSubmission, error) {
	statement := selectCodeSubmissions().
		WHERE(codeSubmissions.ID.EQ(jet.UUID(id))).FOR(jet.UPDATE().OF(codeSubmissions))
	submission, err := scanCodeSubmission(queryRow(ctx, r.query, statement))
	if err != nil {
		return domain.CodeSubmission{}, notFound(err, apperror.CodeSubmissionNotFound, "code submission not found")
	}

	return submission, nil
}

// ListCodeSubmissions возвращает историю программных решений пользователя.
func (r *Postgres) ListCodeSubmissions(ctx context.Context, filter domain.CodeSubmissionFilter) ([]domain.CodeSubmission, error) {
	cs := codeSubmissions
	condition := cs.UserID.EQ(jet.UUID(filter.UserID)).AND(cs.RunMode.NOT_EQ(editorial))
	if filter.TaskID != nil {
		condition = condition.AND(cs.TaskID.EQ(jet.UUID(*filter.TaskID)))
	}
	statement := selectCodeSubmissions().WHERE(condition).
		ORDER_BY(cs.CreatedAt.DESC(), cs.ID.DESC()).OFFSET(int64(filter.Offset))
	rows, err := queryRows(ctx, r.query, fetchLimit(statement, filter.Limit))
	if err != nil {
		return nil, fmt.Errorf("query code submission history: %w", err)
	}
	defer rows.Close()
	items := make([]domain.CodeSubmission, 0)
	for rows.Next() {
		item, scanErr := scanCodeSubmission(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan code submission history: %w", scanErr)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate code submission history: %w", err)
	}

	return items, nil
}

// CompleteCodeSubmission атомарно сохраняет финальный результат для ожидающего запуска.
func (r *Postgres) CompleteCodeSubmission(ctx context.Context, result domain.CodeSubmission) (bool, error) {
	if result.Verdict == nil || result.CompletedAt == nil {
		return false, fmt.Errorf("complete code submission: verdict and completed_at are required")
	}
	var err error
	var compilation any
	if result.Compilation != nil {
		compilation, err = json.Marshal(result.Compilation)
		if err != nil {
			return false, fmt.Errorf("marshal compilation result: %w", err)
		}
	}
	var executionResult any
	if result.Execution != nil {
		executionResult, err = json.Marshal(result.Execution)
		if err != nil {
			return false, fmt.Errorf("marshal execution result: %w", err)
		}
	}
	tests, err := json.Marshal(result.Tests)
	if err != nil {
		return false, fmt.Errorf("marshal test results: %w", err)
	}
	var errorCode any
	var errorMessage any
	if result.Failure != nil {
		errorCode = result.Failure.Code
		errorMessage = result.Failure.Message
	}
	cs := codeSubmissions
	statement := cs.UPDATE(cs.Status, cs.Verdict, cs.CompilationResult, cs.ExecutionResult,
		cs.TestResults, cs.ErrorCode, cs.ErrorMessage, cs.CompletedAt, cs.UpdatedAt).
		SET(completed, string(*result.Verdict), jsonbParam(compilation), jsonbParam(executionResult),
			jsonbParam(tests), param(errorCode), param(errorMessage), param(result.CompletedAt), jet.NOW()).
		WHERE(cs.ID.EQ(jet.UUID(result.ID)).
			AND(cs.ExecutionID.EQ(jet.UUID(result.ExecutionID))).
			AND(cs.CorrelationID.EQ(jet.UUID(result.CorrelationID))).
			AND(cs.TaskID.EQ(jet.UUID(result.TaskID))).
			AND(cs.TaskVersionID.EQ(jet.UUID(result.TaskVersionID))).
			AND(cs.Status.EQ(queued)))
	tag, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return false, fmt.Errorf("execute complete code submission: %w", err)
	}

	return tag.RowsAffected() == 1, nil
}

// BumpCodeSubmissionAttempt увеличивает счётчик переотправки queued-запуска.
// UPDATE защищён статусом и верхней границей попыток: false означает, что
// запуск завершён конкурентно или попытки исчерпаны.
func (r *Postgres) BumpCodeSubmissionAttempt(ctx context.Context, id, expectedExecutionID, nextExecutionID uuid.UUID, maxAttempts int, nextAttemptAt time.Time) (bool, error) {
	cs := codeSubmissions
	statement := cs.UPDATE(cs.Attempts, cs.ExecutionID, cs.NextAttemptAt, cs.UpdatedAt).
		SET(cs.Attempts.ADD(jet.Int(1)), jet.UUID(nextExecutionID), param(nextAttemptAt), jet.NOW()).
		WHERE(cs.ID.EQ(jet.UUID(id)).AND(cs.Status.EQ(queued)).
			AND(cs.Attempts.LT(jet.Int(int64(maxAttempts)))).AND(cs.ExecutionID.EQ(jet.UUID(expectedExecutionID))).
			AND(jet.UUID(nextExecutionID).NOT_EQ(jet.UUID(expectedExecutionID))))
	tag, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return false, fmt.Errorf("execute bump code submission attempt: %w", err)
	}

	return tag.RowsAffected() == 1, nil
}

// FindExpiredQueuedCodeSubmissions возвращает заброшенные реaper-а queued-запуски:
// sandbox не ответил в течение окна next_attempt_at.
func (r *Postgres) FindExpiredQueuedCodeSubmissions(ctx context.Context, limit int) ([]domain.CodeSubmission, error) {
	cs := codeSubmissions
	statement := selectCodeSubmissions().WHERE(cs.Status.EQ(queued).AND(cs.NextAttemptAt.LT_EQ(jet.NOW()))).
		ORDER_BY(cs.NextAttemptAt.ASC(), cs.CreatedAt.ASC(), cs.ID.ASC())
	rows, err := queryRows(ctx, r.query, fetchLimit(statement, limit))
	if err != nil {
		return nil, fmt.Errorf("query expired queued code submissions: %w", err)
	}
	defer rows.Close()
	items := make([]domain.CodeSubmission, 0, max(limit, 0))
	for rows.Next() {
		item, scanErr := scanCodeSubmission(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan expired queued code submission: %w", scanErr)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate expired queued code submissions: %w", err)
	}

	return items, nil
}

// scanCodeSubmission декодирует строку решения вместе с типизированным JSON-результатом.
func scanCodeSubmission(row pgx.Row) (domain.CodeSubmission, error) {
	var submission domain.CodeSubmission
	var verdict *string
	var compilation []byte
	var execution []byte
	var tests []byte
	var errorCode *string
	var errorMessage *string
	err := row.Scan(
		&submission.ID,
		&submission.UserID,
		&submission.TaskID,
		&submission.TaskVersionID,
		&submission.TaskVersionNumber,
		&submission.ExecutionID,
		&submission.CorrelationID,
		&submission.IdempotencyKey,
		&submission.RequestHash,
		&submission.Language,
		&submission.SourceFileName,
		&submission.SourceCode,
		&submission.Status,
		&verdict,
		&compilation,
		&execution,
		&tests,
		&errorCode,
		&errorMessage,
		&submission.CreatedAt,
		&submission.UpdatedAt,
		&submission.CompletedAt,
		&submission.Attempts,
		&submission.NextAttemptAt,
		&submission.RunMode,
	)
	if err != nil {
		return domain.CodeSubmission{}, err
	}
	if verdict != nil {
		value := domain.ExecutionVerdict(*verdict)
		submission.Verdict = &value
	}
	if err := decodeNullableJSON(compilation, &submission.Compilation); err != nil {
		return domain.CodeSubmission{}, fmt.Errorf("decode compilation result: %w", err)
	}
	if err := decodeNullableJSON(execution, &submission.Execution); err != nil {
		return domain.CodeSubmission{}, fmt.Errorf("decode execution result: %w", err)
	}
	if len(tests) > 0 {
		if err := json.Unmarshal(tests, &submission.Tests); err != nil {
			return domain.CodeSubmission{}, fmt.Errorf("decode test results: %w", err)
		}
	}
	if errorCode != nil || errorMessage != nil {
		submission.Failure = &domain.ExecutionFailure{}
		if errorCode != nil {
			submission.Failure.Code = *errorCode
		}
		if errorMessage != nil {
			submission.Failure.Message = *errorMessage
		}
	}

	return submission, nil
}

// decodeNullableJSON декодирует nullable JSONB в типизированный указатель.
func decodeNullableJSON(payload []byte, target any) error {
	if len(payload) == 0 {
		return nil
	}
	if err := json.Unmarshal(payload, target); err != nil {
		return fmt.Errorf("unmarshal nullable json: %w", err)
	}

	return nil
}
