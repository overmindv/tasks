package usecase

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/overmindv/tasks/internal/apperror"
	"github.com/overmindv/tasks/internal/domain"
	"github.com/overmindv/tasks/internal/execution"
	"github.com/overmindv/tasks/internal/observability"
	"github.com/overmindv/tasks/internal/repository"
)

// Границы исполнения, совместимые с sandbox (DefaultValidationOptions).
const (
	minMemoryMB = 16
	maxMemoryMB = 1024
	minCPUms    = 100
	maxCPUms    = 30000
	maxWallms   = 60000
)

// CodeExecutionPolicy задаёт topic, ограничения и версии языков, которыми владеет tasks.
type CodeExecutionPolicy struct {
	MaxPendingPerUser     int
	MaxPendingTotal       int
	AdmissionRetrySeconds int
	RequestsTopic         string
	LearningOutcomes      bool
	TimeLimit             time.Duration
	MemoryLimitBytes      int64

	// MaxAttempts лимитирует переотправки запуска в sandbox (включая первичную).
	MaxAttempts int
	// RetryGrace — окно, после которого reaper считает queued-запуск заброшенным.
	RetryGrace time.Duration

	// Sandbox-совместимые лимиты исполнения.
	PIDs           int
	StdoutBytes    int
	StderrBytes    int
	WorkspaceBytes int

	// LanguageVersions задаёт версию рантайма по умолчанию на язык.
	LanguageVersions map[domain.ProgrammingLanguage]string
}

// CodeSubmissionInput описывает один загруженный пользователем файл решения.
type CodeSubmissionInput struct {
	RunMode        domain.RunMode
	TaskVersionID  uuid.UUID
	IdempotencyKey uuid.UUID
	Language       domain.ProgrammingLanguage
	SourceFileName string
	SourceCode     string
}

// ExecutionMessageMetadata содержит только безопасные Kafka-метаданные входящего сообщения.
type ExecutionMessageMetadata struct {
	Topic         string
	Partition     int32
	Offset        int64
	PayloadSHA256 string
}

// CodeSubmissionService ставит запуски в outbox и принимает финальные результаты sandbox.
type CodeSubmissionService struct {
	repository repository.Repository
	policy     CodeExecutionPolicy
	metrics    *observability.Execution
}

// NewCodeSubmissionService создаёт сервис асинхронной проверки программных решений.
func NewCodeSubmissionService(store repository.Repository, policy CodeExecutionPolicy) *CodeSubmissionService {
	if policy.MaxPendingPerUser <= 0 {
		policy.MaxPendingPerUser = 3
	}
	if policy.MaxPendingTotal <= 0 {
		policy.MaxPendingTotal = 1000
	}
	if policy.AdmissionRetrySeconds <= 0 {
		policy.AdmissionRetrySeconds = 15
	}
	// Сохраняем безопасные defaults для внутренних callers без retry-настроек.
	if policy.MaxAttempts <= 0 {
		policy.MaxAttempts = 3
	}
	if policy.RetryGrace <= 0 {
		policy.RetryGrace = 2 * time.Minute
	}

	return &CodeSubmissionService{
		repository: store,
		policy:     policy,
	}
}

// Submit валидирует файл и атомарно сохраняет решение вместе с Kafka outbox event.
func (s *CodeSubmissionService) Submit(ctx context.Context, taskID, userID uuid.UUID, input CodeSubmissionInput) (domain.CodeSubmission, error) {
	return s.submit(ctx, taskID, userID, input, false)
}

// SubmitEditorial допускает только проверенного администратора, без учебного результата.
func (s *CodeSubmissionService) SubmitEditorial(ctx context.Context, taskID, actorID uuid.UUID, input CodeSubmissionInput, admin bool) (domain.CodeSubmission, error) {
	if !admin || actorID == uuid.Nil {
		return domain.CodeSubmission{}, apperror.New(apperror.PermissionDenied, "administrator required", 403)
	}
	input.RunMode = domain.RunModeEditorial

	return s.submit(ctx, taskID, actorID, input, true)
}

func (s *CodeSubmissionService) submit(ctx context.Context, taskID, userID uuid.UUID, input CodeSubmissionInput, editorial bool) (domain.CodeSubmission, error) {
	if input.RunMode == "" {
		input.RunMode = domain.RunModeSamples
	}
	if input.RunMode != domain.RunModeSamples && input.RunMode != domain.RunModeGraded && (!editorial || input.RunMode != domain.RunModeEditorial) {
		return domain.CodeSubmission{}, apperror.New(apperror.ValidationError, "invalid run_mode", 400)
	}
	if input.SourceFileName == "" {
		// Вариант «код в консоли»: имя файла выводится детерминированно из языка.
		name, nameErr := domain.DefaultSourceFileName(input.Language)
		if nameErr != nil {
			return domain.CodeSubmission{}, apperror.New(apperror.InvalidSourceFile, nameErr.Error(), http.StatusBadRequest)
		}
		input.SourceFileName = name
	}
	input.SourceFileName, input.SourceCode = domain.NormalizeSourceFile(input.SourceFileName, input.SourceCode)
	if err := domain.ValidateSourceFile(input.Language, input.SourceFileName, input.SourceCode); err != nil {
		return domain.CodeSubmission{}, apperror.New(apperror.InvalidSourceFile, err.Error(), http.StatusBadRequest)
	}
	if input.TaskVersionID == uuid.Nil || input.IdempotencyKey == uuid.Nil {
		return domain.CodeSubmission{}, apperror.New(apperror.ValidationError, "task_version_id и idempotency_key обязательны", http.StatusBadRequest)
	}
	hash := codeRequestHash(taskID, input)
	existing, err := s.repository.FindCodeSubmissionByIdempotency(ctx, userID, input.IdempotencyKey)
	if err != nil {
		return domain.CodeSubmission{}, fmt.Errorf("find code submission by idempotency key: %w", err)
	}
	if existing != nil {
		return sameModeSubmission(*existing, hash, legacyCodeRequestHash(taskID, input), input.RunMode)
	}
	var submission domain.CodeSubmission
	created := false
	err = s.repository.WithinTransaction(ctx, func(tx repository.Repository) error {
		own, total, usageErr := tx.CodeAdmissionUsage(ctx, userID)
		if usageErr != nil {
			return fmt.Errorf("lock submission admission: %w", usageErr)
		}
		transactionExisting, findErr := tx.FindCodeSubmissionByIdempotency(ctx, userID, input.IdempotencyKey)
		if findErr != nil {
			return findErr
		}
		if transactionExisting != nil {
			submission, err = sameModeSubmission(*transactionExisting, hash, legacyCodeRequestHash(taskID, input), input.RunMode)

			return err
		}
		if own >= s.policy.MaxPendingPerUser || total >= s.policy.MaxPendingTotal {
			return &apperror.Error{
				Code:              apperror.RateLimited,
				Message:           "submission capacity unavailable",
				Status:            http.StatusTooManyRequests,
				RetryAfterSeconds: s.policy.AdmissionRetrySeconds,
			}
		}
		task, taskErr := tx.GetTask(ctx, taskID, true)
		if taskErr != nil {
			return fmt.Errorf("get task for code submission: %w", taskErr)
		}
		if (!editorial && task.Status != domain.TaskStatusPublished) || (editorial && (task.Status != domain.TaskStatusDraft || task.CurrentVersionID == nil || *task.CurrentVersionID != input.TaskVersionID)) {
			return apperror.New(apperror.TaskNotAvailable, "задача недоступна для решения", http.StatusConflict)
		}
		version, versionErr := tx.GetTaskVersion(ctx, taskID, input.TaskVersionID)
		if versionErr != nil {
			return fmt.Errorf("get submitted programming task version: %w", versionErr)
		}
		if version.TaskType != domain.TaskTypeProgramming {
			return apperror.New(apperror.TaskTypeNotSubmittable, "загрузка файла доступна только для programming-задач", http.StatusConflict)
		}
		open := openExamples(version.Examples)
		if input.RunMode == domain.RunModeSamples && len(open) == 0 {
			return apperror.New(apperror.TaskNotExecutable, "у задачи нет открытых примеров с ожидаемым результатом", http.StatusConflict)
		}
		suite, suiteErr := executionSuite(ctx, tx, taskID, version.ID, input.RunMode, input.Language)
		if suiteErr != nil {
			return suiteErr
		}
		// SQLite принимается только для версии задания с опубликованным набором:
		// без suite неизвестны ни учебные данные, ни эталон строк.
		if input.Language == domain.ProgrammingLanguageSQLite && suite == nil {
			return apperror.New(apperror.TaskNotExecutable, "sqlite требует опубликованный набор задания", http.StatusConflict)
		}
		if editorial && (suite == nil || s.policy.LanguageVersions[suite.Definition.Language] != suite.Definition.LanguageVersion) {
			return publicationError("suite runtime not configured")
		}
		now := time.Now().UTC()
		submission = domain.CodeSubmission{
			RunMode:           input.RunMode,
			ID:                uuid.New(),
			UserID:            userID,
			TaskID:            taskID,
			TaskVersionID:     version.ID,
			TaskVersionNumber: version.VersionNumber,
			ExecutionID:       uuid.New(),
			CorrelationID:     uuid.New(),
			IdempotencyKey:    input.IdempotencyKey,
			RequestHash:       hash,
			Language:          input.Language,
			SourceFileName:    input.SourceFileName,
			SourceCode:        input.SourceCode,
			Status:            domain.CodeSubmissionStatusQueued,
			Attempts:          1,
			NextAttemptAt:     now.Add(s.policy.RetryGrace),
			Tests:             []domain.ExecutionTestResult{},
			CreatedAt:         now,
			UpdatedAt:         now,
		}
		request := s.buildRunRequest(submission, open, now)
		applyExecutionSuite(&request, suite)
		payload, encodeErr := execution.EncodeRunRequest(request)
		if encodeErr != nil {
			return fmt.Errorf("encode execution request: %w", encodeErr)
		}
		if insertErr := tx.InsertCodeSubmission(ctx, submission); insertErr != nil {
			return fmt.Errorf("insert code submission: %w", insertErr)
		}
		if outboxErr := tx.InsertOutboxMessage(ctx, domain.OutboxMessage{
			ID:          uuid.New(),
			AggregateID: submission.ID,
			Topic:       s.policy.RequestsTopic,
			MessageKey:  submission.ID.String(),
			Payload:     payload,
			AvailableAt: now,
			CreatedAt:   now,
		}); outboxErr != nil {
			return fmt.Errorf("insert execution request into outbox: %w", outboxErr)
		}

		created = true

		return nil
	})
	if err != nil {
		existing, findErr := s.repository.FindCodeSubmissionByIdempotency(ctx, userID, input.IdempotencyKey)
		if findErr == nil && existing != nil {
			return sameModeSubmission(*existing, hash, legacyCodeRequestHash(taskID, input), input.RunMode)
		}

		return domain.CodeSubmission{}, fmt.Errorf("submit code solution: %w", err)
	}

	if created {
		s.metrics.Attempt(observability.InitialAttempt)
	}

	return submission, nil
}

// buildRunRequest собирает запрос на исполнение для уже сохранённого решения:
// используется и при Submit, и при переотправке после инфраструктурной ошибки.
func (s *CodeSubmissionService) buildRunRequest(submission domain.CodeSubmission, open []domain.TaskExample, now time.Time) execution.RunRequest {
	return execution.RunRequest{
		SchemaVersion: execution.RequestSchemaVersion,
		SubmissionID:  submission.ID.String(),
		AttemptID:     submission.ExecutionID.String(),
		UserID:        submission.UserID.String(),
		TaskID:        submission.TaskID.String(),
		Language: execution.Language{
			ID:      string(submission.Language),
			Version: languageVersion(s.policy, submission.Language),
		},
		Code: execution.Code{
			Entrypoint: submission.SourceFileName,
			Files: []execution.SourceFile{
				{
					Path:       submission.SourceFileName,
					ContentB64: base64.StdEncoding.EncodeToString([]byte(submission.SourceCode)),
				},
			},
		},
		Execution: &execution.ExecutionSpec{
			Mode:   execution.ExecutionMode,
			Inputs: exampleInputs(open),
		},
		Limits:    s.executionLimits(submission.Language),
		Metadata:  map[string]any{"task_version_id": submission.TaskVersionID.String(), "result_context_version": "1", "run_mode": string(submission.RunMode), "attempt_deadline": submission.NextAttemptAt.Format(time.RFC3339Nano)},
		TraceID:   submission.CorrelationID.String(),
		CreatedAt: now,
	}
}

// Get возвращает состояние запуска владельцу или администратору.
func (s *CodeSubmissionService) Get(ctx context.Context, submissionID, actorID uuid.UUID, admin bool) (domain.CodeSubmission, error) {
	submission, err := s.repository.GetCodeSubmission(ctx, submissionID)
	if err != nil {
		return domain.CodeSubmission{}, fmt.Errorf("get code submission: %w", err)
	}
	if submission.RunMode == domain.RunModeEditorial || (!admin && submission.UserID != actorID) {
		return domain.CodeSubmission{}, apperror.New(apperror.PermissionDenied, "нет доступа к результату запуска", http.StatusForbidden)
	}

	return domain.PublicCodeSubmission(submission), nil
}

// GetOwnedSource возвращает код только владельцу обычной попытки.
func (s *CodeSubmissionService) GetOwnedSource(ctx context.Context, submissionID, actorID uuid.UUID) (string, error) {
	submission, err := s.repository.GetCodeSubmission(ctx, submissionID)
	if err != nil {
		return "", fmt.Errorf("get code submission source: %w", err)
	}
	if actorID == uuid.Nil || submission.UserID != actorID || submission.RunMode == domain.RunModeEditorial || submission.SourceCode == "" {
		return "", apperror.New(apperror.CodeSubmissionNotFound, "code submission source not found", http.StatusNotFound)
	}

	return submission.SourceCode, nil
}

// GetEditorial изолирует редакционный результат от public/gateway DTO решений.
func (s *CodeSubmissionService) GetEditorial(ctx context.Context, id, actorID uuid.UUID, admin bool) (domain.CodeSubmission, error) {
	if !admin || actorID == uuid.Nil {
		return domain.CodeSubmission{}, apperror.New(apperror.PermissionDenied, "administrator required", 403)
	}
	submission, err := s.repository.GetCodeSubmission(ctx, id)
	if err != nil {
		return domain.CodeSubmission{}, err
	}
	if submission.RunMode != domain.RunModeEditorial {
		return domain.CodeSubmission{}, apperror.New(apperror.CodeSubmissionNotFound, "editorial run not found", 404)
	}

	return domain.PublicCodeSubmission(submission), nil
}

// ListMine возвращает пагинированную историю программных решений пользователя.
func (s *CodeSubmissionService) ListMine(ctx context.Context, filter domain.CodeSubmissionFilter) ([]domain.CodeSubmission, error) {
	filter.Limit, filter.Offset = domain.NormalizePagination(filter.Limit, filter.Offset)
	items, err := s.repository.ListCodeSubmissions(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("list user code submissions: %w", err)
	}

	safe := make([]domain.CodeSubmission, len(items))
	for i, item := range items {
		safe[i] = domain.PublicCodeSubmission(item)
	}

	return safe, nil
}

// HandleRunResult дедуплицирует Kafka message, сверяет вывод кейсов с эталоном
// и атомарно завершает ожидающее решение.
func (s *CodeSubmissionService) HandleRunResult(ctx context.Context, metadata ExecutionMessageMetadata, result execution.RunResult) error {
	record := executionInboxRecord(metadata, nil, execution.InboxStatusProcessed, "")
	var transition executionTransition
	err := s.repository.WithinTransaction(ctx, func(tx repository.Repository) error {
		submissionID, parseErr := uuid.Parse(result.SubmissionID)
		if parseErr != nil {
			return apperror.New(apperror.ExecutionResultMismatch, "результат содержит некорректный submission_id", http.StatusConflict)
		}
		current, err := tx.GetCodeSubmissionForUpdate(ctx, submissionID)
		if err != nil {
			var public *apperror.Error
			if errors.As(err, &public) && public.Code == apperror.CodeSubmissionNotFound {
				return apperror.New(apperror.ExecutionResultMismatch, "unknown submission", http.StatusConflict)
			}

			return fmt.Errorf("lock code submission: %w", err)
		}
		// Проверяем базовую принадлежность отдельно от номера текущей попытки.
		expected := current
		parsedAttempt, parseErr := uuid.Parse(result.AttemptID)
		if parseErr != nil || parsedAttempt == uuid.Nil {
			return apperror.New(apperror.ExecutionResultMismatch, "invalid attempt_id", http.StatusConflict)
		}
		expected.ExecutionID = parsedAttempt
		if !matchesRunResult(expected, result) {
			return apperror.New(apperror.ExecutionResultMismatch, "идентификаторы результата не соответствуют запуску", http.StatusConflict)
		}
		now := time.Now().UTC()
		expired := !now.Before(current.NextAttemptAt)
		stale := current.ExecutionID != parsedAttempt || current.Status == domain.CodeSubmissionStatusCompleted
		if stale || expired {
			record.Status = execution.InboxStatusStale
		}
		inserted, err := tx.InsertExecutionInbox(ctx, record)
		if err != nil {
			return fmt.Errorf("insert result inbox: %w", err)
		}
		if !inserted || stale {
			return nil
		}
		if expired {
			return s.retryOrFail(ctx, tx, current, now, &transition)
		}
		version, err := tx.GetTaskVersion(ctx, current.TaskID, current.TaskVersionID)
		if err != nil {
			var public *apperror.Error
			if errors.As(err, &public) && public.Code == apperror.TaskVersionNotFound {
				return apperror.New(apperror.ExecutionResultMismatch, "task version not found", http.StatusConflict)
			}

			return fmt.Errorf("get result task version: %w", err)
		}
		expectedCases := openExamples(version.Examples)
		suite, err := executionSuite(ctx, tx, current.TaskID, current.TaskVersionID, current.RunMode, current.Language)
		if err != nil {
			return err
		}
		if suite != nil {
			expectedCases = suiteExamples(suite)
		}
		if result.EvaluationContext == nil || result.EvaluationContext.TaskVersionID != current.TaskVersionID.String() ||
			result.EvaluationContext.SuiteSHA256 != execution.InputSuiteSHA256(exampleInputs(expectedCases)) {
			return s.retryOrFail(ctx, tx, current, now, &transition)
		}
		verdict, tests, failure := verdictFromRunResult(result, expectedCases)
		if suite != nil {
			verdict, tests, failure = verdictFromSuiteResult(result, suite)
		}
		// Инфраструктурная ошибка песочницы — не приговор для пользователя: пока не
		// исчерпаны попытки, переотправляем запуск через outbox вместо завершения.
		if codeSubmissionRetryable(verdict, result) {
			return s.retryOrFail(ctx, tx, current, now, &transition)
		}
		completedAt := result.CreatedAt.UTC()
		executionPhase := executionPhaseFromResult(result)
		updated, err := tx.CompleteCodeSubmission(ctx, domain.CodeSubmission{
			ID:            current.ID,
			TaskID:        current.TaskID,
			TaskVersionID: current.TaskVersionID,
			ExecutionID:   current.ExecutionID,
			CorrelationID: current.CorrelationID,
			Status:        domain.CodeSubmissionStatusCompleted,
			Verdict:       &verdict,
			Execution:     executionPhase,
			Tests:         tests,
			Failure:       failure,
			CompletedAt:   &completedAt,
		})
		if err != nil {
			return fmt.Errorf("complete code submission: %w", err)
		}
		if !updated {
			// Конкурентное завершение другим обработчиком: результат устарел.
			// Permanent error — иначе consumer бесконечно ретраит poison-сообщение.
			return apperror.New(apperror.ExecutionResultMismatch, "запуск завершён конкурирующим обработчиком", http.StatusConflict)
		}
		if s.policy.LearningOutcomes && current.RunMode == domain.RunModeGraded && verdict.IsLearningOutcome() {
			return recordLearningOutcome(ctx, tx, version, current.UserID, current.ID, verdict, &current.CorrelationID)
		}

		transition = finalTransition(current, verdict)

		return nil
	})
	if err != nil {
		return fmt.Errorf("handle execution result: %w", err)
	}
	transition.observe(s.metrics)

	return nil
}

// RejectResult сохраняет offset невалидного или несовместимого события без исходного payload.
func (s *CodeSubmissionService) RejectResult(ctx context.Context, metadata ExecutionMessageMetadata, eventID *uuid.UUID, errorCode string) error {
	record := executionInboxRecord(metadata, eventID, execution.InboxStatusRejected, errorCode)
	inserted, err := s.repository.InsertExecutionInbox(ctx, record)
	if err != nil {
		return fmt.Errorf("insert rejected result inbox: %w", err)
	}
	if inserted {
		s.metrics.Rejected(errorCode)
	}

	return nil
}

// IsPermanentResultError сообщает consumer'у, что mismatch нужно записать как rejected и подтвердить.
func IsPermanentResultError(err error) bool {
	var public *apperror.Error

	return errors.As(err, &public) && public.Code == apperror.ExecutionResultMismatch
}

// codeSubmissionRetryable говорит, стоит ли переотправлять запуск после ответа sandbox.
// Инфраструктурная ошибка по своей природе переотправляема; checker_error — только
// когда песочница явно пометила её как retryable.
func codeSubmissionRetryable(verdict domain.ExecutionVerdict, result execution.RunResult) bool {
	switch verdict {
	case domain.ExecutionVerdictInfrastructureError:
		return true
	case domain.ExecutionVerdictCheckerError:
		return result.Error != nil && result.Error.Retryable
	default:
		return false
	}
}

// requeue переотправляет запуск в sandbox в той же транзакции обработки результата:
// увеличивает счётчик попыток, откладывает окно reaper-а и ставит новый outbox-event.
// Возвращает permanent mismatch, если запуск завершён конкурирующим обработчиком.
func (s *CodeSubmissionService) requeue(ctx context.Context, tx repository.Repository, current domain.CodeSubmission, version domain.TaskVersion, at time.Time) error {
	open := openExamples(version.Examples)
	suite, err := executionSuite(ctx, tx, current.TaskID, current.TaskVersionID, current.RunMode, current.Language)
	if err != nil {
		return err
	}
	if suite == nil && len(open) == 0 {
		return apperror.New(apperror.ExecutionResultMismatch, "версия задачи не содержит открытых примеров для переотправки", http.StatusConflict)
	}
	nextExecutionID := uuid.New()
	bumped, err := tx.BumpCodeSubmissionAttempt(ctx, current.ID, current.ExecutionID, nextExecutionID, s.policy.MaxAttempts, at.Add(s.policy.RetryGrace))
	if err != nil {
		return fmt.Errorf("bump code submission attempt: %w", err)
	}
	if !bumped {
		return apperror.New(apperror.ExecutionResultMismatch, "запуск завершён конкурирующим обработчиком", http.StatusConflict)
	}
	current.ExecutionID = nextExecutionID
	current.NextAttemptAt = at.Add(s.policy.RetryGrace)
	request := s.buildRunRequest(current, open, at)
	applyExecutionSuite(&request, suite)
	payload, err := execution.EncodeRunRequest(request)
	if err != nil {
		return fmt.Errorf("encode retry execution request: %w", err)
	}
	if err := tx.InsertOutboxMessage(ctx, domain.OutboxMessage{
		ID:          uuid.New(),
		AggregateID: current.ID,
		Topic:       s.policy.RequestsTopic,
		MessageKey:  current.ID.String(),
		Payload:     payload,
		AvailableAt: at,
		CreatedAt:   at,
	}); err != nil {
		return fmt.Errorf("insert retry execution request into outbox: %w", err)
	}

	return nil
}

// RequeueStaleCodeSubmissions обрабатывает queued-запуски, на которые sandbox так и не
// ответил: переотправляет их до MaxAttempts, затем завершает как infrastructure_error
// (решение пользователя не помечается неверным). Вызывается reaper-ом периодически.
func (s *CodeSubmissionService) RequeueStaleCodeSubmissions(ctx context.Context) error {
	const reaperBatchSize = 50

	stale, err := s.repository.FindExpiredQueuedCodeSubmissions(ctx, reaperBatchSize)
	if err != nil {
		return fmt.Errorf("find expired queued code submissions: %w", err)
	}
	for _, candidate := range stale {
		if err := s.requeueOrFailOne(ctx, candidate); err != nil {
			return err
		}
	}

	return nil
}

// requeueOrFailOne решает судьбу одного заброшенного запуска в отдельной транзакции:
// завершает при исчерпании попыток, иначе переотправляет.
func (s *CodeSubmissionService) requeueOrFailOne(ctx context.Context, stale domain.CodeSubmission) error {
	var transition executionTransition
	err := s.repository.WithinTransaction(ctx, func(tx repository.Repository) error {
		current, err := tx.GetCodeSubmissionForUpdate(ctx, stale.ID)
		if err != nil {
			return fmt.Errorf("lock stale code submission: %w", err)
		}
		now := time.Now().UTC()
		if current.Status != domain.CodeSubmissionStatusQueued || current.ExecutionID != stale.ExecutionID || now.Before(current.NextAttemptAt) {
			return nil
		}

		return s.retryOrFail(ctx, tx, current, now, &transition)
	})
	if err == nil {
		transition.observe(s.metrics)
	}

	return err
}

// retryOrFail — общий переход consumer/reaper под блокировкой строки решения.
func (s *CodeSubmissionService) retryOrFail(ctx context.Context, tx repository.Repository, current domain.CodeSubmission, at time.Time, transition *executionTransition) error {
	if current.Attempts >= s.policy.MaxAttempts {
		verdict := domain.ExecutionVerdictInfrastructureError
		updated, err := tx.CompleteCodeSubmission(ctx, domain.CodeSubmission{
			ID:            current.ID,
			TaskID:        current.TaskID,
			TaskVersionID: current.TaskVersionID,
			ExecutionID:   current.ExecutionID,
			CorrelationID: current.CorrelationID,
			Status:        domain.CodeSubmissionStatusCompleted,
			Verdict:       &verdict,
			Tests:         []domain.ExecutionTestResult{},
			Failure: &domain.ExecutionFailure{
				Code:    "attempts_exhausted",
				Message: "execution attempts exhausted",
			},
			CompletedAt: &at,
		})
		if err != nil {
			return fmt.Errorf("complete exhausted code submission: %w", err)
		}
		if !updated {
			return apperror.New(apperror.ExecutionResultMismatch, "attempt changed during completion", http.StatusConflict)
		}
		*transition = finalTransition(current, verdict)

		return nil
	}
	version, err := tx.GetTaskVersion(ctx, current.TaskID, current.TaskVersionID)
	if err != nil {
		return fmt.Errorf("get retry task version: %w", err)
	}
	if err := s.requeue(ctx, tx, current, version, at); err != nil {
		return err
	}
	transition.attempt = observability.RetryAttempt

	return nil
}

// executionLimits строит sandbox-совместимые лимиты с учётом допустимых границ песочницы.
func (s *CodeSubmissionService) executionLimits(_ domain.ProgrammingLanguage) execution.Limits {
	memoryMB := int(s.policy.MemoryLimitBytes / (1 << 20))
	if memoryMB < minMemoryMB {
		memoryMB = minMemoryMB
	}
	if memoryMB > maxMemoryMB {
		memoryMB = maxMemoryMB
	}
	cpuMS := int(s.policy.TimeLimit.Milliseconds())
	if cpuMS < minCPUms {
		cpuMS = minCPUms
	}
	if cpuMS > maxCPUms {
		cpuMS = maxCPUms
	}
	wallMS := cpuMS
	if wallMS > maxWallms {
		wallMS = maxWallms
	}

	return execution.Limits{
		CPUms:          cpuMS,
		Wallms:         wallMS,
		MemoryMB:       memoryMB,
		PIDs:           s.policy.PIDs,
		StdoutBytes:    s.policy.StdoutBytes,
		StderrBytes:    s.policy.StderrBytes,
		WorkspaceBytes: s.policy.WorkspaceBytes,
	}
}

// languageVersion возвращает версию рантайма по умолчанию для языка решения.
func languageVersion(policy CodeExecutionPolicy, language domain.ProgrammingLanguage) string {
	if version := policy.LanguageVersions[language]; version != "" {
		return version
	}
	switch language {
	case domain.ProgrammingLanguageGo:
		return legacyGoRuntimeVersion
	case domain.ProgrammingLanguageSQLite:
		return "3.46"
	default:
		return legacyPythonRuntimeVersion
	}
}

// executionPhaseFromResult агрегирует метрики полного запуска в доменную фазу исполнения.
func executionPhaseFromResult(result execution.RunResult) *domain.ExecutionPhaseResult {
	return &domain.ExecutionPhaseResult{
		ExitCode:    result.Resources.ExitCode,
		DurationMS:  int64(result.Resources.DurationMS),
		MemoryBytes: result.Resources.MemoryPeakBytes,
	}
}

// verdictFromRunResult сравнивает вывод каждого кейса с ожидаемым и выводит итоговый вердикт.
// Вердикт вычисляется в tasks: sandbox возвращает только вывод и мета-данные.
func verdictFromRunResult(result execution.RunResult, expected []domain.TaskExample, checker ...string) (domain.ExecutionVerdict, []domain.ExecutionTestResult, *domain.ExecutionFailure) {
	if !validResultCases(result, len(expected)) {
		return domain.ExecutionVerdictInfrastructureError, nil, &domain.ExecutionFailure{
			Code:    "INVALID_EXECUTION_RESULT",
			Message: "invalid execution result",
		}
	}
	if len(result.Cases) == 0 {
		return runLevelVerdict(result)
	}

	tests := make([]domain.ExecutionTestResult, 0, len(result.Cases))
	best := domain.ExecutionVerdictAccepted
	if result.Status != execution.ResultStatusOK {
		best, _, _ = runLevelVerdict(result)
	}
	if (result.Resources.ExitCode != nil && *result.Resources.ExitCode != 0) || (result.Resources.Signal != nil && *result.Resources.Signal != "") {
		if verdictPriority(domain.ExecutionVerdictRuntimeError) > verdictPriority(best) {
			best = domain.ExecutionVerdictRuntimeError
		}
	}
	for _, run := range result.Cases {
		verdict := caseVerdict(run, expectedAt(expected, run.Index), checker...)
		if verdictPriority(verdict) > verdictPriority(best) {
			best = verdict
		}
		tests = append(tests, domain.ExecutionTestResult{
			SampleVisible: true,
			TestID:        "open-" + strconv.Itoa(run.Index+1),
			Verdict:       verdict,
			Stdout:        run.Stdout,
			Stderr:        run.Stderr,
			DurationMS:    int64(run.CPUms),
			MemoryBytes:   run.MemoryPeakBytes,
		})
	}

	var failure *domain.ExecutionFailure
	if result.Error != nil && best != domain.ExecutionVerdictAccepted {
		failure = domain.SafeExecutionFailure(best)
	}

	return best, tests, failure
}

// runLevelVerdict обрабатывает случай без кейсов: sandbox вернул run-level ошибку.
func runLevelVerdict(result execution.RunResult) (domain.ExecutionVerdict, []domain.ExecutionTestResult, *domain.ExecutionFailure) {
	var verdict domain.ExecutionVerdict
	switch result.Status {
	case execution.ResultStatusTimeLimit:
		verdict = domain.ExecutionVerdictTimeLimitExceeded
	case execution.ResultStatusMemoryLimit:
		verdict = domain.ExecutionVerdictMemoryLimitExceeded
	case execution.ResultStatusOutputLimit:
		verdict = domain.ExecutionVerdictOutputLimitExceeded
	case execution.ResultStatusRuntimeError:
		verdict = domain.ExecutionVerdictRuntimeError
	case execution.ResultStatusInvalidRequest, execution.ResultStatusUnsupportedLang:
		verdict = domain.ExecutionVerdictCheckerError
	default:
		verdict = domain.ExecutionVerdictInfrastructureError
	}
	var failure *domain.ExecutionFailure
	if result.Error != nil {
		failure = domain.SafeExecutionFailure(verdict)
	}

	return verdict, []domain.ExecutionTestResult{}, failure
}

// caseVerdict выводит вердикт одного кейса: лимиты/рантайм из статуса песочницы,
// иначе — сравнение stdout с ожидаемым выводом открытого примера.
func caseVerdict(run execution.CaseRunResult, expected domain.TaskExample, checker ...string) domain.ExecutionVerdict {
	switch run.Status {
	case execution.ResultStatusTimeLimit:
		return domain.ExecutionVerdictTimeLimitExceeded
	case execution.ResultStatusMemoryLimit:
		return domain.ExecutionVerdictMemoryLimitExceeded
	case execution.ResultStatusOutputLimit:
		return domain.ExecutionVerdictOutputLimitExceeded
	case execution.ResultStatusRuntimeError:
		return domain.ExecutionVerdictRuntimeError
	case execution.ResultStatusInternalError:
		// Внутренняя ошибка песочницы на кейсе — это инфраструктурная проблема,
		// а не несовпадение вывода: решение нельзя помечать wrong_answer.
		return domain.ExecutionVerdictInfrastructureError
	}
	if run.Status != execution.CaseStatusOK {
		return domain.ExecutionVerdictInfrastructureError
	}
	if run.Truncated {
		return domain.ExecutionVerdictOutputLimitExceeded
	}
	if run.Signal != nil && *run.Signal != "" {
		return domain.ExecutionVerdictRuntimeError
	}
	if run.ExitCode != nil && *run.ExitCode != 0 {
		return domain.ExecutionVerdictRuntimeError
	}
	if len(checker) > 0 && checker[0] == domain.SQLiteChecker {
		return sqliteVerdict(run.Stdout, expected)
	}
	actual := run.Stdout
	expectedOutput := expected.Output
	if len(checker) == 0 || checker[0] != "exact" {
		actual = strings.TrimRight(actual, "\r\n")
		expectedOutput = strings.TrimRight(expectedOutput, "\r\n")
	}
	if actual == expectedOutput {
		return domain.ExecutionVerdictAccepted
	}

	return domain.ExecutionVerdictWrongAnswer
}

// sqliteVerdict сравнивает строки результата с учётом дублей и настройки порядка.
// Невалидный эталон — ошибка checker'а, а не неверное решение пользователя.
func sqliteVerdict(actual string, expected domain.TaskExample) domain.ExecutionVerdict {
	ordered, err := domain.ParseSQLiteFixture(expected.Input)
	if err != nil {
		return domain.ExecutionVerdictCheckerError
	}
	match, err := domain.SQLiteRowsMatch(actual, expected.Output, ordered)
	if err != nil {
		return domain.ExecutionVerdictCheckerError
	}
	if match {
		return domain.ExecutionVerdictAccepted
	}

	return domain.ExecutionVerdictWrongAnswer
}

// expectedAt возвращает эталон кейса по индексу (индексы совпадают с порядком открытых примеров).
func expectedAt(expected []domain.TaskExample, index int) domain.TaskExample {
	if index >= 0 && index < len(expected) {
		return expected[index]
	}

	return domain.TaskExample{}
}

// verdictPriority задаёт порядок значимости вердиктов: выше — серьёзнее.
func verdictPriority(verdict domain.ExecutionVerdict) int {
	switch verdict {
	// Инфраструктурная ошибка — самый серьёзный вердикт: она отменяет
	// любую ошибку, вызванную поведением пользовательского кода.
	case domain.ExecutionVerdictInfrastructureError:
		return 7
	case domain.ExecutionVerdictCheckerError:
		return 6
	case domain.ExecutionVerdictOutputLimitExceeded:
		return 5
	case domain.ExecutionVerdictMemoryLimitExceeded:
		return 4
	case domain.ExecutionVerdictTimeLimitExceeded:
		return 3
	case domain.ExecutionVerdictRuntimeError:
		return 2
	case domain.ExecutionVerdictWrongAnswer:
		return 1
	default:
		return 0
	}
}

// codeRequestHash строит fingerprint всех полей, влияющих на запуск.
func codeRequestHash(taskID uuid.UUID, input CodeSubmissionInput) string {
	mode := input.RunMode
	if mode == "" {
		mode = domain.RunModeSamples
	}
	sum := sha256.Sum256([]byte(string(mode) + "\x00" + legacyCodeRequestHash(taskID, input)))

	return hex.EncodeToString(sum[:])
}
func legacyCodeRequestHash(taskID uuid.UUID, input CodeSubmissionInput) string {
	value := strings.Join([]string{
		taskID.String(),
		input.TaskVersionID.String(),
		string(input.Language),
		input.SourceFileName,
		input.SourceCode,
	}, "\x00")
	sum := sha256.Sum256([]byte(value))

	return hex.EncodeToString(sum[:])
}

// sameIdempotentCodeSubmission возвращает прежний запуск либо конфликт ключа.
func sameIdempotentCodeSubmission(submission domain.CodeSubmission, hash string) (domain.CodeSubmission, error) {
	if submission.RequestHash != hash {
		return domain.CodeSubmission{}, apperror.New(apperror.IdempotencyKeyConflict, "ключ уже использован для другого файла решения", http.StatusConflict)
	}

	return submission, nil
}

// executionInboxRecord создаёт запись дедупликации из Kafka metadata.
func executionInboxRecord(metadata ExecutionMessageMetadata, eventID *uuid.UUID, status, errorCode string) domain.ExecutionInboxRecord {
	return domain.ExecutionInboxRecord{
		ID:            uuid.New(),
		EventID:       eventID,
		Topic:         metadata.Topic,
		Partition:     metadata.Partition,
		Offset:        metadata.Offset,
		PayloadSHA256: metadata.PayloadSHA256,
		Status:        status,
		ErrorCode:     errorCode,
	}
}

// openExamples возвращает примеры с ожидаемым выводом в исходном порядке.
func openExamples(examples []domain.TaskExample) []domain.TaskExample {
	open := make([]domain.TaskExample, 0, len(examples))
	for _, example := range examples {
		if example.Output == "" {
			continue
		}
		open = append(open, example)
	}

	return open
}

// exampleInputs возвращает входные кейсы открытых примеров (в том же порядке).
func exampleInputs(open []domain.TaskExample) []string {
	inputs := make([]string, len(open))
	for i, example := range open {
		inputs[i] = example.Input
	}

	return inputs
}

// matchesRunResult защищает решение от результата другого запуска или окружения.
func matchesRunResult(submission domain.CodeSubmission, result execution.RunResult) bool {
	submissionID, err := uuid.Parse(result.SubmissionID)
	if err != nil {
		return false
	}
	attemptID, err := uuid.Parse(result.AttemptID)
	if err != nil {
		return false
	}
	taskID, err := uuid.Parse(result.TaskID)
	if err != nil {
		return false
	}

	return (result.UserID == "" || result.UserID == submission.UserID.String()) &&
		(result.TraceID == "" || result.TraceID == submission.CorrelationID.String()) &&
		(result.Language.ID == "" || result.Language.ID == string(submission.Language)) &&
		submission.ID == submissionID &&
		submission.ExecutionID == attemptID &&
		submission.TaskID == taskID
}

// validResultCases проверяет уникальность, границы и счётчики до оценки stdout.
// Частичный набор допустим только при явном run-level failure, но не при ok.
func validResultCases(result execution.RunResult, expected int) bool {
	if result.Summary.CasesTotal != len(result.Cases) || result.Summary.CasesWithError < 0 {
		return false
	}
	if result.Status == execution.ResultStatusOK && (result.Error != nil || expected == 0 || len(result.Cases) != expected) {
		return false
	}
	seen := make(map[int]bool, len(result.Cases))
	errors := 0
	for _, run := range result.Cases {
		if run.Index < 0 || run.Index >= expected || seen[run.Index] {
			return false
		}
		seen[run.Index] = true
		switch run.Status {
		case execution.CaseStatusOK:
		case execution.ResultStatusTimeLimit, execution.ResultStatusMemoryLimit, execution.ResultStatusOutputLimit, execution.ResultStatusRuntimeError, execution.ResultStatusInternalError:
			errors++
		default:
			return false
		}
	}

	return result.Summary.CasesWithError == errors
}

// Legacy fingerprint допускается только для пробных запусков до миграции.
func sameModeSubmission(s domain.CodeSubmission, hash, legacy string, mode domain.RunMode) (domain.CodeSubmission, error) {
	if mode == domain.RunModeSamples && (s.RunMode == "" || s.RunMode == domain.RunModeSamples) && s.RequestHash == legacy {
		return s, nil
	}

	return sameIdempotentCodeSubmission(s, hash)
}
func executionSuite(ctx context.Context, repo repository.Repository, taskID, versionID uuid.UUID, mode domain.RunMode, language domain.ProgrammingLanguage) (*domain.PublishedSuite, error) {
	if mode != domain.RunModeGraded && mode != domain.RunModeEditorial {
		return nil, nil
	}
	suite, err := repo.GetPublishedSuite(ctx, taskID, versionID)
	if err != nil {
		return nil, err
	}
	if suite == nil {
		return nil, apperror.New("GRADED_SUITE_REQUIRED", "published suite required", 409)
	}
	if suite.Definition.Language != language {
		return nil, apperror.New(apperror.ValidationError, "language not supported by suite", 400)
	}

	return suite, nil
}
func applyExecutionSuite(req *execution.RunRequest, suite *domain.PublishedSuite) {
	if suite == nil {
		return
	}
	ref := suite.Reference
	req.Execution.Inputs = nil
	req.Execution.Suite = &ref
	req.Language.Version = suite.Definition.LanguageVersion
	l := suite.Definition.Limits
	req.Limits = execution.Limits{
		CPUms:          l.CPUms,
		Wallms:         l.Wallms,
		MemoryMB:       l.MemoryMB,
		PIDs:           l.PIDs,
		StdoutBytes:    l.StdoutBytes,
		StderrBytes:    l.StderrBytes,
		WorkspaceBytes: l.WorkspaceBytes,
	}
}
func suiteExamples(suite *domain.PublishedSuite) []domain.TaskExample {
	cases := make([]domain.TaskExample, len(suite.Definition.Cases))
	for i, c := range suite.Definition.Cases {
		cases[i] = domain.TaskExample{
			Input:  c.Input,
			Output: c.Output,
		}
	}

	return cases
}
func verdictFromSuiteResult(result execution.RunResult, suite *domain.PublishedSuite) (domain.ExecutionVerdict, []domain.ExecutionTestResult, *domain.ExecutionFailure) {
	expected := suiteExamples(suite)
	verdict, tests, failure := verdictFromRunResult(result, expected, suite.Definition.Checker)
	for i := range tests {
		c := suite.Definition.Cases[result.Cases[i].Index]
		tests[i].TestID = c.ID
		tests[i].SampleVisible = !c.Hidden
		if c.Hidden {
			tests[i].Stdout = ""
			tests[i].Stderr = ""
		}
	}

	return verdict, tests, failure
}
