//go:build component

package component

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	postgresadapter "github.com/overmindv/tasks/internal/adapter/postgres"
	"github.com/overmindv/tasks/internal/domain"
)

// Один сеанс со своей схемой и generic plan проверяет pgx statement cache.
func openJetSession(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(os.Getenv("COMPONENT_TEST_DSN"))
	if err != nil || !strings.HasSuffix(cfg.ConnConfig.Database, "_test") {
		t.Fatal("COMPONENT_TEST_DSN must point to a dedicated _test database")
	}
	cfg.MaxConns = 1
	cfg.ConnConfig.RuntimeParams["search_path"] = "pg_temp"
	cfg.ConnConfig.RuntimeParams["plan_cache_mode"] = "force_generic_plan"
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	return pool
}

func TestJetRuntimeSearchPathAndBigints(t *testing.T) {
	ctx := t.Context()
	pool := openJetSession(t)
	for _, ddl := range []string{
		"CREATE TEMP TABLE tasks (LIKE public.tasks INCLUDING ALL)",
		"CREATE TEMP TABLE task_activity_changes (LIKE public.task_activity_changes INCLUDING ALL)",
		"CREATE TEMP TABLE task_privacy_sync (LIKE public.task_privacy_sync INCLUDING ALL)",
		"CREATE TEMP TABLE code_execution_result_inbox (LIKE public.code_execution_result_inbox INCLUDING ALL)",
	} {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	store := postgresadapter.New(pool)
	if err := store.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	taskID, actor := uuid.New(), uuid.New()
	if err := store.InsertTask(ctx, domain.Task{
		ID:        taskID,
		Status:    domain.TaskStatusDraft,
		CreatedBy: actor,
		UpdatedBy: actor,
	}); err != nil {
		t.Fatal(err)
	}
	var storedActor uuid.UUID
	if err := pool.QueryRow(ctx, "SELECT created_by FROM pg_temp.tasks WHERE id=$1", taskID).Scan(&storedActor); err != nil || storedActor != actor {
		t.Fatalf("task stored outside search_path or corrupted: actor=%s err=%v", storedActor, err)
	}

	const high int64 = 1 << 32
	if _, err := pool.Exec(ctx, `INSERT INTO task_activity_changes(revision,task_id,event_type)
		VALUES ($1,$3,'task.unpublished'),($2,$3,'task.unpublished')`, high+1, high+2, taskID); err != nil {
		t.Fatal(err)
	}
	changes, err := store.TaskActivityChanges(ctx, high+2, high, 1)
	if err != nil || len(changes) != 1 || changes[0].Revision != high+1 || changes[0].TaskID != taskID {
		t.Fatalf("unexpected first page: %+v err=%v", changes, err)
	}
	changes, err = store.TaskActivityChanges(ctx, high+2, changes[0].Revision, 1)
	if err != nil || len(changes) != 1 || changes[0].Revision != high+2 {
		t.Fatalf("unexpected second page: %+v err=%v", changes, err)
	}
	_, err = store.TaskActivityChanges(ctx, high+2, high, -1)
	requireNegativeLimit(t, err)

	if _, err := pool.Exec(ctx, "INSERT INTO task_privacy_sync DEFAULT VALUES"); err != nil {
		t.Fatal(err)
	}
	if err := store.AdvancePrivacyPosition(ctx, high); err != nil {
		t.Fatal(err)
	}
	if err := store.AdvancePrivacyPosition(ctx, high-1); err != nil {
		t.Fatal(err)
	}
	if position, err := store.PrivacyPosition(ctx); err != nil || position != high {
		t.Fatalf("privacy cursor=%d err=%v", position, err)
	}

	record := domain.ExecutionInboxRecord{
		ID:            uuid.New(),
		Topic:         "fixture",
		Partition:     2,
		Offset:        high,
		PayloadSHA256: strings.Repeat("a", 64),
		Status:        "processed",
	}
	if inserted, err := store.InsertExecutionInbox(ctx, record); err != nil || !inserted {
		t.Fatalf("insert inbox: inserted=%v err=%v", inserted, err)
	}
	record.ID = uuid.New()
	if inserted, err := store.InsertExecutionInbox(ctx, record); err != nil || inserted {
		t.Fatalf("inbox duplicate: inserted=%v err=%v", inserted, err)
	}
}

func requireNegativeLimit(t *testing.T, err error) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "2201W" {
		t.Fatalf("expected PostgreSQL negative row limit error, got %v", err)
	}
}

func TestJetExecutionOutboxFencesReclaimedMessages(t *testing.T) {
	ctx := t.Context()
	pool := openJetSession(t)
	for _, ddl := range []string{
		"CREATE TEMP TABLE code_submissions (LIKE public.code_submissions INCLUDING ALL)",
		"CREATE TEMP TABLE code_submission_outbox (LIKE public.code_submission_outbox INCLUDING ALL EXCLUDING INDEXES)",
		"CREATE TEMP SEQUENCE editorial_run_order",
		"CREATE INDEX jet_outbox_due_fixture ON code_submission_outbox (available_at, created_at, id) WHERE published_at IS NULL",
		"SET enable_seqscan = off",
	} {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	store := postgresadapter.New(pool)
	now := time.Now().UTC()
	submission := domain.CodeSubmission{
		ID:             uuid.New(),
		UserID:         uuid.New(),
		TaskID:         uuid.New(),
		TaskVersionID:  uuid.New(),
		ExecutionID:    uuid.New(),
		CorrelationID:  uuid.New(),
		IdempotencyKey: uuid.New(),
		Language:       domain.ProgrammingLanguageGo,
		SourceFileName: "main.go",
		SourceCode:     "package main",
		Status:         domain.CodeSubmissionStatusQueued,
		Attempts:       1,
		NextAttemptAt:  now.Add(-time.Minute),
	}
	if err := store.InsertCodeSubmission(ctx, submission); err != nil {
		t.Fatal(err)
	}
	message := domain.OutboxMessage{
		ID:          uuid.New(),
		AggregateID: submission.ID,
		Topic:       "requests",
		MessageKey:  submission.ID.String(),
		Payload:     []byte(`{"example":true}`),
		AvailableAt: now.Add(-time.Minute),
	}
	if err := store.InsertOutboxMessage(ctx, message); err != nil {
		t.Fatal(err)
	}

	_, err := store.ClaimOutboxMessages(ctx, -1, uuid.New(), now.Add(time.Minute))
	requireNegativeLimit(t, err)
	first, second := uuid.New(), uuid.New()
	initial, err := store.ClaimOutboxMessages(ctx, 1, first, now.Add(-time.Second))
	if err != nil || len(initial) != 1 || initial[0].ID != message.ID || initial[0].CorrelationID != submission.CorrelationID {
		t.Fatalf("first claim=%+v err=%v", initial, err)
	}
	reclaimed, err := store.ClaimOutboxMessages(ctx, 1, second, now.Add(time.Minute))
	if err != nil || len(reclaimed) != 1 || reclaimed[0].ClaimToken == nil || *reclaimed[0].ClaimToken != second {
		t.Fatalf("claim after expiry=%+v err=%v", reclaimed, err)
	}
	if err := store.MarkOutboxPublished(ctx, message.ID, first); err == nil {
		t.Fatal("stale token acknowledged a new claim")
	}
	if err := store.MarkOutboxPublished(ctx, message.ID, second); err != nil {
		t.Fatal(err)
	}
	var sanitized bool
	if err := pool.QueryRow(ctx, `SELECT payload IS NULL AND published_at IS NOT NULL AND claim_token IS NULL
		FROM code_submission_outbox WHERE id=$1`, message.ID).Scan(&sanitized); err != nil || !sanitized {
		t.Fatalf("publish did not sanitize the message: sanitized=%v err=%v", sanitized, err)
	}
	var name string
	err = pool.QueryRow(ctx, `SELECT name FROM pg_prepared_statements
		WHERE ltrim(statement, chr(10) || ' ') LIKE 'WITH due AS (%' AND statement LIKE '%code_submission_outbox%' AND generic_plans > 0`).Scan(&name)
	if err != nil {
		t.Fatalf("no executed generic claim plan: %v", err)
	}
	// Параметры EXPLAIN — фиксированные значения фикстуры, имя взято из PostgreSQL.
	query := "EXPLAIN (COSTS OFF) EXECUTE " + pgx.Identifier{name}.Sanitize() +
		"(1, '00000000-0000-0000-0000-000000000001', '2030-01-01T00:00:00Z')"
	rows, err := pool.Query(ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(lines, "\n"), "jet_outbox_due_fixture") {
		t.Fatalf("generic claim plan did not use the pending partial index:\n%s", strings.Join(lines, "\n"))
	}
}
