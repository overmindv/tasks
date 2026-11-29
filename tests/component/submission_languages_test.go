//go:build component

package component

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	postgresadapter "github.com/overmindv/tasks/internal/adapter/postgres"
	"github.com/overmindv/tasks/internal/domain"
)

func TestCodeSubmissionLanguageConstraint(t *testing.T) {
	ctx := t.Context()
	pool := openJetSession(t)
	var validated bool
	if err := pool.QueryRow(ctx, `SELECT convalidated FROM pg_constraint
		WHERE conrelid = 'public.code_submissions'::regclass
		AND conname = 'code_submissions_language_check'`).Scan(&validated); err != nil {
		t.Fatal(err)
	}
	if !validated {
		t.Fatal("code submission language constraint is not validated")
	}
	for _, ddl := range []string{
		"CREATE TEMP TABLE code_submissions (LIKE public.code_submissions INCLUDING ALL)",
		"CREATE TEMP SEQUENCE editorial_run_order",
	} {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	repo := postgresadapter.New(pool)
	for _, language := range []domain.ProgrammingLanguage{
		domain.ProgrammingLanguagePython,
		domain.ProgrammingLanguageGo,
		domain.ProgrammingLanguageSQLite,
		"postgresql",
	} {
		t.Run(string(language), func(t *testing.T) {
			now := time.Now().UTC()
			input := domain.CodeSubmission{
				ID:             uuid.New(),
				UserID:         uuid.New(),
				TaskID:         uuid.New(),
				TaskVersionID:  uuid.New(),
				ExecutionID:    uuid.New(),
				CorrelationID:  uuid.New(),
				IdempotencyKey: uuid.New(),
				Language:       language,
				RunMode:        domain.RunModeGraded,
				SourceFileName: "solution.txt",
				SourceCode:     "fixture",
				Status:         domain.CodeSubmissionStatusQueued,
				Attempts:       1,
				NextAttemptAt:  now,
			}
			err := repo.InsertCodeSubmission(ctx, input)
			if language == "postgresql" {
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "code_submissions_language_check" {
					t.Error("unsupported language did not fail the language constraint:", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var stored string
			err = pool.QueryRow(ctx, "SELECT language FROM pg_temp.code_submissions WHERE id = $1", input.ID).Scan(&stored)
			if err != nil || stored != string(language) {
				t.Error("stored language:", stored, "want:", language, "error:", err)
			}
		})
	}
}
