-- +goose NO TRANSACTION
-- +goose Up
-- Do not hold the exclusive lock for the validation scan.
ALTER TABLE code_submissions
    DROP CONSTRAINT code_submissions_language_check,
    ADD CONSTRAINT code_submissions_language_check
        CHECK (language IN ('python', 'go', 'sqlite')) NOT VALID;

ALTER TABLE code_submissions VALIDATE CONSTRAINT code_submissions_language_check;

-- +goose Down
-- Rollback fails without changing data if SQLite submissions already exist.
ALTER TABLE code_submissions
    DROP CONSTRAINT code_submissions_language_check,
    ADD CONSTRAINT code_submissions_language_check CHECK (language IN ('python', 'go'));
