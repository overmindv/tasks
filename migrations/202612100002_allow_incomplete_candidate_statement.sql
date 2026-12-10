-- +goose Up
ALTER TABLE task_candidates
    DROP CONSTRAINT task_candidates_statement_check,
    ADD CONSTRAINT task_candidates_statement_check
        CHECK (char_length(statement) <= 50000 AND (statement <> '' OR status <> 'approved'));

-- +goose Down
-- Возврат требует заполнить пустые условия. Миграция не удаляет кандидатов.
ALTER TABLE task_candidates
    DROP CONSTRAINT task_candidates_statement_check,
    ADD CONSTRAINT task_candidates_statement_check CHECK (char_length(statement) BETWEEN 1 AND 50000);
