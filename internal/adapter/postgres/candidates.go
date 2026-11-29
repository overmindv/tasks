package postgresadapter

import (
	"context"
	"fmt"
	"net/http"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/apperror"
	"github.com/overmindv/tasks/internal/domain"
)

var (
	candidatesTable      = table.TaskCandidates.FromSchema("")
	candidateTags        = table.TaskCandidateTags.FromSchema("")
	candidateExamples    = table.TaskCandidateExamples.FromSchema("")
	candidateConstraints = table.TaskCandidateConstraints.FromSchema("")
	pendingCandidate     = jet.String("pending")
)

func selectCandidates() jet.SelectStatement {
	c := candidatesTable

	return c.SELECT(c.ID, c.Status, c.Revision, c.ExternalID, c.SourceID, c.SourceName, c.SourceURL, c.SourceHash,
		c.SourcePublishedAt, c.RetrievedAt, c.CollectionJobID, c.TopicID, c.Title, c.Statement, c.Difficulty, c.ProblemListID,
		c.ApprovedTaskID, c.ReviewedBy, c.ReviewedAt, c.RejectionReason, c.CreatedAt, c.UpdatedAt, c.ProblemListPosition)
}

func pendingCandidateRevision(id uuid.UUID, revision int) jet.BoolExpression {
	c := candidatesTable

	return c.ID.EQ(jet.UUID(id)).AND(c.Status.EQ(pendingCandidate)).AND(c.Revision.EQ(jet.Int(int64(revision))))
}

type rowScanner interface {
	Scan(dest ...any) error
}

// InsertCandidate атомарно добавляет нового кандидата; дубликат возвращает false.
// ON CONFLICT DO NOTHING не переводит транзакцию в aborted, поэтому повтор
// импорта остаётся идемпотентным внутри одной транзакции со списком.
func (r *Postgres) InsertCandidate(ctx context.Context, candidate domain.TaskCandidate) (bool, error) {
	c := candidatesTable
	statement := c.INSERT(c.ID, c.Status, c.Revision, c.ExternalID, c.SourceID, c.SourceName, c.SourceURL,
		c.SourceHash, c.SourcePublishedAt, c.RetrievedAt, c.CollectionJobID, c.Title, c.Statement,
		c.Difficulty, c.ProblemListID, c.ProblemListPosition).
		VALUES(param(candidate.ID), candidate.Status, candidate.Revision, candidate.ExternalID, candidate.SourceID,
			candidate.SourceName, candidate.SourceURL, candidate.SourceHash, param(candidate.SourcePublishedAt),
			param(candidate.RetrievedAt), param(candidate.CollectionJobID), candidate.Title, candidate.Statement,
			candidate.Difficulty, param(candidate.ProblemListID), param(candidate.ProblemListPosition)).
		ON_CONFLICT().DO_NOTHING()
	tag, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return false, fmt.Errorf("insert task candidate: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if err := r.replaceCandidateContent(ctx, candidate); err != nil {
		return false, err
	}

	return true, nil
}

// GetCandidate возвращает кандидата и при необходимости блокирует его строку.
func (r *Postgres) GetCandidate(ctx context.Context, id uuid.UUID, lock bool) (domain.TaskCandidate, error) {
	statement := selectCandidates().WHERE(candidatesTable.ID.EQ(jet.UUID(id)))
	if lock {
		statement = statement.FOR(jet.UPDATE())
	}
	candidate, err := scanCandidate(queryRow(ctx, r.query, statement))
	if err != nil {
		return domain.TaskCandidate{}, notFound(err, apperror.CandidateNotFound, "кандидат не найден")
	}
	items := map[uuid.UUID]*domain.TaskCandidate{candidate.ID: &candidate}
	if err := r.hydrateCandidateContent(ctx, items); err != nil {
		return domain.TaskCandidate{}, fmt.Errorf("load candidate content: %w", err)
	}

	return candidate, nil
}

// ListCandidates возвращает очередь с явными фильтрами и стабильной пагинацией.
func (r *Postgres) ListCandidates(ctx context.Context, filter domain.CandidateFilter) ([]domain.TaskCandidate, error) {
	c := candidatesTable
	condition := jet.Bool(true)
	if filter.Status != nil {
		condition = condition.AND(c.Status.EQ(jet.String(string(*filter.Status))))
	}
	if filter.SourceID != "" {
		condition = condition.AND(c.SourceID.EQ(jet.String(filter.SourceID)))
	}
	if filter.Difficulty != nil {
		condition = condition.AND(c.Difficulty.EQ(jet.String(string(*filter.Difficulty))))
	}
	if filter.ProblemListID != nil {
		condition = condition.AND(c.ProblemListID.EQ(jet.UUID(*filter.ProblemListID)))
	}
	statement := selectCandidates().WHERE(condition).
		ORDER_BY(c.CreatedAt.DESC(), c.ID.DESC()).OFFSET(int64(filter.Offset))
	rows, err := queryRows(ctx, r.query, fetchLimit(statement, filter.Limit))
	if err != nil {
		return nil, fmt.Errorf("query task candidates: %w", err)
	}
	defer rows.Close()
	items := make([]domain.TaskCandidate, 0)
	for rows.Next() {
		candidate, scanErr := scanCandidate(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan task candidate: %w", scanErr)
		}
		items = append(items, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task candidates: %w", err)
	}
	byID := make(map[uuid.UUID]*domain.TaskCandidate, len(items))
	for index := range items {
		byID[items[index].ID] = &items[index]
	}
	if err := r.hydrateCandidateContent(ctx, byID); err != nil {
		return nil, fmt.Errorf("load candidates content: %w", err)
	}

	return items, nil
}

// UpdateCandidate обновляет только pending-кандидата при совпавшей revision.
func (r *Postgres) UpdateCandidate(ctx context.Context, candidate domain.TaskCandidate, expectedRevision int) error {
	c := candidatesTable
	statement := c.UPDATE(c.TopicID, c.Title, c.Statement, c.Difficulty, c.Revision, c.UpdatedAt).
		SET(param(candidate.TopicID), candidate.Title, candidate.Statement, candidate.Difficulty,
			c.Revision.ADD(jet.Int(1)), jet.NOW()).WHERE(pendingCandidateRevision(candidate.ID, expectedRevision))
	tag, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("update task candidate: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return apperror.New(apperror.CandidateRevisionConflict, "кандидат изменён или уже обработан", http.StatusConflict)
	}
	if _, err := execStmt(ctx, r.query, candidateTags.DELETE().WHERE(candidateTags.CandidateID.EQ(jet.UUID(candidate.ID)))); err != nil {
		return fmt.Errorf("delete candidate tags: %w", err)
	}
	if _, err := execStmt(ctx, r.query, candidateExamples.DELETE().WHERE(candidateExamples.CandidateID.EQ(jet.UUID(candidate.ID)))); err != nil {
		return fmt.Errorf("delete candidate examples: %w", err)
	}
	if _, err := execStmt(ctx, r.query, candidateConstraints.DELETE().WHERE(candidateConstraints.CandidateID.EQ(jet.UUID(candidate.ID)))); err != nil {
		return fmt.Errorf("delete candidate constraints: %w", err)
	}

	return r.replaceCandidateContent(ctx, candidate)
}

// MarkCandidateApproved завершает модерацию и связывает кандидата с опубликованной задачей.
func (r *Postgres) MarkCandidateApproved(ctx context.Context, candidateID, taskID, actorID uuid.UUID, expectedRevision int) error {
	c := candidatesTable
	statement := c.UPDATE(c.Status, c.ApprovedTaskID, c.ReviewedBy, c.ReviewedAt, c.Revision, c.UpdatedAt).
		SET("approved", param(taskID), param(actorID), jet.NOW(), c.Revision.ADD(jet.Int(1)), jet.NOW()).
		WHERE(pendingCandidateRevision(candidateID, expectedRevision))
	tag, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("mark candidate approved: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return apperror.New(apperror.CandidateRevisionConflict, "кандидат изменён или уже обработан", http.StatusConflict)
	}

	return nil
}

// MarkCandidateRejected завершает кандидата без создания задачи.
func (r *Postgres) MarkCandidateRejected(ctx context.Context, candidateID, actorID uuid.UUID, expectedRevision int, reason string) error {
	c := candidatesTable
	statement := c.UPDATE(c.Status, c.ReviewedBy, c.ReviewedAt, c.RejectionReason, c.Revision, c.UpdatedAt).
		SET("rejected", param(actorID), jet.NOW(), reason, c.Revision.ADD(jet.Int(1)), jet.NOW()).
		WHERE(pendingCandidateRevision(candidateID, expectedRevision))
	tag, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("mark candidate rejected: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return apperror.New(apperror.CandidateRevisionConflict, "кандидат изменён или уже обработан", http.StatusConflict)
	}

	return nil
}

// replaceCandidateContent сохраняет дочерние поля кандидата после очистки прежних значений.
func (r *Postgres) replaceCandidateContent(ctx context.Context, candidate domain.TaskCandidate) error {
	for position, value := range candidate.Tags {
		statement := candidateTags.INSERT(candidateTags.CandidateID, candidateTags.Tag, candidateTags.Position).
			VALUES(param(candidate.ID), value, position)
		if _, err := execStmt(ctx, r.query, statement); err != nil {
			return fmt.Errorf("insert candidate tag: %w", err)
		}
	}
	for position, value := range candidate.Examples {
		statement := candidateExamples.INSERT(candidateExamples.ID, candidateExamples.CandidateID, candidateExamples.Input, candidateExamples.Output, candidateExamples.Explanation, candidateExamples.Position).
			VALUES(param(uuid.New()), param(candidate.ID), value.Input, param(value.Output), param(value.Explanation), position)
		if _, err := execStmt(ctx, r.query, statement); err != nil {
			return fmt.Errorf("insert candidate example: %w", err)
		}
	}
	for position, value := range candidate.Constraints {
		statement := candidateConstraints.INSERT(candidateConstraints.CandidateID, candidateConstraints.Value, candidateConstraints.Position).
			VALUES(param(candidate.ID), value, position)
		if _, err := execStmt(ctx, r.query, statement); err != nil {
			return fmt.Errorf("insert candidate constraint: %w", err)
		}
	}

	return nil
}

// hydrateCandidateContent загружает дочерние поля кандидатов тремя пакетными запросами.
func (r *Postgres) hydrateCandidateContent(ctx context.Context, candidates map[uuid.UUID]*domain.TaskCandidate) error {
	if len(candidates) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, 0, len(candidates))
	for id := range candidates {
		ids = append(ids, id)
	}
	statement := candidateTags.SELECT(candidateTags.CandidateID, candidateTags.Tag).
		WHERE(candidateTags.CandidateID.EQ(jet.ANY(uuidArray(ids)))).
		ORDER_BY(candidateTags.CandidateID.ASC(), candidateTags.Position.ASC())
	rows, err := queryRows(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("query candidate tags: %w", err)
	}
	for rows.Next() {
		var id uuid.UUID
		var value string
		if scanErr := rows.Scan(&id, &value); scanErr != nil {
			rows.Close()

			return fmt.Errorf("scan candidate tag: %w", scanErr)
		}
		candidates[id].Tags = append(candidates[id].Tags, value)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		rows.Close()

		return fmt.Errorf("iterate candidate tags: %w", rowsErr)
	}
	rows.Close()
	statement = candidateExamples.SELECT(candidateExamples.CandidateID, candidateExamples.Input, candidateExamples.Output, candidateExamples.Explanation).
		WHERE(candidateExamples.CandidateID.EQ(jet.ANY(uuidArray(ids)))).
		ORDER_BY(candidateExamples.CandidateID.ASC(), candidateExamples.Position.ASC())
	rows, err = queryRows(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("query candidate examples: %w", err)
	}
	for rows.Next() {
		var id uuid.UUID
		var value domain.TaskExample
		if scanErr := rows.Scan(&id, &value.Input, &value.Output, &value.Explanation); scanErr != nil {
			rows.Close()

			return fmt.Errorf("scan candidate example: %w", scanErr)
		}
		candidates[id].Examples = append(candidates[id].Examples, value)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		rows.Close()

		return fmt.Errorf("iterate candidate examples: %w", rowsErr)
	}
	rows.Close()
	statement = candidateConstraints.SELECT(candidateConstraints.CandidateID, candidateConstraints.Value).
		WHERE(candidateConstraints.CandidateID.EQ(jet.ANY(uuidArray(ids)))).
		ORDER_BY(candidateConstraints.CandidateID.ASC(), candidateConstraints.Position.ASC())
	rows, err = queryRows(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("query candidate constraints: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var value string
		if err := rows.Scan(&id, &value); err != nil {
			return fmt.Errorf("scan candidate constraint: %w", err)
		}
		candidates[id].Constraints = append(candidates[id].Constraints, value)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate candidate constraints: %w", err)
	}

	return nil
}

// scanCandidate считывает основную строку кандидата.
func scanCandidate(row rowScanner) (domain.TaskCandidate, error) {
	var candidate domain.TaskCandidate
	var status string
	err := row.Scan(&candidate.ID, &status, &candidate.Revision, &candidate.ExternalID, &candidate.SourceID,
		&candidate.SourceName, &candidate.SourceURL, &candidate.SourceHash, &candidate.SourcePublishedAt,
		&candidate.RetrievedAt, &candidate.CollectionJobID, &candidate.TopicID, &candidate.Title,
		&candidate.Statement, &candidate.Difficulty, &candidate.ProblemListID, &candidate.ApprovedTaskID,
		&candidate.ReviewedBy, &candidate.ReviewedAt, &candidate.RejectionReason, &candidate.CreatedAt,
		&candidate.UpdatedAt, &candidate.ProblemListPosition)
	candidate.Status = domain.CandidateStatus(status)

	return candidate, err
}
