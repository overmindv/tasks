package postgresadapter

import (
	"context"
	"fmt"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/domain"
)

var (
	resourceClock   = table.TaskResourceClock.FromSchema("")
	resourceIndex   = table.TaskResourceIndex.FromSchema("")
	resourceChanges = table.TaskResourceChanges.FromSchema("")
)

func resourceChangeColumns() jet.ColumnList {
	c := resourceChanges

	return jet.ColumnList{c.EventID, c.TaskID, c.Revision, c.OccurredAt, c.TaskVersionID, c.TopicID, c.Title,
		c.TaskType, c.Difficulty, c.EstimatedMinutes, c.LanguageID, c.LanguageVersion}
}

func (r *Postgres) ResourceWatermark(ctx context.Context) (int64, error) {
	var revision int64
	statement := resourceClock.SELECT(resourceClock.Revision).WHERE(resourceClock.Singleton)
	err := queryRow(ctx, r.query, statement).Scan(&revision)
	if err != nil {
		return 0, fmt.Errorf("read resource watermark: %w", err)
	}

	return revision, nil
}

func (r *Postgres) ResourceSnapshot(ctx context.Context, watermark int64, after uuid.UUID, limit int) ([]domain.ResourceChange, error) {
	i, c := resourceIndex, resourceChanges
	bound := jet.Int64(watermark)
	page := jet.CTE("page")
	pageRows := i.SELECT(i.TaskID).
		WHERE(i.TaskID.GT(jet.UUID(after)).AND(i.FirstRevision.LT_EQ(bound))).ORDER_BY(i.TaskID.ASC())
	pageTaskID := i.TaskID.From(page)
	cols := resourceChangeColumns()
	current := jet.LATERAL(c.SELECT(cols).
		WHERE(c.TaskID.EQ(pageTaskID).AND(c.Revision.LT_EQ(bound))).
		ORDER_BY(c.Revision.DESC()).LIMIT(1)).AS("current_change")
	statement := jet.SELECT(cols.From(current)).
		FROM(page.INNER_JOIN(current, jet.Bool(true))).ORDER_BY(pageTaskID.ASC())

	return r.readResourceChanges(ctx, jet.WITH(page.AS(fetchLimit(pageRows, limit)))(statement))
}

func (r *Postgres) ResourceChanges(ctx context.Context, watermark, after int64, limit int) ([]domain.ResourceChange, error) {
	c := resourceChanges
	statement := c.SELECT(resourceChangeColumns()).
		WHERE(c.Revision.GT(jet.Int64(after)).AND(c.Revision.LT_EQ(jet.Int64(watermark)))).
		ORDER_BY(c.Revision.ASC())

	return r.readResourceChanges(ctx, fetchLimit(statement, limit))
}

func (r *Postgres) readResourceChanges(ctx context.Context, statement jet.Statement) ([]domain.ResourceChange, error) {
	rows, err := queryRows(ctx, r.query, statement)
	if err != nil {
		return nil, fmt.Errorf("read learning resources: %w", err)
	}
	changes, err := pgx.CollectRows(rows, scanResourceChange)
	if err != nil {
		return nil, fmt.Errorf("decode learning resource: %w", err)
	}

	return changes, nil
}

func scanResourceChange(row pgx.CollectableRow) (domain.ResourceChange, error) {
	var change domain.ResourceChange
	var versionID, topicID *uuid.UUID
	var title, taskType, difficulty, language, languageVersion *string
	var minutes *int
	if err := row.Scan(&change.EventID, &change.TaskID, &change.Revision, &change.OccurredAt, &versionID,
		&topicID, &title, &taskType, &difficulty, &minutes, &language, &languageVersion); err != nil {
		return change, err
	}
	if versionID != nil {
		change.Metadata = &domain.ResourceMetadata{
			VersionID:        *versionID,
			TopicID:          *topicID,
			Title:            *title,
			TaskType:         domain.TaskType(*taskType),
			Difficulty:       domain.Difficulty(*difficulty),
			EstimatedMinutes: minutes,
			Runtime:          resourceRuntime(language, languageVersion),
		}
	}

	return change, nil
}

func resourceRuntime(language, version *string) *domain.ResourceRuntime {
	if language == nil {
		return nil
	}

	return &domain.ResourceRuntime{
		Language: domain.ProgrammingLanguage(*language),
		Version:  *version,
	}
}

func (r *Postgres) AvailableResourceVersions(ctx context.Context, keys []domain.ResourceKey) ([]domain.ResourceAvailability, error) {
	return r.availableResourceVersions(ctx, keys, uuid.Nil)
}

func (r *Postgres) DiagnosticResourceVersions(ctx context.Context, learner uuid.UUID, keys []domain.ResourceKey) ([]domain.ResourceAvailability, error) {
	return r.availableResourceVersions(ctx, keys, learner)
}

func (r *Postgres) availableResourceVersions(ctx context.Context, keys []domain.ResourceKey, learner uuid.UUID) ([]domain.ResourceAvailability, error) {
	taskIDs := make([]uuid.UUID, len(keys))
	versionIDs := make([]uuid.UUID, len(keys))
	for i, key := range keys {
		taskIDs[i], versionIDs[i] = key.TaskID, key.VersionID
	}
	wantedTask := jet.StringColumn("task_id")
	wantedVersion := jet.StringColumn("version_id")
	// PostgreSQL 17 читает два массива одинаковой длины поэлементно.
	wanted := jet.SELECT(jet.Func("unnest", uuidArray(taskIDs)).AS(wantedTask.Name()),
		jet.Func("unnest", uuidArray(versionIDs)).AS(wantedVersion.Name())).AsTable("wanted")
	c := resourceChanges
	current := jet.LATERAL(c.SELECT(c.TaskVersionID, c.LanguageID, c.LanguageVersion).
		WHERE(c.TaskID.EQ(tasks.ID)).ORDER_BY(c.Revision.DESC()).LIMIT(1)).AS("current_change")
	join := wanted.INNER_JOIN(tasks, tasks.ID.EQ(wantedTask.From(wanted)).
		AND(tasks.CurrentVersionID.EQ(wantedVersion.From(wanted)))).
		INNER_JOIN(current, c.TaskVersionID.From(current).EQ(tasks.CurrentVersionID))
	condition := taskIsPublished()
	if learner != uuid.Nil {
		// Новая версия не делает уже знакомую задачу независимой проверкой.
		learnerID := jet.UUID(learner)
		authored := taskVersions.SELECT(jet.Int32(1)).
			WHERE(taskVersions.TaskID.EQ(tasks.ID).AND(taskVersions.CreatedBy.EQ(learnerID))).LIMIT(1)
		choice := submissions.SELECT(jet.Int32(1)).
			WHERE(submissions.UserID.EQ(learnerID).AND(submissions.TaskID.EQ(tasks.ID))).
			ORDER_BY(submissions.CreatedAt.DESC(), submissions.ID.DESC()).LIMIT(1)
		cs := codeSubmissions
		code := cs.SELECT(jet.Int32(1)).WHERE(cs.UserID.EQ(learnerID).AND(cs.TaskID.EQ(tasks.ID))).
			ORDER_BY(cs.CreatedAt.DESC(), cs.ID.DESC()).LIMIT(1)
		condition = condition.AND(tasks.CreatedBy.NOT_EQ(learnerID)).
			AND(authored.IS_NULL()).AND(choice.IS_NULL()).AND(code.IS_NULL())
	}
	statement := jet.SELECT(tasks.ID, tasks.CurrentVersionID, c.LanguageID.From(current), c.LanguageVersion.From(current)).
		FROM(join).WHERE(condition)
	rows, err := queryRows(ctx, r.query, statement)
	if err != nil {
		return nil, fmt.Errorf("check resource versions: %w", err)
	}
	result, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.ResourceAvailability, error) {
		var availability domain.ResourceAvailability
		var language, version *string
		if scanErr := row.Scan(&availability.Key.TaskID, &availability.Key.VersionID, &language, &version); scanErr != nil {
			return availability, scanErr
		}
		availability.Runtime = resourceRuntime(language, version)

		return availability, nil
	})
	if err != nil {
		return nil, fmt.Errorf("decode resource availability: %w", err)
	}

	return result, nil
}
