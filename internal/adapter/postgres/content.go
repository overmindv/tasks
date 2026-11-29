package postgresadapter

import (
	"context"
	"fmt"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/domain"
)

var (
	versionTags        = table.TaskVersionTags.FromSchema("")
	versionExamples    = table.TaskVersionExamples.FromSchema("")
	versionConstraints = table.TaskVersionConstraints.FromSchema("")
	versionSources     = table.TaskVersionSources.FromSchema("")
)

// InsertTaskContent сохраняет теги, примеры, ограничения и атрибуцию версии.
func (r *Postgres) InsertTaskContent(ctx context.Context, version domain.TaskVersion) error {
	for position, tag := range version.Tags {
		statement := versionTags.INSERT(versionTags.TaskVersionID, versionTags.Tag, versionTags.Position).
			VALUES(param(version.ID), tag, position)
		if _, err := execStmt(ctx, r.query, statement); err != nil {
			return fmt.Errorf("insert task version tag: %w", err)
		}
	}
	for position, example := range version.Examples {
		statement := versionExamples.INSERT(versionExamples.ID, versionExamples.TaskVersionID, versionExamples.Input, versionExamples.Output, versionExamples.Explanation, versionExamples.Position).
			VALUES(param(uuid.New()), param(version.ID), example.Input, param(example.Output), param(example.Explanation), position)
		if _, err := execStmt(ctx, r.query, statement); err != nil {
			return fmt.Errorf("insert task version example: %w", err)
		}
	}
	for position, constraint := range version.Constraints {
		statement := versionConstraints.INSERT(versionConstraints.TaskVersionID, versionConstraints.Value, versionConstraints.Position).
			VALUES(param(version.ID), constraint, position)
		if _, err := execStmt(ctx, r.query, statement); err != nil {
			return fmt.Errorf("insert task version constraint: %w", err)
		}
	}
	if version.Source != nil {
		statement := versionSources.INSERT(versionSources.TaskVersionID, versionSources.SourceID, versionSources.SourceName, versionSources.SourceURL, versionSources.PublishedAt).
			VALUES(param(version.ID), version.Source.SourceID, version.Source.SourceName, version.Source.SourceURL, param(version.Source.PublishedAt))
		if _, err := execStmt(ctx, r.query, statement); err != nil {
			return fmt.Errorf("insert task version source: %w", err)
		}
	}

	return nil
}

// hydrateTaskContent загружает дополнительное содержимое нескольких версий без N+1 запросов.
func (r *Postgres) hydrateTaskContent(ctx context.Context, versions map[uuid.UUID]*domain.TaskVersion) error {
	if len(versions) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, 0, len(versions))
	for id := range versions {
		ids = append(ids, id)
	}
	statement := versionTags.SELECT(versionTags.TaskVersionID, versionTags.Tag).
		WHERE(versionTags.TaskVersionID.EQ(jet.ANY(uuidArray(ids)))).
		ORDER_BY(versionTags.TaskVersionID.ASC(), versionTags.Position.ASC())
	rows, err := queryRows(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("query task version tags: %w", err)
	}
	for rows.Next() {
		var id uuid.UUID
		var value string
		if scanErr := rows.Scan(&id, &value); scanErr != nil {
			rows.Close()

			return fmt.Errorf("scan task version tag: %w", scanErr)
		}
		versions[id].Tags = append(versions[id].Tags, value)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		rows.Close()

		return fmt.Errorf("iterate task version tags: %w", rowsErr)
	}
	rows.Close()

	statement = versionExamples.SELECT(versionExamples.TaskVersionID, versionExamples.Input, versionExamples.Output, versionExamples.Explanation).
		WHERE(versionExamples.TaskVersionID.EQ(jet.ANY(uuidArray(ids)))).
		ORDER_BY(versionExamples.TaskVersionID.ASC(), versionExamples.Position.ASC())
	rows, err = queryRows(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("query task version examples: %w", err)
	}
	for rows.Next() {
		var id uuid.UUID
		var example domain.TaskExample
		if scanErr := rows.Scan(&id, &example.Input, &example.Output, &example.Explanation); scanErr != nil {
			rows.Close()

			return fmt.Errorf("scan task version example: %w", scanErr)
		}
		versions[id].Examples = append(versions[id].Examples, example)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		rows.Close()

		return fmt.Errorf("iterate task version examples: %w", rowsErr)
	}
	rows.Close()

	statement = versionConstraints.SELECT(versionConstraints.TaskVersionID, versionConstraints.Value).
		WHERE(versionConstraints.TaskVersionID.EQ(jet.ANY(uuidArray(ids)))).
		ORDER_BY(versionConstraints.TaskVersionID.ASC(), versionConstraints.Position.ASC())
	rows, err = queryRows(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("query task version constraints: %w", err)
	}
	for rows.Next() {
		var id uuid.UUID
		var value string
		if scanErr := rows.Scan(&id, &value); scanErr != nil {
			rows.Close()

			return fmt.Errorf("scan task version constraint: %w", scanErr)
		}
		versions[id].Constraints = append(versions[id].Constraints, value)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		rows.Close()

		return fmt.Errorf("iterate task version constraints: %w", rowsErr)
	}
	rows.Close()

	statement = versionSources.SELECT(versionSources.TaskVersionID, versionSources.SourceID, versionSources.SourceName, versionSources.SourceURL, versionSources.PublishedAt).
		WHERE(versionSources.TaskVersionID.EQ(jet.ANY(uuidArray(ids))))
	rows, err = queryRows(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("query task version sources: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var source domain.TaskSource
		if err := rows.Scan(&id, &source.SourceID, &source.SourceName, &source.SourceURL, &source.PublishedAt); err != nil {
			return fmt.Errorf("scan task version source: %w", err)
		}
		versions[id].Source = &source
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate task version sources: %w", err)
	}

	return nil
}
