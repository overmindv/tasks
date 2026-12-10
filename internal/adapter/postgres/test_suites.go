package postgresadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/apperror"
	"github.com/overmindv/tasks/internal/domain"
)

var (
	publishedSuites = table.TaskVersionSuites.FromSchema("")
	suiteDrafts     = table.TestSuiteDrafts.FromSchema("")
)

func unpublishedSuiteDraft(id uuid.UUID, revision int) jet.BoolExpression {
	d := suiteDrafts

	return d.ID.EQ(jet.UUID(id)).AND(d.Revision.EQ(jet.Int(int64(revision)))).AND(d.PublishedVersionID.IS_NULL())
}

func (r *Postgres) GetPublishedSuite(ctx context.Context, taskID, versionID uuid.UUID) (*domain.PublishedSuite, error) {
	s := domain.PublishedSuite{
		TaskID:        taskID,
		TaskVersionID: versionID,
	}
	var raw []byte
	var checksum string
	v := publishedSuites
	statement := v.SELECT(v.SuiteID, v.SuiteVersion, v.ManifestSha256, v.Definition, v.DefinitionSha256).
		WHERE(v.TaskID.EQ(jet.UUID(taskID)).AND(v.TaskVersionID.EQ(jet.UUID(versionID))))
	err := queryRow(ctx, r.query, statement).Scan(&s.Reference.ID, &s.Reference.Version, &s.Reference.ChecksumSHA256, &raw, &checksum)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read published suite: %w", err)
	}
	if err = json.Unmarshal(raw, &s.Definition); err != nil {
		return nil, fmt.Errorf("decode suite: %w", err)
	}
	if err = domain.ValidateSuite(s.Definition, true); err != nil {
		return nil, err
	}
	_, manifestHash := s.Definition.Manifest(s.Reference.ID, s.Reference.Version)
	if s.Definition.Checksum() != checksum || manifestHash != s.Reference.ChecksumSHA256 {
		return nil, errors.New("suite checksum mismatch")
	}

	return &s, nil
}
func (r *Postgres) InsertPublishedSuite(ctx context.Context, s domain.PublishedSuite) error {
	if err := domain.ValidateSuite(s.Definition, true); err != nil {
		return err
	}
	raw, err := json.Marshal(s.Definition)
	if err != nil {
		return err
	}
	_, hash := s.Definition.Manifest(s.Reference.ID, s.Reference.Version)
	if hash != s.Reference.ChecksumSHA256 {
		return errors.New("suite manifest checksum mismatch")
	}
	v := publishedSuites
	statement := v.INSERT(v.TaskVersionID, v.TaskID, v.SuiteID, v.SuiteVersion,
		v.ManifestSha256, v.DefinitionSha256, v.Definition).
		VALUES(param(s.TaskVersionID), param(s.TaskID), param(s.Reference.ID), s.Reference.Version,
			s.Reference.ChecksumSHA256, s.Definition.Checksum(), jsonbParam(raw))
	_, err = execStmt(ctx, r.query, statement)

	return err
}
func (r *Postgres) GetSuiteDraft(ctx context.Context, id uuid.UUID, lock bool) (domain.SuiteDraft, error) {
	var d domain.SuiteDraft
	var raw []byte
	draft := suiteDrafts
	statement := draft.SELECT(draft.ID, draft.TaskID, draft.BaseVersionID, draft.Revision, draft.Definition, draft.PublishedVersionID).
		WHERE(draft.ID.EQ(jet.UUID(id)))
	if lock {
		statement = statement.FOR(jet.UPDATE())
	}
	err := queryRow(ctx, r.query, statement).Scan(&d.ID, &d.TaskID, &d.BaseVersionID, &d.Revision, &raw, &d.PublishedVersionID)
	if err != nil {
		return d, notFound(err, apperror.TaskNotFound, "suite draft not found")
	}
	err = json.Unmarshal(raw, &d.Definition)

	return d, err
}
func (r *Postgres) InsertSuiteDraft(ctx context.Context, d domain.SuiteDraft) error {
	raw, err := json.Marshal(d.Definition)
	if err != nil {
		return err
	}
	draft := suiteDrafts
	statement := draft.INSERT(draft.ID, draft.TaskID, draft.BaseVersionID, draft.Revision, draft.Definition).
		VALUES(param(d.ID), param(d.TaskID), param(d.BaseVersionID), d.Revision, jsonbParam(raw))
	_, err = execStmt(ctx, r.query, statement)

	return err
}
func (r *Postgres) UpdateSuiteDraft(ctx context.Context, d domain.SuiteDraft, revision int) (bool, error) {
	raw, err := json.Marshal(d.Definition)
	if err != nil {
		return false, err
	}
	draft := suiteDrafts
	statement := draft.UPDATE(draft.Definition, draft.Revision).
		SET(jsonbParam(raw), draft.Revision.ADD(jet.Int(1))).WHERE(unpublishedSuiteDraft(d.ID, revision))
	tag, err := execStmt(ctx, r.query, statement)

	return tag.RowsAffected() == 1, err
}
func (r *Postgres) DeleteSuiteDraft(ctx context.Context, id uuid.UUID, revision int) (bool, error) {
	statement := suiteDrafts.DELETE().WHERE(unpublishedSuiteDraft(id, revision))
	tag, err := execStmt(ctx, r.query, statement)

	return tag.RowsAffected() == 1, err
}
func (r *Postgres) MarkSuitePublished(ctx context.Context, id uuid.UUID, revision int, versionID uuid.UUID) (bool, error) {
	statement := suiteDrafts.UPDATE(suiteDrafts.PublishedVersionID).SET(param(versionID)).
		WHERE(unpublishedSuiteDraft(id, revision))
	tag, err := execStmt(ctx, r.query, statement)

	return tag.RowsAffected() == 1, err
}
