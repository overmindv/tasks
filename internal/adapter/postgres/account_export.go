package postgresadapter

import (
	"context"
	"encoding/json"
	"strconv"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/domain"
)

const exportPageBytes = 2 << 20

var (
	exportSnapshots = table.TaskExportSnapshots.FromSchema("")
	exportRecords   = table.TaskExportRecords.FromSchema("")
)

func (r *Postgres) AccountExport(ctx context.Context, userID uuid.UUID, cursor, watermark string, limit int) (domain.AccountExportPage, error) {
	result := domain.AccountExportPage{
		UserID:  userID,
		Records: []domain.AccountExportRecord{},
	}
	if userID == uuid.Nil || limit < 1 || limit > 100 {
		return result, domain.ErrOutcomeSnapshot
	}
	var after int64
	var err error
	if cursor != "" {
		after, err = strconv.ParseInt(cursor, 10, 64)
		if err != nil || after < 0 || watermark == "" {
			return result, domain.ErrOutcomeSnapshot
		}
	}
	var snapshot uuid.UUID
	if watermark == "" {
		snapshot, err = r.makeAccountExport(ctx, userID)
	} else {
		snapshot, err = uuid.Parse(watermark)
	}
	if err != nil {
		return result, err
	}
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return result, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	s, c := exportSnapshots, journalClock
	user := jet.UUID(userID)
	current := jet.SELECT(jet.Int32(1)).
		FROM(s.INNER_JOIN(c, c.Singleton.AND(c.PrivacyEpoch.EQ(s.PrivacyEpoch)))).
		WHERE(s.ID.EQ(jet.UUID(snapshot)).AND(s.UserID.EQ(user)).
			AND(s.ExpiresAt.GT(clockTimestamp())).AND(jet.NOT(tombstoneExists(user))))
	var valid bool
	err = queryRow(ctx, tx, jet.SELECT(jet.EXISTS(current))).Scan(&valid)
	if err != nil {
		return result, err
	}
	if !valid {
		return result, domain.ErrOutcomeSnapshot
	}
	result.Watermark = snapshot.String()
	records := exportRecords
	page := records.SELECT(records.Position, records.Record).
		WHERE(records.SnapshotID.EQ(jet.UUID(snapshot)).AND(records.Position.GT(jet.Int64(after)))).
		ORDER_BY(records.Position.ASC()).LIMIT(int64(limit + 1))
	rows, err := queryRows(ctx, tx, page)
	if err != nil {
		return result, err
	}
	var last int64
	size := 0
	for rows.Next() {
		var position int64
		var raw []byte
		if err = rows.Scan(&position, &raw); err != nil {
			rows.Close()

			return result, err
		}
		var record domain.AccountExportRecord
		if err = json.Unmarshal(raw, &record); err != nil {
			rows.Close()

			return result, err
		}
		encoded, encodeErr := json.Marshal(record)
		if encodeErr != nil {
			rows.Close()

			return result, encodeErr
		}
		if len(result.Records) == limit || size+len(encoded)+1 > exportPageBytes-1024 {
			if len(result.Records) == 0 {
				rows.Close()

				return result, domain.ErrOutcomeSnapshot
			}
			result.NextCursor = strconv.FormatInt(last, 10)

			break
		}
		result.Records = append(result.Records, record)
		last = position
		size += len(encoded) + 1
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return result, err
	}

	return result, tx.Commit(ctx)
}

func (r *Postgres) makeAccountExport(ctx context.Context, userID uuid.UUID) (uuid.UUID, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel: pgx.ReadCommitted,
	})
	if err != nil {
		return uuid.Nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	user := jet.UUID(userID)
	if _, err = execStmt(ctx, tx, lockPrivacyActor(user)); err != nil {
		return uuid.Nil, err
	}
	var deleted bool
	var epoch int64
	c, s := journalClock, exportSnapshots
	state := c.SELECT(c.PrivacyEpoch, tombstoneExists(user)).WHERE(c.Singleton)
	if err = queryRow(ctx, tx, state).Scan(&epoch, &deleted); err != nil {
		return uuid.Nil, err
	}
	if deleted {
		return uuid.Nil, domain.ErrOutcomeSnapshot
	}
	var active int
	count := s.SELECT(jet.COUNT(jet.STAR)).WHERE(s.UserID.EQ(user))
	if err = queryRow(ctx, tx, count).Scan(&active); err != nil {
		return uuid.Nil, err
	}
	if active >= 5 {
		return uuid.Nil, domain.ErrOutcomeSnapshot
	}
	// Фиксированный snapshot не меняется при позднем grading или редактировании материала.
	rows, err := queryRows(ctx, tx, selectAccountExport(user))
	if err != nil {
		return uuid.Nil, err
	}
	snapshot := uuid.New()
	records := [][]any{}
	size := 0
	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			rows.Close()

			return uuid.Nil, err
		}
		size += len(raw)
		if size > 10<<20 || len(records) >= 10000 {
			rows.Close()

			return uuid.Nil, domain.ErrOutcomeSnapshot
		}
		records = append(records, []any{snapshot, int64(len(records) + 1), raw})
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return uuid.Nil, err
	}
	insert := s.INSERT(s.ID, s.UserID, s.PrivacyEpoch).VALUES(param(snapshot), user, epoch)
	if _, err = execStmt(ctx, tx, insert); err != nil {
		return uuid.Nil, err
	}
	e := exportRecords
	columns := []string{e.SnapshotID.Name(), e.Position.Name(), e.Record.Name()}
	if _, err = tx.CopyFrom(ctx, pgx.Identifier{e.TableName()}, columns, pgx.CopyFromRows(records)); err != nil {
		return uuid.Nil, err
	}

	return snapshot, tx.Commit(ctx)
}

func (r *Postgres) ExpireAccountExports(ctx context.Context) error {
	s, c := exportSnapshots, journalClock
	stale := jet.SELECT(s.ID).FROM(s.INNER_JOIN(c, c.Singleton)).
		WHERE(s.ExpiresAt.LT_EQ(clockTimestamp()).OR(s.PrivacyEpoch.NOT_EQ(c.PrivacyEpoch))).
		ORDER_BY(s.ID.ASC()).LIMIT(10)
	_, err := execStmt(ctx, r.query, s.DELETE().WHERE(s.ID.IN(stale)))

	return err
}

func selectAccountExport(user jet.StringExpression) jet.SelectStatement {
	cs, s, v, c, a := codeSubmissions, submissions, taskVersions, candidatesTable, replayAudit
	kind, title := jet.StringColumn("kind"), jet.StringColumn("title")
	body, result := jet.StringColumn("body"), jet.StringColumn("result")
	empty := jet.Text("")
	code := cs.SELECT(cs.ID, jet.Text("submission").AS(kind.Name()), cs.CreatedAt, cs.TaskID,
		empty.AS(title.Name()), jet.COALESCE(cs.SourceCode, empty).AS(body.Name()),
		jet.COALESCE(cs.Verdict, cs.Status).AS(result.Name())).
		WHERE(cs.UserID.EQ(user))
	answers := submissionAnswers
	// Jet не описывает ORDER BY внутри аргументов обычного агрегата PostgreSQL.
	orderedSeparator := jet.CustomExpression(jet.Text(","), jet.Token("ORDER BY"), answers.OptionID)
	selected := answers.SELECT(jet.Func("string_agg", jet.CAST(answers.OptionID).AS_TEXT(), orderedSeparator)).
		WHERE(answers.SubmissionID.EQ(s.ID))
	choice := s.SELECT(s.ID, jet.Text("attempt"), s.CreatedAt, s.TaskID, empty,
		jet.COALESCE(jet.WRAP(selected), empty), s.Verdict).WHERE(s.UserID.EQ(user))
	version := jet.Text("version:").CONCAT(jet.CAST(v.VersionNumber).AS_TEXT())
	authored := v.SELECT(v.ID, jet.Text("task_revision"), v.CreatedAt, v.TaskID, v.Title, v.Statement, version).
		WHERE(v.CreatedBy.EQ(user))
	review := c.SELECT(c.ID, jet.Text("task_review"), c.CreatedAt, jet.COALESCE(c.ApprovedTaskID, c.ID),
		empty, empty, c.Status).WHERE(c.ReviewedBy.EQ(user))
	replay := a.SELECT(a.ID, jet.Text("task_review"), a.CreatedAt, a.SubmissionID, empty, empty, jet.Text("execution_replay")).
		WHERE(a.ActorID.EQ(user))
	own := jet.UNION_ALL(code, choice, authored, review, replay).AsTable("own")
	// Явный text для ключей нужен полиморфному jsonb_build_object.
	record := jet.Func("jsonb_build_object",
		jet.Text("user_id"), user, jet.Text("id"), cs.ID.From(own), jet.Text("kind"), kind.From(own),
		jet.Text("occurred_at"), cs.CreatedAt.From(own), jet.Text("resource_id"), cs.TaskID.From(own),
		jet.Text("title"), title.From(own), jet.Text("text"), body.From(own), jet.Text("result"), result.From(own))

	return jet.SELECT(record).FROM(own).ORDER_BY(kind.From(own).ASC(), cs.ID.From(own).ASC()).LIMIT(10001)
}
