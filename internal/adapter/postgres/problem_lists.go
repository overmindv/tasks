package postgresadapter

import (
	"context"
	"fmt"
	"strings"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/apperror"
	"github.com/overmindv/tasks/internal/domain"
)

var (
	problemLists       = table.ProblemLists.FromSchema("")
	problemListMembers = table.ProblemListMembers.FromSchema("")
)

func taskIsPublished() jet.BoolExpression {
	return tasks.Status.EQ(jet.String("published")).AND(tasks.DeletedAt.IS_NULL())
}

// GetOrCreateProblemList находит или создаёт список по source_url (идемпотентно).
// Вызывается внутри транзакции импорта кандидатов, поэтому доступен через tx-wrapper.
func (r *Postgres) GetOrCreateProblemList(ctx context.Context, input domain.ProblemListImport) (uuid.UUID, error) {
	p := problemLists
	lookup := p.SELECT(p.ID).WHERE(p.SourceURL.EQ(jet.String(input.SourceURL)))
	var id uuid.UUID
	err := queryRow(ctx, r.query, lookup).Scan(&id)
	if err == nil {
		return r.syncProblemListTruncated(ctx, id, input.Truncated)
	}
	if err != pgx.ErrNoRows {
		return uuid.Nil, fmt.Errorf("get problem list by source_url: %w", err)
	}

	id = uuid.New()
	statement := p.INSERT(p.ID, p.Name, p.SourceID, p.SourceURL, p.Truncated).
		VALUES(param(id), input.Name, input.SourceID, input.SourceURL, input.Truncated)
	if _, err := execStmt(ctx, r.query, statement); err != nil {
		// Конкурентный сбор того же списка может выиграть уникальный ключ — перечитаем.
		if err := queryRow(ctx, r.query, lookup).Scan(&id); err != nil {
			return uuid.Nil, fmt.Errorf("re-read problem list after conflict: %w", err)
		}

		return r.syncProblemListTruncated(ctx, id, input.Truncated)
	}

	return id, nil
}

// syncProblemListTruncated поддерживает актуальный признак полноты списка:
// повторный полный сбор снимает отметку о частичном.
func (r *Postgres) syncProblemListTruncated(ctx context.Context, id uuid.UUID, truncated bool) (uuid.UUID, error) {
	p := problemLists
	value := jet.Bool(truncated)
	statement := p.UPDATE(p.Truncated, p.UpdatedAt).SET(value, jet.NOW()).
		WHERE(p.ID.EQ(jet.UUID(id)).AND(p.Truncated.NOT_EQ(value)))
	if _, err := execStmt(ctx, r.query, statement); err != nil {
		return uuid.Nil, fmt.Errorf("update problem list truncation: %w", err)
	}

	return id, nil
}

// InsertProblemListMember добавляет задачу в список на позицию сбора.
// nil position означает «в конец»: так обрабатываются кандидаты без порядка.
func (r *Postgres) InsertProblemListMember(ctx context.Context, problemListID, taskID uuid.UUID, position *int) error {
	m := problemListMembers
	listID := jet.UUID(problemListID)
	next := m.SELECT(jet.MAXi(m.Position).ADD(jet.Int(1))).WHERE(m.ProblemListID.EQ(listID))
	statement := m.INSERT(m.ProblemListID, m.TaskID, m.Position).
		VALUES(listID, jet.UUID(taskID), jet.COALESCE(jet.CAST(param(position)).AS_INTEGER(), jet.WRAP(next), jet.Int(0))).
		ON_CONFLICT(m.ProblemListID, m.TaskID).DO_NOTHING()
	if _, err := execStmt(ctx, r.query, statement); err != nil {
		return fmt.Errorf("insert problem list member: %w", err)
	}

	return nil
}

// ListProblemLists возвращает списки задач с числом опубликованных членов.
func (r *Postgres) ListProblemLists(ctx context.Context, limit, offset int, admin bool) ([]domain.ProblemListSummary, error) {
	p, m := problemLists, problemListMembers
	var visibleMember jet.Expression = m.TaskID
	if !admin {
		visibleMember = jet.CASE().WHEN(taskIsPublished()).THEN(m.TaskID)
	}
	join := p.LEFT_JOIN(m, m.ProblemListID.EQ(p.ID)).LEFT_JOIN(tasks, tasks.ID.EQ(m.TaskID))
	statement := jet.SELECT(p.ID, p.Name, p.SourceID, p.SourceURL, p.Truncated, p.CreatedAt, p.UpdatedAt,
		jet.COUNT(visibleMember)).FROM(join).GROUP_BY(p.ID).
		ORDER_BY(p.CreatedAt.DESC(), p.ID.DESC()).OFFSET(int64(offset))
	rows, err := queryRows(ctx, r.query, fetchLimit(statement, limit))
	if err != nil {
		return nil, fmt.Errorf("query problem lists: %w", err)
	}
	defer rows.Close()

	items := make([]domain.ProblemListSummary, 0)
	for rows.Next() {
		var item domain.ProblemListSummary
		if err := rows.Scan(&item.ID, &item.Name, &item.SourceID, &item.SourceURL, &item.Truncated, &item.CreatedAt, &item.UpdatedAt, &item.MemberCount); err != nil {
			return nil, fmt.Errorf("scan problem list: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate problem lists: %w", err)
	}

	return items, nil
}

// GetProblemListDetail возвращает список с членами и числом ожидающих кандидатов.
// Не-администратор видит только опубликованные задачи: черновики и архив
// не должны попадать в публичную выдачу.
func (r *Postgres) GetProblemListDetail(ctx context.Context, id uuid.UUID, admin bool) (domain.ProblemListDetail, error) {
	p, m := problemLists, problemListMembers
	listID := jet.UUID(id)
	lookup := p.SELECT(p.ID, p.Name, p.SourceID, p.SourceURL, p.Truncated, p.CreatedAt, p.UpdatedAt).
		WHERE(p.ID.EQ(listID))
	var detail domain.ProblemListDetail
	err := queryRow(ctx, r.query, lookup).
		Scan(&detail.ID, &detail.Name, &detail.SourceID, &detail.SourceURL, &detail.Truncated, &detail.CreatedAt, &detail.UpdatedAt)
	if err != nil {
		return domain.ProblemListDetail{}, notFound(err, apperror.ProblemListNotFound, "список задач не найден")
	}
	memberFilter := m.ProblemListID.EQ(listID)
	if !admin {
		memberFilter = memberFilter.AND(taskIsPublished())
	}
	members := m.INNER_JOIN(tasks, tasks.ID.EQ(m.TaskID))
	count := jet.SELECT(jet.COUNT(jet.STAR)).FROM(members).WHERE(memberFilter)
	if countErr := queryRow(ctx, r.query, count).Scan(&detail.MemberCount); countErr != nil {
		return domain.ProblemListDetail{}, fmt.Errorf("count problem list members: %w", countErr)
	}
	c := candidatesTable
	pending := c.SELECT(jet.COUNT(jet.STAR)).WHERE(c.ProblemListID.EQ(listID).AND(c.Status.EQ(pendingCandidate)))
	if countErr := queryRow(ctx, r.query, pending).Scan(&detail.PendingCandidates); countErr != nil {
		return domain.ProblemListDetail{}, fmt.Errorf("count pending list candidates: %w", countErr)
	}

	detail.Members = make([]domain.ProblemListMember, 0, detail.MemberCount)
	statement := jet.SELECT(m.TaskID, taskVersions.Title, taskVersions.Difficulty, tasks.Status).
		FROM(members.INNER_JOIN(taskVersions, taskVersions.ID.EQ(tasks.CurrentVersionID))).
		WHERE(memberFilter).ORDER_BY(m.Position.ASC(), m.TaskID.ASC())
	rows, err := queryRows(ctx, r.query, statement)
	if err != nil {
		return domain.ProblemListDetail{}, fmt.Errorf("query problem list members: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var member domain.ProblemListMember
		var difficulty string
		var status string
		if err := rows.Scan(&member.TaskID, &member.Title, &difficulty, &status); err != nil {
			return domain.ProblemListDetail{}, fmt.Errorf("scan problem list member: %w", err)
		}
		member.Difficulty = domain.Difficulty(difficulty)
		member.Status = domain.TaskStatus(strings.ToLower(status))
		detail.Members = append(detail.Members, member)
	}
	if err := rows.Err(); err != nil {
		return domain.ProblemListDetail{}, fmt.Errorf("iterate problem list members: %w", err)
	}

	return detail, nil
}
