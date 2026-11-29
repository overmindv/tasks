package postgresadapter

import (
	"context"
	"fmt"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/overmindv/tasks/internal/adapter/postgres/generated/table"
	"github.com/overmindv/tasks/internal/domain"
)

var progressVisibility = table.PracticeProgressVisibility.FromSchema("")

// GetProgressVisibility возвращает настройку только из tasks-owned БД.
func (r *Postgres) GetProgressVisibility(ctx context.Context, userID uuid.UUID) (bool, error) {
	var public bool
	visibility := progressVisibility.SELECT(progressVisibility.IsPublic).WHERE(progressVisibility.UserID.EQ(jet.UUID(userID)))
	err := queryRow(ctx, r.query, jet.SELECT(jet.COALESCE(jet.WRAP(visibility), jet.Bool(false)))).Scan(&public)
	if err != nil {
		return false, fmt.Errorf("read practice progress visibility: %w", err)
	}

	return public, nil
}

func (r *Postgres) SetProgressVisibility(ctx context.Context, userID uuid.UUID, public bool) error {
	p := progressVisibility
	statement := p.INSERT(p.UserID, p.IsPublic).VALUES(param(userID), public).
		ON_CONFLICT(p.UserID).DO_UPDATE(jet.SET(p.IsPublic.SET(p.EXCLUDED.IsPublic), p.UpdatedAt.SET(jet.NOW())))
	_, err := execStmt(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("save practice progress visibility: %w", err)
	}

	return nil
}

// VisitGradedAttempts читает всю историю потоково: статистика не зависит от
// пагинации UI и не держит исходный код, ответы или всю историю в памяти.
func (r *Postgres) VisitGradedAttempts(ctx context.Context, userID uuid.UUID, visit func(domain.GradedAttempt) error) error {
	s, cs, v := submissions, codeSubmissions, taskVersions
	user := jet.UUID(userID)
	choice := jet.SELECT(s.TaskID, v.Difficulty, s.Verdict, s.CreatedAt, s.ID).
		FROM(s.INNER_JOIN(v, v.ID.EQ(s.TaskVersionID))).WHERE(s.UserID.EQ(user))
	code := jet.SELECT(cs.TaskID, v.Difficulty, cs.Verdict, cs.CompletedAt, cs.ID).
		FROM(cs.INNER_JOIN(v, v.ID.EQ(cs.TaskVersionID))).
		WHERE(cs.UserID.EQ(user).AND(cs.Status.EQ(completed)).AND(cs.RunMode.EQ(graded)))
	attempts := jet.UNION_ALL(choice, code).AsTable("attempts")
	statement := jet.SELECT(s.TaskID.From(attempts), v.Difficulty.From(attempts),
		s.Verdict.From(attempts), s.CreatedAt.From(attempts)).
		FROM(attempts).ORDER_BY(s.CreatedAt.From(attempts).ASC(), s.ID.From(attempts).ASC())
	rows, err := queryRows(ctx, r.query, statement)
	if err != nil {
		return fmt.Errorf("query practice attempts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var attempt domain.GradedAttempt
		if err := rows.Scan(&attempt.TaskID, &attempt.Difficulty, &attempt.Verdict, &attempt.OccurredAt); err != nil {
			return fmt.Errorf("scan practice attempt: %w", err)
		}
		if err := visit(attempt); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate practice attempts: %w", err)
	}

	return nil
}

// ListRatedUsers выдаёт кандидатов, отсортированных по очкам. Место здесь не
// назначается: gateway сначала исключит удалённые аккаунты через users API.
func (r *Postgres) ListRatedUsers(ctx context.Context, topicIDs *[]uuid.UUID, limit, offset int) ([]domain.RatedUser, error) {
	if topicIDs != nil && len(*topicIDs) == 0 {
		return []domain.RatedUser{}, nil
	}
	s, cs, v, p := submissions, codeSubmissions, taskVersions, progressVisibility
	acceptedAttempts, firstAccepted := jet.CTE("accepted"), jet.CTE("first_accepted")
	choice := s.SELECT(s.UserID, s.TaskID, s.TaskVersionID, s.CreatedAt, s.ID).
		WHERE(s.Verdict.EQ(accepted))
	code := cs.SELECT(cs.UserID, cs.TaskID, cs.TaskVersionID, cs.CompletedAt, cs.ID).
		WHERE(cs.Status.EQ(completed).AND(cs.RunMode.EQ(graded)).AND(cs.Verdict.EQ(accepted)))
	user, task := s.UserID.From(acceptedAttempts), s.TaskID.From(acceptedAttempts)
	first := jet.SELECT(user, task, s.TaskVersionID.From(acceptedAttempts)).DISTINCT(user, task).
		FROM(acceptedAttempts).ORDER_BY(user.ASC(), task.ASC(), s.CreatedAt.From(acceptedAttempts).ASC(), s.ID.From(acceptedAttempts).ASC())
	firstUser := s.UserID.From(firstAccepted)
	points := jet.CASE(v.Difficulty).
		WHEN(jet.String("easy")).THEN(jet.CAST(jet.Int(int64(domain.RatingPoints("easy")))).AS_INTEGER()).
		WHEN(jet.String("medium")).THEN(jet.CAST(jet.Int(int64(domain.RatingPoints("medium")))).AS_INTEGER()).
		WHEN(jet.String("hard")).THEN(jet.CAST(jet.Int(int64(domain.RatingPoints("hard")))).AS_INTEGER()).
		ELSE(jet.Int32(0))
	score := jet.CAST(jet.SUM(jet.IntExp(points))).AS_INTEGER()
	statement := jet.SELECT(firstUser, jet.CAST(jet.COUNT(jet.STAR)).AS_INTEGER(), score).
		FROM(firstAccepted.INNER_JOIN(v, v.ID.EQ(s.TaskVersionID.From(firstAccepted))).
			INNER_JOIN(p, p.UserID.EQ(firstUser).AND(p.IsPublic))).
		GROUP_BY(firstUser).ORDER_BY(score.DESC(), firstUser.ASC()).OFFSET(int64(offset))
	if topicIDs != nil {
		statement = statement.WHERE(v.TopicID.EQ(jet.ANY(uuidArray(*topicIDs))))
	}
	query := jet.WITH(acceptedAttempts.AS(jet.UNION_ALL(choice, code)), firstAccepted.AS(first))(fetchLimit(statement, limit))
	rows, err := queryRows(ctx, r.query, query)
	if err != nil {
		return nil, fmt.Errorf("query practice rating: %w", err)
	}
	defer rows.Close()
	items := make([]domain.RatedUser, 0, max(limit, 0))
	for rows.Next() {
		var userID uuid.UUID
		var item domain.RatedUser
		if err := rows.Scan(&userID, &item.SolvedTasks, &item.Score); err != nil {
			return nil, fmt.Errorf("scan practice rating: %w", err)
		}
		item.UserID = userID.String()
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate practice rating: %w", err)
	}

	return items, nil
}
