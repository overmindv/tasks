package postgresadapter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/tasks/internal/apperror"
	"github.com/overmindv/tasks/internal/repository"
)

type querier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Postgres реализует repository contract через Jet и pgx.
type Postgres struct {
	pool  *pgxpool.Pool
	query querier
}

// New создаёт PostgreSQL repository с готовым пулом соединений.
func New(pool *pgxpool.Pool) *Postgres {
	return &Postgres{
		pool:  pool,
		query: pool,
	}
}

// Ping проверяет доступность PostgreSQL.
func (r *Postgres) Ping(ctx context.Context) error {
	if err := queryRow(ctx, r.query, jet.SELECT(jet.Int32(1))).Scan(new(int)); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	return nil
}

// WithinTransaction выполняет callback в короткой PostgreSQL-транзакции.
func (r *Postgres) WithinTransaction(ctx context.Context, fn func(repository.Repository) error) error {
	if r.pool == nil {
		return fmt.Errorf("nested transactions are not supported")
	}
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	txRepository := &Postgres{
		query: tx,
	}
	if err := fn(txRepository); err != nil {
		if rollbackErr := tx.Rollback(ctx); rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			return fmt.Errorf("rollback transaction after %v: %w", err, rollbackErr)
		}

		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}

// notFound преобразует отсутствие строки в безопасную доменную ошибку.
func notFound(err error, code, message string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return apperror.New(code, message, http.StatusNotFound)
	}

	return err
}

// execStmt, queryRows и queryRow передают SQL и аргументы Jet драйверу pgx.
func execStmt(ctx context.Context, db querier, statement jet.Statement) (pgconn.CommandTag, error) {
	query, args := statement.Sql()

	return db.Exec(ctx, query, args...)
}

func queryRows(ctx context.Context, db querier, statement jet.Statement) (pgx.Rows, error) {
	query, args := statement.Sql()

	return db.Query(ctx, query, args...)
}

func queryRow(ctx context.Context, db querier, statement jet.Statement) pgx.Row {
	query, args := statement.Sql()

	return db.QueryRow(ctx, query, args...)
}

// param передаёт исходное значение кодеку pgx, включая UUID, массивы и NULL.
func param(value any) jet.Expression {
	return jet.Raw(":value", jet.RawArgs{":value": value})
}

func uuidArray(value any) jet.Array[jet.StringExpression] {
	return jet.ArrayExp[jet.StringExpression](jet.CAST(param(value)).AS("uuid[]"))
}

func jsonbParam(value any) jet.StringExpression {
	return jet.StringExp(jet.CAST(param(value)).AS("jsonb"))
}

// fetchLimit сохраняет ошибку PostgreSQL для отрицательных лимитов.
// Jet LIMIT с отрицательным числом полностью убирает ограничение.
func fetchLimit(statement jet.SelectStatement, limit int) jet.SelectStatement {
	return statement.FETCH_FIRST(jet.Int(int64(limit))).ROWS_ONLY()
}

func clockTimestamp() jet.TimestampzExpression {
	return jet.TimestampzExp(jet.Func("clock_timestamp"))
}

// materialized сохраняет барьер PostgreSQL для CTE. Jet поддерживает только AS и AS NOT MATERIALIZED.
type materialized struct {
	jet.Statement
	name string
}

func (m materialized) Sql() (string, []any) {
	query, args := m.Statement.Sql()

	return strings.Replace(query, m.name+" AS (", m.name+" AS MATERIALIZED (", 1), args
}

// uuidExpressions преобразует UUID в Jet-выражения для IN.
func uuidExpressions(ids []uuid.UUID) []jet.Expression {
	result := make([]jet.Expression, 0, len(ids))
	for _, id := range ids {
		result = append(result, jet.UUID(id))
	}

	return result
}
