package postgresadapter

import (
	"context"
	"fmt"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
)

// CodeAdmissionUsage требует транзакцию. Глобальный lock берётся до task row lock;
// отдельный SELECT после ожидания видит уже закоммиченные admission других реплик.
// Ключ 7480248 зарезервирован для admission программных решений tasks.
func (r *Postgres) CodeAdmissionUsage(ctx context.Context, userID uuid.UUID) (own, total int, err error) {
	if r.pool != nil {
		return 0, 0, fmt.Errorf("submission admission requires a transaction")
	}
	if _, err = execStmt(ctx, r.query, advisoryLock(jet.Int64(7480248))); err != nil {
		return 0, 0, err
	}
	cs := codeSubmissions
	owned := jet.CASE().WHEN(cs.UserID.EQ(jet.UUID(userID))).THEN(jet.Int64(1))
	statement := cs.SELECT(jet.COUNT(owned), jet.COUNT(jet.STAR)).WHERE(cs.Status.EQ(queued))
	err = queryRow(ctx, r.query, statement).Scan(&own, &total)

	return
}

// advisoryLock берёт транзакционный lock PostgreSQL для уже выбранного ключа.
func advisoryLock(key jet.Expression) jet.SelectStatement {
	return jet.SELECT(jet.Func("pg_advisory_xact_lock", key))
}

func hashedLockKey(key jet.StringExpression) jet.Expression {
	return jet.Func("hashtextextended", key, jet.Int64(0))
}
