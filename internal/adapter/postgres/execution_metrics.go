package postgresadapter

import (
	"context"
	"fmt"

	jet "github.com/go-jet/jet/v2/postgres"
)

func (r *Postgres) ExecutionQueueAges(ctx context.Context) (outbox, result float64, err error) {
	o, cs := executionOutbox, codeSubmissions
	oldestMessage := o.SELECT(o.CreatedAt).WHERE(o.PublishedAt.IS_NULL()).ORDER_BY(o.CreatedAt.ASC()).LIMIT(1)
	oldestResult := cs.SELECT(cs.CreatedAt).WHERE(cs.Status.EQ(queued)).ORDER_BY(cs.CreatedAt.ASC()).LIMIT(1)
	statement := jet.SELECT(ageSeconds(oldestMessage), ageSeconds(oldestResult))
	err = queryRow(ctx, r.query, statement).Scan(&outbox, &result)
	if err != nil {
		return 0, 0, fmt.Errorf("read execution queue ages: %w", err)
	}

	return outbox, result, nil
}

// Jet SUB принимает interval, а PostgreSQL также вычитает две метки времени.
func ageSeconds(since jet.Expression) jet.FloatExpression {
	elapsed := jet.CustomExpression(jet.NOW(), jet.Token("-"), jet.WRAP(since))

	return jet.CAST(jet.GREATEST(jet.Int(0), jet.EXTRACT(jet.EPOCH, elapsed))).AS_DOUBLE()
}
