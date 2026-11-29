package postgresadapter

import (
	"context"

	jet "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
)

// EditorialCheckPassed учитывает последний запуск именно неизменяемой версии.
// Task row lock у вызывающего сериализует публикацию с постановкой нового запуска.
func (r *Postgres) EditorialCheckPassed(ctx context.Context, taskID, versionID uuid.UUID) (bool, error) {
	cs := codeSubmissions
	latest := cs.SELECT(cs.Status.EQ(completed).AND(cs.Verdict.EQ(accepted))).
		WHERE(cs.TaskID.EQ(jet.UUID(taskID)).AND(cs.TaskVersionID.EQ(jet.UUID(versionID))).
			AND(cs.RunMode.EQ(editorial)).AND(cs.EditorialSequence.IS_NOT_NULL())).
		ORDER_BY(cs.EditorialSequence.DESC()).LIMIT(1)
	statement := jet.SELECT(jet.COALESCE(jet.WRAP(latest), jet.Bool(false)))
	var passed bool
	err := queryRow(ctx, r.query, statement).Scan(&passed)

	return passed, err
}
