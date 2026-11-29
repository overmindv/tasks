package postgresadapter

import "github.com/overmindv/tasks/internal/adapter/postgres/generated/table"

// Таблицы разрешаются через search_path соединения Tasks.
var (
	tasks             = table.Tasks.FromSchema("")
	taskVersions      = table.TaskVersions.FromSchema("")
	taskOptions       = table.TaskOptions.FromSchema("")
	submissions       = table.Submissions.FromSchema("")
	submissionAnswers = table.SubmissionAnswers.FromSchema("")
)
