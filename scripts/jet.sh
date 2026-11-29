#!/bin/sh
# Jet очищает выходной каталог: сначала генерируем и проверяем соседнюю копию.
set -eu
target=${JET_OUTPUT_DIR:-internal/adapter/postgres/generated}
parent=$(dirname "$target")
lock=$target.jet-install
mkdir -p "$parent"
work=$(mktemp -d "$parent/.jet.XXXXXXXX")
locked=false
cleanup() {
    if test -d "$work/old" && ! test -e "$target"; then mv "$work/old" "$target"; fi
    if "$locked"; then rmdir "$lock"; fi
    rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
mkdir "$work/new"
go run ./internal/cmd/jetgen "$work/new"

# База должна содержать таблицы и представление из миграций Tasks.
for name in code_execution_result_inbox code_submission_outbox \
    code_submission_replay_audit code_submissions learning_outcome_outbox \
    outbox outbox_replay_audit outcome_journal outcome_journal_clock \
    outcome_retired_aggregates practice_progress_visibility \
    problem_list_members problem_lists submission_answers submissions \
    task_activity_changes task_activity_clock task_candidate_constraints \
    task_candidate_examples task_candidate_tags task_candidates \
    task_export_records task_export_snapshots task_options \
    task_privacy_sync task_privacy_tombstones task_resource_changes \
    task_resource_clock task_resource_index task_version_constraints \
    task_version_examples task_version_sources task_version_suites \
    task_version_tags task_versions tasks test_suite_drafts; do
    for package in model table; do
        test -s "$work/new/$package/$name.go" || {
            echo "Missing generated $package/$name.go; check Tasks migrations." >&2
            exit 1
        }
    done
done
for package in model view; do
    test -s "$work/new/$package/task_resource_eligible.go" || {
        echo "Missing generated $package/task_resource_eligible.go; check Tasks migrations." >&2
        exit 1
    }
done

case "$1" in
    check) diff -ru "$target" "$work/new" ;;
    generate)
        mkdir "$lock" || { echo 'Jet installation already in progress' >&2; exit 1; }
        locked=true
        if test -e "$target"; then mv "$target" "$work/old"; fi
        mv "$work/new" "$target" ;;
    *) exit 2 ;;
esac
