#!/usr/bin/env bash
set -euo pipefail

rest=${FLINK_REST_URL:-http://jobmanager:8081}
recovery=/opt/flink/recovery
mkdir -p "$recovery/refs"

record_checkpoint() {
    local job_id=$1 ref=$2 report path temp
    report=$(curl -fsS --max-time 5 "$rest/jobs/$job_id/checkpoints") || return 0
    path=$(jq -r '.latest.completed.external_path // empty' <<<"$report")
    [[ -n "$path" ]] || return 0
    # Only point to completed checkpoints whose metadata already exists.
    if ! checkpoint_exists "$path"; then
        printf 'Checkpoint unusable for job %s: %s\n' "$job_id" "$path" >&2
        return 0
    fi
    if [[ -f "$ref" && $(<"$ref") == "$path" ]]; then
        return 0
    fi
    temp=$(mktemp "$ref.XXXXXX")
    printf '%s\n' "$path" >"$temp"
    mv -f "$temp" "$ref"
    printf 'Recorded checkpoint for job %s: %s\n' "$job_id" "$path"
}

checkpoint_exists() {
    local path=$1 directory
    [[ "$path" =~ ^file:/+opt/flink/recovery/checkpoints(/[A-Za-z0-9._-]+)+$ ]] || return 1
    directory="$recovery/checkpoints/${path#*'/opt/flink/recovery/checkpoints/'}"
    [[ -f "$directory/_metadata" || ( "${directory##*/}" == _metadata && -f "$directory" ) ]]
}

submit_job() {
    local name=$1 sql=$2 ref=$3 path=''
    if [[ -f "$ref" ]]; then
        path=$(<"$ref")
        if ! checkpoint_exists "$path"; then
            printf 'Cannot restore %s from %s. Retrying with the same checkpoint.\n' "$name" "$path" >&2
            return 0
        fi
        printf 'Restoring %s from %s\n' "$name" "$path"
    else
        printf 'Submitting %s for its first run\n' "$name"
    fi

    local input
    input=$(mktemp)
    cat >"$input" <<'SQL'
SET 'execution.checkpointing.dir' = 'file:///opt/flink/recovery/checkpoints';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SQL
    if [[ -n "$path" ]]; then
        printf "SET 'execution.state-recovery.path' = '%s';\n" "$path" >>"$input"
    fi
    cat "$sql" >>"$input"
    if ! /opt/flink/bin/sql-client.sh -Drest.address=jobmanager -f "$input"; then
        printf 'Submission failed for %s. Check the SQL Client and JobManager logs.\n' "$name" >&2
    fi
    rm -f "$input"
}

while true; do
    if overview=$(curl -fsS --max-time 5 "$rest/overview") &&
       jq -e '."slots-total" >= 2' <<<"$overview" >/dev/null &&
       jobs=$(curl -fsS --max-time 5 "$rest/jobs/overview"); then
        for name in orbit-prices orbit-activity; do
            sql=/opt/flink/job.sql
            [[ "$name" != orbit-activity ]] || sql=/opt/flink/activity.sql
            ref="$recovery/refs/$name"
            id=$(jq -r --arg name "$name" '
                [.jobs[] | select(.name == $name and
                    (.state | IN("FAILED", "FINISHED", "CANCELED", "SUSPENDED") | not))]
                | first | .jid // empty
            ' <<<"$jobs")
            if [[ -n "$id" ]]; then
                record_checkpoint "$id" "$ref"
            else
                submit_job "$name" "$sql" "$ref"
            fi
        done
    fi
    sleep 3
done
