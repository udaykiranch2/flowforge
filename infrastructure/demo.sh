#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf 'Usage: bash infrastructure/demo.sh [--crash-worker] [--base-url URL]\n'
}

crash_worker=false
base_url=http://localhost:8080
while (( $# > 0 )); do
    case "$1" in
        --crash-worker)
            crash_worker=true
            ;;
        --base-url)
            if (( $# < 2 )) || [[ ! $2 =~ ^https?://[^[:space:]]+$ ]]; then
                printf '%s requires an HTTP or HTTPS URL.\n' "$1" >&2
                exit 2
            fi
            base_url=${2%/}
            shift
            ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
    esac
    shift
done

for tool in curl python3; do
    if ! command -v "$tool" >/dev/null; then
        printf '%s is required to run this demo.\n' "$tool" >&2
        exit 1
    fi
done
if "$crash_worker" && ! command -v docker >/dev/null; then
    printf 'Docker Compose is required for --crash-worker.\n' >&2
    exit 1
fi

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
env_file="$root/.local/compose.env"
api_key=${FLOWFORGE_API_KEY:-}
if [[ -z $api_key && -f $env_file ]]; then
    tenant_keys=$(awk '/^FLOWFORGE_TENANT_KEYS=/ { sub(/^[^=]*=/, ""); sub(/\r$/, ""); print; exit }' "$env_file")
    IFS=, read -ra tenants <<< "$tenant_keys"
    for tenant in "${tenants[@]}"; do
        if [[ $tenant == demo=* ]]; then
            api_key=${tenant#demo=}
            break
        fi
    done
fi
if [[ ! $api_key =~ ^[A-Za-z0-9_.-]+$ ]] || (( ${#api_key} < 16 || ${#api_key} > 256 )); then
    printf 'Run infrastructure/start-local.sh to generate a demo key, or set FLOWFORGE_API_KEY.\n' >&2
    exit 1
fi
if "$crash_worker" && [[ ! -f $env_file ]]; then
    printf 'Start the local Compose stack before using --crash-worker.\n' >&2
    exit 1
fi

api() {
    local method=$1 path=$2
    shift 2
    curl --silent --show-error --fail --max-time 8 \
        --request "$method" --header "X-API-Key: $api_key" \
        "$@" --url "$base_url$path"
}

json_values() {
    python3 -c '
import json, sys
data = json.load(sys.stdin)
print(*(data[field] for field in sys.argv[1:]))
' "$@"
}

cd -- "$root"
compose=(docker compose --env-file "$env_file")
restore_workers=false
cleanup() {
    local status=$?
    if "$restore_workers" && ! "${compose[@]}" up -d --no-deps --scale worker=2 worker; then
        printf 'Could not restore the two local workers.\n' >&2
        if (( status == 0 )); then status=1; fi
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

definition=$(<"$root/docs/order-workflow.json")
input='{}'
if "$crash_worker"; then
    restore_workers=true
    "${compose[@]}" up -d --no-deps --scale worker=1 worker
    definition=$(python3 -c '
import json, sys
definition = json.load(sys.stdin)
task = next(task for task in definition["tasks"] if task["id"] == "validate-order")
task["timeoutSeconds"] = 45
print(json.dumps(definition))
' <<< "$definition")
    input='{"taskOptions":{"validate-order":{"delayMs":15000}}}'
fi

workflow=$(api POST /workflows --header 'Content-Type: application/json' --data-binary "$definition")
workflow_info=$(json_values id version <<< "$workflow")
read -r workflow_id version <<< "$workflow_info"
start_body=$(printf '{"version":%s,"input":%s}' "$version" "$input")
idempotency_key=$(python3 -c 'import uuid; print(uuid.uuid4())')
run=$(api POST "/workflows/$workflow_id/runs" --header 'Content-Type: application/json' \
    --header "Idempotency-Key: $idempotency_key" --data-binary "$start_body")
run_id=$(json_values id <<< "$run")
printf 'Run %s\n' "$run_id"

deadline=$((SECONDS + 105))
killed=false
last_attempt=0
while :; do
    state=$(api GET "/runs/$run_id")
    status=$(json_values status <<< "$state")
    tasks=$(api GET "/runs/$run_id/tasks")
    first_task=$(python3 -c '
import json, sys
task = next(task for task in json.load(sys.stdin) if task["id"] == "validate-order")
print(task["status"], task["attempt"], task["fencingToken"])
' <<< "$tasks")
    read -r task_status attempt fence <<< "$first_task"

    if "$crash_worker" && ! "$killed" && [[ $task_status == RUNNING ]]; then
        printf 'Killing worker during fenced attempt %s\n' "$fence"
        "${compose[@]}" kill worker
        killed=true
        "${compose[@]}" up -d --no-deps --scale worker=2 worker
        restore_workers=false
    fi
    if (( attempt > last_attempt )); then
        last_attempt=$attempt
        printf 'Validate order attempt %s, fencing token %s\n' "$attempt" "$fence"
    fi

    case "$status" in SUCCEEDED|FAILED|CANCELLED) break ;; esac
    if (( SECONDS >= deadline )); then
        printf 'Timed out waiting for run %s (last status %s).\n' "$run_id" "$status" >&2
        exit 1
    fi
    sleep 0.4
done

python3 -c '
import json, sys
print("{:22} {:12} {:>7} {:>7}  {}".format("Task", "Status", "Attempt", "Fence", "Error"))
for task in json.load(sys.stdin):
    error = task.get("error") or ""
    print("{:22} {:12} {:>7} {:>7}  {}".format(
        task["id"], task["status"], task["attempt"], task["fencingToken"], error))
' <<< "$tasks"

if [[ $status != SUCCEEDED ]]; then
    printf 'Run ended in %s\n' "$status" >&2
    exit 1
fi
if "$crash_worker" && { ! "$killed" || (( last_attempt < 2 )); }; then
    printf 'No recovered attempt was observed.\n' >&2
    exit 1
fi
