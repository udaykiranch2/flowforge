#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf 'Usage: bash infrastructure/start-local.sh [--observability] [--dependencies-only]\n'
}

observability=false
dependencies_only=false
while (( $# > 0 )); do
    case "$1" in
        --observability) observability=true ;;
        --dependencies-only) dependencies_only=true ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
    esac
    shift
done

if ! command -v docker >/dev/null; then
    printf 'Install Docker and the Compose plugin before starting FlowForge.\n' >&2
    exit 1
fi

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
local_dir="$root/.local"
env_file="$local_dir/compose.env"

random_key() {
    od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]'
}

umask 077
mkdir -p -- "$local_dir"
chmod 700 -- "$local_dir"

temporary_file=
trap 'if [[ -n $temporary_file ]]; then rm -f -- "$temporary_file"; fi' EXIT
if [[ ! -f "$env_file" ]]; then
    temporary_file=$(mktemp "$local_dir/credentials.XXXXXX")
    db_key=$(random_key)
    demo_key=$(random_key)
    other_key=$(random_key)
    worker_key=$(random_key)
    printf 'FLOWFORGE_DB_PASSWORD=%s\nFLOWFORGE_TENANT_KEYS=demo=%s,other=%s\nFLOWFORGE_WORKER_KEY=%s\n' \
        "$db_key" "$demo_key" "$other_key" "$worker_key" > "$temporary_file"

    # Publish the complete file without replacing credentials another start may have created.
    if ! ln -T -- "$temporary_file" "$env_file" 2>/dev/null && [[ ! -f "$env_file" ]]; then
        printf 'Could not create %s\n' "$env_file" >&2
        exit 1
    fi
    rm -f -- "$temporary_file"
    temporary_file=
fi
chmod 600 -- "$env_file"

worker_key=$(awk '/^FLOWFORGE_WORKER_KEY=/ { sub(/^[^=]*=/, ""); sub(/\r$/, ""); print; exit }' "$env_file")
if [[ ! $worker_key =~ ^[A-Za-z0-9_.-]+$ ]] || (( ${#worker_key} < 16 || ${#worker_key} > 256 )); then
    printf 'Set a valid FLOWFORGE_WORKER_KEY in %s\n' "$env_file" >&2
    exit 1
fi

temporary_file=$(mktemp "$local_dir/worker-key.XXXXXX")
printf '%s' "$worker_key" > "$temporary_file"
# The private directory protects the host copy. The bind-mounted file is readable by Prometheus.
chmod 644 -- "$temporary_file"
mv -fT -- "$temporary_file" "$local_dir/worker-key"
temporary_file=

cd -- "$root"
compose=(docker compose --env-file "$env_file")
if "$observability"; then
    compose+=(--profile observability)
fi

if "$dependencies_only"; then
    "${compose[@]}" up -d --wait postgres kafka
    "${compose[@]}" run --rm kafka-topics
else
    "${compose[@]}" up --build -d
    printf 'Dashboard  http://localhost:8080\n'
fi
printf 'Credentials are in %s\n' "$env_file"
