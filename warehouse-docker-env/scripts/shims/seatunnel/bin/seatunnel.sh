#!/usr/bin/env bash
set -euo pipefail

SHIM_BIN_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_DIR="$(cd "${SHIM_BIN_DIR}/../../../.." && pwd)"
HOST_JOBS_DIR="${ENV_DIR}/config/seatunnel/jobs"

has_mode=0
args=()
for arg in "$@"; do
  case "${arg}" in
    -m|--master|-e|--deploy-mode)
      has_mode=1
      ;;
  esac
  args+=("${arg//${HOST_JOBS_DIR}/\/opt\/seatunnel\/jobs}")
done

if [[ "${has_mode}" -eq 0 ]]; then
  args=("-m" "local" "${args[@]}")
fi

exec docker exec -i seatunnel /opt/seatunnel/bin/seatunnel.sh "${args[@]}"
