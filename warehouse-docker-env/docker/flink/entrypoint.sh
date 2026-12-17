#!/usr/bin/env bash
set -euo pipefail

if [[ -d /opt/flink/extra-lib ]]; then
  for jar in /opt/flink/extra-lib/*.jar; do
    if [[ -f "${jar}" ]]; then
      cp -f "${jar}" /opt/flink/lib/
    fi
  done
fi

exec /docker-entrypoint.sh "$@"
