#!/usr/bin/env bash
# Enqueues a job through the API and waits until a worker finishes it.
set -euo pipefail

url=${FERRYQ_URL:-http://localhost:8080}
auth="Authorization: Bearer ${FERRYQ_API_TOKEN:-local-dev-token-123}"

id=$(curl -fsS --retry 30 --retry-delay 1 --retry-all-errors -H "$auth" \
  -d '{"kind":"sleep","payload":{"ms":100}}' "$url/v1/jobs" | sed -E 's/.*"id":([0-9]+).*/\1/')
echo "enqueued job $id"

for _ in $(seq 30); do
  job=$(curl -fsS -H "$auth" "$url/v1/jobs/$id")
  if [[ $job == *'"state":"done"'* ]]; then
    echo "job $id is done"
    exit 0
  fi
  sleep 1
done
echo "job $id did not finish: $job" >&2
exit 1
