#!/usr/bin/env bash
set -euo pipefail
image=${1:-switchyard:ci}
python3 -m http.server 19081 --bind 127.0.0.1 &
server=$!
container=""
cleanup() {
  if [[ -n "$container" ]]; then docker rm -f "$container"; fi
  kill "$server"
}
trap cleanup EXIT
container=$(docker run -d --network host --read-only --cap-drop ALL \
    -e LISTEN=127.0.0.1:19080 -e HEALTH_LISTEN=127.0.0.1:19082 -e SERVICE_A=http://127.0.0.1:19081 \
    -e SERVICE_B=http://127.0.0.1:19083 "$image")
test "$(docker inspect -f '{{.Config.User}}' "$container")" = 65532:65532
curl --retry 5 --retry-connrefused --fail --silent --show-error \
    http://127.0.0.1:19080/README.md | cmp - README.md
for path in livez readyz; do
  curl --fail --silent --show-error "http://127.0.0.1:19082/$path"
done
docker stop --timeout 5 "$container"
test "$(docker inspect -f '{{.State.ExitCode}}' "$container")" = 0
