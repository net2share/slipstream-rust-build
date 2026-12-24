#!/usr/bin/env bash
# Send a file through a tunnel of the binaries in dist/ on the systems they
# have to run on, from the oldest to the newest.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
engine="${CONTAINER_ENGINE:-docker}"
images=(debian:10 debian:11 debian:13 ubuntu:20.04 ubuntu:24.04 almalinux:8)
prefix="slipstream-test-$$"

# Each system's container shares the network of a second one, which serves the
# file and downloads it through the tunnel.
test_image() {
  local image="$1" name="${prefix}-${1//[:.]/-}"
  "${engine}" run -d --stop-signal KILL --name "${name}" docker.io/library/python:3-alpine sh -c '
    mkdir /srv/www && head -c 5000000 /dev/urandom > /srv/www/file
    exec python3 -m http.server -b 127.0.0.1 -d /srv/www 5400' >/dev/null
  "${engine}" run -d --stop-signal KILL --name "${name}-tunnel" --network "container:${name}" \
    -v "${PWD}/dist:/dist:ro" -v "${PWD}/fixtures/certs:/certs:ro" "docker.io/library/${image}" bash -c '
      /dist/slipstream-server --dns-listen-host 127.0.0.1 --dns-listen-port 5300 --domain test.com \
        --cert /certs/cert.pem --key /certs/key.pem --target-address 127.0.0.1:5400 &
      /dist/slipstream-client --tcp-listen-host 127.0.0.1 --tcp-listen-port 5500 --domain test.com \
        --cert /certs/cert.pem --resolver 127.0.0.1:5300 &
      wait' >/dev/null
  if ! "${engine}" exec "${name}" sh -c '
      for _ in 1 2 3 4 5 6 7 8 9 10; do
        sleep 1
        if timeout 30 wget -q -O /tmp/got http://127.0.0.1:5500/file; then
          exec cmp /tmp/got /srv/www/file
        fi
      done
      exit 1'; then
    echo "failed on ${image}:" >&2
    "${engine}" logs "${name}-tunnel" >&2
    return 1
  fi
  echo "ok on ${image}"
}

# shellcheck disable=SC2329 # Called by the trap.
cleanup() {
  for image in "${images[@]}"; do
    name="${prefix}-${image//[:.]/-}"
    # One at a time: the first uses the network of the second.
    "${engine}" rm -f "${name}-tunnel" >/dev/null 2>&1 || true
    "${engine}" rm -f "${name}" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

for image in "${images[@]}" python:3-alpine; do
  "${engine}" pull -q "docker.io/library/${image}" >/dev/null
done
pids=()
for image in "${images[@]}"; do
  test_image "${image}" &
  pids+=("$!")
done
status=0
for pid in "${pids[@]}"; do
  wait "${pid}" || status=1
done
exit "${status}"
