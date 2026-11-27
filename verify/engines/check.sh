#!/bin/sh
# Reads the bridge's encoded tables with real engines (PyIceberg, DuckDB) in
# Docker and compares every snapshot's rows with the fake host's model.
#
#   verify/engines/check.sh [pyiceberg,duckdb]
#
# Needs Docker (images golang:1.27.4 and python:3.12) and network access for
# the images, pip and DuckDB's extensions. Uses ports 19181 and 19182 on
# 127.0.0.1 (--network host). Not part of `go test`: no network there.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
clients=${1:-pyiceberg,duckdb}
work=$(mktemp -d)
trap 'docker rm -f monedula-tables-serve >/dev/null 2>&1 || true; rm -rf "$work"' EXIT

docker run -d --rm --name monedula-tables-serve --network host --user "$(id -u):$(id -g)" \
  -e HOME=/tmp -e GOCACHE=/tmp/gocache -e GOPATH=/tmp/go -v "$root":/src:ro -v "$work":/work \
  -w /src/verify golang:1.27.4 go run ./engines/serve -expected /work/expected.json >/dev/null
i=0
until [ -s "$work/expected.json" ] && curl -fsS -o /dev/null http://127.0.0.1:19181/v1/config 2>/dev/null; do
  i=$((i + 1)); [ $i -gt 300 ] && { echo "serve did not start"; docker logs monedula-tables-serve; exit 1; }
  sleep 1
done

docker run --rm --network host --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$here":/check:ro -v "$work":/work \
  python:3.12 sh -c "pip install -q --user 'pyiceberg[pyarrow]' duckdb >/dev/null 2>&1 && python /check/check.py /work/expected.json $clients"
