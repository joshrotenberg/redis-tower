#!/usr/bin/env bash
# M5: run one scenario from stock Python and Go stubs and diff the transcripts.
#
#   grpc/clients/run.sh
#
# Starts a throwaway redis-server and the sidecar on free ports, generates the
# stubs into git-ignored directories, runs both clients, and exits non-zero if
# anything fails or the two transcripts differ.
#
# Needs on PATH: redis-server, redis-cli, cargo, python3 (with venv), go.
# protoc is not needed: grpcio-tools carries one, and it drives the Go plugins
# too.
set -euo pipefail

# Pinned tools. Python packages are pinned in python/requirements.txt and Go
# libraries in go/go.mod.
PROTOC_GEN_GO_VERSION=v1.36.11
PROTOC_GEN_GO_GRPC_VERSION=v1.6.0
GO_IMPORT_PATH=redistower.example/clients/go/gen/redistower/v1

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
grpc_dir=$(dirname "$here")
proto_dir=$grpc_dir/proto
out=$here/out
py=$here/python/.venv/bin/python

# Use the Go toolchain that is installed; never download another one.
export GOTOOLCHAIN=local
export GOBIN=$here/go/.bin

redis_pid=
sidecar_pid=
cleanup() {
    status=$?
    [ -n "$sidecar_pid" ] && kill "$sidecar_pid" 2>/dev/null || true
    [ -n "$redis_pid" ] && kill "$redis_pid" 2>/dev/null || true
    wait 2>/dev/null || true
    if [ "$status" -ne 0 ]; then
        echo "run.sh: FAILED (exit $status); logs are in $out" >&2
    fi
    exit "$status"
}
trap cleanup EXIT

step() { echo "==> $*" >&2; }

free_port() {
    python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

rm -rf "$out"
mkdir -p "$out"

step "building the sidecar"
(cd "$grpc_dir" && cargo build --quiet --bin redis-tower-grpc)
sidecar_bin=$(cd "$grpc_dir" && cargo metadata --format-version 1 --no-deps |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')/debug/redis-tower-grpc

step "installing the Python toolchain"
[ -x "$py" ] || python3 -m venv "$here/python/.venv"
"$py" -m pip install --quiet --disable-pip-version-check -r "$here/python/requirements.txt"

step "installing the Go plugins"
go install "google.golang.org/protobuf/cmd/protoc-gen-go@$PROTOC_GEN_GO_VERSION"
go install "google.golang.org/grpc/cmd/protoc-gen-go-grpc@$PROTOC_GEN_GO_GRPC_VERSION"

step "generating stubs"
protos=("$proto_dir"/redistower/v1/*.proto)
rm -rf "$here/python/gen" "$here/go/gen"
mkdir -p "$here/python/gen" "$here/go/gen"
"$py" -m grpc_tools.protoc -I"$proto_dir" \
    --python_out="$here/python/gen" \
    --grpc_python_out="$here/python/gen" \
    "${protos[@]}"
# The protos carry no go_package option, so every file needs an M mapping,
# once for each plugin.
go_opts=()
for proto in "${protos[@]}"; do
    name=redistower/v1/$(basename "$proto")
    go_opts+=("--go_opt=M$name=$GO_IMPORT_PATH;redistowerv1")
    go_opts+=("--go-grpc_opt=M$name=$GO_IMPORT_PATH;redistowerv1")
done
"$py" -m grpc_tools.protoc -I"$proto_dir" \
    --plugin=protoc-gen-go="$GOBIN/protoc-gen-go" \
    --plugin=protoc-gen-go-grpc="$GOBIN/protoc-gen-go-grpc" \
    --go_out="$here/go/gen" --go_opt=paths=source_relative \
    --go-grpc_out="$here/go/gen" --go-grpc_opt=paths=source_relative \
    "${go_opts[@]}" "${protos[@]}"

step "building the Go client"
(cd "$here/go" && go build -mod=readonly -o "$GOBIN/scenario" .)

redis_port=$(free_port)
grpc_port=$(free_port)

step "starting redis-server on port $redis_port"
redis-server --port "$redis_port" --bind 127.0.0.1 --save '' --appendonly no \
    >"$out/redis.log" 2>&1 &
redis_pid=$!
for _ in $(seq 50); do
    redis-cli -p "$redis_port" ping >/dev/null 2>&1 && break
    sleep 0.1
done
redis-cli -p "$redis_port" ping >/dev/null

step "starting the sidecar on port $grpc_port"
REDIS_URL=redis://127.0.0.1:$redis_port GRPC_LISTEN=127.0.0.1:$grpc_port \
    "$sidecar_bin" >"$out/sidecar.log" 2>&1 &
sidecar_pid=$!
for _ in $(seq 50); do
    grep -q listening "$out/sidecar.log" && break
    kill -0 "$sidecar_pid" 2>/dev/null || { cat "$out/sidecar.log" >&2; exit 1; }
    sleep 0.1
done
grep -q listening "$out/sidecar.log"

export GRPC_TARGET=127.0.0.1:$grpc_port

step "running the Python client"
PYTHONPATH=$here/python/gen "$py" "$here/python/scenario.py" >"$out/python.txt"

step "running the Go client"
"$GOBIN/scenario" >"$out/go.txt"

step "comparing transcripts"
diff -u "$out/python.txt" "$out/go.txt"
# A transcript that is identical but wrong is still a failure.
diff -u "$here/expected.txt" "$out/python.txt"

echo "run.sh: OK, $(wc -l <"$out/go.txt" | tr -d ' ') identical lines from Python and Go"
