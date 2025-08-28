#!/usr/bin/env bash
set -euo pipefail

echo "=== Starting Comprehensive Load Testing ==="

ROOT="$(cd "$(dirname "$0")" && pwd)"

for P in 9100 9102 9103; do
  if lsof -i :$P >/dev/null 2>&1; then
    echo "Port :$P in use. Killing..."
    lsof -ti :$P | xargs -r kill -9 || true
    sleep 1
  fi
done

echo "Starting REST backend..."
pushd "$ROOT/backend" >/dev/null
go run . &
REST_PID=$!
popd >/dev/null

echo "Starting gRPC backend..."
pushd "$ROOT/backend-grpc/server" >/dev/null
go run . &
GRPC_PID=$!
popd >/dev/null

echo "Starting WebSocket backend..."
pushd "$ROOT/backend-websocket/server" >/dev/null
go run . &
WS_PID=$!
popd >/dev/null

# Tunggu service siap
sleep 6

echo "Running gRPC load test..."
pushd "$ROOT/backend-grpc/client" >/dev/null
go run grpc_client.go
popd >/dev/null

echo "Running WebSocket load test..."
pushd "$ROOT/backend-websocket/client" >/dev/null
go run websocket_client.go
popd >/dev/null

echo "Stopping backends..."
kill $REST_PID $GRPC_PID $WS_PID 2>/dev/null || true

echo "=== All tests completed ==="
echo "Open Grafana: http://localhost:3000"
echo "Username: admin, Password: admin123"