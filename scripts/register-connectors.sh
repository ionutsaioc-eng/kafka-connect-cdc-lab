#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONNECTORS_DIR="${CONNECTORS_DIR:-$ROOT/connectors}"

python3 - <<'PY' "$CONNECT_URL" "$CONNECTORS_DIR"
import json, sys, time, urllib.error, urllib.request
from pathlib import Path

connect_url, connectors_dir = sys.argv[1], Path(sys.argv[2])

print(f"Waiting for Kafka Connect at {connect_url} ...")
for i in range(90):
    try:
        with urllib.request.urlopen(connect_url + "/", timeout=3) as resp:
            if resp.status == 200:
                print("Connect is up.")
                break
    except Exception:
        pass
    if i == 89:
        raise SystemExit(
            "Timed out waiting for Connect. Check: docker compose logs kafka-connect"
        )
    time.sleep(5)


def request(method: str, url: str, data=None):
    body = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(
        url,
        data=body,
        method=method,
        headers={"Content-Type": "application/json"} if body is not None else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def register(path: Path):
    payload = json.loads(path.read_text())
    name = payload["name"]
    print(f"Registering {name} ...")
    request("DELETE", f"{connect_url}/connectors/{name}")
    status, body = request("POST", f"{connect_url}/connectors", payload)
    if status not in (200, 201):
        raise SystemExit(f"Failed to register {name}: HTTP {status}\n{body}")
    print(body)


# Drop older dual-table demo connector if present
request("DELETE", f"{connect_url}/connectors/postgres-sink-copy-connector")

register(connectors_dir / "mysql-source.json")
time.sleep(5)
register(connectors_dir / "postgres-sink.json")

print("\nStatus:")
for name in ("mysql-source-connector", "postgres-sink-connector"):
    status, body = request("GET", f"{connect_url}/connectors/{name}/status")
    print(json.dumps(json.loads(body), indent=2))
PY
