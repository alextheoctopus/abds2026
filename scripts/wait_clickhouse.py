import base64
import time
from pathlib import Path
from urllib.request import Request, urlopen
import socket

ROOT = Path(__file__).resolve().parent.parent

config = {}
for line in (ROOT / ".env.local").read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        key, value = line.split("=", 1)
        config[key] = value

host = socket.gethostbyname(config["CLICKHOUSE_HOST"])
port = config["CLICKHOUSE_HTTP_PORT"]
user = config["CLICKHOUSE_USER"]
password = config["CLICKHOUSE_PASSWORD"]

url = f"http://{host}:{port}/?query=SELECT%201"
credentials = base64.b64encode(
    f"{user}:{password}".encode()
).decode()

request = Request(
    url,
    headers={"Authorization": f"Basic {credentials}"}
)

for attempt in range(60):
    try:
        with urlopen(request, timeout=2) as response:
            if response.status == 200:
                print("ClickHouse is ready!")
                break
    except Exception:
        pass

    time.sleep(1)
else:
    raise SystemExit("ERROR: ClickHouse is unavailable")


import subprocess

last_error = ""

for attempt in range(40):
    try:
        result = subprocess.run(
            [
                "docker", "compose", "--env-file", ".env.local",
                "exec", "-T", "energosbyt_ch1",
                "clickhouse-client",
                "--connect_timeout=10",   # Увеличено с 3
                "--receive_timeout=10",   # Увеличено с 3
                "--query",
                # Убран SETTINGS max_execution_time=3
                "SELECT name FROM system.zookeeper WHERE path = '/' LIMIT 1"
            ],
            capture_output=True,
            text=True,
            timeout=15  # Увеличен общий таймаут subprocess
        )

        if result.returncode == 0:
            print("Keeper is ready!", flush=True)
            break

        last_error = result.stderr.strip()

    except subprocess.TimeoutExpired:
        last_error = "Keeper check timed out"

    if attempt % 5 == 0:
        print(f"Waiting for Keeper: {last_error}", flush=True)

    time.sleep(2)
else:
    raise SystemExit(f"ERROR: Keeper is unavailable: {last_error}")
