import csv
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
COMPOSE = ["docker", "compose", "--env-file", ".env.local"]

# Lab 2: readings and payments are consumed from Kafka, not CSV.
TABLE_COLUMNS = {
    "dim_realty": ["id", "address", "square", "type", "number", "rooms", "floor", "porch", "created_at"],
    "dim_gauges": ["id", "name", "country", "created_at"],
    "dim_tariffs": ["id", "name", "price_day_kwph", "price_night_kwph", "valid_from", "valid_to", "created_at", "updated_at"],
    "dim_users": ["id", "fio", "phone", "phone_prev", "created_at", "updated_at"],
    "fact_gauge_bindings": ["gauge_id", "realty_id", "created_at", "sign", "version"],
    "fact_invoice": ["realty_id", "user_id", "tariff_id", "gauge_id", "day_kw", "night_kw", "price", "deadline", "created_at"],
}


def execute(query: str, source: Path | None = None) -> None:
    command = COMPOSE + [
        "exec", "-T", "energosbyt_ch1", "clickhouse-client",
        "--database", "energosbyt", "--query", query,
    ]
    if source is None:
        subprocess.run(command, cwd=ROOT, check=True)
    else:
        with source.open("rb") as stream:
            subprocess.run(command, cwd=ROOT, stdin=stream, check=True)


def validate_inputs() -> None:
    for table, columns in TABLE_COLUMNS.items():
        path = DATA_DIR / f"{table}.csv"
        if not path.is_file() or path.stat().st_size == 0:
            raise FileNotFoundError(f"Missing/empty CSV: {path}. Run make gen first.")
        with path.open("r", encoding="utf-8-sig", newline="") as stream:
            header = next(csv.reader(stream), [])
        if header != columns:
            raise ValueError(f"Wrong CSV header in {path.name}: expected {columns}, got {header}")


def main() -> None:
    validate_inputs()
    start = time.perf_counter()
    execute("SELECT 1")
    for table in TABLE_COLUMNS:
        print(f"Clearing {table} on all cluster nodes...", flush=True)
        execute(f"TRUNCATE TABLE energosbyt.{table} ON CLUSTER energosbyt SYNC")

    for table in TABLE_COLUMNS:
        path = DATA_DIR / f"{table}.csv"
        print(f"Loading {table}_dist ({path.stat().st_size / 1024**2:.1f} MiB)...", flush=True)
        execute(
            f"INSERT INTO energosbyt.{table}_dist SETTINGS insert_distributed_sync=0 FORMAT CSVWithNames",
            source=path,
        )
    deadline = time.monotonic() + 180
    while True:
        command = COMPOSE + [
            "exec", "-T", "energosbyt_ch1", "clickhouse-client", "--database", "energosbyt",
            "--query", "SELECT coalesce(sum(data_files), 0) FROM system.distribution_queue",
        ]
        result = subprocess.run(command, cwd=ROOT, check=True, capture_output=True, text=True, timeout=30)
        pending = int(result.stdout.strip())
        if pending == 0:
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Distributed insert queue did not drain; {pending} files remain")
        print(f"Waiting for Distributed queue: {pending} files", flush=True)
        time.sleep(3)

    print(f"Loaded six datasets; Distributed queue empty in {time.perf_counter() - start:.1f}s", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TimeoutError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Load failed: {error}") from error
