import argparse
import subprocess
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def run_sql(sql_file: Path, service: str) -> None:
    if not sql_file.is_file():
        raise FileNotFoundError(f"SQL file not found: {sql_file}")
    command = [
        "docker", "compose", "--env-file", ".env.local", "exec", "-T",
        service, "clickhouse-client", "--database", "energosbyt", "--multiquery",
    ]
    print(f"Executing {sql_file.name} on {service}", flush=True)
    with sql_file.open("rb") as stream:
        subprocess.run(command, stdin=stream, cwd=PROJECT_ROOT, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("sql_file", type=Path)
    parser.add_argument("--service", default="energosbyt_ch1")
    args = parser.parse_args()
    run_sql((PROJECT_ROOT / args.sql_file).resolve(), args.service)
