from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "--env-file", ".env.local"]
BROKER = "energosbyt_kafka:29092"
TABLES = (
    "dim_realty", "dim_gauges", "dim_tariffs", "dim_users",
    "fact_gauge_bindings", "fact_meter_readings",
    "fact_invoice", "fact_payments",
    "mart_billing", "bad_payments",
)
TOPICS = [f"{kind}_shard{n}" for kind in ("gauges", "payments") for n in (1, 2, 3)]
GROUPS = [f"clickhouse_{kind}_shard{n}" for kind in ("gauges", "payments") for n in (1, 2, 3)]


def run(args: list[str], *, required: bool = True, timeout: int = 180):
    print("$", " ".join(args), flush=True)
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    if result.stdout.strip():
        print(result.stdout.strip(), flush=True)
    if result.returncode and required:
        print(result.stderr.strip(), file=sys.stderr, flush=True)
        raise RuntimeError(f"Command failed with code {result.returncode}")
    return result


def ch(sql: str, *, host: str = "energosbyt_ch1"):
    return run(COMPOSE + ["exec", "-T", host, "clickhouse-client", "--query", sql], timeout=240)


def kafka(tool: str, *args: str, required: bool = True):
    return run(COMPOSE + ["exec", "-T", "energosbyt_kafka", tool,
                          "--bootstrap-server", BROKER, *args], required=required)


def main():
    print("Teardown LAB=2: dropping streams, tables, topics and lab Keeper znodes.", flush=True)
    run(COMPOSE + ["--profile", "streaming", "stop", "energosbyt_streamer"], required=False)

    for node, shard in (("energosbyt_ch1", 1), ("energosbyt_ch3", 2), ("energosbyt_ch5", 3)):
        for stream, target in (("gauge_readings", "meter_readings"), ("payments", "payments")):
            ch(f"DROP VIEW IF EXISTS energosbyt.mv_kafka_to_{target}_shard{shard} SYNC", host=node)
            ch(f"DROP TABLE IF EXISTS energosbyt.kafka_{stream}_shard{shard} SYNC", host=node)

    for table in TABLES:
        ch(f"DROP TABLE IF EXISTS energosbyt.{table}_dist ON CLUSTER energosbyt SYNC")
    for table in TABLES:
        ch(f"DROP TABLE IF EXISTS energosbyt.{table} ON CLUSTER energosbyt SYNC")

    for group in GROUPS:
        result = kafka("kafka-consumer-groups", "--delete", "--group", group, required=False)
        if result.returncode:
            print(f"Consumer group {group}: may be absent ({result.stderr.strip()[-180:]})", flush=True)

    for topic in TOPICS:
        result = kafka("kafka-topics", "--delete", "--if-exists", "--topic", topic, required=False)
        if result.returncode:
            raise RuntimeError(f"Cannot delete Kafka topic {topic}: {result.stderr.strip()}")

    result = ch("SELECT count() FROM clusterAllReplicas('energosbyt', system.tables) "
                "WHERE database = 'energosbyt' AND (name LIKE '%_dist' OR name IN ("
                + ",".join("'" + name + "'" for name in TABLES) + "))")
    remaining = result.stdout.strip().splitlines()[-1]
    if remaining != "0":
        raise RuntimeError(f"{remaining} tables remain on replicas; skipping Keeper cleanup")

    for path in ("/clickhouse/tables",):
        result = run(COMPOSE + ["exec", "-T", "energosbyt_keeper1", "clickhouse-keeper-client",
                                "--host", "127.0.0.1", "--port", "9181", "-q", f"rmr {path}"],
                     required=False, timeout=120)
        if result.returncode:
            print(f"Keeper path {path} may already be absent: {result.stderr.strip()[-200:]}", flush=True)

    print("Teardown complete. You can run make setup again.", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        raise SystemExit(f"Teardown failed: {exc}") from exc
