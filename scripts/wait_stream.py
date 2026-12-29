
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXEC = ["docker", "compose", "--env-file", ".env.local", "exec", "-T"]
TOPICS = {f"{kind}_shard{i}" for kind in ("gauges", "payments") for i in (1, 2, 3)}
TIMEOUT = 120


def pending_topics(output: str) -> list[str]:
    ready = set()
    for line in output.splitlines():
        fields = line.split()
        if len(fields) < 6:
            continue
        group, topic, partition, current, end, lag = fields[:6]
        if topic not in TOPICS or group != f"clickhouse_{topic}" or partition != "0":
            continue
        if (end == "0" and current == "-") or (end.isdigit() and current == end and lag == "0"):
            ready.add(topic)
    return sorted(TOPICS - ready)


def wait_for_kafka() -> None:
    command = EXEC + [
        "energosbyt_kafka", "kafka-consumer-groups",
        "--bootstrap-server", "energosbyt_kafka:29092", "--describe", "--all-groups",
    ]
    deadline = time.monotonic() + TIMEOUT
    last = ""
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            result = subprocess.run(
                command, cwd=ROOT, capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=min(remaining, 30),
            )
        except subprocess.TimeoutExpired:
            last = "Kafka consumer group query timed out"
        else:
            if result.returncode:
                last = (result.stderr or result.stdout).strip()[-600:]
            else:
                pending = pending_topics(result.stdout)
                if not pending:
                    print("All six ClickHouse consumer groups caught up.", flush=True)
                    return
                last = "Pending or missing topics: " + ", ".join(pending)
        print(last, flush=True)
        time.sleep(min(2, max(0, deadline - time.monotonic())))
    raise SystemExit(f"Kafka did not drain within {TIMEOUT}s. {last}")


def main() -> None:
    wait_for_kafka()
    sql = (
        "SYSTEM SYNC REPLICA energosbyt.fact_meter_readings LIGHTWEIGHT; "
        "SYSTEM SYNC REPLICA energosbyt.fact_payments LIGHTWEIGHT;"
    )
    for node in ("energosbyt_ch2", "energosbyt_ch4", "energosbyt_ch6"):
        print(f"Syncing {node}...", flush=True)
        subprocess.run(
            EXEC + [node, "clickhouse-client", "--multiquery", "--query", sql],
            cwd=ROOT, check=True, timeout=60,
        )
    print("Stream replicas synchronized.", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, subprocess.SubprocessError) as exc:
        raise SystemExit(f"Stream readiness check failed: {exc}") from exc
