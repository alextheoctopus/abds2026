"""Create the six per-shard Kafka topics, safe to run more than once."""
import subprocess
import time

COMPOSE = ['docker', 'compose', '--env-file', '.env.local', '--profile', 'streaming']
BROKER = 'energosbyt_kafka:29092'
TOPICS = [f'{kind}_shard{shard}' for kind in ('gauges', 'payments') for shard in range(1, 4)]


def kafka(*args, check=True):
    return subprocess.run(COMPOSE + ['exec', '-T', 'energosbyt_kafka', 'kafka-topics',
                                    '--bootstrap-server', BROKER, *args],
                          capture_output=True, text=True, check=check)


def main():
    for attempt in range(60):
        result = kafka('--list', check=False)
        if result.returncode == 0:
            break
        time.sleep(2)
    else:
        raise SystemExit('Kafka broker is not ready: ' + result.stderr[-500:])

    for topic in TOPICS:
        existing = kafka('--describe', '--topic', topic, check=False)
        if existing.returncode == 0:
            print(f'Exists: {topic}', flush=True)
            continue
        created = kafka('--create', '--if-not-exists', '--topic', topic,
                        '--partitions', '1', '--replication-factor', '1', check=False)
        if created.returncode != 0:
            raise SystemExit(f'Failed to create {topic}: {created.stderr}')
        print(f'Created: {topic}', flush=True)


if __name__ == '__main__':
    main()
