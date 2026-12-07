import csv
import json
import os
import random
import signal
import time
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

from confluent_kafka import Producer

START = date(2023, 11, 1)
END = date(2026, 10, 31)
REPLACEMENT_DATE = date(2025, 5, 1)
OBJECTS = 1000
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "energosbyt_kafka:29092")
STOP = False


def stop(*_args):
    global STOP
    STOP = True


def topic(prefix: str, realty_id: int) -> str:
    return f"{prefix}_shard{(realty_id - 1) % 3 + 1}"


def payment_events():
    filename = DATA_DIR / "fact_invoice.csv"
    if not filename.is_file():
        raise FileNotFoundError(f"{filename} missing: run make gen before streamer-start")
    events = defaultdict(list)
    with filename.open(encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            rid = int(row["realty_id"])
            price = int(row["price"])
            deadline = date.fromisoformat(row["deadline"])
            if (rid + deadline.month + deadline.year) % 10 == 0:
                continue
            pay_date = deadline - timedelta(days=5)
            if pay_date < START:
                pay_date = START
            if pay_date > END:
                pay_date = END
            pieces = [price]
            if (rid + deadline.month) % 9 == 0:
                pieces = [price // 2, price - price // 2]
            elif (rid + deadline.month) % 13 == 0:
                pieces = [price * 7 // 10]
            for k, amount in enumerate(pieces):
                events[pay_date].append({
                    "realty_id": rid,
                    "user_id": int(row["user_id"]),
                    "price": amount,
                    "invoice_deadline": row["deadline"],
                    "created_at": f"{pay_date.isoformat()} {12 + k:02d}:00:00",
                })
    return events


def publish(producer, topic_name, data):
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    while not STOP:
        try:
            producer.produce(topic_name, value=payload)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.2)
    return


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    payments = payment_events()
    earliest_pay_day = min(payments)
    if earliest_pay_day > START:
        moved = set()
        rest = []
        for pay in payments[earliest_pay_day]:
            shard = (pay["realty_id"] - 1) % 3
            if shard not in moved:
                pay["created_at"] = f"{START.isoformat()} 12:00:00"
                payments[START].append(pay)
                moved.add(shard)
            else:
                rest.append(pay)
        payments[earliest_pay_day] = rest
    producer = Producer({
        "bootstrap.servers": KAFKA,
        "client.id": "energosbyt-streamer",
        "linger.ms": 25,
        "batch.num.messages": 10000,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 100000,
        "message.timeout.ms": 120000,
    })
    rng = random.Random(42)
    payments_by_realty = defaultdict(lambda: defaultdict(list))
    for payment_day, events in payments.items():
        for event in events:
            payments_by_realty[event["realty_id"]][payment_day].append(event)

    sent = 0
    for rid in range(1, OBJECTS + 1):
        if STOP:
            break
        day_count = 0
        night_count = 0
        day = START
        while day <= END and not STOP:
            iso = day.isoformat()
            if rid % 10 == 0 and day == REPLACEMENT_DATE:
                day_count = 0
                night_count = 0
            day_count += rng.randint(1, 9)
            night_count += rng.randint(0, 4)
            gauge = 1000 + rid // 10 if rid % 10 == 0 and day >= REPLACEMENT_DATE else rid
            reading = {
                "realty_id": rid,
                "user_id": rid,
                "tariff_id": 1,
                "gauge_id": gauge,
                "reading_date": iso,
                "day_kw": day_count,
                "night_kw": night_count,
                "created_at": f"{iso} 10:00:00",
            }
            if rng.random() < 0.03:
                original = dict(reading)
                original["day_kw"] += 2
                original["night_kw"] += 1
                publish(producer, topic("gauges", rid), original)
                reading["created_at"] = f"{iso} 12:00:00"
                sent += 1
            publish(producer, topic("gauges", rid), reading)
            sent += 1
            for pay in payments_by_realty[rid].get(day, []):
                publish(producer, topic("payments", rid), pay)
                sent += 1
            producer.poll(0)
            day += timedelta(days=1)
        if rid % 100 == 0 or rid == 1:
            print(f"streamed realty {rid}: sent ~{sent} messages", flush=True)
    remaining = producer.flush(120)
    if remaining:
        raise RuntimeError(f"{remaining} Kafka messages not delivered")
    print(f"Finished: {sent} messages, stopped={STOP}", flush=True)


if __name__ == "__main__":
    main()
