import json
import time
import argparse
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer


TOPIC_NAME = "taxi-rides"
BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_FILE_PATH = "data/raw/train_sample.csv"


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
    )


def normalize_event(row: dict) -> dict:
    return {
        "key": row.get("key"),
        "fare_amount": float(row.get("fare_amount", 0)),
        "pickup_datetime": row.get("pickup_datetime"),
        "pickup_longitude": float(row.get("pickup_longitude", 0)),
        "pickup_latitude": float(row.get("pickup_latitude", 0)),
        "dropoff_longitude": float(row.get("dropoff_longitude", 0)),
        "dropoff_latitude": float(row.get("dropoff_latitude", 0)),
        "passenger_count": int(row.get("passenger_count", 0)),
    }


def publish_events(file_path: str, limit: int, delay: float) -> None:
    path = Path(file_path)

    if not path.exists():
        raise FileNotFoundError(f"Arquivo não encontrado: {file_path}")

    producer = create_producer()

    df = pd.read_csv(file_path, nrows=limit)

    total_sent = 0

    for _, row in df.iterrows():
        event = normalize_event(row.to_dict())

        producer.send(
            TOPIC_NAME,
            key=event["key"],
            value=event,
        )

        total_sent += 1

        print(f"[PRODUCER] Evento enviado: {total_sent} | key={event['key']}")

        if delay > 0:
            time.sleep(delay)

    producer.flush()
    producer.close()

    print(f"[PRODUCER] Finalizado. Total enviado: {total_sent}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NYC Taxi Kafka Producer")

    parser.add_argument(
        "--file",
        default=DEFAULT_FILE_PATH,
        help="Caminho do arquivo CSV de entrada",
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=1000,
        help="Quantidade de eventos para publicar",
    )

    parser.add_argument(
        "--delay",
        type=float,
        default=0.01,
        help="Intervalo em segundos entre eventos",
    )

    args = parser.parse_args()

    publish_events(
        file_path=args.file,
        limit=args.limit,
        delay=args.delay,
    )