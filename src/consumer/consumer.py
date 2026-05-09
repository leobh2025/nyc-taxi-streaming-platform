import json
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd
from kafka import KafkaConsumer


TOPIC_NAME = "taxi-rides"
BOOTSTRAP_SERVERS = "localhost:9092"
BRONZE_PATH = "data/lake/bronze/taxi_rides"
BATCH_SIZE = 100


def create_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="taxi-rides-bronze-consumer",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        key_deserializer=lambda key: key.decode("utf-8") if key else None,
    )


def write_batch_to_parquet(events: list[dict]) -> None:
    if not events:
        return

    ingestion_date = datetime.now().strftime("%Y-%m-%d")
    output_path = Path(BRONZE_PATH) / f"ingestion_date={ingestion_date}"
    output_path.mkdir(parents=True, exist_ok=True)

    df = pd.DataFrame(events)

    df["ingestion_timestamp"] = datetime.now().isoformat()

    file_name = f"part-{uuid.uuid4()}.parquet"
    full_path = output_path / file_name

    df.to_parquet(
        full_path,
        engine="pyarrow",
        index=False,
    )

    print(f"[CONSUMER] Batch salvo: {full_path} | registros={len(df)}")


def consume_events() -> None:
    consumer = create_consumer()

    buffer = []

    print("[CONSUMER] Aguardando eventos...")

    try:
        for message in consumer:
            event = message.value
            buffer.append(event)

            print(f"[CONSUMER] Evento recebido | key={message.key}")

            if len(buffer) >= BATCH_SIZE:
                write_batch_to_parquet(buffer)
                buffer = []

    except KeyboardInterrupt:
        print("[CONSUMER] Encerrando consumer...")

        if buffer:
            write_batch_to_parquet(buffer)

    finally:
        consumer.close()
        print("[CONSUMER] Finalizado.")


if __name__ == "__main__":
    consume_events()