"""Эмулятор источника данных: CSV -> JSON -> Kafka.

Каждая строка файлов MOCK_DATA*.csv превращается в одно JSON-сообщение и
отправляется в Kafka-топик. Чтобы поток был похож на "живой", между сообщениями
выдерживается пауза SEND_DELAY_MS.

Формат сообщения — все колонки CSV как есть (числовые колонки приводятся к
числам, пустые значения -> null) плюс служебное поле source_file — имя файла,
из которого взята строка (id повторяется 1..1000 в каждом файле, поэтому
уникально идентифицирует строку только пара source_file + id).

Ключ сообщения: "<source_file>:<id>".

Переменные окружения:
  KAFKA_BOOTSTRAP_SERVERS  адрес брокера            (по умолчанию kafka:9092)
  KAFKA_TOPIC              топик                    (по умолчанию mock_data)
  DATA_DIR                 каталог с CSV            (по умолчанию /data)
  FILE_GLOB                маска файлов             (по умолчанию MOCK_DATA*.csv)
  SEND_DELAY_MS            пауза между сообщениями  (по умолчанию 5)
"""

import csv
import glob
import json
import logging
import os
import sys
import time

from confluent_kafka import KafkaException, Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "mock_data")
DATA_DIR = os.getenv("DATA_DIR", "/data")
FILE_GLOB = os.getenv("FILE_GLOB", "MOCK_DATA*.csv")
SEND_DELAY_MS = float(os.getenv("SEND_DELAY_MS", "5"))

INT_COLUMNS = {
    "id", "customer_age", "product_quantity", "sale_customer_id", "sale_seller_id",
    "sale_product_id", "sale_quantity", "product_reviews",
}
FLOAT_COLUMNS = {"product_price", "sale_total_price", "product_weight", "product_rating"}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")


def convert(column: str, value: str):
    """Строка CSV -> JSON-значение: пустое -> null, числовые колонки -> числа."""
    if value is None or value.strip() == "":
        return None
    try:
        if column in INT_COLUMNS:
            return int(value)
        if column in FLOAT_COLUMNS:
            return float(value)
    except ValueError:
        log.warning("column %s: '%s' is not a number, sent as string", column, value)
    return value


def row_to_message(file_name: str, row: dict) -> dict:
    message = {column: convert(column, value) for column, value in row.items()}
    message["source_file"] = file_name
    return message


class DeliveryStats:
    def __init__(self) -> None:
        self.delivered = 0
        self.failed = 0

    def callback(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            log.error("delivery failed for key %s: %s", msg.key(), err)
        else:
            self.delivered += 1


def wait_for_kafka(producer: Producer, attempts: int = 60) -> None:
    for attempt in range(1, attempts + 1):
        try:
            metadata = producer.list_topics(timeout=5)
            if TOPIC in metadata.topics and metadata.topics[TOPIC].error is None:
                partitions = len(metadata.topics[TOPIC].partitions)
                log.info("kafka is ready, topic '%s' has %d partition(s)", TOPIC, partitions)
                return
            log.info("topic '%s' not found yet (attempt %d)", TOPIC, attempt)
        except KafkaException as exc:
            log.info("kafka is not ready yet (attempt %d): %s", attempt, exc)
        time.sleep(2)
    raise SystemExit(f"Kafka topic '{TOPIC}' is not available at {BOOTSTRAP}")


def main() -> int:
    files = sorted(glob.glob(os.path.join(DATA_DIR, FILE_GLOB)))
    if not files:
        log.error("no files matching %s in %s", FILE_GLOB, DATA_DIR)
        return 1
    log.info("files to send: %s", [os.path.basename(f) for f in files])

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "mock-data-producer",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        "compression.type": "lz4",
    })
    wait_for_kafka(producer)

    stats = DeliveryStats()
    sent = 0
    started = time.monotonic()
    for path in files:
        file_name = os.path.basename(path)
        file_rows = 0
        # newline="" обязателен: в product_description есть переводы строк внутри кавычек
        with open(path, encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                message = row_to_message(file_name, row)
                key = f"{file_name}:{message['id']}"
                while True:
                    try:
                        producer.produce(
                            TOPIC,
                            key=key.encode("utf-8"),
                            value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
                            on_delivery=stats.callback,
                        )
                        break
                    except BufferError:
                        producer.poll(0.5)  # локальная очередь заполнена — ждём доставки
                producer.poll(0)
                sent += 1
                file_rows += 1
                if SEND_DELAY_MS > 0:
                    time.sleep(SEND_DELAY_MS / 1000)
        log.info("%s: %d messages queued (total %d)", file_name, file_rows, sent)

    remaining = producer.flush(60)
    elapsed = time.monotonic() - started
    log.info("done in %.1fs: sent=%d delivered=%d failed=%d not_flushed=%d",
             elapsed, sent, stats.delivered, stats.failed, remaining)
    return 0 if stats.failed == 0 and remaining == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
