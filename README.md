# BigDataFlink
Анализ больших данных - лабораторная работа №3 - Streaming processing с помощью Flink

Одним из самых популярных фреймворков для работы со streaming processing является Apache Flink. Apache Flink - мощный фреймворк, который предлагает широкий набор функциональности для простого написания streaming processing.

Что необходимо сделать? 

Необходимо реализовать потоковую обработку данных с помощью Flink, который читает топик Kafka, трансформирует данные в режиме streaming в модель звезда и пишет результат в PostgreSQL. Данные в Kafka-топиках хранятся в формате json. Данные в топик kafka нужно отправлять самостоятельно, эмулируя источник данных.

Какие данные отправляются в Kafka?
 - Каждое сообщение в Kafka-топике - это строчка из csv файлов, преобразованная в формат json.

Какие данные отправляются в PostgreSQL?
 - Трансформированные данные в модель данных звезда.

![Лабораторная работа №3](https://github.com/user-attachments/assets/d3c1544d-3fe6-4c15-b673-9aa5d27dbd76)


Алгоритм:

1. Клонируете к себе этот репозиторий.
2. Устанавливаете инструмент для работы с запросами SQL (рекомендую DBeaver).
3. Устанавливаете базу данных PostgreSQL (рекомендую установку через docker).
4. Устанавливаете Apache Flink (рекомендую установку через Docker).
5. Устанавливаете Apache Kafka (рекомендую установку через Docker).
6. Скачиваете файлы с исходными данными mock_data( * ).csv, где ( * ) номера файлов. Всего 10 файлов, каждый по 1000 строк.
7. Реализуете приложение, которое каждую строчку из исходных csv-файлов преобразует в json и отправляет в виде сообщения в Kafka-топик.
8. Реализуете приложение на Flink, которое читает Kafka-топик, преобразует данные в модель звезда и сохраняет в PostgreSQL в режиме streaming.
9. Проверяете конечные данные в PostgreSQL.
10. Отправляете работу на проверку лаборантам.

Что должно быть результатом работы?

1. Репозиторий, в котором есть исходные данные mock_data().csv, где () номера файлов. Всего 10 файлов, каждый по 1000 строк.
2. Файл docker-compose.yml с установкой PostgreSQL, Flink, Kafka и запуском приложения, которое из файлов mock_data(*).csv создает сообщения json в Kafka.
3. Инструкция, как запускать Flink-джобу и приложение для отправки данных в Kafka для проверки лабораторной работы.
4. Код Apache Flink для трансформации данных в режиме streaming.

---

# Решение

## Архитектура

```
 исходные данные/MOCK_DATA*.csv
            │  producer (Python, confluent-kafka): строка CSV -> JSON
            ▼
 Kafka topic `mock_data` (3 партиции, KRaft, без ZooKeeper)
            │  KafkaSource (Flink 1.20, DataStream API, Java 17)
            ▼
 JsonToStarRecord ── битые сообщения ──> side output INVALID (лог TaskManager)
            │  JSON -> 6 строк измерений + 1 строка факта
            ▼
 PostgresStarSink: UPSERT измерений (RETURNING суррогатного ключа) + INSERT факта,
            │      commit пачками и обязательно на каждом checkpoint
            ▼
 PostgreSQL `petshop`: модель «звезда»
```

Модель «звезда»:

```
                   dim_date
                      │
  dim_customer ── fact_sales ── dim_product
                  ╱   │   ╲
        dim_seller    │    dim_supplier
                  dim_store
```

| Таблица | Естественный ключ | Комментарий |
|---|---|---|
| `dim_customer`, `dim_seller`, `dim_store`, `dim_supplier` | `email` | суррогатный ключ — `IDENTITY` |
| `dim_product` | `product_hash` | sha256 от всех атрибутов товара (в источнике нет надёжного id товара) |
| `dim_date` | `date_key` = `YYYYMMDD` | день, месяц, квартал, год, день недели (ISO), признак выходного |
| `fact_sales` | `(source_file, source_id)` | меры `quantity`, `unit_price`, `total_price`; `loaded_at` — время загрузки |

Поля `id`, `sale_customer_id`, `sale_seller_id`, `sale_product_id` повторяются (1..1000) в каждом файле
и сущности не идентифицируют. Поэтому продюсер добавляет в каждое сообщение поле `source_file`,
и строку источника однозначно определяет пара `source_file + id`.

Пример сообщения в Kafka (ключ `MOCK_DATA (1).csv:1`):

```json
{"id": 1, "customer_first_name": "Conni", "customer_last_name": "Leydon", "customer_age": 63,
 "customer_email": "lswait0@amazon.com", "...": "...", "sale_date": "2/27/2021",
 "sale_quantity": 3, "sale_total_price": 83.32, "...": "...", "source_file": "MOCK_DATA (1).csv"}
```

### Гарантии доставки

* Sink коммитит буфер в PostgreSQL на каждом checkpoint (раз в 5 с), а `KafkaSource` хранит
  offset'ы в том же checkpoint: всё, что Flink считает обработанным, уже лежит в БД (at-least-once).
* Запись идемпотентна. Измерения пишутся через `INSERT ... ON CONFLICT (natural key) DO UPDATE ... RETURNING`,
  факт — через `INSERT ... ON CONFLICT (source_file, source_id) DO NOTHING`. Поэтому повторы после рестарта
  или повторный запуск продюсера не создают дублей, и итог такой же, как при exactly-once.
* Некорректное сообщение не роняет джобу, а уходит в side output `INVALID`.

## Структура репозитория

```
docker-compose.yml                PostgreSQL, Kafka, Flink (JobManager + TaskManager), отправка джобы, продюсер
исходные данные/MOCK_DATA*.csv    10 файлов по 1000 строк
producer/producer.py              эмулятор источника: CSV -> JSON -> Kafka
postgres/init/01_star_schema.sql  DDL модели «звезда» (выполняется при первом старте PostgreSQL)
flink-job/                        Flink-джоба (Maven, Java 17)
  src/main/java/ru/mai/bigdata/flink/
    StarSchemaJob.java            топология: KafkaSource -> трансформация -> sink
    StarRecordParser.java         JSON -> StarRecord (типизация, даты, хэш товара, dim_date)
    JsonToStarRecord.java         ProcessFunction + side output для битых сообщений
    model/*.java                  POJO измерений и факта
    sink/PostgresStarSink.java    запись в звезду (upsert измерений, insert факта)
  src/test/...                    unit-тесты парсера (запускаются при сборке образа)
  Dockerfile                      multi-stage: maven-сборка fat-jar -> образ flink:1.20.1-java17
  submit-job.sh                   отправка джобы в кластер
checks/checks.sql                 SQL-проверки результата
```

## Запуск

Нужен только Docker (Docker Desktop) с Docker Compose v2. Java и Maven локально не нужны:
джоба собирается внутри Docker.

### Всё одной командой

```bash
docker compose up -d --build
```

Что произойдёт:

1. стартуют `postgres` (создаются таблицы звезды), `kafka`, `jobmanager`, `taskmanager`;
2. `kafka-init` создаёт топик `mock_data` (3 партиции);
3. `flink-job` отправляет streaming-джобу в Flink и завершается (если джоба уже запущена, ничего не делает);
4. `producer` отправляет 10 000 JSON-сообщений в Kafka (пауза 5 мс между сообщениями, около минуты)
   и завершается.

Порты на хосте:

| Сервис | Адрес | Переменная для смены порта |
|---|---|---|
| Flink Web UI | http://localhost:8082 | `FLINK_UI_PORT` |
| PostgreSQL (БД `petshop`, `postgres`/`postgres`) | `localhost:5434` | `POSTGRES_PORT` |
| Kafka (с хоста) | `localhost:9094` | `KAFKA_EXTERNAL_PORT` |

Статус контейнеров и логи:

```bash
docker compose ps -a
```

```bash
docker logs bdf_producer
```

```bash
docker logs bdf_flink_job_submit
```

В Flink UI (http://localhost:8082) должна быть джоба `kafka-mock-data-to-postgres-star` в статусе `RUNNING`.

### Пошаговый запуск (джоба и продюсер вручную)

1. Инфраструктура:

   ```bash
   docker compose up -d --build postgres kafka kafka-init jobmanager taskmanager
   ```

2. Flink-джоба, любым из способов:

   ```bash
   docker compose up flink-job
   ```

   или напрямую через CLI Flink в контейнере JobManager:

   ```bash
   docker exec bdf_flink_jobmanager flink run -d -p 2 /opt/flink/jobs/flink-star-schema-job.jar
   ```

   или через Web UI: *Submit New Job* → загрузить `flink-star-schema-job.jar`
   (скопировать его из образа: `docker cp bdf_flink_jobmanager:/opt/flink/jobs/flink-star-schema-job.jar .`).

   Параметры джобы (аргументы `--имя значение` или переменные окружения):
   `--kafka.bootstrap` (`kafka:9092`), `--kafka.topic` (`mock_data`), `--kafka.group` (`flink-star-schema`),
   `--jdbc.url` (`jdbc:postgresql://postgres:5432/petshop`), `--jdbc.user`, `--jdbc.password`,
   `--sink.batch.size` (`200`), `--checkpoint.ms` (`5000`).

3. Продюсер (можно запускать повторно, дублей в PostgreSQL не появится):

   ```bash
   docker compose run --rm producer
   ```

   Без паузы между сообщениями:

   ```bash
   docker compose run --rm -e SEND_DELAY_MS=0 producer
   ```

> Джоба читает топик с закоммиченного offset'а группы `flink-star-schema`, а при первом запуске
> с начала топика, поэтому порядок шагов 2 и 3 не важен.

## Проверка результата

```bash
docker exec -i bdf_postgres psql -U postgres -d petshop < checks/checks.sql
```

В PowerShell: `Get-Content checks/checks.sql | docker exec -i bdf_postgres psql -U postgres -d petshop`.
Или откройте `checks/checks.sql` в DBeaver, подключившись к `localhost:5434`.

Ожидаемый результат:

* `fact_sales` — 10 000 строк, по 1000 на каждый файл;
* `dim_customer`, `dim_seller`, `dim_store`, `dim_supplier`, `dim_product` — по 10 000, `dim_date` — 364;
* дублей и «висячих» ключей нет;
* `sum(quantity) = 54623`, `sum(total_price) = 2529852.12`, что совпадает с исходными CSV;
* загрузка фактов растянута во времени (`loaded_at`): данные приходят потоком по мере отправки в Kafka.

Посмотреть сообщение в топике:

```bash
docker exec bdf_kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic mock_data --from-beginning --max-messages 1
```

Отставание (lag) consumer-группы Flink:

```bash
docker exec bdf_kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group flink-star-schema
```

> В Git Bash на Windows перед командами `docker exec ... /opt/...` выполните `export MSYS_NO_PATHCONV=1`,
> иначе Git Bash подменит пути внутри контейнера.

### Что проверено

* полный прогон: 10 000 сообщений → 10 000 фактов, контрольные суммы совпадают с CSV;
* повторная отправка всех 10 000 сообщений: число строк и суммы не изменились;
* `docker kill bdf_flink_taskmanager` посреди потока: джоба сама восстановилась с checkpoint,
  итог — ровно 10 000 фактов без потерь и дублей;
* сообщение с невалидным JSON попало в `INVALID` в логе TaskManager, джоба продолжила работу.

## Остановка

```bash
docker compose down
```

С удалением данных PostgreSQL и Kafka:

```bash
docker compose down -v
```
