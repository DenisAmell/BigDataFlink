-- =====================================================================
-- Модель "звезда" в PostgreSQL. Скрипт выполняется автоматически при первом
-- старте контейнера postgres (docker-entrypoint-initdb.d).
--
-- Таблицы наполняет Flink-джоба в режиме streaming:
--   * измерения — UPSERT по естественному ключу (INSERT ... ON CONFLICT ... RETURNING),
--     суррогатный ключ генерирует PostgreSQL (IDENTITY), атрибуты — SCD type 1;
--   * факт — INSERT ... ON CONFLICT (source_file, source_id) DO NOTHING, поэтому
--     повторная обработка сообщений (рестарт джобы, повторный запуск продюсера)
--     не создаёт дублей.
--
--                    dim_date
--                       |
--   dim_customer --- fact_sales --- dim_product
--                    /  |   \
--          dim_seller   |    dim_supplier
--                   dim_store
-- =====================================================================

CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INTEGER PRIMARY KEY,        -- YYYYMMDD
    full_date    DATE    NOT NULL UNIQUE,
    day          INTEGER NOT NULL,
    month        INTEGER NOT NULL,
    month_name   TEXT    NOT NULL,
    quarter      INTEGER NOT NULL,
    year         INTEGER NOT NULL,
    day_of_week  INTEGER NOT NULL,           -- ISO: 1 = понедельник ... 7 = воскресенье
    is_weekend   BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email        TEXT NOT NULL UNIQUE,       -- естественный ключ
    first_name   TEXT,
    last_name    TEXT,
    age          INTEGER,
    country      TEXT,
    postal_code  TEXT,
    pet_type     TEXT,
    pet_name     TEXT,
    pet_breed    TEXT
);

CREATE TABLE IF NOT EXISTS dim_seller (
    seller_key   INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email        TEXT NOT NULL UNIQUE,
    first_name   TEXT,
    last_name    TEXT,
    country      TEXT,
    postal_code  TEXT
);

CREATE TABLE IF NOT EXISTS dim_store (
    store_key    INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email        TEXT NOT NULL UNIQUE,
    store_name   TEXT,
    location     TEXT,
    city         TEXT,
    state        TEXT,
    country      TEXT,
    phone        TEXT
);

CREATE TABLE IF NOT EXISTS dim_supplier (
    supplier_key  INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email         TEXT NOT NULL UNIQUE,
    supplier_name TEXT,
    contact_name  TEXT,
    phone         TEXT,
    address       TEXT,
    city          TEXT,
    country       TEXT
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_key    INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_hash   TEXT NOT NULL UNIQUE,     -- sha256 от полного набора атрибутов товара
    product_name   TEXT,
    category       TEXT,
    pet_category   TEXT,
    brand          TEXT,
    color          TEXT,
    size           TEXT,
    material       TEXT,
    price          NUMERIC(10, 2),
    stock_quantity INTEGER,
    weight         NUMERIC(8, 2),
    rating         NUMERIC(3, 1),
    reviews        INTEGER,
    release_date   DATE,
    expiry_date    DATE,
    description    TEXT
);

CREATE TABLE IF NOT EXISTS fact_sales (
    sale_key     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    date_key     INTEGER NOT NULL REFERENCES dim_date (date_key),
    customer_key INTEGER NOT NULL REFERENCES dim_customer (customer_key),
    seller_key   INTEGER NOT NULL REFERENCES dim_seller (seller_key),
    product_key  INTEGER NOT NULL REFERENCES dim_product (product_key),
    store_key    INTEGER NOT NULL REFERENCES dim_store (store_key),
    supplier_key INTEGER NOT NULL REFERENCES dim_supplier (supplier_key),
    quantity     INTEGER NOT NULL,
    unit_price   NUMERIC(10, 2),
    total_price  NUMERIC(12, 2) NOT NULL,
    -- lineage: из какой строки какого CSV-файла пришло сообщение
    source_file  TEXT    NOT NULL,
    source_id    INTEGER NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_fact_sales_source UNIQUE (source_file, source_id)
);

CREATE INDEX IF NOT EXISTS ix_fact_sales_date     ON fact_sales (date_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_customer ON fact_sales (customer_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_seller   ON fact_sales (seller_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_product  ON fact_sales (product_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_store    ON fact_sales (store_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_supplier ON fact_sales (supplier_key);
