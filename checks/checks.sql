-- =====================================================================
-- Проверки результата Flink-джобы (модель "звезда" в PostgreSQL).
-- Запуск:  docker exec -i bdf_postgres psql -U postgres -d petshop < checks/checks.sql
-- =====================================================================

\echo '1. Количество строк в таблицах звезды (ожидается: 10000 фактов, по 10000 в dim_customer/seller/store/supplier/product, 364 даты)'
SELECT 'fact_sales'   AS table_name, count(*) AS rows FROM fact_sales
UNION ALL SELECT 'dim_customer', count(*) FROM dim_customer
UNION ALL SELECT 'dim_seller',   count(*) FROM dim_seller
UNION ALL SELECT 'dim_store',    count(*) FROM dim_store
UNION ALL SELECT 'dim_supplier', count(*) FROM dim_supplier
UNION ALL SELECT 'dim_product',  count(*) FROM dim_product
UNION ALL SELECT 'dim_date',     count(*) FROM dim_date;

\echo '2. Факты по исходным файлам (ожидается по 1000 на файл, id 1..1000)'
SELECT source_file, count(*) AS facts, min(source_id) AS min_id, max(source_id) AS max_id
FROM fact_sales
GROUP BY source_file
ORDER BY source_file;

\echo '3. Дубли и "висячие" ключи (ожидаются нули)'
SELECT
    (SELECT count(*) - count(DISTINCT (source_file, source_id)) FROM fact_sales)          AS duplicate_facts,
    (SELECT count(*) FROM fact_sales f LEFT JOIN dim_customer d USING (customer_key) WHERE d.customer_key IS NULL) AS orphan_customer,
    (SELECT count(*) FROM fact_sales f LEFT JOIN dim_product  d USING (product_key)  WHERE d.product_key  IS NULL) AS orphan_product,
    (SELECT count(*) FROM fact_sales f LEFT JOIN dim_date     d USING (date_key)     WHERE d.date_key     IS NULL) AS orphan_date,
    (SELECT count(*) FROM dim_customer d WHERE NOT EXISTS (SELECT 1 FROM fact_sales f WHERE f.customer_key = d.customer_key)) AS unused_customers;

\echo '4. Контрольные суммы мер (сравнить с исходными CSV: sum(sale_quantity), sum(sale_total_price))'
SELECT sum(quantity) AS total_quantity, sum(total_price) AS total_revenue FROM fact_sales;

\echo '5. Как шёл streaming: загрузка фактов по секундам (первые 10 секунд)'
SELECT date_trunc('second', loaded_at) AS second, count(*) AS facts_loaded
FROM fact_sales
GROUP BY 1
ORDER BY 1
LIMIT 10;

\echo '6. Пример аналитического запроса по звезде: выручка по кварталам и категориям товаров'
SELECT d.year, d.quarter, p.category, count(*) AS sales, sum(f.total_price) AS revenue
FROM fact_sales f
JOIN dim_date d    ON d.date_key = f.date_key
JOIN dim_product p ON p.product_key = f.product_key
GROUP BY d.year, d.quarter, p.category
ORDER BY d.year, d.quarter, p.category;

\echo '7. Топ-5 стран покупателей по выручке'
SELECT c.country, count(*) AS sales, sum(f.total_price) AS revenue
FROM fact_sales f
JOIN dim_customer c ON c.customer_key = f.customer_key
GROUP BY c.country
ORDER BY revenue DESC
LIMIT 5;
