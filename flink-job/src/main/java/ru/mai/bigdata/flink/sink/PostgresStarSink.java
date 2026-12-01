package ru.mai.bigdata.flink.sink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.mai.bigdata.flink.model.Customer;
import ru.mai.bigdata.flink.model.DateDim;
import ru.mai.bigdata.flink.model.Product;
import ru.mai.bigdata.flink.model.Sale;
import ru.mai.bigdata.flink.model.Seller;
import ru.mai.bigdata.flink.model.StarRecord;
import ru.mai.bigdata.flink.model.Store;
import ru.mai.bigdata.flink.model.Supplier;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * Запись {@link StarRecord} в модель "звезда" PostgreSQL.
 *
 * <p>Для каждой записи в одной транзакции:
 * <ol>
 *   <li>upsert шести измерений по естественному ключу; {@code RETURNING} отдаёт
 *       суррогатный ключ (IDENTITY), атрибуты обновляются (SCD type 1);</li>
 *   <li>insert факта с полученными ключами; {@code ON CONFLICT (source_file, source_id)
 *       DO NOTHING} делает запись идемпотентной.</li>
 * </ol>
 *
 * <p>Записи копятся в буфере и коммитятся пачкой, когда буфер заполнен и
 * обязательно на каждом checkpoint ({@link #snapshotState}). Поэтому всё, что
 * Flink считает обработанным (offset'ы Kafka в checkpoint), уже лежит в PostgreSQL
 * (at-least-once), а идемпотентные upsert'ы превращают повторы после рестарта
 * в no-op — итоговые таблицы получаются как при exactly-once.
 */
public class PostgresStarSink extends RichSinkFunction<StarRecord> implements CheckpointedFunction {

    private static final Logger LOG = LoggerFactory.getLogger(PostgresStarSink.class);
    private static final int MAX_ATTEMPTS = 5;

    private static final String UPSERT_CUSTOMER = """
            INSERT INTO dim_customer (email, first_name, last_name, age, country, postal_code,
                                      pet_type, pet_name, pet_breed)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (email) DO UPDATE SET
                first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name,
                age = EXCLUDED.age, country = EXCLUDED.country,
                postal_code = EXCLUDED.postal_code, pet_type = EXCLUDED.pet_type,
                pet_name = EXCLUDED.pet_name, pet_breed = EXCLUDED.pet_breed
            RETURNING customer_key""";

    private static final String UPSERT_SELLER = """
            INSERT INTO dim_seller (email, first_name, last_name, country, postal_code)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (email) DO UPDATE SET
                first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name,
                country = EXCLUDED.country, postal_code = EXCLUDED.postal_code
            RETURNING seller_key""";

    private static final String UPSERT_STORE = """
            INSERT INTO dim_store (email, store_name, location, city, state, country, phone)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (email) DO UPDATE SET
                store_name = EXCLUDED.store_name, location = EXCLUDED.location,
                city = EXCLUDED.city, state = EXCLUDED.state,
                country = EXCLUDED.country, phone = EXCLUDED.phone
            RETURNING store_key""";

    private static final String UPSERT_SUPPLIER = """
            INSERT INTO dim_supplier (email, supplier_name, contact_name, phone, address, city, country)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (email) DO UPDATE SET
                supplier_name = EXCLUDED.supplier_name, contact_name = EXCLUDED.contact_name,
                phone = EXCLUDED.phone, address = EXCLUDED.address,
                city = EXCLUDED.city, country = EXCLUDED.country
            RETURNING supplier_key""";

    /** Хэш покрывает все атрибуты, поэтому при конфликте обновлять нечего. */
    private static final String UPSERT_PRODUCT = """
            INSERT INTO dim_product (product_hash, product_name, category, pet_category, brand, color,
                                     size, material, price, stock_quantity, weight, rating, reviews,
                                     release_date, expiry_date, description)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (product_hash) DO UPDATE SET product_hash = EXCLUDED.product_hash
            RETURNING product_key""";

    private static final String UPSERT_DATE = """
            INSERT INTO dim_date (date_key, full_date, day, month, month_name, quarter, year,
                                  day_of_week, is_weekend)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (date_key) DO NOTHING""";

    private static final String INSERT_FACT = """
            INSERT INTO fact_sales (date_key, customer_key, seller_key, product_key, store_key,
                                    supplier_key, quantity, unit_price, total_price,
                                    source_file, source_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (source_file, source_id) DO NOTHING""";

    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final int batchSize;

    private transient List<StarRecord> buffer;
    private transient Connection connection;
    private transient PreparedStatement customerStmt;
    private transient PreparedStatement sellerStmt;
    private transient PreparedStatement storeStmt;
    private transient PreparedStatement supplierStmt;
    private transient PreparedStatement productStmt;
    private transient PreparedStatement dateStmt;
    private transient PreparedStatement factStmt;

    private transient Counter factsInserted;
    private transient Counter factsSkipped;

    public PostgresStarSink(String jdbcUrl, String user, String password, int batchSize) {
        this.jdbcUrl = jdbcUrl;
        this.user = user;
        this.password = password;
        this.batchSize = batchSize;
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // Буфер сбрасывается в БД на каждом checkpoint, поэтому хранить его в state не нужно.
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        buffer = new ArrayList<>(batchSize);
        factsInserted = getRuntimeContext().getMetricGroup().counter("factsInserted");
        factsSkipped = getRuntimeContext().getMetricGroup().counter("factsAlreadyLoaded");
        connect();
    }

    @Override
    public void invoke(StarRecord record, Context context) throws Exception {
        buffer.add(record);
        if (buffer.size() >= batchSize) {
            flush();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        flush();
    }

    @Override
    public void finish() throws Exception {
        flush();
    }

    @Override
    public void close() throws Exception {
        closeConnection();
    }

    // ------------------------------------------------------------------ write path

    private void flush() throws Exception {
        if (buffer == null || buffer.isEmpty()) {
            return;
        }
        for (int attempt = 1; ; attempt++) {
            try {
                if (connection == null || !connection.isValid(5)) {
                    connect();
                }
                int inserted = 0;
                for (StarRecord record : buffer) {
                    inserted += write(record);
                }
                connection.commit();
                factsInserted.inc(inserted);
                factsSkipped.inc(buffer.size() - inserted);
                LOG.debug("Committed {} records ({} new facts)", buffer.size(), inserted);
                buffer.clear();
                return;
            } catch (SQLException e) {
                rollbackQuietly();
                if (attempt >= MAX_ATTEMPTS) {
                    throw new RuntimeException("Failed to write batch of " + buffer.size()
                            + " records to PostgreSQL after " + attempt + " attempts", e);
                }
                LOG.warn("Batch write failed (attempt {}/{}, SQLState {}): {}. Retrying...",
                        attempt, MAX_ATTEMPTS, e.getSQLState(), e.getMessage());
                Thread.sleep(1000L * attempt);
            }
        }
    }

    /** @return 1, если факт вставлен, 0 — если такая строка источника уже была загружена. */
    private int write(StarRecord r) throws SQLException {
        // Порядок измерений фиксирован во всех транзакциях — это исключает взаимные
        // блокировки между параллельными экземплярами sink'а.
        int customerKey = upsertCustomer(r.customer);
        int sellerKey = upsertSeller(r.seller);
        int storeKey = upsertStore(r.store);
        int supplierKey = upsertSupplier(r.supplier);
        int productKey = upsertProduct(r.product);
        upsertDate(r.date);

        Sale s = r.sale;
        factStmt.setInt(1, r.date.dateKey);
        factStmt.setInt(2, customerKey);
        factStmt.setInt(3, sellerKey);
        factStmt.setInt(4, productKey);
        factStmt.setInt(5, storeKey);
        factStmt.setInt(6, supplierKey);
        factStmt.setInt(7, s.quantity);
        setDecimal(factStmt, 8, s.unitPrice);
        setDecimal(factStmt, 9, s.totalPrice);
        factStmt.setString(10, s.sourceFile);
        factStmt.setInt(11, s.sourceId);
        return factStmt.executeUpdate();
    }

    private int upsertCustomer(Customer c) throws SQLException {
        PreparedStatement st = customerStmt;
        st.setString(1, c.email);
        st.setString(2, c.firstName);
        st.setString(3, c.lastName);
        setInt(st, 4, c.age);
        st.setString(5, c.country);
        st.setString(6, c.postalCode);
        st.setString(7, c.petType);
        st.setString(8, c.petName);
        st.setString(9, c.petBreed);
        return returningKey(st);
    }

    private int upsertSeller(Seller s) throws SQLException {
        PreparedStatement st = sellerStmt;
        st.setString(1, s.email);
        st.setString(2, s.firstName);
        st.setString(3, s.lastName);
        st.setString(4, s.country);
        st.setString(5, s.postalCode);
        return returningKey(st);
    }

    private int upsertStore(Store s) throws SQLException {
        PreparedStatement st = storeStmt;
        st.setString(1, s.email);
        st.setString(2, s.name);
        st.setString(3, s.location);
        st.setString(4, s.city);
        st.setString(5, s.state);
        st.setString(6, s.country);
        st.setString(7, s.phone);
        return returningKey(st);
    }

    private int upsertSupplier(Supplier s) throws SQLException {
        PreparedStatement st = supplierStmt;
        st.setString(1, s.email);
        st.setString(2, s.name);
        st.setString(3, s.contactName);
        st.setString(4, s.phone);
        st.setString(5, s.address);
        st.setString(6, s.city);
        st.setString(7, s.country);
        return returningKey(st);
    }

    private int upsertProduct(Product p) throws SQLException {
        PreparedStatement st = productStmt;
        st.setString(1, p.hash);
        st.setString(2, p.name);
        st.setString(3, p.category);
        st.setString(4, p.petCategory);
        st.setString(5, p.brand);
        st.setString(6, p.color);
        st.setString(7, p.size);
        st.setString(8, p.material);
        setDecimal(st, 9, p.price);
        setInt(st, 10, p.stockQuantity);
        setDecimal(st, 11, p.weight);
        setDecimal(st, 12, p.rating);
        setInt(st, 13, p.reviews);
        setDate(st, 14, p.releaseDate);
        setDate(st, 15, p.expiryDate);
        st.setString(16, p.description);
        return returningKey(st);
    }

    private void upsertDate(DateDim d) throws SQLException {
        PreparedStatement st = dateStmt;
        st.setInt(1, d.dateKey);
        setDate(st, 2, d.fullDate);
        st.setInt(3, d.day);
        st.setInt(4, d.month);
        st.setString(5, d.monthName);
        st.setInt(6, d.quarter);
        st.setInt(7, d.year);
        st.setInt(8, d.dayOfWeek);
        st.setBoolean(9, d.weekend);
        st.executeUpdate();
    }

    // ------------------------------------------------------------------ JDBC helpers

    private static int returningKey(PreparedStatement st) throws SQLException {
        try (ResultSet rs = st.executeQuery()) {
            if (!rs.next()) {
                throw new SQLException("UPSERT ... RETURNING returned no rows");
            }
            return rs.getInt(1);
        }
    }

    private static void setInt(PreparedStatement st, int idx, Integer value) throws SQLException {
        if (value == null) {
            st.setNull(idx, Types.INTEGER);
        } else {
            st.setInt(idx, value);
        }
    }

    private static void setDecimal(PreparedStatement st, int idx, BigDecimal value) throws SQLException {
        if (value == null) {
            st.setNull(idx, Types.NUMERIC);
        } else {
            st.setBigDecimal(idx, value);
        }
    }

    private static void setDate(PreparedStatement st, int idx, LocalDate value) throws SQLException {
        if (value == null) {
            st.setNull(idx, Types.DATE);
        } else {
            st.setDate(idx, Date.valueOf(value));
        }
    }

    private void connect() throws SQLException {
        closeConnection();
        connection = DriverManager.getConnection(jdbcUrl, user, password);
        connection.setAutoCommit(false);
        customerStmt = connection.prepareStatement(UPSERT_CUSTOMER);
        sellerStmt = connection.prepareStatement(UPSERT_SELLER);
        storeStmt = connection.prepareStatement(UPSERT_STORE);
        supplierStmt = connection.prepareStatement(UPSERT_SUPPLIER);
        productStmt = connection.prepareStatement(UPSERT_PRODUCT);
        dateStmt = connection.prepareStatement(UPSERT_DATE);
        factStmt = connection.prepareStatement(INSERT_FACT);
        LOG.info("Connected to {}", jdbcUrl);
    }

    private void rollbackQuietly() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.rollback();
            }
        } catch (SQLException e) {
            LOG.warn("Rollback failed: {}", e.getMessage());
        }
    }

    private void closeConnection() {
        if (connection == null) {
            return;
        }
        try {
            connection.close(); // закрывает и все PreparedStatement
        } catch (SQLException e) {
            LOG.warn("Failed to close connection: {}", e.getMessage());
        }
        connection = null;
    }
}
