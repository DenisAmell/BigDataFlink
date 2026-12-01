package ru.mai.bigdata.flink;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import ru.mai.bigdata.flink.model.Customer;
import ru.mai.bigdata.flink.model.DateDim;
import ru.mai.bigdata.flink.model.Product;
import ru.mai.bigdata.flink.model.Sale;
import ru.mai.bigdata.flink.model.Seller;
import ru.mai.bigdata.flink.model.StarRecord;
import ru.mai.bigdata.flink.model.Store;
import ru.mai.bigdata.flink.model.Supplier;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Трансформация одного JSON-сообщения (строка CSV) в {@link StarRecord}.
 * Класс без состояния и без зависимостей от Flink — его удобно тестировать отдельно.
 */
public final class StarRecordParser {

    /** Формат дат в mock_data: 2/27/2021. */
    private static final DateTimeFormatter US_DATE = DateTimeFormatter.ofPattern("M/d/yyyy");
    private static final String NULL_MARK = "<null>";
    private static final String SEPARATOR = "\u001f";

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    private StarRecordParser() {
    }

    /**
     * @throws IllegalArgumentException если сообщение не JSON-объект или в нём нет
     *                                  полей, без которых нельзя построить факт.
     */
    public static StarRecord parse(String json) {
        JsonNode node;
        try {
            node = MAPPER.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("not a valid JSON: " + e.getOriginalMessage(), e);
        }
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("JSON object expected");
        }

        StarRecord r = new StarRecord();

        Customer c = new Customer();
        c.email = required(node, "customer_email");
        c.firstName = text(node, "customer_first_name");
        c.lastName = text(node, "customer_last_name");
        c.age = integer(node, "customer_age");
        c.country = text(node, "customer_country");
        c.postalCode = text(node, "customer_postal_code");
        c.petType = text(node, "customer_pet_type");
        c.petName = text(node, "customer_pet_name");
        c.petBreed = text(node, "customer_pet_breed");
        r.customer = c;

        Seller s = new Seller();
        s.email = required(node, "seller_email");
        s.firstName = text(node, "seller_first_name");
        s.lastName = text(node, "seller_last_name");
        s.country = text(node, "seller_country");
        s.postalCode = text(node, "seller_postal_code");
        r.seller = s;

        Store st = new Store();
        st.email = required(node, "store_email");
        st.name = text(node, "store_name");
        st.location = text(node, "store_location");
        st.city = text(node, "store_city");
        st.state = text(node, "store_state");
        st.country = text(node, "store_country");
        st.phone = text(node, "store_phone");
        r.store = st;

        Supplier sp = new Supplier();
        sp.email = required(node, "supplier_email");
        sp.name = text(node, "supplier_name");
        sp.contactName = text(node, "supplier_contact");
        sp.phone = text(node, "supplier_phone");
        sp.address = text(node, "supplier_address");
        sp.city = text(node, "supplier_city");
        sp.country = text(node, "supplier_country");
        r.supplier = sp;

        Product p = new Product();
        p.name = text(node, "product_name");
        p.category = text(node, "product_category");
        p.petCategory = text(node, "pet_category");
        p.brand = text(node, "product_brand");
        p.color = text(node, "product_color");
        p.size = text(node, "product_size");
        p.material = text(node, "product_material");
        p.price = decimal(node, "product_price");
        p.stockQuantity = integer(node, "product_quantity");
        p.weight = decimal(node, "product_weight");
        p.rating = decimal(node, "product_rating");
        p.reviews = integer(node, "product_reviews");
        p.releaseDate = date(node, "product_release_date");
        p.expiryDate = date(node, "product_expiry_date");
        p.description = text(node, "product_description");
        p.hash = productHash(p);
        r.product = p;

        LocalDate saleDate = date(node, "sale_date");
        if (saleDate == null) {
            throw new IllegalArgumentException("field 'sale_date' is required");
        }
        r.date = DateDim.of(saleDate);

        Sale sale = new Sale();
        sale.quantity = requiredInt(node, "sale_quantity");
        sale.totalPrice = decimal(node, "sale_total_price");
        if (sale.totalPrice == null) {
            throw new IllegalArgumentException("field 'sale_total_price' is required");
        }
        sale.unitPrice = p.price;
        sale.sourceFile = required(node, "source_file");
        sale.sourceId = requiredInt(node, "id");
        r.sale = sale;

        return r;
    }

    /** sha256 от всех атрибутов товара — естественный ключ dim_product. */
    static String productHash(Product p) {
        String joined = String.join(SEPARATOR,
                str(p.name), str(p.category), str(p.petCategory), str(p.brand), str(p.color),
                str(p.size), str(p.material), str(p.price), str(p.stockQuantity), str(p.weight),
                str(p.rating), str(p.reviews), str(p.releaseDate), str(p.expiryDate),
                str(p.description));
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(joined.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static String str(Object value) {
        if (value == null) {
            return NULL_MARK;
        }
        if (value instanceof BigDecimal bd) {
            return bd.stripTrailingZeros().toPlainString();
        }
        return Objects.toString(value);
    }

    // ------------------------------------------------------------------ helpers

    static String text(JsonNode node, String field) {
        JsonNode v = node.get(field);
        if (v == null || v.isNull()) {
            return null;
        }
        String s = v.asText().trim();
        return s.isEmpty() ? null : s;
    }

    private static String required(JsonNode node, String field) {
        String v = text(node, field);
        if (v == null) {
            throw new IllegalArgumentException("field '" + field + "' is required");
        }
        return v;
    }

    static Integer integer(JsonNode node, String field) {
        BigDecimal v = decimal(node, field);
        if (v == null) {
            return null;
        }
        try {
            return v.intValueExact();
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("field '" + field + "' is not an integer: " + v, e);
        }
    }

    private static int requiredInt(JsonNode node, String field) {
        Integer v = integer(node, field);
        if (v == null) {
            throw new IllegalArgumentException("field '" + field + "' is required");
        }
        return v;
    }

    static BigDecimal decimal(JsonNode node, String field) {
        JsonNode v = node.get(field);
        if (v == null || v.isNull()) {
            return null;
        }
        if (v.isNumber()) {
            return v.decimalValue();
        }
        String s = v.asText().trim();
        if (s.isEmpty()) {
            return null;
        }
        try {
            return new BigDecimal(s);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("field '" + field + "' is not a number: " + s, e);
        }
    }

    static LocalDate date(JsonNode node, String field) {
        String s = text(node, field);
        if (s == null) {
            return null;
        }
        try {
            return s.contains("/") ? LocalDate.parse(s, US_DATE) : LocalDate.parse(s);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("field '" + field + "' is not a date: " + s, e);
        }
    }
}
