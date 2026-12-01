package ru.mai.bigdata.flink;

import org.junit.jupiter.api.Test;
import ru.mai.bigdata.flink.model.StarRecord;

import java.math.BigDecimal;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StarRecordParserTest {

    /** Первая строка MOCK_DATA (1).csv в том виде, в каком её отправляет producer.py. */
    private static final String MESSAGE = """
            {"id": 1, "customer_first_name": "Conni", "customer_last_name": "Leydon",
             "customer_age": 63, "customer_email": "lswait0@amazon.com", "customer_country": "France",
             "customer_postal_code": "77404 CEDEX", "customer_pet_type": "cat", "customer_pet_name": "Jan",
             "customer_pet_breed": "Labrador Retriever", "seller_first_name": "Lenee",
             "seller_last_name": "Swait", "seller_email": "lswait0@51.la",
             "seller_country": "Central African Republic", "seller_postal_code": null,
             "product_name": "Bird Cage", "product_category": "Food", "product_price": 18.57,
             "product_quantity": 87, "sale_date": "2/27/2021", "sale_customer_id": 1,
             "sale_seller_id": 1, "sale_product_id": 1, "sale_quantity": 3, "sale_total_price": 83.32,
             "store_name": "Thoughtworks", "store_location": "Suite 91", "store_city": "Lagny-sur-Marne",
             "store_state": "A8", "store_country": "Poland", "store_phone": "988-582-6510",
             "store_email": "lswait0@behance.net", "pet_category": "Fish", "product_weight": 49.9,
             "product_color": "Red", "product_size": "Large", "product_brand": "Feedmix",
             "product_material": "Stone", "product_description": "Maecenas tristique.",
             "product_rating": 3.6, "product_reviews": 10, "product_release_date": "9/29/2022",
             "product_expiry_date": "2/28/2026", "supplier_name": "Zoombox",
             "supplier_contact": "Ermina Swait", "supplier_email": "eswait0@ning.com",
             "supplier_phone": "+1 555", "supplier_address": "1 Main St", "supplier_city": "Paris",
             "supplier_country": "France", "source_file": "MOCK_DATA (1).csv"}
            """;

    @Test
    void parsesAllPartsOfStar() {
        StarRecord r = StarRecordParser.parse(MESSAGE);

        assertEquals("lswait0@amazon.com", r.customer.email);
        assertEquals(63, r.customer.age);
        assertEquals("77404 CEDEX", r.customer.postalCode);
        assertEquals("lswait0@51.la", r.seller.email);
        assertNull(r.seller.postalCode);
        assertEquals("lswait0@behance.net", r.store.email);
        assertEquals("eswait0@ning.com", r.supplier.email);

        assertEquals(new BigDecimal("18.57"), r.product.price);
        assertEquals(LocalDate.of(2022, 9, 29), r.product.releaseDate);
        assertEquals(64, r.product.hash.length());

        assertEquals(20210227, r.date.dateKey);
        assertEquals("February", r.date.monthName);
        assertEquals(1, r.date.quarter);
        assertEquals(6, r.date.dayOfWeek); // 27.02.2021 — суббота
        assertTrue(r.date.weekend);

        assertEquals(3, r.sale.quantity);
        assertEquals(new BigDecimal("83.32"), r.sale.totalPrice);
        assertEquals(new BigDecimal("18.57"), r.sale.unitPrice);
        assertEquals("MOCK_DATA (1).csv", r.sale.sourceFile);
        assertEquals(1, r.sale.sourceId);
    }

    @Test
    void acceptsNumbersAsStringsAndEmptyStringsAsNull() {
        String msg = MESSAGE.replace("\"sale_quantity\": 3", "\"sale_quantity\": \"3\"")
                .replace("\"customer_postal_code\": \"77404 CEDEX\"", "\"customer_postal_code\": \"\"");
        StarRecord r = StarRecordParser.parse(msg);
        assertEquals(3, r.sale.quantity);
        assertNull(r.customer.postalCode);
    }

    @Test
    void productHashIsStableAndDependsOnAttributes() {
        String a = StarRecordParser.parse(MESSAGE).product.hash;
        String b = StarRecordParser.parse(MESSAGE).product.hash;
        String c = StarRecordParser.parse(MESSAGE.replace("\"Red\"", "\"Blue\"")).product.hash;
        // 18.57 и 18.570 — одна и та же цена
        String d = StarRecordParser.parse(MESSAGE.replace("18.57", "18.570")).product.hash;
        assertEquals(a, b);
        assertNotEquals(a, c);
        assertEquals(a, d);
    }

    @Test
    void sundayIsWeekendAndMondayIsNot() {
        StarRecord sunday = StarRecordParser.parse(MESSAGE.replace("2/27/2021", "2/28/2021"));
        StarRecord monday = StarRecordParser.parse(MESSAGE.replace("2/27/2021", "3/1/2021"));
        assertEquals(7, sunday.date.dayOfWeek);
        assertTrue(sunday.date.weekend);
        assertEquals(1, monday.date.dayOfWeek);
        assertFalse(monday.date.weekend);
    }

    @Test
    void rejectsBrokenMessages() {
        assertThrows(IllegalArgumentException.class, () -> StarRecordParser.parse("not json"));
        assertThrows(IllegalArgumentException.class, () -> StarRecordParser.parse("[1, 2]"));
        assertThrows(IllegalArgumentException.class,
                () -> StarRecordParser.parse(MESSAGE.replace("\"lswait0@amazon.com\"", "null")));
        assertThrows(IllegalArgumentException.class,
                () -> StarRecordParser.parse(MESSAGE.replace("2/27/2021", "27.02.2021")));
        assertThrows(IllegalArgumentException.class,
                () -> StarRecordParser.parse(MESSAGE.replace("\"sale_quantity\": 3", "\"sale_quantity\": 3.5")));
    }
}
