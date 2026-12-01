package ru.mai.bigdata.flink.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * Строка измерения dim_product. У товара в источнике нет надёжного идентификатора
 * (sale_product_id повторяется 1..1000 в каждом файле), поэтому естественный ключ —
 * sha256 от полного набора атрибутов товара ({@link #hash}).
 */
public class Product implements Serializable {
    public String hash;
    public String name;
    public String category;
    public String petCategory;
    public String brand;
    public String color;
    public String size;
    public String material;
    public BigDecimal price;
    public Integer stockQuantity;
    public BigDecimal weight;
    public BigDecimal rating;
    public Integer reviews;
    public LocalDate releaseDate;
    public LocalDate expiryDate;
    public String description;

    public Product() {
    }
}
