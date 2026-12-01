package ru.mai.bigdata.flink.model;

import java.io.Serializable;

/**
 * Одно входное сообщение Kafka, разложенное по модели "звезда":
 * шесть строк измерений и одна строка факта.
 */
public class StarRecord implements Serializable {
    public Customer customer;
    public Seller seller;
    public Store store;
    public Supplier supplier;
    public Product product;
    public DateDim date;
    public Sale sale;

    public StarRecord() {
    }

    @Override
    public String toString() {
        return "StarRecord{" + sale.sourceFile + ":" + sale.sourceId + "}";
    }
}
