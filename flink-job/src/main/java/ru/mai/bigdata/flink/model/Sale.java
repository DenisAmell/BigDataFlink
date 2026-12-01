package ru.mai.bigdata.flink.model;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * Меры и lineage факта fact_sales. Внешние ключи на измерения проставляет sink
 * после upsert'а соответствующих строк измерений.
 */
public class Sale implements Serializable {
    public int quantity;
    public BigDecimal unitPrice;
    public BigDecimal totalPrice;
    /** Имя CSV-файла, из которого пришла строка. */
    public String sourceFile;
    /** Значение колонки id (1..1000, уникально только внутри файла). */
    public int sourceId;

    public Sale() {
    }
}
