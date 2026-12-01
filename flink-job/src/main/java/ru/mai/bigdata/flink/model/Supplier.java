package ru.mai.bigdata.flink.model;

import java.io.Serializable;

/** Строка измерения dim_supplier. Естественный ключ — email. */
public class Supplier implements Serializable {
    public String email;
    public String name;
    public String contactName;
    public String phone;
    public String address;
    public String city;
    public String country;

    public Supplier() {
    }
}
