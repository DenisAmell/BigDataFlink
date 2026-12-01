package ru.mai.bigdata.flink.model;

import java.io.Serializable;

/** Строка измерения dim_store. Естественный ключ — email. */
public class Store implements Serializable {
    public String email;
    public String name;
    public String location;
    public String city;
    public String state;
    public String country;
    public String phone;

    public Store() {
    }
}
