package ru.mai.bigdata.flink.model;

import java.io.Serializable;

/** Строка измерения dim_seller. Естественный ключ — email. */
public class Seller implements Serializable {
    public String email;
    public String firstName;
    public String lastName;
    public String country;
    public String postalCode;

    public Seller() {
    }
}
