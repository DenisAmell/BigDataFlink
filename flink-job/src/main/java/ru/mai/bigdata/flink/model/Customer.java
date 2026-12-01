package ru.mai.bigdata.flink.model;

import java.io.Serializable;

/** Строка измерения dim_customer. Естественный ключ — email. */
public class Customer implements Serializable {
    public String email;
    public String firstName;
    public String lastName;
    public Integer age;
    public String country;
    public String postalCode;
    public String petType;
    public String petName;
    public String petBreed;

    public Customer() {
    }
}
