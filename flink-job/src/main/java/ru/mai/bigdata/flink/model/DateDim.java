package ru.mai.bigdata.flink.model;

import java.io.Serializable;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.format.TextStyle;
import java.util.Locale;

/** Строка измерения dim_date. Ключ — дата в виде числа YYYYMMDD. */
public class DateDim implements Serializable {
    public int dateKey;
    public LocalDate fullDate;
    public int day;
    public int month;
    public String monthName;
    public int quarter;
    public int year;
    /** ISO: 1 = понедельник ... 7 = воскресенье. */
    public int dayOfWeek;
    public boolean weekend;

    public DateDim() {
    }

    public static DateDim of(LocalDate date) {
        DateDim d = new DateDim();
        d.fullDate = date;
        d.year = date.getYear();
        d.month = date.getMonthValue();
        d.day = date.getDayOfMonth();
        d.dateKey = d.year * 10_000 + d.month * 100 + d.day;
        d.monthName = date.getMonth().getDisplayName(TextStyle.FULL, Locale.ENGLISH);
        d.quarter = (d.month - 1) / 3 + 1;
        DayOfWeek dow = date.getDayOfWeek();
        d.dayOfWeek = dow.getValue();
        d.weekend = dow == DayOfWeek.SATURDAY || dow == DayOfWeek.SUNDAY;
        return d;
    }
}
