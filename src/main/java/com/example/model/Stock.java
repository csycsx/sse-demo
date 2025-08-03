package com.example.model;

public class Stock {
    private final String symbol;
    private final String name;
    private double price;
    private double change;
    private long timestamp;

    public Stock(String symbol, String name, double initialPrice) {
        this.symbol = symbol;
        this.name = name;
        this.price = initialPrice;
        this.change = 0.0;
        this.timestamp = System.currentTimeMillis();
    }

    public void updatePrice(double newPrice) {
        this.change = newPrice - this.price;
        this.price = newPrice;
        this.timestamp = System.currentTimeMillis();
    }

    public String getSymbol() { return symbol; }
    public String getName() { return name; }
    public double getPrice() { return price; }
    public double getChange() { return change; }
    public long getTimestamp() { return timestamp; }
}