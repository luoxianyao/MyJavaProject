package com.example;

public class MarketData {
    private final String symbol;
    private final double price;
    private final long timestamp;
    
    public MarketData(String symbol, double price, long timestamp) {
        this.symbol = symbol;
        this.price = price;
        this.timestamp = timestamp;
    }
    
    public String getSymbol() { return symbol; }
    public double getPrice() { return price; }
    public long getTimestamp() { return timestamp; }
    
    @Override
    public String toString() {
        return String.format("MarketData{symbol='%s', price=%.2f, time=%d}", symbol, price, timestamp);
    }
}