package com.example;

public class Main {
    public static void main(String[] args) throws InterruptedException {
        MarketDataProcessor processor = new MarketDataProcessor();
        
        // 模擬數據輸入
        for (int i = 0; i < 1000; i++) {
            String symbol = "SYMBOL" + (i % 10); // 10個不同的標的
            MarketData data = new MarketData(symbol, 100.0 + i, System.currentTimeMillis());
            processor.onMessage(data);
            Thread.sleep(1); // 稍微延遲
        }
        
        Thread.sleep(2000); // 等待處理完成
        processor.shutdown();
    }
}