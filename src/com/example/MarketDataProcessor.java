package com.example;

import java.util.*;
import java.util.concurrent.*;

public class MarketDataProcessor {
    // 數據存儲結構
    private final Map<String, MarketData> latestDataMap = new HashMap<>(); // 存儲每個符號的最新市場數據
    private final Set<String> pendingSymbols = new HashSet<>(); // 待發布的符號集合
    private final Queue<Long> publishTimeQueue = new LinkedList<>(); // 全局發布時間記錄隊列（用於滑動窗口計數）
    private final Map<String, Long> symbolLastPublishTime = new HashMap<>(); // 每個符號的最後發布時間記錄
    
    // 定時任務執行器 - 用於定期檢查並發布數據
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public MarketDataProcessor() {
        // 啟動定時任務，每隔10毫秒執行一次發布檢查
        // 使用較短的間隔可以更及時地響應數據變化，同時避免過度頻繁的檢查
        scheduler.scheduleAtFixedRate(this::publishTask, 0, 10, TimeUnit.MILLISECONDS);
    }

    // 接收市場數據的入口方法 - 由外部線程調用
    public void onMessage(MarketData data) {
        // 使用同步塊確保線程安全，防止並發訪問導致的數據不一致
        synchronized (this) {
            // 更新最新數據：始終保存每個符號最新的市場數據
            // 這樣可以確保我們總是發布最新的價格信息
            latestDataMap.put(data.getSymbol(), data);
            
            // 將該符號加入待發布集合
            // 使用Set自動去重，避免同一個符號在集合中出現多次
            pendingSymbols.add(data.getSymbol());
            
            // 注意：這裡只記錄符號，不立即發布，而是由定時任務統一處理
            // 這樣可以實現數據的聚合和節流控制
        }
    }

    // 定時任務方法 - 每10毫秒執行一次，負責實際的發布邏輯
    private void publishTask() {
        // 同步塊確保線程安全
        synchronized (this) {
            long currentTime = System.currentTimeMillis();
            
            // 滑動窗口清理：移除超過1秒的發布記錄
            // 這是實現"每秒不超過100次"限制的核心邏輯
            while (!publishTimeQueue.isEmpty() && currentTime - publishTimeQueue.peek() > 1000) {
                publishTimeQueue.poll(); // 移除過期的發布時間記錄
            }

            // 計算當前秒內剩餘的可發布次數
            // 100是限制的最大值，減去當前窗口內已發布的次數
            int remaining = 100 - publishTimeQueue.size();
            if (remaining <= 0) {
                return; // 如果本秒內已達到發布上限，直接返回
            }

            // 遍歷待發布集合，處理符合發布條件的符號
            // 使用迭代器以便在遍歷時安全地移除元素
            Iterator<String> iterator = pendingSymbols.iterator();
            while (iterator.hasNext() && remaining > 0) {
                String symbol = iterator.next();
                
                // 檢查該符號的發布頻率限制
                // 條件1：如果從未發布過（lastPublishTime為null），可以發布
                // 條件2：如果距離上次發布已經超過1秒，可以發布
                Long lastPublishTime = symbolLastPublishTime.get(symbol);
                if (lastPublishTime == null || currentTime - lastPublishTime >= 1000) {
                    // 發布條件滿足，獲取該符號的最新數據
                    MarketData data = latestDataMap.get(symbol);
                    if (data != null) {
                        // 調用發布方法
                        publishAggregatedMarketData(data);
                        
                        // 記錄本次發布的時間到全局隊列（用於總頻率控制）
                        publishTimeQueue.offer(currentTime);
                        
                        // 更新該符號的最後發布時間（用於單個符號的頻率控制）
                        symbolLastPublishTime.put(symbol, currentTime);
                        
                        // 從待發布集合中移除當前符號
                        // 重要：使用迭代器的remove方法，避免ConcurrentModificationException
                        iterator.remove();
                        
                        // 減少剩餘可發布次數
                        remaining--;
                        
                        // 注意：這裡我們移除了符號，但latestDataMap中仍然保存著最新數據
                        // 當有新的onMessage調用時，符號會重新被加入pendingSymbols
                    }
                }
            }
            
            // 注意：如果remaining > 0但沒有符合條件的符號，我們會保留次數給後續的調用
            // 這樣可以更有效地利用每秒100次的發布配額
        }
    }

    // 發布聚合後的市場數據 - 實際項目中這裡會連接到消息總線或其他下游系統
    public void publishAggregatedMarketData(MarketData data) {
        // 在實際實現中，這裡可能會：
        // 1. 發送到Kafka/RabbitMQ等消息隊列
        // 2. 調用WebSocket廣播給客戶端
        // 3. 寫入數據庫或分佈式緩存
        // 目前僅作為演示，打印日誌
        System.out.println("[" + System.currentTimeMillis() + "] 發布: " + data);
    }

    // 優雅關閉方法 - 釋放資源
    public void shutdown() {
        // 關閉定時任務執行器
        // shutdown()會停止接受新任務，但會執行完已提交的任務
        scheduler.shutdown();
        try {
            // 等待現有任務完成，最多等待5秒
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                // 如果超時，強制關閉
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            // 如果等待過程中被中斷，立即強制關閉
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
    
    // 獲取當前狀態的方法 - 用於監控和測試
    public Map<String, Object> getStatus() {
        synchronized (this) {
            Map<String, Object> status = new HashMap<>();
            status.put("latestDataMapSize", latestDataMap.size());
            status.put("pendingSymbolsSize", pendingSymbols.size());
            status.put("publishTimeQueueSize", publishTimeQueue.size());
            status.put("symbolLastPublishTimeSize", symbolLastPublishTime.size());
            return status;
        }
    }
}