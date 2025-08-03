package com.example.simulator;

import com.example.model.Stock;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;

public class StockDataSimulator {
    private static StockDataSimulator instance;
    private static final int STOCK_COUNT = 20;
    private static final int DATA_SOURCE_COUNT = 5;
    private static final long UPDATE_INTERVAL_MS = 100; // total 10 updates per second

    private final List<Stock> stocks = new ArrayList<>();
    private final Map<Integer, ReentrantLock> stockLocks = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<Integer> stockIndexQueue = new ConcurrentLinkedQueue<>();
    private final ExecutorService executor = Executors.newFixedThreadPool(DATA_SOURCE_COUNT);
    private final Random random = new Random();

    private StockDataSimulator() {
        for (int i = 0; i < STOCK_COUNT; i++) {
            stocks.add(new Stock("STK" + i, "Stock " + i, 100.0 + random.nextDouble() * 900));
            stockLocks.put(i, new ReentrantLock());
        }
    }

    public static synchronized StockDataSimulator getInstance() {
        if (instance == null) {
            instance = new StockDataSimulator();
        }
        return instance;
    }

    public void startSimulation() {
        for (int i = 0; i < DATA_SOURCE_COUNT; i++) {
            final int dataSourceId = i;
            executor.submit(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    refillQueueIfEmpty(); // Only refills if the queue is empty
                    simulateDataSource(dataSourceId);

                    try {
                        Thread.sleep(UPDATE_INTERVAL_MS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
        }
    }

    private void refillQueueIfEmpty() {
        if (stockIndexQueue.isEmpty()) {
            for (int i = 0; i < STOCK_COUNT; i++) {
                stockIndexQueue.offer(i);
            }
        }
    }

    private void simulateDataSource(int dataSourceId) {
        int maxAttempts = STOCK_COUNT; // Prevent infinite loop

        while (!stockIndexQueue.isEmpty() && maxAttempts-- > 0) {
            Integer index = stockIndexQueue.poll();
            if (index == null) break;

            ReentrantLock lock = stockLocks.get(index);
            if (lock.tryLock()) {
                try {
                    Stock stock = stocks.get(index);
                    double oldPrice = stock.getPrice();
                    double newPrice = oldPrice * (1 + (random.nextDouble() - 0.5) * 0.05); // ±2.5%
                    stock.updatePrice(newPrice);
                } finally {
                    lock.unlock();
                }
            } else {
                // Could not acquire lock, put it back for another thread
                stockIndexQueue.offer(index);
            }
        }
    }

    public List<Stock> getAllStocks() {
        return new ArrayList<>(stocks);
    }

    public void shutdown() {
        executor.shutdownNow();
    }
}
