package com.example.connection;

import com.example.model.Stock;
import com.example.simulator.StockDataSimulator;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class SseConnectionManager {
    private static final int MAX_CONNECTIONS = 1000;
    private final ConcurrentHashMap<String, SseConnection> connections = new ConcurrentHashMap<>();
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final StockDataSimulator stockSimulator;

    public SseConnectionManager(StockDataSimulator stockSimulator) {
        this.stockSimulator = stockSimulator;
    }

    public void createConnection(HttpServletRequest request, HttpServletResponse response) {
        if (connections.size() >= MAX_CONNECTIONS) {
            try {
                response.sendError(503, "Too many connections");
                return;
            } catch (IOException e) {
                e.printStackTrace();
            }
        }

        try {
            SseConnection connection = new SseConnection(request, response);
            connections.put(connection.getClientId(), connection);
            executor.execute(connection);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public void removeConnection(String clientId) {
        connections.remove(clientId);
    }


    public void startHeartbeatChecker() {
        executor.execute(() -> {
            while (true) {
                try {
                    Thread.sleep(60000); // Check every 1 min
                    long currentTime = System.currentTimeMillis();

                    connections.values().forEach(connection -> {
                        if (currentTime - connection.getLastActivityTime() > 60000) {// 60 seconds timeout
                            connection.close();
                            removeConnection(connection.getClientId());
                        }
                    });
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
    }
}