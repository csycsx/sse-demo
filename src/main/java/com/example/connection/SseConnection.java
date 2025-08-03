package com.example.connection;

import com.example.model.Stock;
import com.example.simulator.StockDataSimulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.io.PrintWriter;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;

public class SseConnection implements Runnable {
    private static final long HEARTBEAT_INTERVAL_MS = 30000;
    private static final long MAX_IDLE_TIME_MS = 60000;

    private final PrintWriter writer;
    private final AsyncContext asyncContext;
    private final String clientId;
    private long lastActivityTime;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final ObjectMapper mapper = new ObjectMapper();

    private final Map<String, Double> lastPushedPrices = new ConcurrentHashMap<>();

    public SseConnection(HttpServletRequest request, HttpServletResponse response) throws IOException {
        response.setContentType("text/event-stream");
        response.setCharacterEncoding("UTF-8");

        this.writer = response.getWriter();
        this.asyncContext = request.startAsync();
        this.asyncContext.setTimeout(MAX_IDLE_TIME_MS);
        this.clientId = request.getParameter("clientId") != null
                ? request.getParameter("clientId")
                : "client-" + System.currentTimeMillis();
        this.lastActivityTime = System.currentTimeMillis();

        //Correctly add AsyncListener to handle connection status
        this.asyncContext.addListener(new AsyncListener() {
            @Override
            public void onComplete(AsyncEvent event) {
                running.set(false);
                System.out.println("Async completed for " + clientId);
            }

            @Override
            public void onTimeout(AsyncEvent event) {
                running.set(false);
                System.out.println("Async timeout for " + clientId);
                asyncContext.complete();
            }

            @Override
            public void onError(AsyncEvent event) {
                running.set(false);
                System.out.println("Async error for " + clientId + ": " + event.getThrowable());
                asyncContext.complete();
            }

            @Override
            public void onStartAsync(AsyncEvent event) {
            }
        });
    }

    @Override
    public void run() {
        try {
            sendEvent("connect", "Connection established for " + clientId);

            while (running.get()) {
                long currentTime = System.currentTimeMillis();

                if (currentTime - lastActivityTime > MAX_IDLE_TIME_MS - 10000) {
                    sendHeartbeat();
                } else {
                    List<Stock> allStocks = StockDataSimulator.getInstance().getAllStocks();

                    // Check which stocks have experienced price changes
                    List<Stock> changedStocks = allStocks.stream()
                            .filter(stock -> {
                                double last = lastPushedPrices.getOrDefault(stock.getSymbol(), -1.0);
                                return Double.compare(stock.getPrice(), last) != 0;
                            })
                            .toList();

                    if (!changedStocks.isEmpty()) {
                        // update cache
                        changedStocks.forEach(stock ->
                                lastPushedPrices.put(stock.getSymbol(), stock.getPrice()));

                        String jsonData = mapper.writeValueAsString(changedStocks);
                        sendEvent("stock-update", jsonData);
                    } else {
                        sendHeartbeat();
                    }
                }

                Thread.sleep(1000);
            }
        } catch (Exception e) {
            System.err.println("Connection error: " + e.getMessage());
        } finally {
            close();
        }
    }

    public synchronized void sendEvent(String eventType, String data) {
        if (!running.get()) return;

        try {
            String event = String.format("id: %d\nevent: %s\ndata: %s\n\n",
                    System.currentTimeMillis(), eventType, data);
            writer.write(event);
            writer.flush();
            lastActivityTime = System.currentTimeMillis();
        } catch (Exception e) {
            System.err.println("Error sending event: " + e.getMessage());
            running.set(false);
        }
    }

    public void sendHeartbeat() {
        sendEvent("heartbeat", "ping");
    }

    public String getClientId() {
        return clientId;
    }

    public long getLastActivityTime() {
        return lastActivityTime;
    }

    public void close() {
        if (!running.getAndSet(false)) return;

        try {
            if (writer != null) writer.close();
        } catch (Exception ignored) {}

        try {
            asyncContext.complete();
        } catch (Exception ignored) {}
    }
}
