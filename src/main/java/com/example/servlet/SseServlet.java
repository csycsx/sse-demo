package com.example.servlet;

import com.example.connection.SseConnectionManager;
import com.example.simulator.StockDataSimulator;
import jakarta.servlet.ServletException;
import jakarta.servlet.annotation.WebServlet;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;

@WebServlet(urlPatterns = "/sse", asyncSupported = true)
public class SseServlet extends HttpServlet {
    private static final long serialVersionUID = 1L;  // Add serialization ID
    private StockDataSimulator stockSimulator;
    private SseConnectionManager connectionManager;

    @Override
    public void init() throws ServletException {
        System.out.println("=== SseServlet initialization starts ===");
        try {
            stockSimulator = StockDataSimulator.getInstance();
            connectionManager = new SseConnectionManager(stockSimulator);
            stockSimulator.startSimulation();
            connectionManager.startHeartbeatChecker();
            System.out.println("=== SseServlet initialization completed ===");
        } catch (Exception e) {
            System.err.println("SseServlet Initialization failed: " + e.getMessage());
            e.printStackTrace();
        }
    }

    @Override
    protected void doGet(HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {

        if ("GET".equalsIgnoreCase(request.getMethod()) &&
                "text/event-stream".equalsIgnoreCase(request.getHeader("Accept"))) {

            //Create a new SSE connection
            connectionManager.createConnection(request, response);
        } else {
            response.sendError(400, "Only SSE connections are supported");
        }
    }

    @Override
    public void destroy() {
        System.out.println("=== SseServlet destroy ===");
        if (stockSimulator != null) {
            stockSimulator.shutdown();
        }
    }
}