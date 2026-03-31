package msk.workbench.health;

import com.sun.net.httpserver.HttpServer;
import msk.workbench.config.AppConfig;
import msk.workbench.config.WorkbenchConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Instant;

/**
 * Lightweight HTTP health check server.
 * Mirrors health-service.ts + routes-service.ts.
 */
public class HealthService {
    private static final Logger log = LoggerFactory.getLogger(HealthService.class);
    private final WorkbenchConfig config;
    private HttpServer server;

    public HealthService(WorkbenchConfig config) {
        this.config = config;
    }

    public void start() {
        int port = AppConfig.envInt("PORT", 3000);
        try {
            server = HttpServer.create(new InetSocketAddress(port), 0);

            server.createContext("/health", exchange -> {
                String body = """
                    {"status":"healthy","timestamp":"%s","service":"%s","serviceIndex":%d}
                    """.formatted(Instant.now(), config.serviceName(), config.serviceIndex()).trim();
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length());
                exchange.getResponseBody().write(body.getBytes());
                exchange.getResponseBody().close();
                log.info("Health check completed: status=healthy");
            });

            server.createContext("/ready", exchange -> {
                String body = """
                    {"status":"ready","timestamp":"%s","service":"%s"}
                    """.formatted(Instant.now(), config.serviceName()).trim();
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length());
                exchange.getResponseBody().write(body.getBytes());
                exchange.getResponseBody().close();
            });

            server.setExecutor(null);
            server.start();
            log.info("Health HTTP server started on port {}", port);
        } catch (IOException e) {
            throw new RuntimeException("Failed to start health server", e);
        }
    }

    public void stop() {
        if (server != null) server.stop(0);
    }
}
