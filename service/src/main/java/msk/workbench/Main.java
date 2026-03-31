package msk.workbench;

import msk.workbench.config.AppConfig;
import msk.workbench.config.WorkbenchConfig;
import msk.workbench.health.HealthService;
import msk.workbench.kafka.KafkaClientFactory;
import msk.workbench.kafka.ProducerService;
import msk.workbench.kafka.ConsumerService;
import msk.workbench.metrics.MetricsService;
import msk.workbench.orchestrator.OrchestratorService;
import org.apache.kafka.clients.admin.AdminClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MSK Workload Simulation Workbench — Java entry point.
 * Routes to orchestrator or workload based on ROLE env var.
 */
public class Main {
    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        String role = AppConfig.env("ROLE", "workload");
        log.info("Starting MSK Workbench with role={}", role);

        if ("orchestrator".equals(role)) {
            startOrchestrator();
        } else {
            startWorkload();
        }
    }

    private static void startOrchestrator() {
        try {
            var orchestrator = new OrchestratorService();
            orchestrator.start();
        } catch (Exception e) {
            log.error("Failed to start orchestrator", e);
            System.exit(1);
        }
    }

    private static void startWorkload() {
        try {
            var config = new WorkbenchConfig();
            var factory = new KafkaClientFactory();
            var metrics = new MetricsService(config);
            var health = new HealthService(config);

            // Start health endpoint first
            health.start();

            // Wait for orchestrator to confirm topics are ready
            waitForTopics(config);

            // Verify topics exist
            try (AdminClient admin = factory.createAdminClient()) {
                var existing = admin.listTopics().names().get();
                for (String topic : config.topics()) {
                    if (!existing.contains(topic)) {
                        throw new IllegalStateException("Topic not found: " + topic);
                    }
                }
                log.info("All {} topics verified", config.topics().size());
            }

            // Start metrics, producer, consumer
            metrics.start();
            var producer = new ProducerService(config, factory, metrics);
            var consumer = new ConsumerService(config, factory, metrics);
            producer.start();
            consumer.start();

            log.info("Workbench application is ready and processing messages");

            // Graceful shutdown
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutting down...");
                producer.stop();
                consumer.stop();
                metrics.stop();
                health.stop();
            }));

        } catch (Exception e) {
            log.error("Failed to start workload", e);
            System.exit(1);
        }
    }

    private static void waitForTopics(WorkbenchConfig config) {
        String host = AppConfig.env("ORCHESTRATOR_HOST", "orchestrator.workbench.local");
        String port = AppConfig.env("ORCHESTRATOR_PORT", "3000");
        String url = "http://" + host + ":" + port + "/topics/status?service=" + config.serviceIndex();

        log.info("Waiting for orchestrator at {}", url);
        while (true) {
            try {
                var conn = java.net.URI.create(url).toURL().openConnection();
                conn.setConnectTimeout(2000);
                conn.setReadTimeout(2000);
                var body = new String(conn.getInputStream().readAllBytes());
                if (body.contains("\"status\":\"ready\"")) {
                    log.info("Topics confirmed ready by orchestrator");
                    return;
                }
            } catch (Exception ignored) {
                // orchestrator not reachable yet
            }
            try { Thread.sleep(2000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
        }
    }
}
