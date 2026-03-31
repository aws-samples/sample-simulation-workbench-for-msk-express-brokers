package msk.workbench.orchestrator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import msk.workbench.config.AppConfig;
import msk.workbench.kafka.KafkaClientFactory;
import org.apache.kafka.clients.admin.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Centralized topic management — creates, verifies with retry+backoff, exposes readiness API.
 * Mirrors orchestrator-service.ts.
 */
public class OrchestratorService {
    private static final Logger log = LoggerFactory.getLogger(OrchestratorService.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    private record TopicDef(String name, int partitions) {}
    private record ServiceDef(int index, String name, List<TopicDef> topics) {}

    private enum Status { ready, pending, error }
    private record ServiceStatus(Status status, List<String> topics, String error, int attempts, long nextRetryAt) {}

    private final List<ServiceDef> services = new ArrayList<>();
    private final Map<Integer, ServiceStatus> statuses = new ConcurrentHashMap<>();

    public void start() throws Exception {
        parseConfig();
        startHttp();
        reconcileWithRetry();
    }

    private void parseConfig() {
        String json = AppConfig.requireEnv("DEPLOYMENT_CONFIG");
        String envPrefix = AppConfig.env("ENV_PREFIX", "dev");
        String appPrefix = AppConfig.env("APP_PREFIX", "mske");

        try {
            JsonNode root = mapper.readTree(json);
            JsonNode svcs = root.get("services");
            for (int si = 0; si < svcs.size(); si++) {
                JsonNode svc = svcs.get(si);
                String name = envPrefix + "-" + appPrefix + "-service-" + si;
                int topicCount = svc.get("topics").asInt();
                int partitions = svc.get("partitionsPerTopic").asInt();
                var topics = new ArrayList<TopicDef>();
                for (int ti = 0; ti < topicCount; ti++) {
                    topics.add(new TopicDef(name + "-topic-" + ti, partitions));
                }
                services.add(new ServiceDef(si, name, topics));
                statuses.put(si, new ServiceStatus(Status.pending, topics.stream().map(TopicDef::name).toList(), null, 0, 0));
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse DEPLOYMENT_CONFIG", e);
        }
    }

    private void reconcileWithRetry() throws InterruptedException {
        while (true) {
            long now = System.currentTimeMillis();
            var due = services.stream().filter(s -> {
                var st = statuses.get(s.index);
                return st.status != Status.ready && now >= st.nextRetryAt;
            }).toList();

            if (!due.isEmpty()) reconcileServices(due);

            boolean allReady = services.stream().allMatch(s -> statuses.get(s.index).status == Status.ready);
            if (allReady) {
                cleanupStaleTopics();
                log.info("All services ready");
                return;
            }
            Thread.sleep(2000);
        }
    }

    private void reconcileServices(List<ServiceDef> due) {
        var factory = new KafkaClientFactory();
        try (AdminClient admin = factory.createAdminClient()) {
            Set<String> existing = admin.listTopics().names().get();

            for (var svc : due) {
                try {
                    reconcileService(admin, svc, existing);
                    statuses.put(svc.index, new ServiceStatus(Status.ready, svc.topics.stream().map(TopicDef::name).toList(), null, statuses.get(svc.index).attempts + 1, 0));
                    log.info("Service {} topics ready", svc.index);
                } catch (Exception e) {
                    int attempts = statuses.get(svc.index).attempts + 1;
                    long backoff = Math.min(5000L * (1L << (attempts - 1)), 30000);
                    statuses.put(svc.index, new ServiceStatus(Status.pending, svc.topics.stream().map(TopicDef::name).toList(), e.getMessage(), attempts, System.currentTimeMillis() + backoff));
                    log.warn("Service {} not ready (attempt {}), retry in {}ms: {}", svc.index, attempts, backoff, e.getMessage());
                }
            }
        } catch (Exception e) {
            log.error("Failed to create admin client", e);
        }
    }

    private void cleanupStaleTopics() {
        String prefix = AppConfig.env("ENV_PREFIX", "dev") + "-" + AppConfig.env("APP_PREFIX", "mske") + "-service-";
        Set<String> activeTopics = new HashSet<>();
        services.forEach(s -> s.topics.forEach(t -> activeTopics.add(t.name)));

        var factory = new KafkaClientFactory();
        try (AdminClient admin = factory.createAdminClient()) {
            Set<String> existing = admin.listTopics().names().get();
            var stale = existing.stream().filter(t -> t.startsWith(prefix) && !activeTopics.contains(t)).toList();
            if (stale.isEmpty()) { log.info("No stale topics to clean up"); return; }
            log.info("Deleting {} stale topics: {}", stale.size(), stale);
            admin.deleteTopics(stale).all().get();
            log.info("Stale topic cleanup complete");
        } catch (Exception e) {
            log.warn("Stale topic cleanup failed (non-fatal): {}", e.getMessage());
        }
    }

    private void reconcileService(AdminClient admin, ServiceDef svc, Set<String> existing) throws Exception {
        var toCreate = svc.topics.stream().filter(t -> !existing.contains(t.name)).toList();

        if (!toCreate.isEmpty()) {
            var newTopics = toCreate.stream().map(t -> new NewTopic(t.name, t.partitions, (short) 3)
                    .configs(Map.of("retention.ms", "86400000", "compression.type", "gzip"))).toList();
            admin.createTopics(newTopics).all().get();
            toCreate.forEach(t -> existing.add(t.name));
            log.info("Created {} topics for service {}", toCreate.size(), svc.index);
        }

        // Verify partition counts
        var topicNames = svc.topics.stream().map(TopicDef::name).filter(existing::contains).toList();
        if (!topicNames.isEmpty()) {
            var desc = admin.describeTopics(topicNames).allTopicNames().get();
            for (var td : svc.topics) {
                var info = desc.get(td.name);
                if (info != null && info.partitions().size() < td.partitions) {
                    admin.createPartitions(Map.of(td.name, NewPartitions.increaseTo(td.partitions))).all().get();
                    log.info("Expanded partitions for {} from {} to {}", td.name, info.partitions().size(), td.partitions);
                }
            }
        }
    }

    private void startHttp() throws IOException {
        int port = AppConfig.envInt("PORT", 3000);
        var server = HttpServer.create(new InetSocketAddress(port), 0);

        server.createContext("/health", ex -> {
            respond(ex, 200, """
                {"status":"healthy","timestamp":"%s"}""".formatted(java.time.Instant.now()));
        });

        server.createContext("/topics/status", ex -> {
            String query = ex.getRequestURI().getQuery();
            if (query == null || !query.contains("service=")) { respond(ex, 400, "{\"error\":\"service param required\"}"); return; }
            int si = Integer.parseInt(query.split("service=")[1].split("&")[0]);
            var st = statuses.get(si);
            if (st == null) { respond(ex, 404, "{\"error\":\"not found\"}"); return; }
            respond(ex, 200, mapper.writeValueAsString(Map.of("status", st.status.name(), "topics", st.topics, "attempts", st.attempts)));
        });

        server.createContext("/topics/summary", ex -> {
            long totalLeaders = services.stream().flatMap(s -> s.topics.stream()).mapToLong(TopicDef::partitions).sum();
            long ready = services.stream().filter(s -> statuses.get(s.index).status == Status.ready).count();
            respond(ex, 200, mapper.writeValueAsString(Map.of(
                    "services", Map.of("ready", ready, "total", services.size()),
                    "topics", Map.of("total", services.stream().mapToLong(s -> s.topics.size()).sum()),
                    "partitions", Map.of("totalLeaders", totalLeaders, "totalReplicas", totalLeaders * 3))));
        });

        server.setExecutor(null);
        server.start();
        log.info("Orchestrator HTTP server started on port {}", port);
    }

    private void respond(com.sun.net.httpserver.HttpExchange ex, int code, String body) throws IOException {
        ex.getResponseHeaders().set("Content-Type", "application/json");
        byte[] bytes = body.getBytes();
        ex.sendResponseHeaders(code, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.getResponseBody().close();
    }
}
