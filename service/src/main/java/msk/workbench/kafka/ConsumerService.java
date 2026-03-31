package msk.workbench.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import msk.workbench.config.WorkbenchConfig;
import msk.workbench.metrics.MetricsService;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka consumer with CooperativeStickyAssignor.
 * Single consumer thread (Kafka consumer is not thread-safe).
 * Mirrors consumer-worker.ts.
 */
public class ConsumerService {
    private static final Logger log = LoggerFactory.getLogger(ConsumerService.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    private final WorkbenchConfig config;
    private final KafkaClientFactory factory;
    private final MetricsService metrics;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong totalReceived = new AtomicLong();
    private ExecutorService executor;
    private volatile KafkaConsumer<String, String> consumer;

    public ConsumerService(WorkbenchConfig config, KafkaClientFactory factory, MetricsService metrics) {
        this.config = config;
        this.factory = factory;
        this.metrics = metrics;
    }

    public void start() {
        log.info("Starting consumer for group={}, topics={}", config.consumerGroupId(), config.topics());
        running.set(true);
        executor = Executors.newSingleThreadExecutor();
        executor.submit(this::consumerLoop);
    }

    private void consumerLoop() {
        consumer = factory.createConsumer(config.consumerGroupId());
        consumer.subscribe(config.topics());
        // Register consumer's built-in metrics (lag, rebalance count, etc.)
        metrics.registerKafkaMetrics(consumer::metrics);
        log.info("Consumer subscribed to {} topics", config.topics().size());

        try {
            while (running.get()) {
                var records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) continue;

                int count = records.count();
                totalReceived.addAndGet(count);
                metrics.addReceived(count);

                for (var record : records) {
                    try {
                        JsonNode node = mapper.readTree(record.value());
                        JsonNode ts = node.get("timestamp");
                        if (ts != null && ts.isNumber()) {
                            long latency = System.currentTimeMillis() - ts.longValue();
                            if (latency >= 0 && latency < 60_000) {
                                metrics.recordLatency(latency);
                            }
                        }
                    } catch (Exception ignored) {}
                }
            }
        } catch (WakeupException e) {
            // Expected on shutdown via consumer.wakeup()
            if (running.get()) log.error("Unexpected WakeupException", e);
        } catch (Exception e) {
            if (running.get()) log.error("Consumer loop error", e);
        } finally {
            consumer.close();
            log.info("Consumer stopped. Total received: {}", totalReceived.get());
        }
    }

    public void stop() {
        running.set(false);
        if (consumer != null) consumer.wakeup();
        if (executor != null) executor.shutdownNow();
    }

    public long getTotalReceived() { return totalReceived.get(); }
}
