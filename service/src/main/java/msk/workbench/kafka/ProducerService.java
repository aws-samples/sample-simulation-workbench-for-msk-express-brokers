package msk.workbench.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import msk.workbench.config.AppConfig;
import msk.workbench.config.WorkbenchConfig;
import msk.workbench.metrics.MetricsService;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Multi-threaded Kafka producer with batch sends and round-robin topic selection.
 * Mirrors producer-worker.ts — each thread is its own producer with its own connection.
 */
public class ProducerService {
    private static final Logger log = LoggerFactory.getLogger(ProducerService.class);
    private static final int BATCH_SIZE = Math.max(50, AppConfig.envInt("TASK_CPU", 256));
    private static final ObjectMapper mapper = new ObjectMapper();
    private static final char[] PADDING_CHARS = new char[1_048_576];
    static { java.util.Arrays.fill(PADDING_CHARS, 'x'); }

    private final WorkbenchConfig config;
    private final KafkaClientFactory factory;
    private final MetricsService metrics;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong totalSent = new AtomicLong();
    private ExecutorService executor;
    private final List<KafkaProducer<String, String>> producers = new ArrayList<>();

    public ProducerService(WorkbenchConfig config, KafkaClientFactory factory, MetricsService metrics) {
        this.config = config;
        this.factory = factory;
        this.metrics = metrics;
    }

    public void start() {
        int threads = config.producerThreadCount();
        log.info("Starting {} producer threads", threads);
        running.set(true);
        executor = Executors.newFixedThreadPool(threads);

        for (int i = 0; i < threads; i++) {
            final int threadId = i;
            executor.submit(() -> producerLoop(threadId));
            if (i < threads - 1) {
                try { Thread.sleep(2000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            }
        }
    }

    private void producerLoop(int threadId) {
        var producer = factory.createProducer();
        synchronized (producers) { producers.add(producer); }
        metrics.registerKafkaMetrics(producer::metrics);
        log.info("Producer thread {} started", threadId);

        long localSeq = 0;
        String padding = buildPadding();
        byte[] svcNameBytes = config.serviceName().getBytes(StandardCharsets.UTF_8);
        // Pre-compute topic list size to avoid repeated calls
        int topicCount = config.topics().size();
        long seqCounter = 0;

        try {
            while (running.get()) {
                try {
                    for (int i = 0; i < BATCH_SIZE; i++) {
                        String topic = config.topics().get((int) (seqCounter++ % topicCount));
                        long now = System.currentTimeMillis();

                        // Build JSON directly as string — avoids Jackson DOM overhead
                        String value = "{\"messageId\":\"" + config.serviceName() + "-" + now + "-" + (seqCounter & 0xFFFFFFL)
                                + "\",\"timestamp\":" + now
                                + ",\"serviceIndex\":" + config.serviceIndex()
                                + ",\"serviceName\":\"" + config.serviceName()
                                + "\",\"topic\":\"" + topic
                                + "\",\"sequenceNumber\":" + seqCounter
                                + ",\"messageSizeBytes\":" + config.messageSizeBytes()
                                + (padding != null ? ",\"padding\":\"" + padding + "\"" : "")
                                + "}";

                        var record = new ProducerRecord<>(topic, config.serviceName() + "-" + seqCounter, value);
                        record.headers().add(new RecordHeader("service-name", svcNameBytes));
                        producer.send(record);
                    }
                    // No flush() — let the producer batch internally via linger.ms/batch.size
                    totalSent.addAndGet(BATCH_SIZE);
                    metrics.addSent(BATCH_SIZE);
                } catch (Exception e) {
                    log.warn("Producer thread {} send error: {}", threadId, e.getMessage());
                    Thread.sleep(100);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            producer.close();
            log.info("Producer thread {} stopped", threadId);
        }
    }

    private String buildPadding() {
        ObjectNode sample = mapper.createObjectNode();
        sample.put("messageId", "x".repeat(60));
        sample.put("timestamp", System.currentTimeMillis());
        sample.put("serviceIndex", config.serviceIndex());
        sample.put("serviceName", config.serviceName());
        sample.put("topic", config.topics().getFirst());
        sample.put("sequenceNumber", 999999L);
        sample.put("messageSizeBytes", config.messageSizeBytes());

        int baseSize = sample.toString().getBytes().length;
        int needed = config.messageSizeBytes() - baseSize - 20;
        return needed > 0 ? "x".repeat(needed) : null;
    }

    public void stop() {
        running.set(false);
        if (executor != null) executor.shutdownNow();
        synchronized (producers) { producers.forEach(KafkaProducer::close); }
        log.info("ProducerService stopped. Total sent: {}", totalSent.get());
    }

    public long getTotalSent() { return totalSent.get(); }
}
