package msk.workbench.metrics;

import msk.workbench.config.AppConfig;
import msk.workbench.config.WorkbenchConfig;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.cloudwatch.model.*;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * CloudWatch metrics publisher. Publishes every 5s.
 * Publishes both custom app metrics AND Kafka client built-in metrics.
 */
public class MetricsService {
    private static final Logger log = LoggerFactory.getLogger(MetricsService.class);
    private static final String NAMESPACE = "MSKExpress/Kafka";
    private static final int FLUSH_INTERVAL_MS = 5000;
    private static final int MAX_LATENCY_SAMPLES = 1000;

    private final WorkbenchConfig config;
    private final CloudWatchClient cw;
    private final AtomicLong sentCount = new AtomicLong();
    private final AtomicLong receivedCount = new AtomicLong();
    private final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
    private ScheduledExecutorService scheduler;

    // Kafka client metric suppliers — registered after producer/consumer start
    private final List<Supplier<Map<MetricName, ? extends Metric>>> kafkaMetricSources = new CopyOnWriteArrayList<>();

    public MetricsService(WorkbenchConfig config) {
        this.config = config;
        this.cw = CloudWatchClient.builder().region(Region.of(AppConfig.region())).build();
    }

    public void start() {
        scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(this::publish, FLUSH_INTERVAL_MS, FLUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("MetricsService started, flush every {}ms", FLUSH_INTERVAL_MS);
    }

    public void stop() {
        if (scheduler != null) scheduler.shutdownNow();
        publish();
        cw.close();
    }

    public void addSent(int n) { sentCount.addAndGet(n); }
    public void addReceived(int n) { receivedCount.addAndGet(n); }

    public void recordLatency(long ms) {
        latencies.add(ms);
        while (latencies.size() > MAX_LATENCY_SAMPLES) latencies.poll();
    }

    /** Register a Kafka client's metrics() supplier for built-in metric collection. */
    public void registerKafkaMetrics(Supplier<Map<MetricName, ? extends Metric>> source) {
        kafkaMetricSources.add(source);
    }

    private void publish() {
        try {
            long sent = sentCount.getAndSet(0);
            long received = receivedCount.getAndSet(0);
            double intervalSec = FLUSH_INTERVAL_MS / 1000.0;
            double sentPerSec = sent / intervalSec;
            double receivedPerSec = received / intervalSec;

            // Drain latencies
            var samples = new ArrayList<Long>();
            Long l;
            while ((l = latencies.poll()) != null) samples.add(l);

            double avgLat = 0, minLat = 0, maxLat = 0, p95Lat = 0, p99Lat = 0;
            if (!samples.isEmpty()) {
                long[] sorted = samples.stream().mapToLong(Long::longValue).sorted().toArray();
                avgLat = Arrays.stream(sorted).average().orElse(0);
                minLat = sorted[0];
                maxLat = sorted[sorted.length - 1];
                p95Lat = sorted[Math.min((int) (sorted.length * 0.95), sorted.length - 1)];
                p99Lat = sorted[Math.min((int) (sorted.length * 0.99), sorted.length - 1)];
            }

            Instant now = Instant.now();
            // Match Node's dimension: NODE_ENV=production is set by CDK
            Dimension svcDim = Dimension.builder().name("Service").value(config.serviceName()).build();
            Dimension envDim = Dimension.builder().name("Environment").value(AppConfig.env("NODE_ENV", "production")).build();
            List<Dimension> dims = List.of(svcDim, envDim);

            var data = new ArrayList<MetricDatum>();
            data.add(datum("MessagesSentPerSecond", sentPerSec, StandardUnit.COUNT_SECOND, now, dims));
            data.add(datum("MessagesReceivedPerSecond", receivedPerSec, StandardUnit.COUNT_SECOND, now, dims));
            data.add(datum("TotalMessagesSent", sent, StandardUnit.COUNT, now, List.of(svcDim)));
            data.add(datum("TotalMessagesReceived", received, StandardUnit.COUNT, now, List.of(svcDim)));
            data.add(datum("ActiveProducers", 1, StandardUnit.COUNT, now, dims));
            data.add(datum("ActiveConsumers", 1, StandardUnit.COUNT, now, dims));

            if (!samples.isEmpty()) {
                data.add(datum("MessageLatencyAverage", avgLat, StandardUnit.MILLISECONDS, now, dims));
                data.add(datum("MessageLatencyMin", minLat, StandardUnit.MILLISECONDS, now, dims));
                data.add(datum("MessageLatencyMax", maxLat, StandardUnit.MILLISECONDS, now, dims));
                data.add(datum("MessageLatencyP95", p95Lat, StandardUnit.MILLISECONDS, now, dims));
                data.add(datum("MessageLatencyP99", p99Lat, StandardUnit.MILLISECONDS, now, dims));
            }

            // Collect Kafka client built-in metrics
            collectKafkaClientMetrics(data, now, dims);

            // CloudWatch PutMetricData limit is 1000 datums per call; batch if needed
            for (int i = 0; i < data.size(); i += 25) {
                var batch = data.subList(i, Math.min(i + 25, data.size()));
                cw.putMetricData(PutMetricDataRequest.builder().namespace(NAMESPACE).metricData(batch).build());
            }

            log.info("Metrics published: sentPerSec={}, receivedPerSec={}, totalSent={}, totalReceived={}, avgLatency={}, p95={}, p99={}, samples={}",
                    String.format("%.2f", sentPerSec), String.format("%.2f", receivedPerSec),
                    sent, received, String.format("%.2f", avgLat), String.format("%.2f", p95Lat), String.format("%.2f", p99Lat), samples.size());
        } catch (Exception e) {
            log.error("Failed to publish metrics", e);
        }
    }

    /** Extract key Kafka client JMX metrics and add to CloudWatch batch. */
    private void collectKafkaClientMetrics(List<MetricDatum> data, Instant now, List<Dimension> dims) {
        // Target metrics from Kafka client internals
        var wanted = Set.of(
                "record-send-rate", "record-error-rate", "request-latency-avg",
                "batch-size-avg", "buffer-available-bytes",
                "records-consumed-rate", "records-lag-max",
                "rebalance-total", "rebalance-latency-avg", "commit-rate"
        );

        for (var source : kafkaMetricSources) {
            try {
                for (var entry : source.get().entrySet()) {
                    String name = entry.getKey().name();
                    if (!wanted.contains(name)) continue;
                    Object val = entry.getValue().metricValue();
                    if (val instanceof Double d && !d.isNaN() && !d.isInfinite()) {
                        String cwName = "Kafka/" + toCamelCase(name);
                        data.add(datum(cwName, d, StandardUnit.NONE, now, dims));
                    }
                }
            } catch (Exception e) {
                log.debug("Error collecting Kafka client metrics", e);
            }
        }
    }

    private static String toCamelCase(String dashed) {
        var sb = new StringBuilder();
        boolean upper = true;
        for (char c : dashed.toCharArray()) {
            if (c == '-') { upper = true; continue; }
            sb.append(upper ? Character.toUpperCase(c) : c);
            upper = false;
        }
        return sb.toString();
    }

    private MetricDatum datum(String name, double value, StandardUnit unit, Instant ts, List<Dimension> dims) {
        return MetricDatum.builder().metricName(name).value(value).unit(unit).timestamp(ts).dimensions(dims).build();
    }
}
