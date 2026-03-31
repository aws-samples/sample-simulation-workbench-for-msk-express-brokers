package msk.workbench.config;

import java.util.Arrays;
import java.util.List;

/**
 * Workbench service config parsed from env vars.
 * Mirrors workbench-config-service.ts.
 */
public class WorkbenchConfig {
    private final int serviceIndex;
    private final String serviceName;
    private final List<String> topics;
    private final int partitionsPerTopic;
    private final int messageSizeBytes;
    private final int taskCpu;

    public WorkbenchConfig() {
        this.serviceIndex = Integer.parseInt(AppConfig.requireEnv("SERVICE_INDEX"));
        this.serviceName = AppConfig.requireEnv("SERVICE_NAME");
        this.topics = Arrays.stream(AppConfig.requireEnv("KAFKA_TOPICS").split(","))
                .map(String::trim).filter(s -> !s.isEmpty()).toList();
        this.partitionsPerTopic = Integer.parseInt(AppConfig.requireEnv("PARTITIONS_PER_TOPIC"));
        this.messageSizeBytes = Integer.parseInt(AppConfig.requireEnv("MESSAGE_SIZE_BYTES"));
        this.taskCpu = AppConfig.envInt("TASK_CPU", 256);

        if (topics.isEmpty()) throw new IllegalStateException("KAFKA_TOPICS must contain at least one topic");
        if (partitionsPerTopic < 1) throw new IllegalStateException("PARTITIONS_PER_TOPIC must be >= 1");
        if (messageSizeBytes < 1 || messageSizeBytes > 1_048_576) throw new IllegalStateException("MESSAGE_SIZE_BYTES must be 1-1048576");
    }

    public int serviceIndex() { return serviceIndex; }
    public String serviceName() { return serviceName; }
    public List<String> topics() { return topics; }
    public int partitionsPerTopic() { return partitionsPerTopic; }
    public int messageSizeBytes() { return messageSizeBytes; }
    public int taskCpu() { return taskCpu; }
    public String consumerGroupId() { return serviceName + "-consumer-group"; }
    public int producerThreadCount() { return Math.max(1, taskCpu / 256); }
}
