package msk.workbench.config;

/** Simple env-var helper. */
public final class AppConfig {
    private AppConfig() {}

    public static String env(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v != null && !v.isBlank()) ? v : defaultValue;
    }

    public static String requireEnv(String key) {
        String v = System.getenv(key);
        if (v == null || v.isBlank()) throw new IllegalStateException("Required env var missing: " + key);
        return v;
    }

    public static int envInt(String key, int defaultValue) {
        String v = System.getenv(key);
        return (v != null && !v.isBlank()) ? Integer.parseInt(v) : defaultValue;
    }

    public static String region() { return env("AWS_REGION", "us-east-1"); }
    public static String clusterArn() { return requireEnv("MSK_CLUSTER_ARN"); }
    public static String clusterName() { return requireEnv("MSK_CLUSTER_NAME"); }
    public static String bootstrapServers() { return requireEnv("MSK_BOOTSTRAP_SERVERS"); }
    public static String clientId() { return "msk-express-app-client"; }
}
