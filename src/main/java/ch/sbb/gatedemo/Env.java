package ch.sbb.gatedemo;

public final class Env {

    private Env() {
    }

    public static String str(String name, String def) {
        String v = System.getenv(name);
        return (v == null || v.isBlank()) ? def : v.trim();
    }

    public static int i(String name, int def) {
        try {
            return Integer.parseInt(str(name, Integer.toString(def)));
        } catch (NumberFormatException e) {
            return def;
        }
    }

    public static long l(String name, long def) {
        try {
            return Long.parseLong(str(name, Long.toString(def)));
        } catch (NumberFormatException e) {
            return def;
        }
    }

    public static String bootstrap() {
        return str("BOOTSTRAP_SERVERS", "kafka:9092");
    }

    /** The container hostname gives a readable worker id with no extra configuration. */
    public static String instanceId(String prefix) {
        return str("INSTANCE_ID", prefix + "-" + str("HOSTNAME", "local"));
    }
}
