package ch.sbb.gatedemo.verifier;

import ch.sbb.gatedemo.Env;
import ch.sbb.gatedemo.Json;
import ch.sbb.gatedemo.Topics;
import ch.sbb.gatedemo.model.OutputMessage;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * Reads ordered-output and checks the only thing that matters: for every key, the sequence numbers
 * come out strictly increasing. Also prints the throughput, so you can compare it with what a
 * single blocking process() could have managed.
 */
public final class VerifierApp {

    private static final Logger log = LoggerFactory.getLogger("verifier");

    private VerifierApp() {
    }

    public static void run(String[] args) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.bootstrap());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, Env.str("VERIFIER_GROUP", "order-verifier"));
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        Map<String, Long> lastOffset = new TreeMap<>();
        long total = 0;
        long violations = 0;
        long latencySum = 0;
        long serviceSum = 0;
        long windowStart = System.currentTimeMillis();
        long windowCount = 0;

        int serviceAvgMs = Env.i("SERVICE_AVG_MS", 650);
        double sequentialCeiling = 1000.0 / Math.max(1, serviceAvgMs);

        log.info("watching {} - a single blocking process() would top out near {} msg/s",
                Topics.OUTPUT, String.format("%.1f", sequentialCeiling));

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(List.of(Topics.OUTPUT));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    OutputMessage out = Json.read(record.value(), OutputMessage.class);
                    Long previous = lastOffset.get(out.key());

                    // Per key, input offsets must come out strictly increasing. That is the claim.
                    if (previous != null && out.inputOffset() <= previous) {
                        violations++;
                        log.error("OUT OF ORDER on {}: saw offset {} after offset {}",
                                out.key(), out.inputOffset(), previous);
                    }
                    lastOffset.put(out.key(), out.inputOffset());

                    total++;
                    windowCount++;
                    latencySum += out.endToEndMs();
                    serviceSum += out.serviceMs();
                }

                long now = System.currentTimeMillis();
                if (now - windowStart >= 5000) {
                    double rate = windowCount * 1000.0 / (now - windowStart);
                    log.info("out={} | {} msg/s | violations={} | avg end-to-end {} ms | avg service call {} ms | keys {}",
                            total,
                            String.format("%.1f", rate),
                            violations,
                            total == 0 ? 0 : latencySum / total,
                            total == 0 ? 0 : serviceSum / total,
                            lastOffset.size());
                    if (violations == 0 && total > 0) {
                        log.info("per-key ordering intact across {} messages ({}x the sequential ceiling)",
                                total, String.format("%.1f", rate / sequentialCeiling));
                    }
                    windowStart = now;
                    windowCount = 0;
                }
            }
        }
    }
}
