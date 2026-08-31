package ch.sbb.gatedemo.producer;

import ch.sbb.gatedemo.Env;
import ch.sbb.gatedemo.Json;
import ch.sbb.gatedemo.Topics;
import ch.sbb.gatedemo.model.InputMessage;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;

public final class ProducerApp {

    private static final Logger log = LoggerFactory.getLogger("producer");

    private ProducerApp() {
    }

    public static void run(String[] args) throws Exception {
        int rate = Env.i("PRODUCE_RATE", 12);
        int keyCount = Env.i("KEY_COUNT", 5);
        long startDelay = Env.l("START_DELAY_SECONDS", 12);
        long total = Env.l("TOTAL_MESSAGES", -1);

        if (startDelay > 0) {
            log.info("waiting {}s so the workers have joined the share group first", startDelay);
            Thread.sleep(startDelay * 1000L);
        }

        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.bootstrap());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "10");
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, "131072");
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        long sent = 0;
        long windowStart = System.currentTimeMillis();
        long windowCount = 0;

        log.info("producing {} msg/s across {} keys to {}", rate, keyCount, Topics.INPUT);

        try (Producer<String, String> producer = new KafkaProducer<>(p)) {
            final long startedAt = System.nanoTime();

            while (total < 0 || sent < total) {
                // Token bucket: how many messages should have gone out by now? A per-message
                // Thread.sleep cannot pace hundreds per second, so send the shortfall in a burst.
                long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;
                long due = (elapsedMs * rate) / 1000L;
                long burst = due - sent;

                if (burst <= 0) {
                    Thread.sleep(2);
                    continue;
                }
                burst = Math.min(burst, 500);

                for (int i = 0; i < burst && (total < 0 || sent < total); i++) {
                    String key = "unit-" + (1 + ThreadLocalRandom.current().nextInt(keyCount));

                    InputMessage msg = new InputMessage(
                            key,
                            String.format("temp=%.1f vib=%.2f",
                                    40 + ThreadLocalRandom.current().nextDouble() * 40,
                                    ThreadLocalRandom.current().nextDouble()),
                            System.currentTimeMillis());

                    producer.send(new ProducerRecord<>(Topics.INPUT, key, Json.write(msg)), (md, ex) -> {
                        if (ex != null) {
                            log.error("send failed", ex);
                        }
                    });
                    sent++;
                    windowCount++;
                }

                long now = System.currentTimeMillis();
                if (now - windowStart >= 5000) {
                    log.info("produced {} total, {} msg/s over the last 5s", sent,
                            String.format("%.0f", windowCount * 1000.0 / (now - windowStart)));
                    windowStart = now;
                    windowCount = 0;
                }
            }
            producer.flush();
        }
        log.info("done, {} messages sent", sent);
    }
}
