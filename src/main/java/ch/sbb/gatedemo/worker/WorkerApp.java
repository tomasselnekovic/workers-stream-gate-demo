package ch.sbb.gatedemo.worker;

import ch.sbb.gatedemo.Env;
import ch.sbb.gatedemo.Json;
import ch.sbb.gatedemo.Topics;
import ch.sbb.gatedemo.model.Evaluated;
import ch.sbb.gatedemo.model.InputMessage;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A share-group consumer that fans a whole poll batch out at once.
 *
 * Two things make this fast:
 *
 * The input topic has ONE partition. A classic consumer group would cap us at one worker;
 * a share group lets every replica pull records off that same partition.</li>
 * A poll returns possibly many records, and every one of them is dispatched immediately on its
 * own virtual thread. The batch takes about as long as its slowest single call, not the sum
 * of all of them.
 *  *
 * Acknowledgement is implicit: the batch is acknowledged by {@code commitSync()}, which only
 * runs once every result is safely on evaluated-events.
 */
public final class WorkerApp {

    private static final Logger log = LoggerFactory.getLogger("worker");

    private WorkerApp() {
    }

    public static void run(String[] args) throws Exception {
        final String workerId = Env.instanceId("worker");
        final String group = Env.str("SHARE_GROUP", "evaluator-share-group");
        final String serviceUrl = Env.str("SERVICE_URL", "http://external-service:8080/evaluate");
        final int maxPoll = Env.i("MAX_POLL_RECORDS", 500);
        final int maxConcurrent = Env.i("MAX_CONCURRENT_CALLS", 120);

        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.bootstrap());
        c.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Integer.toString(maxPoll));
        c.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "100");
        c.put(ConsumerConfig.CLIENT_ID_CONFIG, workerId);

        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.bootstrap());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, "65536");
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        p.put(ProducerConfig.CLIENT_ID_CONFIG, workerId);

        // Virtual threads: one per in-flight call. A blocking HTTP call on a virtual thread costs
        // almost nothing, so "one thread per record in the batch" is a reasonable thing to do.
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .executor(pool)
                .build();

        // The only thing standing between us and flooding the service.
        Semaphore permits = new Semaphore(maxConcurrent);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        AtomicLong handled = new AtomicLong();
        AtomicLong lastReport = new AtomicLong(System.currentTimeMillis());
        AtomicLong lastCount = new AtomicLong();

        AtomicBoolean running = new AtomicBoolean(true);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> running.set(false)));

        log.info("{} joining share group '{}' on {} - up to {} records per poll, {} concurrent calls",
                workerId, group, Topics.INPUT, maxPoll, maxConcurrent);

        try (KafkaShareConsumer<String, String> consumer =
                     new KafkaShareConsumer<>(c, new StringDeserializer(), new StringDeserializer());
             Producer<String, String> producer = new KafkaProducer<>(p)) {

            consumer.subscribe(List.of(Topics.INPUT));

            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                if (records.isEmpty()) {
                    continue;
                }

                long batchStart = System.currentTimeMillis();
                List<Future<?>> futures = new ArrayList<>(records.count());

                // Every record in the batch is dispatched now. They wait on the semaphore, not on
                // each other.
                for (ConsumerRecord<String, String> record : records) {
                    futures.add(pool.submit(() -> {
                        permits.acquire();
                        int now = inFlight.incrementAndGet();
                        peak.accumulateAndGet(now, Math::max);
                        try {
                            evaluate(http, serviceUrl, workerId, producer, record);
                        } finally {
                            inFlight.decrementAndGet();
                            permits.release();
                        }
                        return null;
                    }));
                }
                for (Future<?> f : futures) {
                    f.get();
                }
                producer.flush();
                consumer.commitSync();

                long total = handled.addAndGet(records.count());
                long now = System.currentTimeMillis();
                long elapsed = now - lastReport.get();
                if (elapsed >= 5000) {
                    long delta = total - lastCount.getAndSet(total);
                    lastReport.set(now);
                    log.info("{} evaluated {} ({} msg/s) | last batch {} records in {} ms | peak concurrency {}",
                            workerId, total, String.format("%.0f", delta * 1000.0 / elapsed),
                            records.count(), now - batchStart, peak.get());
                }
            }
        } finally {
            pool.shutdown();
            log.info("{} stopped", workerId);
        }
    }

    private static void evaluate(HttpClient http, String serviceUrl, String workerId,
                                 Producer<String, String> producer, ConsumerRecord<String, String> record) {
        try {
            InputMessage in = Json.read(record.value(), InputMessage.class);
            // The worker reads the input topic directly, so the offset it needs is its own.
            long inputOffset = record.offset();

            HttpRequest request = HttpRequest.newBuilder(URI.create(serviceUrl))
                    .timeout(Duration.ofSeconds(30))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(in.reading() == null ? "" : in.reading(),
                            StandardCharsets.UTF_8))
                    .build();

            long started = System.currentTimeMillis();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            long serviceMs = System.currentTimeMillis() - started;

            String verdict = "UNKNOWN";
            if (response.statusCode() == 200) {
                @SuppressWarnings("unchecked")
                Map<String, Object> body = Json.read(response.body(), Map.class);
                Object v = body.get("verdict");
                if (v != null) {
                    verdict = v.toString();
                }
            }

            // The input offset goes straight back — it is how the gate finds the slot.
            Evaluated out = new Evaluated(in.key(), inputOffset, verdict, workerId,
                    serviceMs, in.producedAt());
            producer.send(new ProducerRecord<>(Topics.EVALUATED, in.key(), Json.write(out)));

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.error("evaluation failed for {} - the gate's punctuator will time that slot out",
                    record.key(), e);
        }
    }
}
