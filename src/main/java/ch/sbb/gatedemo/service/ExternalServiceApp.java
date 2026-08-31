package ch.sbb.gatedemo.service;

import ch.sbb.gatedemo.Env;
import ch.sbb.gatedemo.Json;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Stands in for the slow thing: an enrichment API, a database, a model server. It does nothing
 * except take a long time.
 */
public final class ExternalServiceApp {

    private static final Logger log = LoggerFactory.getLogger("external-service");
    private static final AtomicInteger IN_FLIGHT = new AtomicInteger();
    private static final AtomicInteger PEAK = new AtomicInteger();
    private static final AtomicLong HANDLED = new AtomicLong();

    private ExternalServiceApp() {
    }

    public static void run(String[] args) throws Exception {
        int port = Env.i("SERVICE_PORT", 8080);
        int minMs = Env.i("SERVICE_MIN_MS", 400);
        int maxMs = Env.i("SERVICE_MAX_MS", 900);
        int backlog = Env.i("SERVICE_BACKLOG", 4096);

        HttpServer server = HttpServer.create(new InetSocketAddress(port), backlog);
        // Every request just sleeps, so virtual threads let this hold hundreds of calls at once
        // without hundreds of platform threads.
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/evaluate", exchange -> {
            int now = IN_FLIGHT.incrementAndGet();
            PEAK.accumulateAndGet(now, Math::max);
            try {
                byte[] body = exchange.getRequestBody().readAllBytes();
                long delay = ThreadLocalRandom.current().nextInt(minMs, Math.max(minMs + 1, maxMs));
                Thread.sleep(delay);

                String reading = new String(body, StandardCharsets.UTF_8);
                String verdict = verdictFor(reading);
                byte[] response = Json.bytes(Map.of("verdict", verdict, "serviceMs", delay));

                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, response.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(response);
                }
                HANDLED.incrementAndGet();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                exchange.sendResponseHeaders(503, -1);
            } finally {
                IN_FLIGHT.decrementAndGet();
                exchange.close();
            }
        });

        server.createContext("/health", exchange -> {
            byte[] ok = "ok".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, ok.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(ok);
            }
            exchange.close();
        });

        Thread reporter = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                log.info("handled={} inFlight={} peakConcurrency={}", HANDLED.get(), IN_FLIGHT.get(), PEAK.get());
            }
        });
        reporter.setDaemon(true);
        reporter.start();

        server.start();
        log.info("listening on :{} - every call takes {}-{} ms", port, minMs, maxMs);
        Thread.currentThread().join();
    }

    private static String verdictFor(String reading) {
        int hash = Math.abs(reading.hashCode());
        int bucket = hash % 100;
        if (bucket < 70) {
            return "OK";
        }
        return bucket < 92 ? "WARN" : "CRITICAL";
    }
}
