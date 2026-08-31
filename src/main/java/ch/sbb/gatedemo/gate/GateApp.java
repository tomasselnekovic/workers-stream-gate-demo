package ch.sbb.gatedemo.gate;

import ch.sbb.gatedemo.Env;
import ch.sbb.gatedemo.Topics;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public final class GateApp {

    private static final Logger log = LoggerFactory.getLogger("gate-app");

    private GateApp() {
    }

    public static void run(String[] args) throws Exception {
        long timeoutMs = Env.l("SLOT_TIMEOUT_MS", 120_000);
        long punctuateMs = Env.l("PUNCTUATE_MS", 1_000);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, Env.str("APPLICATION_ID", "gate-demo-onehop"));
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, Env.bootstrap());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, "1");
        props.put(StreamsConfig.STATE_DIR_CONFIG, Env.str("STATE_DIR", "/tmp/kafka-streams"));
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Env.str("COMMIT_INTERVAL_MS", "200"));
        // readUpTo and the slot must advance atomically with the input offset.
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
                Env.str("PROCESSING_GUARANTEE", StreamsConfig.EXACTLY_ONCE_V2));

        // The changelog is where the volume is: three records per message. Roll segments early and
        // let the cleaner run aggressively, so the compacted topic stays near the live store size.
        Map<String, String> changelog = new HashMap<>();
        changelog.put("segment.bytes", "16777216");
        changelog.put("min.cleanable.dirty.ratio", "0.1");
        changelog.put("delete.retention.ms", "60000");

        StoreBuilder<KeyValueStore<String, String>> slots = Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(GateProcessor.STORE),
                        Serdes.String(), Serdes.String())
                .withLoggingEnabled(changelog);

        var stringDe = Serdes.String().deserializer();
        var stringSer = Serdes.String().serializer();

        Topology topology = new Topology();
        topology.addSource("input-source", stringDe, stringDe, Topics.INPUT);
        topology.addSource("evaluated-source", stringDe, stringDe, Topics.EVALUATED);
        topology.addProcessor("gate",
                () -> new GateProcessor(timeoutMs, punctuateMs),
                "input-source", "evaluated-source");
        topology.addStateStore(slots, "gate");
        topology.addSink("output-sink", Topics.OUTPUT, stringSer, stringSer, "gate");

        log.info("topology:\n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);
        CountDownLatch latch = new CountDownLatch(1);

        streams.setUncaughtExceptionHandler(e -> {
            log.error("stream thread died", e);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            latch.countDown();
        }));

        streams.start();
        log.info("gate running — one hop, head released only at or below readUpTo; timeout {} ms", timeoutMs);
        latch.await();
    }
}
