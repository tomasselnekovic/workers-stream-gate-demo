package ch.sbb.gatedemo.gate;

import ch.sbb.gatedemo.Json;
import ch.sbb.gatedemo.Topics;
import ch.sbb.gatedemo.model.Evaluated;
import ch.sbb.gatedemo.model.InputMessage;
import ch.sbb.gatedemo.model.OutputMessage;
import ch.sbb.gatedemo.model.Slot;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Keeps the output in order, even though workers can answer out of order.
 *
 * <p>Workers read straight from the input topic, so an answer can show up before the gate has even
 * seen the record it belongs to. To handle that, the gate remembers the highest input offset it has
 * read so far ({@code readUpTo}). A record is only safe to release once it's both been read and
 * answered, and it's the oldest unreleased record for its key. If an answer arrives for something
 * not read yet, it's just kept aside until the gate catches up to it.
 *
 * <p>Everything is kept in one state store, keyed by {@code <record key> + 0x00 + <input offset>}
 * (the offset is zero-padded to 19 digits so it sorts correctly as a string). A separate meta entry,
 * keyed with a leading 0x00 so it always sorts first, holds the current {@code readUpTo} value.
 */
public class GateProcessor implements Processor<String, String, String, String> {

    public static final String STORE = "gate-slots";

    private static final char SEP = '\u0000';
    private static final String META_KEY = SEP + "readUpTo";
    private static final String LOWEST = "0000000000000000000";
    private static final String HIGHEST = "9999999999999999999";

    private static final Logger log = LoggerFactory.getLogger("gate");

    private final long timeoutMs;
    private final long punctuateMs;

    private ProcessorContext<String, String> context;
    private KeyValueStore<String, String> store;

    private long readUpTo = -1L;
    private long released;
    private long heldEarly;
    private long timedOut;
    private long discarded;
    private long lastReport = System.currentTimeMillis();
    private long lastReleasedCount;

    public GateProcessor(long timeoutMs, long punctuateMs) {
        this.timeoutMs = timeoutMs;
        this.punctuateMs = punctuateMs;
    }

    @Override
    public void init(ProcessorContext<String, String> context) {
        this.context = context;
        this.store = context.getStateStore(STORE);

        String meta = store.get(META_KEY);
        if (meta != null) {
            readUpTo = Long.parseLong(meta);
            log.info("restored readUpTo = {}", readUpTo);
        }
        context.schedule(Duration.ofMillis(punctuateMs), PunctuationType.WALL_CLOCK_TIME, this::punctuate);
    }

    @Override
    public void process(Record<String, String> record) {
        if (record.key() == null || record.value() == null) {
            return;
        }
        String topic = context.recordMetadata().map(RecordMetadata::topic).orElse("");
        if (Topics.INPUT.equals(topic)) {
            onInput(record);
        } else {
            onEvaluated(record);
        }
    }

    /**
     * The gate has now read this offset. Advancing readUpTo is what makes previously-held answers
     * releasable, so it is persisted in the same transaction as the offset commit.
     */
    private void onInput(Record<String, String> record) {
        long offset = context.recordMetadata().map(RecordMetadata::offset).orElse(-1L);
        if (offset < 0) {
            return;
        }
        if (offset > readUpTo) {
            readUpTo = offset;
            store.put(META_KEY, Long.toString(readUpTo));
        }

        String slotKey = slotKey(record.key(), offset);
        if (store.get(slotKey) == null) {
            InputMessage in = Json.read(record.value(), InputMessage.class);
            store.put(slotKey, Json.write(Slot.reserved(System.currentTimeMillis(), in.producedAt())));
        }
        drain(record.key());
    }

    /** An answer. It may arrive before the gate has read the record it belongs to. */
    private void onEvaluated(Record<String, String> record) {
        Evaluated e = Json.read(record.value(), Evaluated.class);
        String slotKey = slotKey(e.key(), e.inputOffset());
        long now = System.currentTimeMillis();

        String raw = store.get(slotKey);
        if (raw == null) {
            if (e.inputOffset() <= readUpTo) {
                return; // already released — a worker redelivery
            }
            // The worker got there first. Keep the answer; it is held until readUpTo catches up.
            store.put(slotKey, Json.write(
                    Slot.early(now, e.producedAt(), e.verdict(), e.worker(), e.serviceMs())));
            heldEarly++;
        } else {
            Slot slot = Json.read(raw, Slot.class);
            if (slot.isAnswered()) {
                return; // first answer wins
            }
            store.put(slotKey, Json.write(slot.answered(e.verdict(), e.worker(), e.serviceMs())));
        }
        drain(e.key());
    }

    /**
     * Release from the lowest offset for this key, while it is both read and answered.
     *
     * <p>The readUpTo test is the whole design: an answer above it is present but not eligible,
     * because an older record for this key may still arrive from the input topic.
     */
    private void drain(String key) {
        long now = System.currentTimeMillis();
        List<String> done = new ArrayList<>();
        List<OutputMessage> out = new ArrayList<>();

        try (KeyValueIterator<String, String> it = store.range(lowerBound(key), upperBound(key))) {
            while (it.hasNext()) {
                var entry = it.next();
                long offset = offsetOf(entry.key);
                if (offset > readUpTo) {
                    break; // not read yet — cannot own it
                }
                Slot slot = Json.read(entry.value, Slot.class);
                if (!slot.isAnswered()) {
                    break; // read, still waiting
                }
                done.add(entry.key);
                out.add(new OutputMessage(
                        key, offset, slot.verdict(), slot.worker(), slot.serviceMs(),
                        now - slot.createdAt(),
                        slot.producedAt() > 0 ? now - slot.producedAt() : 0L));
            }
        }

        for (int i = 0; i < done.size(); i++) {
            context.forward(new Record<>(key, Json.write(out.get(i)), now));
            store.delete(done.get(i));
            released++;
        }
    }

    /**
     * Entries for a key are contiguous, so one ordered pass sees each key's head first. Two ways a
     * head can be stuck, and they need opposite treatment.
     */
    private void punctuate(long timestamp) {
        long now = System.currentTimeMillis();

        List<String> stuckWaiting = new ArrayList<>();
        List<String> stuckUnread = new ArrayList<>();
        String lastKey = null;
        long pending = 0;

        try (KeyValueIterator<String, String> it = store.all()) {
            while (it.hasNext()) {
                var entry = it.next();
                if (META_KEY.equals(entry.key)) {
                    continue;
                }
                pending++;

                String key = keyOf(entry.key);
                if (key.equals(lastKey)) {
                    continue; // not the head of this key
                }
                lastKey = key;

                Slot slot = Json.read(entry.value, Slot.class);
                if (now - slot.createdAt() <= timeoutMs) {
                    continue;
                }
                if (offsetOf(entry.key) <= readUpTo && !slot.isAnswered()) {
                    stuckWaiting.add(entry.key);      // the answer never came
                } else if (offsetOf(entry.key) > readUpTo && slot.isAnswered()) {
                    stuckUnread.add(entry.key);       // an answer for a record we will never read
                }
            }
        }

        for (String slotKey : stuckWaiting) {
            String raw = store.get(slotKey);
            if (raw == null) {
                continue;
            }
            Slot slot = Json.read(raw, Slot.class);
            if (slot.isAnswered()) {
                continue;
            }
            log.warn("no answer for offset {} after {} ms — releasing it as TIMEOUT so key {} can move on",
                    offsetOf(slotKey), now - slot.createdAt(), keyOf(slotKey));
            store.put(slotKey, Json.write(slot.answered("TIMEOUT", "-", 0L)));
            timedOut++;
            drain(keyOf(slotKey));
        }

        for (String slotKey : stuckUnread) {
            // The gate will never read this offset: retention expired it, or the app was reset past
            // it. We never accepted the record, so the answer must not be forwarded.
            log.warn("discarding an answer for offset {} on key {} — the gate never read that record",
                    offsetOf(slotKey), keyOf(slotKey));
            store.delete(slotKey);
            discarded++;
        }

        if (now - lastReport >= 5000) {
            long delta = released - lastReleasedCount;
            log.info("readUpTo {} | released {} ({} msg/s) | pending {} | held-early {} | timeouts {} | discarded {}",
                    readUpTo, released,
                    String.format("%.0f", delta * 1000.0 / (now - lastReport)),
                    pending, heldEarly, timedOut, discarded);
            lastReport = now;
            lastReleasedCount = released;
        }
    }

    static String slotKey(String key, long offset) {
        return key + SEP + String.format("%019d", offset);
    }

    static String lowerBound(String key) {
        return key + SEP + LOWEST;
    }

    static String upperBound(String key) {
        return key + SEP + HIGHEST;
    }

    static String keyOf(String slotKey) {
        return slotKey.substring(0, slotKey.indexOf(SEP));
    }

    static long offsetOf(String slotKey) {
        return Long.parseLong(slotKey.substring(slotKey.indexOf(SEP) + 1));
    }
}
