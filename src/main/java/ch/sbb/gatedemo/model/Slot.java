package ch.sbb.gatedemo.model;

/**
 * One record's place in its key's queue, keyed by the input offset.
 *
 * Either side may create it. The gate creates it when it reads the input record; a worker's
 * answer creates it when the worker got there first. {@code verdict == null} means the answer has
 * not come back yet.
 */
public record Slot(long createdAt, long producedAt, String verdict, String worker, long serviceMs) {

    public static Slot reserved(long now, long producedAt) {
        return new Slot(now, producedAt, null, null, 0L);
    }

    public static Slot early(long now, long producedAt, String verdict, String worker, long serviceMs) {
        return new Slot(now, producedAt, verdict, worker, serviceMs);
    }

    public boolean isAnswered() {
        return verdict != null;
    }

    public Slot answered(String verdict, String worker, long serviceMs) {
        return new Slot(createdAt, producedAt, verdict, worker, serviceMs);
    }
}
