package ch.sbb.gatedemo;

public final class Topics {

    /**
     * Read by two independent consumers: the workers' share group, and the gate. There is no work
     * topic — the gate never republishes anything.
     */
    public static final String INPUT = "input-events";

    public static final String EVALUATED = "evaluated-events";
    public static final String OUTPUT = "ordered-output";

    private Topics() {
    }
}
