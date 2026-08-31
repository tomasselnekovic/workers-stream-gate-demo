package ch.sbb.gatedemo.model;

public record Evaluated(String key, long inputOffset, String verdict, String worker,
                        long serviceMs, long producedAt) {
}
