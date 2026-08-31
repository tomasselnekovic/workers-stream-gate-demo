package ch.sbb.gatedemo.model;

public record OutputMessage(String key, long inputOffset, String verdict, String worker,
                            long serviceMs, long waitedInGateMs, long endToEndMs) {
}
