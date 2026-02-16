package com.fanout.core.model;

public final class SinkResult {

    public enum Status {
        SUCCESS,
        FAILURE,
        RETRYABLE_FAILURE
    }

    private final Status status;
    private final String sinkType;
    private final String message;
    private final long latencyMs;
    private final Throwable cause;

    private SinkResult(Status status, String sinkType, String message, long latencyMs, Throwable cause) {
        this.status = status;
        this.sinkType = sinkType;
        this.message = message;
        this.latencyMs = latencyMs;
        this.cause = cause;
    }

    public static SinkResult success(String sinkType, long latencyMs) {
        return new SinkResult(Status.SUCCESS, sinkType, "OK", latencyMs, null);
    }

    public static SinkResult failure(String sinkType, String message, Throwable cause) {
        return new SinkResult(Status.FAILURE, sinkType, message, 0, cause);
    }

    public static SinkResult retryableFailure(String sinkType, String message, Throwable cause) {
        return new SinkResult(Status.RETRYABLE_FAILURE, sinkType, message, 0, cause);
    }

    public Status getStatus() {
        return status;
    }

    public String getSinkType() {
        return sinkType;
    }

    public String getMessage() {
        return message;
    }

    public long getLatencyMs() {
        return latencyMs;
    }

    public Throwable getCause() {
        return cause;
    }

    public boolean isSuccess() {
        return status == Status.SUCCESS;
    }

    public boolean isRetryable() {
        return status == Status.RETRYABLE_FAILURE;
    }

    @Override
    public String toString() {
        return "SinkResult{status=" + status + ", sink=" + sinkType + ", msg='" + message + "', latency=" + latencyMs + "ms}";
    }
}
