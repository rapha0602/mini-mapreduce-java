package br.com.rapha.mapreduce.util;

public final class Timer {
    private final long startNanos;

    private Timer() {
        this.startNanos = System.nanoTime();
    }

    public static Timer start() {
        return new Timer();
    }

    public long elapsedMillis() {
        return (System.nanoTime() - startNanos) / 1_000_000L;
    }
}
