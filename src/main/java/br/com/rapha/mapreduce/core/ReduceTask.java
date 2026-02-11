package br.com.rapha.mapreduce.core;

import br.com.rapha.mapreduce.api.Reducer;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;

/**
 * Runs reducer for a given partition.
 */
public final class ReduceTask implements Callable<Context> {
    private final Map<String, List<String>> grouped;
    private final Reducer reducer;

    public ReduceTask(Map<String, List<String>> grouped, Reducer reducer) {
        this.grouped = Objects.requireNonNull(grouped);
        this.reducer = Objects.requireNonNull(reducer);
    }

    @Override
    public Context call() {
        Context out = new Context();
        for (Map.Entry<String, List<String>> e : grouped.entrySet()) {
            reducer.reduce(e.getKey(), e.getValue(), out);
        }
        return out;
    }
}
