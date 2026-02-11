package br.com.rapha.mapreduce.examples;

import br.com.rapha.mapreduce.api.Mapper;
import br.com.rapha.mapreduce.api.Reducer;
import br.com.rapha.mapreduce.core.Context;

import java.util.List;

/**
 * WordCount example.
 * Map: emit (word, "1")
 * Reduce: sum values -> emit (word, count)
 */
public final class WordCount {

    public static Mapper mapper() {
        return (record, ctx) -> {
            if (record == null || record.isBlank()) return;
            String[] tokens = record.toLowerCase().split("[^a-z0-9à-ÿ]+");
            for (String t : tokens) {
                if (!t.isBlank()) ctx.write(t, "1");
            }
        };
    }

    public static Reducer reducer() {
        return (key, values, ctx) -> {
            long sum = 0;
            for (String v : values) {
                try { sum += Long.parseLong(v); } catch (NumberFormatException ignored) {}
            }
            ctx.write(key, Long.toString(sum));
        };
    }
}
