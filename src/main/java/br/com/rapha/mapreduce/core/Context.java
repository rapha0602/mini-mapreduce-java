package br.com.rapha.mapreduce.core;

import br.com.rapha.mapreduce.io.KVPair;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Simple in-memory context used by map/reduce to emit records.
 * For intermediate, MapTask creates its own Context; for output, ReduceTask writes to its own Context.
 */
public final class Context {
    private final List<KVPair> emitted = Collections.synchronizedList(new ArrayList<>());

    public void write(String key, String value) {
        emitted.add(new KVPair(key, value));
    }

    public List<KVPair> drain() {
        synchronized (emitted) {
            return new ArrayList<>(emitted);
        }
    }
}
