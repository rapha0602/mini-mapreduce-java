package br.com.rapha.mapreduce.io;

import java.util.Objects;

public final class KVPair {
    public final String key;
    public final String value;

    public KVPair(String key, String value) {
        this.key = Objects.requireNonNull(key, "key");
        this.value = Objects.requireNonNull(value, "value");
    }
}
