package br.com.rapha.mapreduce.api;

import java.util.List;

/**
 * Optional: Combiner runs after each Map task to reduce intermediate data volume.
 * For simplicity we keep it string-based.
 */
@FunctionalInterface
public interface Combiner {
    List<String> combine(String key, List<String> values);
}
