package br.com.rapha.mapreduce.api;

import br.com.rapha.mapreduce.core.Context;

import java.util.List;

/**
 * Reducer receives a key and all its values and emits zero or more output pairs.
 */
@FunctionalInterface
public interface Reducer {
    void reduce(String key, List<String> values, Context ctx);
}
