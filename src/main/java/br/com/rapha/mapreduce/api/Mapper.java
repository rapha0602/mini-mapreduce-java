package br.com.rapha.mapreduce.api;

import br.com.rapha.mapreduce.core.Context;

/**
 * Mapper receives a record (line) and emits zero or more key-value pairs.
 */
@FunctionalInterface
public interface Mapper {
    void map(String record, Context ctx);
}
