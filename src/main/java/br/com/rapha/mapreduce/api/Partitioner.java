package br.com.rapha.mapreduce.api;

/**
 * Partitioner decides which reducer partition a key belongs to.
 */
@FunctionalInterface
public interface Partitioner {
    int partition(String key, int numPartitions);
}
