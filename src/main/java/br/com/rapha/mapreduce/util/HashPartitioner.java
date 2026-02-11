package br.com.rapha.mapreduce.util;

import br.com.rapha.mapreduce.api.Partitioner;

public final class HashPartitioner implements Partitioner {
    @Override
    public int partition(String key, int numPartitions) {
        if (numPartitions <= 0) throw new IllegalArgumentException("numPartitions must be > 0");
        return Math.floorMod(key.hashCode(), numPartitions);
    }
}
