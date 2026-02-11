package br.com.rapha.mapreduce.core;

import br.com.rapha.mapreduce.io.KVPair;

import java.util.*;

/**
 * Shuffle: merge all intermediate KVPairs for a partition and group by key.
 */
public final class ShuffleSort {

    public Map<String, List<String>> groupByKey(List<KVPair> pairs) {
        // sort by key for determinism
        pairs.sort(Comparator.comparing(kv -> kv.key));

        Map<String, List<String>> grouped = new LinkedHashMap<>();
        for (KVPair kv : pairs) {
            grouped.computeIfAbsent(kv.key, k -> new ArrayList<>()).add(kv.value);
        }
        return grouped;
    }
}
