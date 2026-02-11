package br.com.rapha.mapreduce.core;

import br.com.rapha.mapreduce.api.Combiner;
import br.com.rapha.mapreduce.api.Mapper;
import br.com.rapha.mapreduce.api.Partitioner;
import br.com.rapha.mapreduce.io.KVPair;
import br.com.rapha.mapreduce.io.LineRecordReader;

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.Callable;

/**
 * Runs mapper over a list of files, returns intermediate partitions:
 * partitionId -> list of emitted KVPair
 */
public final class MapTask implements Callable<Map<Integer, List<KVPair>>> {
    private final List<File> files;
    private final Mapper mapper;
    private final Partitioner partitioner;
    private final int numReducers;
    private final Combiner combiner; // optional

    public MapTask(List<File> files, Mapper mapper, Partitioner partitioner, int numReducers, Combiner combiner) {
        this.files = Objects.requireNonNull(files);
        this.mapper = Objects.requireNonNull(mapper);
        this.partitioner = Objects.requireNonNull(partitioner);
        this.numReducers = numReducers;
        this.combiner = combiner;
    }

    @Override
    public Map<Integer, List<KVPair>> call() throws Exception {
        Context ctx = new Context();

        for (File f : files) {
            try (LineRecordReader rr = new LineRecordReader(f)) {
                while (rr.hasNext()) {
                    String line = rr.next();
                    if (line == null) break;
                    mapper.map(line, ctx);
                }
            } catch (IOException e) {
                throw new RuntimeException("Failed to read file: " + f, e);
            }
        }

        List<KVPair> emitted = ctx.drain();

        // Optional combiner (group by key -> combine -> re-expand)
        if (combiner != null && !emitted.isEmpty()) {
            Map<String, List<String>> grouped = new HashMap<>();
            for (KVPair kv : emitted) {
                grouped.computeIfAbsent(kv.key, k -> new ArrayList<>()).add(kv.value);
            }
            List<KVPair> combinedOut = new ArrayList<>();
            for (Map.Entry<String, List<String>> e : grouped.entrySet()) {
                List<String> newVals = combiner.combine(e.getKey(), e.getValue());
                for (String v : newVals) combinedOut.add(new KVPair(e.getKey(), v));
            }
            emitted = combinedOut;
        }

        Map<Integer, List<KVPair>> partitions = new HashMap<>();
        for (KVPair kv : emitted) {
            int pid = partitioner.partition(kv.key, numReducers);
            partitions.computeIfAbsent(pid, k -> new ArrayList<>()).add(kv);
        }
        return partitions;
    }
}
