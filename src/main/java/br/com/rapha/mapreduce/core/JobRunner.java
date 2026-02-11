package br.com.rapha.mapreduce.core;

import br.com.rapha.mapreduce.io.KVPair;
import br.com.rapha.mapreduce.util.FileUtils;
import br.com.rapha.mapreduce.util.Timer;

import java.io.File;
import java.util.*;
import java.util.concurrent.*;

/**
 * Executes a Job: split -> parallel map -> shuffle/group -> parallel reduce -> write output.
 */
public final class JobRunner {

    public void run(Job job) throws Exception {
        Objects.requireNonNull(job, "job");

        Timer timer = Timer.start();
        FileUtils.ensureEmptyDir(job.outputPath());

        // 1) Split
        InputSplitter splitter = new InputSplitter();
        List<List<File>> splits = splitter.split(job.inputPath(), job.numMappers());

        // 2) Map in parallel
        ExecutorService mapPool = Executors.newFixedThreadPool(Math.min(splits.size(), job.numMappers()));
        List<Future<Map<Integer, List<KVPair>>>> mapFutures = new ArrayList<>();
        for (List<File> split : splits) {
            mapFutures.add(mapPool.submit(new MapTask(split, job.mapper(), job.partitioner(), job.numReducers(), job.combiner())));
        }
        mapPool.shutdown();
        if (!mapPool.awaitTermination(30, TimeUnit.MINUTES)) {
            mapPool.shutdownNow();
            throw new IllegalStateException("Map stage timed out");
        }

        // Collect intermediate: partitionId -> all KVPair from all mappers
        Map<Integer, List<KVPair>> intermediate = new HashMap<>();
        for (Future<Map<Integer, List<KVPair>>> f : mapFutures) {
            Map<Integer, List<KVPair>> part = f.get();
            for (Map.Entry<Integer, List<KVPair>> e : part.entrySet()) {
                intermediate.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).addAll(e.getValue());
            }
        }

        // 3) Shuffle/group per partition
        ShuffleSort shuffle = new ShuffleSort();
        Map<Integer, Map<String, List<String>>> groupedByPartition = new HashMap<>();
        for (Map.Entry<Integer, List<KVPair>> e : intermediate.entrySet()) {
            groupedByPartition.put(e.getKey(), shuffle.groupByKey(e.getValue()));
        }

        // 4) Reduce in parallel
        ExecutorService reducePool = Executors.newFixedThreadPool(job.numReducers());
        Map<Integer, Future<Context>> reduceFutures = new HashMap<>();
        for (int pid = 0; pid < job.numReducers(); pid++) {
            Map<String, List<String>> grouped = groupedByPartition.getOrDefault(pid, Collections.emptyMap());
            reduceFutures.put(pid, reducePool.submit(new ReduceTask(grouped, job.reducer())));
        }
        reducePool.shutdown();
        if (!reducePool.awaitTermination(30, TimeUnit.MINUTES)) {
            reducePool.shutdownNow();
            throw new IllegalStateException("Reduce stage timed out");
        }

        // 5) Write output parts
        OutputWriter writer = new OutputWriter();
        for (int pid = 0; pid < job.numReducers(); pid++) {
            Context ctx = reduceFutures.get(pid).get();
            writer.writePart(job.outputPath(), pid, ctx.drain());
        }

        System.out.println("✅ Job finished in " + timer.elapsedMillis() + " ms");
        System.out.println("Output: " + job.outputPath().getAbsolutePath());
    }
}
