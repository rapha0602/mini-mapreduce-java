package br.com.rapha.mapreduce.core;

import br.com.rapha.mapreduce.util.FileUtils;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

/**
 * Simple splitter: assigns whole files to mapper tasks in round-robin.
 * (You can later improve to split by blocks/lines.)
 */
public final class InputSplitter {
    public List<List<File>> split(File inputPath, int numSplits) {
        List<File> files = FileUtils.listFilesRecursively(inputPath);
        if (files.isEmpty()) throw new IllegalArgumentException("No input files found in: " + inputPath);

        int splits = Math.max(1, numSplits);
        List<List<File>> buckets = new ArrayList<>(splits);
        for (int i = 0; i < splits; i++) buckets.add(new ArrayList<>());

        int idx = 0;
        for (File f : files) {
            if (!f.isFile()) continue;
            buckets.get(idx % splits).add(f);
            idx++;
        }

        // Remove empty buckets
        buckets.removeIf(List::isEmpty);
        return buckets;
    }
}
