package br.com.rapha.mapreduce.core;

import br.com.rapha.mapreduce.io.KVPair;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Writes reducer outputs to part files.
 */
public final class OutputWriter {

    public void writePart(File outputDir, int partitionId, List<KVPair> pairs) throws IOException {
        String filename = String.format("part-r-%05d", partitionId);
        File outFile = new File(outputDir, filename);
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(outFile), StandardCharsets.UTF_8))) {
            for (KVPair kv : pairs) {
                bw.write(kv.key);
                bw.write("\t");
                bw.write(kv.value);
                bw.newLine();
            }
        }
    }
}
