package br.com.rapha.mapreduce.io;

import java.io.*;
import java.nio.charset.StandardCharsets;

/**
 * Line-based reader for text files.
 */
public final class LineRecordReader implements RecordReader {
    private final BufferedReader br;
    private String nextLine;

    public LineRecordReader(File file) throws IOException {
        this.br = new BufferedReader(new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8));
        this.nextLine = br.readLine();
    }

    @Override
    public boolean hasNext() {
        return nextLine != null;
    }

    @Override
    public String next() throws IOException {
        String current = nextLine;
        nextLine = br.readLine();
        return current;
    }

    @Override
    public void close() throws IOException {
        br.close();
    }
}
