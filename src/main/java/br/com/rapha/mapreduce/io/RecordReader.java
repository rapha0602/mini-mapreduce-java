package br.com.rapha.mapreduce.io;

import java.io.Closeable;
import java.io.IOException;

/**
 * Reads records (lines) from some input source.
 */
public interface RecordReader extends Closeable {
    boolean hasNext() throws IOException;
    String next() throws IOException;
}
