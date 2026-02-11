package br.com.rapha.mapreduce.core;

import br.com.rapha.mapreduce.api.Combiner;
import br.com.rapha.mapreduce.api.Mapper;
import br.com.rapha.mapreduce.api.Partitioner;
import br.com.rapha.mapreduce.api.Reducer;
import br.com.rapha.mapreduce.util.HashPartitioner;

import java.io.File;
import java.util.Objects;

/**
 * Job configuration.
 */
public final class Job {
    private final File inputPath;
    private final File outputPath;
    private final Mapper mapper;
    private final Reducer reducer;
    private final Partitioner partitioner;
    private final Combiner combiner; // optional
    private final int numMappers;
    private final int numReducers;

    private Job(Builder b) {
        this.inputPath = b.inputPath;
        this.outputPath = b.outputPath;
        this.mapper = b.mapper;
        this.reducer = b.reducer;
        this.partitioner = b.partitioner != null ? b.partitioner : new HashPartitioner();
        this.combiner = b.combiner;
        this.numMappers = b.numMappers;
        this.numReducers = b.numReducers;
    }

    public File inputPath() { return inputPath; }
    public File outputPath() { return outputPath; }
    public Mapper mapper() { return mapper; }
    public Reducer reducer() { return reducer; }
    public Partitioner partitioner() { return partitioner; }
    public Combiner combiner() { return combiner; }
    public int numMappers() { return numMappers; }
    public int numReducers() { return numReducers; }

    public static Builder builder() { return new Builder(); }

    public static final class Builder {
        private File inputPath;
        private File outputPath;
        private Mapper mapper;
        private Reducer reducer;
        private Partitioner partitioner;
        private Combiner combiner;
        private int numMappers = Math.max(1, Runtime.getRuntime().availableProcessors() / 2);
        private int numReducers = Math.max(1, Runtime.getRuntime().availableProcessors() / 2);

        public Builder inputPath(String path) { this.inputPath = new File(path); return this; }
        public Builder outputPath(String path) { this.outputPath = new File(path); return this; }
        public Builder mapper(Mapper mapper) { this.mapper = mapper; return this; }
        public Builder reducer(Reducer reducer) { this.reducer = reducer; return this; }
        public Builder partitioner(Partitioner partitioner) { this.partitioner = partitioner; return this; }
        public Builder combiner(Combiner combiner) { this.combiner = combiner; return this; }
        public Builder numMappers(int n) { this.numMappers = n; return this; }
        public Builder numReducers(int n) { this.numReducers = n; return this; }

        public Job build() {
            Objects.requireNonNull(inputPath, "inputPath");
            Objects.requireNonNull(outputPath, "outputPath");
            Objects.requireNonNull(mapper, "mapper");
            Objects.requireNonNull(reducer, "reducer");
            if (numMappers <= 0) throw new IllegalArgumentException("numMappers must be > 0");
            if (numReducers <= 0) throw new IllegalArgumentException("numReducers must be > 0");
            return new Job(this);
        }
    }
}
