package br.com.rapha.mapreduce.examples;

import br.com.rapha.mapreduce.core.Job;
import br.com.rapha.mapreduce.core.JobRunner;

import java.util.HashMap;
import java.util.Map;

public final class Main {

    public static void main(String[] args) throws Exception {
        Map<String, String> flags = parseArgs(args);

        String input = flags.getOrDefault("--input", "data/input");
        String output = flags.getOrDefault("--output", "data/output");
        int reducers = Integer.parseInt(flags.getOrDefault("--reducers", "2"));
        int mappers = Integer.parseInt(flags.getOrDefault("--mappers", "4"));

        Job job = Job.builder()
                .inputPath(input)
                .outputPath(output)
                .numReducers(reducers)
                .numMappers(mappers)
                .mapper(WordCount.mapper())
                .reducer(WordCount.reducer())
                .build();

        new JobRunner().run(job);
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (a.startsWith("--")) {
                String v = (i + 1 < args.length && !args[i + 1].startsWith("--")) ? args[++i] : "true";
                m.put(a, v);
            }
        }
        return m;
    }
}
