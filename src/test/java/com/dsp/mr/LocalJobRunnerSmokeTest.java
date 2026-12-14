package com.dsp.mr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Proof that Hadoop 2.6.0 MapReduce runs in-process on this toolchain through
 * {@link org.apache.hadoop.mapred.LocalJobRunner}. This is the canonical shape
 * every pipeline job test copies: local framework, file:// filesystem, @TempDir.
 */
class LocalJobRunnerSmokeTest {

    @TempDir
    java.nio.file.Path tmp;

    @Test
    void wordCountRunsInProcess() throws Exception {
        java.nio.file.Path inputDir = Files.createDirectory(tmp.resolve("in"));
        java.nio.file.Path outputDir = tmp.resolve("out");
        java.nio.file.Path inputFile = inputDir.resolve("input.txt");
        Files.write(inputFile, "apple banana\napple\ncherry\n".getBytes(StandardCharsets.UTF_8));

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");

        Job job = Job.getInstance(conf, "smoke");
        job.setJarByClass(LocalJobRunnerSmokeTest.class);
        job.setMapperClass(TokenizerMapper.class);
        job.setCombinerClass(IntSumReducer.class);
        job.setReducerClass(IntSumReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job, new Path(inputFile.toUri()));
        FileOutputFormat.setOutputPath(job, new Path(outputDir.toUri()));

        assertTrue(job.waitForCompletion(true), "job must complete successfully");
        assertEquals(4L, job.getCounters().findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue());

        Map<String, Integer> counts = readCounts(new Path(outputDir.toUri()));
        assertEquals(3, counts.size(), "three distinct tokens: " + counts);
        assertEquals(Integer.valueOf(2), counts.get("apple"));
        assertEquals(Integer.valueOf(1), counts.get("banana"));
        assertEquals(Integer.valueOf(1), counts.get("cherry"));
    }

    @Test
    void job3LoadsParamsInMapperSetup() throws Exception {
        java.nio.file.Path countsDir = Files.createDirectory(tmp.resolve("job3-counts"));
        java.nio.file.Path paramsDir = Files.createDirectory(tmp.resolve("job3-params"));
        java.nio.file.Path outputDir = tmp.resolve("job3-out");
        Files.write(countsDir.resolve("part-r-00000"), "the cat ran\t1,0\n".getBytes(StandardCharsets.UTF_8));
        Files.write(paramsDir.resolve("part-r-00000"), "1\t1,1,1,1\n".getBytes(StandardCharsets.UTF_8));

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        Job job = Job3_DeletedEstimation.createJob(conf,
                new Path(countsDir.toUri()), new Path(paramsDir.toUri()), new Path(outputDir.toUri()), 4L);
        job.setNumReduceTasks(2);

        assertTrue(job.waitForCompletion(true), "Job 3 must load params during mapper setup");
        assertEquals(0L, job.getCounters().findCounter(Job3_DeletedEstimation.Counters.MISSING_PARAMS).getValue());
        List<String> output = new ArrayList<>();
        try (java.util.stream.Stream<java.nio.file.Path> files = Files.list(outputDir)) {
            for (java.nio.file.Path file : (Iterable<java.nio.file.Path>) files::iterator) {
                if (file.getFileName().toString().startsWith("part-r-")) {
                    output.addAll(Files.readAllLines(file, StandardCharsets.UTF_8));
                }
            }
        }
        Collections.sort(output);
        assertEquals(Collections.singletonList("the cat ran\t0.25"), output);
    }

    private static Map<String, Integer> readCounts(Path outputDir) throws IOException {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        FileSystem fs = FileSystem.get(conf);
        Path part = new Path(outputDir, "part-r-00000");
        Map<String, Integer> counts = new LinkedHashMap<>();
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(fs.open(part), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                String[] fields = line.split("\t");
                counts.put(fields[0], Integer.valueOf(fields[1]));
            }
        }
        return counts;
    }

    public static final class TokenizerMapper
            extends Mapper<Object, Text, Text, IntWritable> {

        private static final IntWritable ONE = new IntWritable(1);
        private final Text word = new Text();

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            for (String token : value.toString().split("\\s+")) {
                if (token.isEmpty()) {
                    continue;
                }
                word.set(token);
                context.write(word, ONE);
            }
        }
    }

    public static final class IntSumReducer
            extends Reducer<Text, IntWritable, Text, IntWritable> {

        private final IntWritable result = new IntWritable();

        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable value : values) {
                sum += value.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }
}
