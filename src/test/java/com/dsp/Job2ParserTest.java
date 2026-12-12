package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Job2ParserTest {

    @TempDir
    java.nio.file.Path tmp;

    private static Configuration localConf() {
        Configuration conf = new Configuration(false);
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    void contractConstantsDocumentJob3Assumptions() {
        assertEquals("r<TAB>N0,N1,T01,T10", Job2Parser.JOB3_PARAM_ROW_FORMAT);
        assertEquals("w1 w2 w3<TAB>r0,r1", Job2Parser.JOB3_TRIGRAM_ROW_FORMAT);
        assertTrue(Job2Parser.R_INDEX_ASSUMPTION.contains("r0 + r1"));
        assertTrue(Job2Parser.R_INDEX_ASSUMPTION.toLowerCase().contains("unresolved"));
        assertTrue(Job2Parser.JOB3_REDUCER_FIX_SUGGESTION.contains("tag"));
    }

    @Test
    void modesAreDistinct() {
        Job2ParserPairs pairs = new Job2ParserPairs();
        Job2ParserStripes stripes = new Job2ParserStripes();
        assertEquals(Job2Parser.Mode.PAIRS, pairs.mode());
        assertEquals(Job2Parser.Mode.STRIPES, stripes.mode());
        assertNotEquals(pairs.jobName(), stripes.jobName());
        assertNotEquals(pairs.mapperClass(), stripes.mapperClass());
        assertNotEquals(pairs.reducerClass(), stripes.reducerClass());
        assertTrue(pairs instanceof Job2Parser);
        assertTrue(stripes instanceof Job2Parser);
    }

    @Test
    void pairsCreateJobConfiguresScaffold() throws Exception {
        Job job = Job2ParserPairs.createJob(localConf(), new Path("in"), new Path("out"));
        assertEquals("Job2 Parameters (pairs)", job.getJobName());
        assertEquals(Job2ParserPairs.MapperClass.class, job.getMapperClass());
        assertEquals(Job2ParserPairs.ReducerClass.class, job.getReducerClass());
        assertEquals(TextInputFormat.class, job.getInputFormatClass());
        assertEquals(TextOutputFormat.class, job.getOutputFormatClass());
        assertEquals(Text.class, job.getMapOutputKeyClass());
        assertEquals(Text.class, job.getMapOutputValueClass());
        assertEquals(Text.class, job.getOutputKeyClass());
        assertEquals(Text.class, job.getOutputValueClass());
        assertEquals("out", TextOutputFormat.getOutputPath(job).getName());
    }

    @Test
    void stripesCreateJobConfiguresScaffold() throws Exception {
        Job job = Job2ParserStripes.createJob(localConf(), new Path("in"), new Path("out"));
        assertEquals("Job2 Parameters (stripes)", job.getJobName());
        assertEquals(Job2ParserStripes.MapperClass.class, job.getMapperClass());
        assertEquals(Job2ParserStripes.ReducerClass.class, job.getReducerClass());
        assertEquals(StripeWritable.class, job.getMapOutputValueClass());
        assertEquals(Text.class, job.getOutputValueClass());
    }

    @Test
    void createJobDoesNotMutateCallerConfiguration() throws Exception {
        Configuration conf = localConf();
        Job2ParserPairs.createJob(conf, new Path("in"), new Path("out"));
        assertEquals(null, conf.get("mapreduce.job.name"));
    }

    @Test
    void scaffoldRunProducesNoParametersAndCountsSkippedRecords() throws Exception {
        for (boolean pairs : new boolean[] {true, false}) {
            java.nio.file.Path in = tmp.resolve(pairs ? "in-pairs" : "in-stripes");
            Files.createDirectories(in);
            Files.write(in.resolve("counts.txt"),
                    "apple banana cherry\t3,4\nbig red dog\t0,2\n".getBytes(StandardCharsets.UTF_8));
            java.nio.file.Path out = tmp.resolve(pairs ? "out-pairs" : "out-stripes");

            Job job = pairs
                    ? Job2ParserPairs.createJob(localConf(), new Path(in.toUri()), new Path(out.toUri()))
                    : Job2ParserStripes.createJob(localConf(), new Path(in.toUri()), new Path(out.toUri()));
            assertTrue(job.waitForCompletion(false));

            assertEquals(2, job.getCounters().findCounter(Job2Parser.Counters.UNIMPLEMENTED_INPUT_RECORDS).getValue());
            try (Stream<java.nio.file.Path> files = Files.list(out)) {
                long dataBytes = files.filter(p -> p.getFileName().toString().startsWith("part-"))
                        .mapToLong(p -> p.toFile().length()).sum();
                assertEquals(0, dataBytes, "scaffold must not emit parameter rows");
            }
        }
    }

    @Test
    void runRejectsWrongArgumentCount() throws Exception {
        assertEquals(2, ToolRunner.run(localConf(), new Job2ParserPairs(), new String[] {"only-one"}));
        assertFalse(Files.exists(tmp.resolve("only-one")));
    }
}
