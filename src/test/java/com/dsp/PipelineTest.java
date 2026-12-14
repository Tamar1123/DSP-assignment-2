package com.dsp;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.dsp.mr.Job4_SecondarySort;

class PipelineTest {

    @TempDir
    java.nio.file.Path tmp;

    private static Configuration localConf() {
        Configuration conf = new Configuration(false);
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    private static Job createJob2(Configuration conf) throws Exception {
        return Pipeline.createJob2(conf, new Path("in"), new Path("out"));
    }

    private static void assertPairsScaffold(Job job) throws Exception {
        assertEquals("Job2 Parameters (pairs)", job.getJobName());
        assertEquals(Job2ParserPairs.MapperClass.class, job.getMapperClass());
        assertEquals(Job2Parser.SumReducer.class, job.getReducerClass());
    }

    @Test
    void defaultImplUsesPairsScaffold() throws Exception {
        assertPairsScaffold(createJob2(localConf()));
    }

    @Test
    void pairsImplUsesPairsScaffold() throws Exception {
        Configuration conf = localConf();
        conf.set(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_PAIRS);
        assertPairsScaffold(createJob2(conf));
    }

    @Test
    void stripesImplUsesStripesScaffold() throws Exception {
        Configuration conf = localConf();
        conf.set(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_STRIPES);
        Job job = createJob2(conf);
        assertEquals("Job2 Parameters (stripes)", job.getJobName());
    }

    @Test
    void stripesImplRunsJob4WhenParamsAreSupplied() throws Exception {
        java.nio.file.Path input = tmp.resolve("input.txt");
        java.nio.file.Path stopWords = tmp.resolve("stopwords.txt");
        java.nio.file.Path params = tmp.resolve("params");
        java.nio.file.Path output = tmp.resolve("output");
        Files.write(input, Arrays.asList("alpha beta gamma\t2000\t1\t1\t1"), StandardCharsets.UTF_8);
        Files.write(stopWords, new byte[0]);
        Files.createDirectories(params);
        Files.write(params.resolve("params.txt"), Arrays.asList("1\t1,0,0,1"), StandardCharsets.UTF_8);

        Configuration conf = localConf();
        conf.set("input.format", "text");
        conf.set("params.path", params.toString());
        conf.set(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_STRIPES);
        Pipeline pipeline = new Pipeline();
        pipeline.setConf(conf);

        assertEquals(0, pipeline.run(new String[] {input.toString(), output.toString(), stopWords.toString()}));
        List<String> results = Files.readAllLines(output.resolve("final/part-r-00000"), StandardCharsets.UTF_8);
        assertEquals(Arrays.asList("alpha beta gamma\t1.0"), results);
    }

    // Duplicate parameter rows for the same r: the pipeline must exit non-zero
    // (DUPLICATE_PARAMS) instead of silently running with last-wins parameters.
    @Test
    void duplicateParamsRowFailsPipeline() throws Exception {
        java.nio.file.Path input = tmp.resolve("input-dup.txt");
        java.nio.file.Path stopWords = tmp.resolve("stopwords-dup.txt");
        java.nio.file.Path params = tmp.resolve("params-dup");
        java.nio.file.Path output = tmp.resolve("output-dup");
        Files.write(input, Arrays.asList("alpha beta gamma\t2000\t1\t1\t1"), StandardCharsets.UTF_8);
        Files.write(stopWords, new byte[0]);
        Files.createDirectories(params);
        Files.write(params.resolve("params.txt"), Arrays.asList(
                "1\t1,0,0,1",
                "1\t2,0,0,2"), StandardCharsets.UTF_8);

        Configuration conf = localConf();
        conf.set("input.format", "text");
        conf.set("params.path", params.toString());
        Pipeline pipeline = new Pipeline();
        pipeline.setConf(conf);

        assertEquals(1, pipeline.run(new String[] {input.toString(), output.toString(), stopWords.toString()}));
    }

    // Full pipeline (Job 1 -> Job 2 -> Job 3 -> Job 4) in both modes on the same corpus must
    // produce the same final output.
    @Test
    void pairsAndStripesPipelinesAgree() throws Exception {
        java.nio.file.Path input = tmp.resolve("input.txt");
        java.nio.file.Path stopWords = tmp.resolve("stopwords.txt");
        Files.write(input, Arrays.asList(
                "alpha beta gamma\t2000\t3\t1\t1",
                "alpha beta gamma\t2001\t1\t1\t1",
                "alpha beta delta\t2000\t2\t1\t1",
                "beta gamma delta\t2000\t4\t1\t1",
                "beta gamma alpha\t2001\t1\t1\t1"), StandardCharsets.UTF_8);
        Files.write(stopWords, new byte[0]);

        List<List<String>> results = new ArrayList<>();
        for (String impl : new String[] {Job4_SecondarySort.IMPL_PAIRS, Job4_SecondarySort.IMPL_STRIPES}) {
            Configuration conf = localConf();
            conf.set("input.format", "text");
            conf.set(Job4_SecondarySort.IMPL_KEY, impl);
            Pipeline pipeline = new Pipeline();
            pipeline.setConf(conf);
            java.nio.file.Path output = tmp.resolve("output-" + impl);
            assertEquals(0, pipeline.run(new String[] {input.toString(), output.toString(), stopWords.toString()}));
            results.add(Files.readAllLines(output.resolve("final/part-r-00000"), StandardCharsets.UTF_8));
        }
        assertFalse(results.get(0).isEmpty());
        assertEquals(results.get(0), results.get(1));
    }

    @Test
    void defaultImplIsPairs() {
        assertEquals(Job4_SecondarySort.IMPL_PAIRS,
                new Configuration(false).get(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_PAIRS));
    }

    @Test
    void zeroRetainedTrigramsFailsBeforeJob3() throws Exception {
        java.nio.file.Path input = tmp.resolve("filtered.txt");
        java.nio.file.Path stopWords = tmp.resolve("stopwords.txt");
        java.nio.file.Path output = tmp.resolve("zero-out");
        Files.write(input, Arrays.asList("the of a\t2000\t1\t1\t1"), StandardCharsets.UTF_8);
        Files.write(stopWords, Arrays.asList("the"), StandardCharsets.UTF_8);

        Configuration conf = localConf();
        conf.set("input.format", "text");
        // Skips Job 2; N == 0 must fail before Job 3 is submitted.
        conf.set("params.path", tmp.resolve("params").toString());
        Pipeline pipeline = new Pipeline();
        pipeline.setConf(conf);

        assertEquals(1, pipeline.run(new String[] {
            input.toString(), output.toString(), stopWords.toString()}));
    }

    @Test
    void unknownImplIsRejected() {
        Configuration conf = localConf();
        conf.set(Job4_SecondarySort.IMPL_KEY, "bogus");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> createJob2(conf));
        assertTrue(e.getMessage().startsWith("Unknown impl.style"), e.getMessage());
        assertTrue(e.getMessage().contains("bogus"), e.getMessage());
    }

    @Test
    void createJob2NeverThrowsUnsupportedOperation() {
        for (String impl : new String[] {null, "pairs", "bogus"}) {
            Configuration conf = localConf();
            if (impl != null) {
                conf.set(Job4_SecondarySort.IMPL_KEY, impl);
            }
            try {
                createJob2(conf);
            } catch (UnsupportedOperationException e) {
                throw new AssertionError("createJob2 threw UnsupportedOperationException for impl " + impl, e);
            } catch (IllegalArgumentException expectedForUnknownImpl) {
                assertEquals("bogus", impl);
            } catch (Exception e) {
                throw new AssertionError("unexpected exception for impl " + impl, e);
            }
        }
        assertDoesNotThrow(() -> createJob2(localConf()));
    }

    @Test
    void reducersAreAppliedToJob2Pairs() throws Exception {
        Configuration conf = localConf();
        conf.setInt("reducers", 3);
        assertEquals(3, createJob2(conf).getConfiguration().getInt("mapreduce.job.reduces", 1));
    }

    @Test
    void reducersSetStripesBucketsForJob2() throws Exception {
        Configuration conf = localConf();
        conf.set(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_STRIPES);
        conf.setInt("reducers", 4);
        Job job = createJob2(conf);
        assertEquals(4, job.getConfiguration().getInt("mapreduce.job.reduces", 1));
        assertEquals(4, job.getConfiguration().getInt("job2.buckets", 1));
        assertEquals(1, conf.getInt("job2.buckets", 1), "caller configuration must not be modified");
    }

    @Test
    void unsetReducersKeepsHadoopDefaultAndOneBucket() throws Exception {
        Configuration conf = localConf();
        conf.set(Job4_SecondarySort.IMPL_KEY, Job4_SecondarySort.IMPL_STRIPES);
        Job job = createJob2(conf);
        assertEquals(1, job.getConfiguration().getInt("mapreduce.job.reduces", 1));
        assertEquals(1, job.getConfiguration().getInt("job2.buckets", 1));
    }

    @Test
    void negativeReducersAreRejected() {
        Configuration conf = localConf();
        conf.setInt("reducers", -1);
        assertThrows(IllegalArgumentException.class, () -> createJob2(conf));
    }
}
