package com.dsp;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.junit.jupiter.api.Test;

import com.dsp.mr.Job4_SecondarySort;

class PipelineTest {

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
        assertEquals(Job2ParserPairs.ReducerClass.class, job.getReducerClass());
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
        assertEquals(Job2ParserStripes.MapperClass.class, job.getMapperClass());
        assertEquals(Job2ParserStripes.ReducerClass.class, job.getReducerClass());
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
        for (String impl : new String[] {null, "pairs", "stripes", "bogus"}) {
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
}
