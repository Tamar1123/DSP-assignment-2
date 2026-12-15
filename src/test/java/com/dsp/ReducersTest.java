package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.amazonaws.services.elasticmapreduce.model.RunJobFlowRequest;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.Job;
import org.junit.jupiter.api.Test;

class ReducersTest {

    private static Job job(String reducers) throws Exception {
        Configuration conf = new Configuration();
        if (reducers != null) {
            conf.set(Pipeline.REDUCERS_KEY, reducers);
        }
        return Job.getInstance(conf);
    }

    @Test
    void unsetKeepsTheHadoopDefault() throws Exception {
        Job job = job(null);
        int before = job.getNumReduceTasks();
        assertEquals(before, Pipeline.withReducers(job).getNumReduceTasks());
    }

    @Test
    void configuredCountIsApplied() throws Exception {
        assertEquals(16, Pipeline.withReducers(job("16")).getNumReduceTasks());
    }

    @Test
    void negativeCountIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> Pipeline.withReducers(job("-1")));
    }

    @Test
    void stripesBucketsDefaultToReducersButExplicitWins() {
        Configuration conf = new Configuration();
        conf.setInt(Pipeline.REDUCERS_KEY, 4);
        Pipeline.defaultBuckets(conf);
        assertEquals(4, conf.getInt("job2.buckets", -1));

        Configuration explicit = new Configuration();
        explicit.setInt(Pipeline.REDUCERS_KEY, 4);
        explicit.setInt("job2.buckets", 7);
        Pipeline.defaultBuckets(explicit);
        assertEquals(7, explicit.getInt("job2.buckets", -1));
    }

    private static String args(int instanceCount, int reducers) {
        RunJobFlowRequest r = EMRDriver.buildRequest("b", "run", "pairs", "true", 100, "in",
                "emr-5.36.0", "role", "role", null, "key", instanceCount, "m4.large",
                EMRDriver.DEFAULT_EBS_GB, reducers);
        return r.getSteps().get(0).getHadoopJarStep().getArgs().toString();
    }

    @Test
    void driverPassesReducersToTheStep() {
        assertTrue(args(9, 16).contains("-Dreducers=16"));
    }

    @Test
    void zeroReducersAddsNoFlag() {
        assertFalse(args(9, 0).contains("-Dreducers"));
    }
}
