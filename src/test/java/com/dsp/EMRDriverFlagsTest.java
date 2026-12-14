package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * Flag parsing contract: a malformed numeric flag is a usage error (exit status 2), never an
 * uncaught {@link NumberFormatException} (which would exit 1), and an explicit
 * {@code --reducers=0} means "no -Dreducers".
 */
class EMRDriverFlagsTest {

    /** Parses the flags with stderr captured, and returns the usage status. */
    private static int status(String... flags) {
        return parse(new EMRDriver.Options(), flags);
    }

    private static int parse(EMRDriver.Options options, String... flags) {
        PrintStream original = System.err;
        System.setErr(new PrintStream(new ByteArrayOutputStream()));
        try {
            return EMRDriver.parseFlags(Arrays.asList(flags), options);
        } finally {
            System.setErr(original);
        }
    }

    @Test
    void emptyFlagsAreTheDocumentedDefaults() {
        EMRDriver.Options options = new EMRDriver.Options();
        assertEquals(0, parse(options));
        assertEquals(EMRDriver.REDUCERS_UNSET, options.reducers);
        assertEquals(9, options.instanceCount);
        assertEquals(100, options.percent);
        assertFalse(options.dryRun);
    }

    @Test
    void explicitZeroReducersIsKept() {
        EMRDriver.Options options = new EMRDriver.Options();
        assertEquals(0, parse(options, "--reducers=0"));
        assertEquals(0, options.reducers);
        assertEquals(0, EMRDriver.resolveReducers(options.reducers, options.instanceCount));
    }

    @Test
    void absentReducersFlagUsesTheInstanceCountDefault() {
        EMRDriver.Options options = new EMRDriver.Options();
        assertEquals(0, parse(options, "--instance-count=9"));
        assertEquals(EMRDriver.REDUCERS_UNSET, options.reducers);
        assertEquals(16, EMRDriver.resolveReducers(options.reducers, options.instanceCount));
    }

    @Test
    void explicitReducersOverrideTheDefault() {
        EMRDriver.Options options = new EMRDriver.Options();
        assertEquals(0, parse(options, "--reducers=4", "--instance-count=9"));
        assertEquals(4, EMRDriver.resolveReducers(options.reducers, options.instanceCount));
    }

    @Test
    void dryRunAndOtherFlagsAreParsed() {
        EMRDriver.Options options = new EMRDriver.Options();
        assertEquals(0, parse(options, "--dry-run", "--percent=5", "--input=s3://b/in",
                "--instance-type=c5.xlarge", "--bucket=my-bucket", "--ebs-gb=200"));
        assertTrue(options.dryRun);
        assertEquals(5, options.percent);
        assertEquals("s3://b/in", options.input);
        assertEquals("c5.xlarge", options.instanceType);
        assertEquals("my-bucket", options.bucketOverride);
        assertEquals(200, options.ebsGb);
    }

    @Test
    void malformedNumericFlagsAreUsageErrors() {
        for (String flag : Arrays.asList("--percent=nope", "--instance-count=nope",
                "--ebs-gb=nope", "--reducers=nope", "--percent=", "--ebs-gb=1.5")) {
            assertEquals(2, status(flag), flag);
        }
    }

    @Test
    void outOfRangeValuesAreUsageErrors() {
        assertEquals(2, status("--ebs-gb=31"));
        assertEquals(2, status("--ebs-gb=0"));
        assertEquals(2, status("--reducers=-1"));
        assertEquals(2, status("--ec2-key="));
    }

    @Test
    void unknownAndBareFlagsAreUsageErrors() {
        assertEquals(2, status("--nope=1"));
        assertEquals(2, status("--percent"));
    }

    private static List<String> stepArgs(int reducers) {
        return EMRDriver.buildRequest("bucket", "run", "pairs", "true", 100, "in",
                        "emr-5.36.0", "EMR_DefaultRole", "EMR_EC2_DefaultRole", null, "my-key",
                        9, "m4.large", EMRDriver.DEFAULT_EBS_GB, reducers)
                .getSteps().get(0).getHadoopJarStep().getArgs();
    }

    @Test
    void zeroReducersOmitsTheStepDefine() {
        List<String> args = stepArgs(0);
        assertFalse(args.stream().anyMatch(a -> a.startsWith("-Dreducers=")), args.toString());
        assertTrue(args.contains("-Dimpl.style=pairs"));
    }

    @Test
    void positiveReducersAddsTheStepDefine() {
        assertTrue(stepArgs(16).contains("-Dreducers=16"));
    }
}
