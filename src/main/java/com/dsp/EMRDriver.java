package com.dsp;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.HadoopJarStepConfig;
import com.amazonaws.services.elasticmapreduce.model.JobFlowInstancesConfig;
import com.amazonaws.services.elasticmapreduce.model.PlacementType;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowRequest;
import com.amazonaws.services.elasticmapreduce.model.StepConfig;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.securitytoken.AWSSecurityTokenServiceClientBuilder;
import com.amazonaws.services.securitytoken.model.GetCallerIdentityRequest;

public final class EMRDriver {

    private static final String REGION = "us-east-1";
    private static final String JAR = "dsp-assignment-2-1.0-SNAPSHOT.jar";
    private static final String STOP_WORDS = "eng-stopwords.txt";
    private static final String CORPUS =
            "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data";

    private static final String USAGE = "usage: EMRDriver <pairs|stripes> <true|false> "
            + "[--percent=N] [--input=URI] [--release=LABEL] [--service-role=ROLE] "
            + "[--job-flow-role=ROLE] [--az=AZ] [--instance-count=N] [--instance-type=TYPE] "
            + "[--bucket=NAME] [--reducers=N] [--read-test] [--dry-run]";

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println(USAGE);
            return;
        }
        String impl = args[0];
        String combiner = args[1];
        List<String> flags = Arrays.asList(args).subList(2, args.length);

        boolean dryRun = flags.contains("--dry-run");
        boolean readTest = flags.contains("--read-test");
        int percent = 100;
        String input = readTest ? CORPUS.replace("/3gram/", "/1gram/") : CORPUS;
        String release = "emr-5.36.0";
        String serviceRole = "EMR_DefaultRole";
        String jobFlowRole = "EMR_EC2_DefaultRole";
        String az = null;
        // Default to a real cluster: 1 master + 8 core = 8 worker machines.
        // EMR's instance-count includes the master. Override with --instance-count /
        // --instance-type; the scripts do not set these, so these defaults apply.
        int instanceCount = 9;
        String instanceType = "m4.large";
        String bucketOverride = null;
        int reducersFlag = 0;

        for (String flag : flags) {
            if (flag.startsWith("--percent=")) {
                percent = Integer.parseInt(flag.substring("--percent=".length()));
            } else if (flag.startsWith("--input=")) {
                input = flag.substring("--input=".length());
            } else if (flag.startsWith("--release=")) {
                release = flag.substring("--release=".length());
            } else if (flag.startsWith("--service-role=")) {
                serviceRole = flag.substring("--service-role=".length());
            } else if (flag.startsWith("--job-flow-role=")) {
                jobFlowRole = flag.substring("--job-flow-role=".length());
            } else if (flag.startsWith("--az=")) {
                az = flag.substring("--az=".length());
            } else if (flag.startsWith("--instance-count=")) {
                instanceCount = Integer.parseInt(flag.substring("--instance-count=".length()));
            } else if (flag.startsWith("--instance-type=")) {
                instanceType = flag.substring("--instance-type=".length());
            } else if (flag.startsWith("--bucket=")) {
                bucketOverride = flag.substring("--bucket=".length());
            } else if (flag.startsWith("--reducers=")) {
                reducersFlag = Integer.parseInt(flag.substring("--reducers=".length()));
                if (reducersFlag < 0) {
                    System.err.println("--reducers must be >= 0");
                    return;
                }
            } else if (!flag.equals("--dry-run") && !flag.equals("--read-test")) {
                System.err.println("Unknown flag: " + flag);
                System.err.println(USAGE);
                return;
            }
        }

        String bucket = dryRun ? "dsp-assignment-2-000000000000"
                : (bucketOverride != null ? bucketOverride : bucketName());
        String run = impl + "-combiner-" + combiner + "-" + percent + "pct-" + System.currentTimeMillis();
        int reducers = reducersFlag > 0 ? reducersFlag : defaultReducers(instanceCount);
        RunJobFlowRequest request = buildRequest(bucket, run, impl, combiner, percent, readTest,
                input, release, serviceRole, jobFlowRole, az, instanceCount, instanceType, reducers);

        if (dryRun) {
            System.out.println(request);
            return;
        }

        upload(bucket);
        AmazonElasticMapReduce emr = AmazonElasticMapReduceClientBuilder.standard()
                .withRegion(REGION)
                .build();
        String clusterId = emr.runJobFlow(request).getJobFlowId();
        System.out.println("Job flow id: " + clusterId);
        System.out.println("Input: " + input);
        System.out.println("Output: s3://" + bucket + "/runs/" + run + "/final/");
    }

    private static RunJobFlowRequest buildRequest(String bucket, String run, String impl, String combiner,
                                                  int percent, boolean readTest, String input,
                                                  String release, String serviceRole, String jobFlowRole,
                                                  String az, int instanceCount, String instanceType,
                                                  int reducers) {
        String base = "s3://" + bucket;

        List<String> stepArgs = new ArrayList<>();
        stepArgs.add("-Dimpl.style=" + impl);
        stepArgs.add("-Duse.combiner=" + combiner);
        stepArgs.add("-Dsample.percent=" + percent);
        if (reducers > 0) {
            stepArgs.add("-Dreducers=" + reducers);
        }
        if (readTest) {
            stepArgs.add("-Dparams.path=" + base + "/no-table");
        }
        stepArgs.add(input);
        stepArgs.add(base + "/runs/" + run);
        stepArgs.add(base + "/" + STOP_WORDS);

        HadoopJarStepConfig jarStep = new HadoopJarStepConfig()
                .withJar(base + "/" + JAR)
                .withArgs(stepArgs);

        StepConfig step = new StepConfig()
                .withName("pipeline")
                .withHadoopJarStep(jarStep)
                .withActionOnFailure("TERMINATE_JOB_FLOW");

        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                .withInstanceCount(instanceCount)
                .withMasterInstanceType(instanceType)
                .withSlaveInstanceType(instanceType)
                .withEc2KeyName("vockey")
                .withKeepJobFlowAliveWhenNoSteps(false);
        if (az != null && !az.isEmpty()) {
            instances.withPlacement(new PlacementType(az));
        }

        return new RunJobFlowRequest()
                .withName("dsp2-" + run)
                .withReleaseLabel(release)
                .withServiceRole(serviceRole)
                .withJobFlowRole(jobFlowRole)
                .withVisibleToAllUsers(true)
                .withInstances(instances)
                .withSteps(step)
                .withLogUri(base + "/logs/");
    }

    // Auto reducer count: 2 x worker machines (the EMR instance count includes the master).
    // 0 means no override, so Pipeline keeps the Hadoop default.
    static int defaultReducers(int instanceCount) {
        int workers = instanceCount - 1;
        return workers > 0 ? 2 * workers : 0;
    }

    private static void upload(String bucket) {
        File jar = new File("target", JAR);
        if (!jar.isFile()) {
            throw new IllegalStateException("Jar not found, run: mvn -q -DskipTests package");
        }
        AmazonS3 s3 = AmazonS3ClientBuilder.standard()
                .withRegion(REGION)
                .withForceGlobalBucketAccessEnabled(true)
                .build();
        if (!s3.doesBucketExistV2(bucket)) {
            s3.createBucket(bucket);
        }
        s3.putObject(bucket, JAR, jar);
        s3.putObject(bucket, STOP_WORDS, new File(STOP_WORDS));
    }

    private static String bucketName() {
        String accountId = AWSSecurityTokenServiceClientBuilder.standard()
                .withRegion(REGION)
                .build()
                .getCallerIdentity(new GetCallerIdentityRequest())
                .getAccount();
        return "dsp-assignment-2-" + accountId;
    }

    private EMRDriver() {
    }
}
