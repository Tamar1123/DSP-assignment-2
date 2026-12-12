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

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("usage: EMRDriver <pairs|stripes> <true|false> [--percent=N] [--read-test] [--dry-run]");
            return;
        }
        String impl = args[0];
        String combiner = args[1];
        List<String> flags = Arrays.asList(args).subList(2, args.length);
        boolean dryRun = flags.contains("--dry-run");
        boolean readTest = flags.contains("--read-test");
        int percent = 100;
        for (String flag : flags) {
            if (flag.startsWith("--percent=")) {
                percent = Integer.parseInt(flag.substring("--percent=".length()));
            }
        }

        String bucket = dryRun ? "dsp-assignment-2-000000000000" : bucketName();
        String run = impl + "-combiner-" + combiner + "-" + percent + "pct-" + System.currentTimeMillis();
        RunJobFlowRequest request = buildRequest(bucket, run, impl, combiner, percent, readTest);

        if (dryRun) {
            System.out.println(request);
            return;
        }

        upload(bucket);
        AmazonElasticMapReduce emr = AmazonElasticMapReduceClientBuilder.standard()
                .withRegion(REGION)
                .build();
        System.out.println("Job flow id: " + emr.runJobFlow(request).getJobFlowId());
        System.out.println("Output: s3://" + bucket + "/runs/" + run + "/final/");
    }

    private static RunJobFlowRequest buildRequest(String bucket, String run, String impl, String combiner,
                                                  int percent, boolean readTest) {
        String base = "s3://" + bucket;

        List<String> stepArgs = new ArrayList<>();
        stepArgs.add("-Dimpl.style=" + impl);
        stepArgs.add("-Duse.combiner=" + combiner);
        stepArgs.add("-Dsample.percent=" + percent);
        if (readTest) {
            stepArgs.add("-Dparams.path=" + base + "/no-table");
        }
        stepArgs.add(readTest ? CORPUS.replace("/3gram/", "/1gram/") : CORPUS);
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
                .withInstanceCount(2)
                .withMasterInstanceType("m4.large")
                .withSlaveInstanceType("m4.large")
                .withEc2KeyName("vockey")
                .withKeepJobFlowAliveWhenNoSteps(false)
                .withPlacement(new PlacementType(REGION + "a"));

        return new RunJobFlowRequest()
                .withName("dsp2-" + run)
                .withReleaseLabel("emr-5.36.0")
                .withServiceRole("EMR_DefaultRole")
                .withJobFlowRole("EMR_EC2_DefaultRole")
                .withInstances(instances)
                .withSteps(step)
                .withLogUri(base + "/logs/");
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
