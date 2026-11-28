package com.dsp;

import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.HadoopJarStepConfig;
import com.amazonaws.services.elasticmapreduce.model.JobFlowInstancesConfig;
import com.amazonaws.services.elasticmapreduce.model.PlacementType;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowRequest;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowResult;
import com.amazonaws.services.elasticmapreduce.model.StepConfig;
import com.amazonaws.services.securitytoken.AWSSecurityTokenService;
import com.amazonaws.services.securitytoken.AWSSecurityTokenServiceClientBuilder;
import com.amazonaws.services.securitytoken.model.GetCallerIdentityRequest;

public final class App {

    private static final String REGION = "us-east-1";

    public static void main(String[] args) {
        // Credentials come from the SDK default provider chain: ~/.aws/credentials.
        String bucket = bucketName();
        System.out.println("Using S3 bucket: " + bucket);
        System.out.println("If it does not exist yet, create it with: aws s3 mb s3://" + bucket);

        HadoopJarStepConfig hadoopJarStep = new HadoopJarStepConfig().withJar("s3n://" + bucket + "/yourfile.jar") // This should be a full map-reduce application.
                                                .withMainClass("some.pack.MainClass")
                                                .withArgs("s3n://" + bucket + "/input/", "s3n://" + bucket + "/output/");
        StepConfig stepConfig = new StepConfig()
                                    .withName("stepname")
                                    .withHadoopJarStep(hadoopJarStep)
                                    .withActionOnFailure("TERMINATE_JOB_FLOW");
        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                                                .withInstanceCount(2)
                                                .withMasterInstanceType("m4.large")
                                                .withSlaveInstanceType("m4.large")
                                                .withHadoopVersion("2.6.0").withEc2KeyName("yourkey")
                                                .withKeepJobFlowAliveWhenNoSteps(false)
                                                .withPlacement(new PlacementType("us-east-1a"));
        RunJobFlowRequest runFlowRequest = new RunJobFlowRequest()
                                                .withName("jobname")
                                                .withInstances(instances)
                                                .withSteps(stepConfig)
                                                .withLogUri("s3n://" + bucket + "/logs/");
        AmazonElasticMapReduce mapReduce = AmazonElasticMapReduceClientBuilder.standard()
                                                .withRegion(REGION)
                                                .build();
        RunJobFlowResult runJobFlowResult = mapReduce.runJobFlow(runFlowRequest);
        String jobFlowId = runJobFlowResult.getJobFlowId();
        System.out.println("Ran job flow with id: " + jobFlowId);
    }

    /**
     * Bucket name derived from the caller's AWS account id, e.g.
     * {@code dsp-assignment-2-123456789012}.
     */
    private static String bucketName() {
        AWSSecurityTokenService sts = AWSSecurityTokenServiceClientBuilder.standard()
                                            .withRegion(REGION)
                                            .build();
        String accountId = sts.getCallerIdentity(new GetCallerIdentityRequest()).getAccount();
        if (accountId == null || !accountId.matches("\\d{12}")) {
            throw new IllegalStateException("Could not determine AWS account id from ~/.aws/credentials");
        }
        return "dsp-assignment-2-" + accountId;
    }

    private App() {
    }
}
