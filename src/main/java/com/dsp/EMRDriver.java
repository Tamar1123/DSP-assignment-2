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


public final class EMRDriver {

    private static final String REGION = "us-east-1";
    final static AWS aws = AWS.getInstance();

    public static void main(String[] args) {
        // Credentials come from the SDK default provider chain: ~/.aws/credentials.
        String bucket = bucketName();
        aws.createBucketIfNotExists(bucket);

        // Job 1 (pairs mode). Input is the public Google 3-gram dataset; output is the Job 1 contract path.
        // The stop-words file must be uploaded to s3://<bucket>/eng-stopwords.txt beforehand.
        HadoopJarStepConfig hadoopJarStep = new HadoopJarStepConfig()
                                                .withJar("s3://" + bucket + "/dsp-assignment-2-1.0-SNAPSHOT.jar")
                                                .withMainClass("com.dsp.NgramParserPairs")
                                                .withArgs(
                                                        "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data",
                                                        "s3://" + bucket + "/tmp/job1_counts/",
                                                        "s3://" + bucket + "/eng-stopwords.txt");
        StepConfig stepConfig = new StepConfig()
                                    .withName("stepname")
                                    .withHadoopJarStep(hadoopJarStep)
                                    .withActionOnFailure("TERMINATE_JOB_FLOW");
        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                                                .withInstanceCount(2)
                                                .withMasterInstanceType("m4.large")
                                                .withSlaveInstanceType("m4.large")
                                                .withEc2KeyName("vockey")
                                                .withKeepJobFlowAliveWhenNoSteps(false)
                                                .withPlacement(new PlacementType("us-east-1a"));
        RunJobFlowRequest runFlowRequest = new RunJobFlowRequest()
                                                .withReleaseLabel("emr-4.2.0") // Hadoop 2.6.0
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

    //Bucket name derived from the caller's AWS account id, e.g. dsp-assignment-2-123456789012.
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

    
    private EMRDriver() {
    }
}
