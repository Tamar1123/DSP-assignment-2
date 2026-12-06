package com.dsp;

import com.amazonaws.AmazonServiceException;
import com.amazonaws.regions.Regions;
import com.amazonaws.services.ec2.AmazonEC2;
import com.amazonaws.services.ec2.AmazonEC2ClientBuilder;
import com.amazonaws.services.ec2.model.CreateTagsRequest;
import com.amazonaws.services.ec2.model.IamInstanceProfileSpecification;
import com.amazonaws.services.ec2.model.RunInstancesRequest;
import com.amazonaws.services.ec2.model.RunInstancesResult;
import com.amazonaws.services.ec2.model.Tag;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.AmazonS3Exception;
import com.amazonaws.services.s3.model.CreateBucketRequest;
import com.amazonaws.services.s3.model.HeadBucketRequest;
import com.amazonaws.services.sqs.AmazonSQS;
import com.amazonaws.services.sqs.AmazonSQSClientBuilder;
import com.amazonaws.services.sqs.model.CreateQueueRequest;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

public class AWS {
    private final AmazonS3 s3;
    private final AmazonSQS sqs;
    private final AmazonEC2 ec2;

    public static String ami = "ami-00e95a9222311e8ed";

    public static Regions region1 = Regions.US_WEST_2;
    public static Regions region2 = Regions.US_EAST_1;

    private static final AWS instance = new AWS();

    private AWS() {
        s3 = AmazonS3ClientBuilder.standard().withRegion(region1).build();
        sqs = AmazonSQSClientBuilder.standard().withRegion(region1).build();
        ec2 = AmazonEC2ClientBuilder.standard().withRegion(region2).build();
    }

    public static AWS getInstance() {
        return instance;
    }


    // S3
    public void createBucketIfNotExists(String bucketName) {
        try {
            s3.createBucket(new CreateBucketRequest(bucketName, region1.getName()));
            s3.headBucket(new HeadBucketRequest(bucketName));
        } catch (AmazonS3Exception e) {
            System.out.println(e.getMessage());
        }
    }

    // EC2
    public String createEC2(String script, String tagName, int numberOfInstances) {
        RunInstancesRequest runRequest = new RunInstancesRequest()
                .withInstanceType("m4.large")
                .withImageId(ami)
                .withMaxCount(numberOfInstances)
                .withMinCount(1)
                .withKeyName("vockey")
                .withIamInstanceProfile(new IamInstanceProfileSpecification().withName("LabInstanceProfile"))
                .withUserData(Base64.getEncoder().encodeToString(script.getBytes(StandardCharsets.UTF_8)));

        RunInstancesResult response = ec2.runInstances(runRequest);

        String instanceId = response.getReservation().getInstances().get(0).getInstanceId();

        Tag tag = new Tag().withKey("Name").withValue(tagName);

        CreateTagsRequest tagRequest = new CreateTagsRequest()
                .withResources(instanceId)
                .withTags(tag);

        try {
            ec2.createTags(tagRequest);
            System.out.printf(
                    "[DEBUG] Successfully started EC2 instance %s based on AMI %s\n",
                    instanceId, ami);

        } catch (AmazonServiceException e) {
            System.err.println("[ERROR] " + e.getMessage());
            System.exit(1);
        }
        return instanceId;
    }

    public void createSqsQueue(String queueName) {
        CreateQueueRequest createQueueRequest = new CreateQueueRequest()
                .withQueueName(queueName);
        sqs.createQueue(createQueueRequest);
    }


   
}
