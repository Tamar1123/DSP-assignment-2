package com.dsp;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.EbsBlockDeviceConfig;
import com.amazonaws.services.elasticmapreduce.model.EbsConfiguration;
import com.amazonaws.services.elasticmapreduce.model.HadoopJarStepConfig;
import com.amazonaws.services.elasticmapreduce.model.InstanceGroupConfig;
import com.amazonaws.services.elasticmapreduce.model.InstanceRoleType;
import com.amazonaws.services.elasticmapreduce.model.JobFlowInstancesConfig;
import com.amazonaws.services.elasticmapreduce.model.MarketType;
import com.amazonaws.services.elasticmapreduce.model.PlacementType;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowRequest;
import com.amazonaws.services.elasticmapreduce.model.StepConfig;
import com.amazonaws.services.elasticmapreduce.model.VolumeSpecification;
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

    static final int DEFAULT_EBS_GB = 100;
    static final int MIN_EBS_GB = 32;
    static final String DEFAULT_EC2_KEY = "vockey";

    // Step tuning for m4.large core nodes. Per node (<= ~6 GiB YARN memory) that is either
    // 4 map containers (1.5 GiB each) or 2 reduce containers (2.5 GiB each). The MR
    // ApplicationMaster also takes a container, so 16 reduce tasks rarely run in one wave.
    // Slowstart 0.8 starts reducers only after 80% of maps finish, so they do not compete
    // with maps for container slots. Each map has a 256 MB sort buffer; 100 merge streams
    // handle the many shuffle segments.
    static final List<String> TUNING_ARGS = Collections.unmodifiableList(Arrays.asList(
            "-Dmapreduce.map.output.compress=true",
            "-Dmapreduce.map.output.compress.codec=org.apache.hadoop.io.compress.SnappyCodec",
            "-Dmapreduce.task.io.sort.mb=256",
            "-Dmapreduce.task.io.sort.factor=100",
            "-Dmapreduce.job.reduce.slowstart.completedmaps=0.8",
            "-Dmapreduce.reduce.shuffle.parallelcopies=16",
            "-Dmapreduce.reduce.memory.mb=2560",
            "-Dmapreduce.reduce.java.opts=-Xmx2048m",
            "-Dmapreduce.map.memory.mb=1536",
            "-Dmapreduce.map.java.opts=-Xmx1024m"));

    private static final String USAGE = "usage: EMRDriver <pairs|stripes> <true|false> "
            + "[--percent=N] [--input=URI] [--release=LABEL] [--service-role=ROLE] "
            + "[--job-flow-role=ROLE] [--az=AZ] [--ec2-key=NAME] [--instance-count=N] "
            + "[--instance-type=TYPE] [--ebs-gb=N] [--bucket=NAME] [--reducers=N] [--dry-run]";

    // Sentinel for "--reducers was not given": an explicit --reducers=0 keeps 0 (no
    // -Dreducers, i.e. the Hadoop default), which differs from the instance-count default.
    static final int REDUCERS_UNSET = -1;

    /** Parsed command line; the defaults are the documented behaviour. */
    static final class Options {
        boolean dryRun;
        int percent = 100;
        String input = CORPUS;
        String release = "emr-5.36.0";
        String serviceRole = "EMR_DefaultRole";
        String jobFlowRole = "EMR_EC2_DefaultRole";
        String az;
        String ec2Key = DEFAULT_EC2_KEY;
        int ebsGb = DEFAULT_EBS_GB;
        // Default to a real cluster: 1 master + 8 core = 8 worker machines.
        // EMR's instance-count includes the master. Override with --instance-count /
        // --instance-type; the scripts do not set these, so these defaults apply.
        int instanceCount = 9;
        String instanceType = "m4.large";
        String bucketOverride;
        int reducers = REDUCERS_UNSET;
    }

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println(USAGE);
            System.exit(2);
        }
        String impl = args[0];
        String combiner = args[1];
        List<String> flags = Arrays.asList(args).subList(2, args.length);

        Options options = new Options();
        int parseStatus = parseFlags(flags, options);
        if (parseStatus != 0) {
            System.exit(parseStatus);
        }

        String bucket = options.dryRun ? "dsp-assignment-2-000000000000"
                : (options.bucketOverride != null ? options.bucketOverride : bucketName());
        String run = impl + "-combiner-" + combiner + "-" + options.percent + "pct-"
                + System.currentTimeMillis();
        int reducers = resolveReducers(options.reducers, options.instanceCount);
        RunJobFlowRequest request = buildRequest(bucket, run, impl, combiner, options.percent,
                options.input, options.release, options.serviceRole, options.jobFlowRole,
                options.az, options.ec2Key, options.instanceCount, options.instanceType,
                options.ebsGb, reducers);

        if (options.dryRun) {
            System.out.println(request);
            return;
        }

        upload(bucket);
        AmazonElasticMapReduce emr = AmazonElasticMapReduceClientBuilder.standard()
                .withRegion(REGION)
                .build();
        String clusterId = emr.runJobFlow(request).getJobFlowId();
        System.out.println("Job flow id: " + clusterId);
        System.out.println("Input: " + options.input);
        System.out.println("Output: s3://" + bucket + "/runs/" + run + "/final/");
    }

    /**
     * Parses the flags into {@code options}. Returns 0 on success and 2 after printing the
     * error and USAGE, so main can {@code System.exit} with a usage status instead of
     * letting a NumberFormatException escape with exit 1.
     */
    static int parseFlags(List<String> flags, Options options) {
        for (String flag : flags) {
            if (flag.equals("--dry-run")) {
                options.dryRun = true;
                continue;
            }
            int eq = flag.indexOf('=');
            if (eq < 0) {
                System.err.println("Unknown flag: " + flag);
                System.err.println(USAGE);
                return 2;
            }
            String name = flag.substring(0, eq);
            String value = flag.substring(eq + 1);
            try {
                switch (name) {
                    case "--percent":
                        options.percent = Integer.parseInt(value);
                        break;
                    case "--input":
                        options.input = value;
                        break;
                    case "--release":
                        options.release = value;
                        break;
                    case "--service-role":
                        options.serviceRole = value;
                        break;
                    case "--job-flow-role":
                        options.jobFlowRole = value;
                        break;
                    case "--az":
                        options.az = value;
                        break;
                    case "--instance-count":
                        options.instanceCount = Integer.parseInt(value);
                        break;
                    case "--instance-type":
                        options.instanceType = value;
                        break;
                    case "--ec2-key":
                        if (value.isEmpty()) {
                            System.err.println("--ec2-key must not be empty");
                            System.err.println(USAGE);
                            return 2;
                        }
                        options.ec2Key = value;
                        break;
                    case "--ebs-gb":
                        options.ebsGb = Integer.parseInt(value);
                        break;
                    case "--bucket":
                        options.bucketOverride = value;
                        break;
                    case "--reducers":
                        options.reducers = Integer.parseInt(value);
                        if (options.reducers < 0) {
                            System.err.println("--reducers must be >= 0, got " + options.reducers);
                            System.err.println(USAGE);
                            return 2;
                        }
                        break;
                    default:
                        System.err.println("Unknown flag: " + flag);
                        System.err.println(USAGE);
                        return 2;
                }
            } catch (NumberFormatException e) {
                System.err.println("invalid value for " + name + ": '" + value + "'");
                System.err.println(USAGE);
                return 2;
            }
        }
        try {
            validateEbsGb(options.ebsGb);
            if (options.percent < 1 || options.percent > 100) {
                throw new IllegalArgumentException(
                        "--percent must be in 1..100, got " + options.percent);
            }
            if (options.instanceCount < 1) {
                throw new IllegalArgumentException(
                        "--instance-count must be >= 1, got " + options.instanceCount);
            }
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println(USAGE);
            return 2;
        }
        return 0;
    }

    /** Explicit --reducers=N (N >= 0) wins; otherwise derive it from the cluster size. */
    static int resolveReducers(int reducersFlag, int instanceCount) {
        return reducersFlag == REDUCERS_UNSET ? defaultReducers(instanceCount) : reducersFlag;
    }

    static RunJobFlowRequest buildRequest(String bucket, String run, String impl, String combiner,
                                                  int percent, String input,
                                                  String release, String serviceRole, String jobFlowRole,
                                                  String az, String ec2Key, int instanceCount,
                                                  String instanceType, int ebsGb, int reducers) {
        String base = "s3://" + bucket;

        List<String> stepArgs = new ArrayList<>();
        stepArgs.add("-Dimpl.style=" + impl);
        stepArgs.add("-Duse.combiner=" + combiner);
        stepArgs.add("-Dsample.percent=" + percent);
        if (reducers > 0) {
            stepArgs.add("-Dreducers=" + reducers);
        }
        stepArgs.addAll(TUNING_ARGS);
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

        List<InstanceGroupConfig> groups = new ArrayList<>();
        groups.add(new InstanceGroupConfig()
                .withName("Master")
                .withInstanceRole(InstanceRoleType.MASTER)
                .withInstanceType(instanceType)
                .withInstanceCount(1)
                .withMarket(MarketType.ON_DEMAND));
        int coreCount = instanceCount - 1;
        if (coreCount > 0) {
            groups.add(new InstanceGroupConfig()
                    .withName("Core")
                    .withInstanceRole(InstanceRoleType.CORE)
                    .withInstanceType(instanceType)
                    .withInstanceCount(coreCount)
                    .withMarket(MarketType.ON_DEMAND)
                    .withEbsConfiguration(new EbsConfiguration()
                            .withEbsOptimized(true)
                            .withEbsBlockDeviceConfigs(new EbsBlockDeviceConfig()
                                    .withVolumesPerInstance(1)
                                    .withVolumeSpecification(new VolumeSpecification()
                                            .withVolumeType("gp2")
                                            .withSizeInGB(ebsGb)))));
        }

        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                .withInstanceGroups(groups)
                .withEc2KeyName(ec2Key)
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
    // 0 (explicit --reducers=0 or no workers) means no override, so Pipeline keeps the
    // Hadoop default.
    static int defaultReducers(int instanceCount) {
        int workers = instanceCount - 1;
        return workers > 0 ? 2 * workers : 0;
    }

    // EBS size for each core node's gp2 volume. Rejects sizes below the EMR/EBS minimum.
    static void validateEbsGb(int gb) {
        if (gb < MIN_EBS_GB) {
            throw new IllegalArgumentException("--ebs-gb must be >= " + MIN_EBS_GB + ", got " + gb);
        }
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
