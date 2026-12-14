package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import com.amazonaws.services.elasticmapreduce.model.InstanceGroupConfig;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowRequest;
import com.amazonaws.services.elasticmapreduce.model.VolumeSpecification;
import org.junit.jupiter.api.Test;

class EMRDriverClusterTest {

    private static RunJobFlowRequest request(int instanceCount, String az, int ebsGb, int reducers) {
        return EMRDriver.buildRequest("bucket", "run", "pairs", "true", 100, "in", "emr-5.36.0",
                "EMR_DefaultRole", "EMR_EC2_DefaultRole", az, "my-key", instanceCount, "m4.large",
                ebsGb, reducers);
    }

    private static List<String> stepArgs(RunJobFlowRequest request) {
        return request.getSteps().get(0).getHadoopJarStep().getArgs();
    }

    @Test
    void tuningArgsArePresentAsStepDefines() {
        List<String> args = stepArgs(request(9, null, 100, 0));
        for (String expected : EMRDriver.TUNING_ARGS) {
            assertTrue(args.contains(expected), "missing step arg: " + expected);
        }
        for (String expected : new String[] {
                "-Dmapreduce.map.output.compress=true",
                "-Dmapreduce.map.output.compress.codec=org.apache.hadoop.io.compress.SnappyCodec",
                "-Dmapreduce.task.io.sort.mb=256",
                "-Dmapreduce.task.io.sort.factor=100",
                "-Dmapreduce.reduce.shuffle.parallelcopies=16",
                "-Dmapreduce.reduce.memory.mb=2560",
                "-Dmapreduce.reduce.java.opts=-Xmx2048m",
                "-Dmapreduce.map.memory.mb=1536",
                "-Dmapreduce.map.java.opts=-Xmx1024m"}) {
            assertTrue(EMRDriver.TUNING_ARGS.contains(expected), "missing tuning arg: " + expected);
        }
    }

    @Test
    void tuningArgsPrecedePositionalArgs() {
        List<String> args = stepArgs(request(9, null, 100, 16));
        assertTrue(args.indexOf("-Dmapreduce.map.output.compress=true") < args.indexOf("in"),
                "step defines must precede the input path: " + args);
    }

    @Test
    void instanceGroupsAreMasterAndCoreWithEbs() {
        List<InstanceGroupConfig> groups = request(9, null, 100, 0).getInstances().getInstanceGroups();
        assertEquals(2, groups.size());

        InstanceGroupConfig master = groups.get(0);
        assertEquals("Master", master.getName());
        assertEquals("MASTER", master.getInstanceRole());
        assertEquals(1, master.getInstanceCount().intValue());
        assertEquals("ON_DEMAND", master.getMarket());
        assertNull(master.getEbsConfiguration());

        InstanceGroupConfig core = groups.get(1);
        assertEquals("Core", core.getName());
        assertEquals("CORE", core.getInstanceRole());
        assertEquals("m4.large", core.getInstanceType());
        assertEquals(8, core.getInstanceCount().intValue());
        assertEquals("ON_DEMAND", core.getMarket());
        assertTrue(core.getEbsConfiguration().getEbsOptimized());
        assertEquals(1, core.getEbsConfiguration().getEbsBlockDeviceConfigs().get(0).getVolumesPerInstance().intValue());
        VolumeSpecification volume = core.getEbsConfiguration().getEbsBlockDeviceConfigs().get(0).getVolumeSpecification();
        assertEquals("gp2", volume.getVolumeType());
        assertEquals(100, volume.getSizeInGB().intValue());
    }

    @Test
    void singleInstanceClusterHasOnlyMaster() {
        List<InstanceGroupConfig> groups = request(1, null, 100, 0).getInstances().getInstanceGroups();
        assertEquals(1, groups.size());
        assertEquals("MASTER", groups.get(0).getInstanceRole());
    }

    @Test
    void ebsSizeAndKeyAndPlacementAreApplied() {
        RunJobFlowRequest request = request(5, "us-east-1a", 200, 0);
        assertEquals(200, request.getInstances().getInstanceGroups().get(1)
                .getEbsConfiguration().getEbsBlockDeviceConfigs().get(0).getVolumeSpecification().getSizeInGB().intValue());
        assertEquals("my-key", request.getInstances().getEc2KeyName());
        assertEquals("us-east-1a", request.getInstances().getPlacement().getAvailabilityZone());
        assertFalse(request.getInstances().getKeepJobFlowAliveWhenNoSteps());
        assertNull(request.getInstances().getInstanceCount());
    }

    @Test
    void noPlacementWithoutAz() {
        assertNull(request(9, null, 100, 0).getInstances().getPlacement());
        assertNull(request(9, "", 100, 0).getInstances().getPlacement());
    }

    @Test
    void ebsSizeValidation() {
        EMRDriver.validateEbsGb(EMRDriver.DEFAULT_EBS_GB);
        EMRDriver.validateEbsGb(EMRDriver.MIN_EBS_GB);
        assertEquals(100, EMRDriver.DEFAULT_EBS_GB);
        assertEquals(32, EMRDriver.MIN_EBS_GB);
        assertThrows(IllegalArgumentException.class, () -> EMRDriver.validateEbsGb(31));
        assertThrows(IllegalArgumentException.class, () -> EMRDriver.validateEbsGb(0));
    }
}
