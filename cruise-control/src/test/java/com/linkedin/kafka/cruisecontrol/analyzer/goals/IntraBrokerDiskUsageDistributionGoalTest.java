/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.linkedin.kafka.cruisecontrol.analyzer.goals;

import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.analyzer.BalancingConstraint;
import com.linkedin.kafka.cruisecontrol.analyzer.OptimizationOptions;
import com.linkedin.kafka.cruisecontrol.common.Resource;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.AnalyzerConfig;
import com.linkedin.kafka.cruisecontrol.model.ClusterModel;
import com.linkedin.kafka.cruisecontrol.model.Replica;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.common.DeterministicCluster.unbalanced4;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;


/**
 * Tests the intra-broker disk balance threshold used by the goal and cluster statistics.
 */
public class IntraBrokerDiskUsageDistributionGoalTest {
  private static final double STRICT_BALANCE_THRESHOLD = 1.02;
  private static final double LOOSE_BALANCE_THRESHOLD = 1.5;
  private static final OptimizationOptions OPTIMIZATION_OPTIONS =
      new OptimizationOptions(Collections.emptySet(), Collections.emptySet(), Collections.emptySet());

  @Test
  public void testIntraBrokerDiskBalanceThresholdFallsBackToDiskBalanceThreshold() {
    KafkaCruiseControlConfig config = config(LOOSE_BALANCE_THRESHOLD, null);
    assertEquals(LOOSE_BALANCE_THRESHOLD, new BalancingConstraint(config).intraBrokerDiskBalancePercentage(), 0.0);
    // Goals are configured with the merged config values, which must keep the fallback.
    BalancingConstraint goalConstraint = new BalancingConstraint(new KafkaCruiseControlConfig(config.mergedConfigValues()));
    assertEquals(LOOSE_BALANCE_THRESHOLD, goalConstraint.intraBrokerDiskBalancePercentage(), 0.0);
  }

  @Test
  public void testIntraBrokerDiskBalanceThresholdIsIndependentOfDiskBalanceThreshold() {
    BalancingConstraint constraint = new BalancingConstraint(config(LOOSE_BALANCE_THRESHOLD, STRICT_BALANCE_THRESHOLD));
    assertEquals(STRICT_BALANCE_THRESHOLD, constraint.intraBrokerDiskBalancePercentage(), 0.0);
    assertEquals(LOOSE_BALANCE_THRESHOLD, constraint.resourceBalancePercentage(Resource.DISK), 0.0);
  }

  @Test
  public void testInvalidIntraBrokerDiskBalanceThreshold() {
    assertThrows(ConfigException.class, () -> config(LOOSE_BALANCE_THRESHOLD, 0.9));
  }

  @Test
  public void testGoalUsesLooseIntraBrokerDiskBalanceThreshold() throws Exception {
    // Disk balance threshold across brokers is strict, but intra-broker disk balance threshold is loose.
    KafkaCruiseControlConfig config = config(STRICT_BALANCE_THRESHOLD, LOOSE_BALANCE_THRESHOLD);
    ClusterModel clusterModel = unbalanced4();
    assertEquals(0, clusterModel.getClusterStats(new BalancingConstraint(config), OPTIMIZATION_OPTIONS).numUnbalancedDisks());

    Map<TopicPartition, String> logDirsBefore = logDirByPartition(clusterModel);
    assertTrue(intraBrokerDiskUsageDistributionGoal(config).optimize(clusterModel, Collections.emptySet(), OPTIMIZATION_OPTIONS));
    // Disks are balanced wrt the intra-broker disk balance threshold, hence no replica should be moved.
    assertEquals(logDirsBefore, logDirByPartition(clusterModel));
  }

  @Test
  public void testGoalUsesStrictIntraBrokerDiskBalanceThreshold() throws Exception {
    // Disk balance threshold across brokers is loose, but intra-broker disk balance threshold is strict.
    KafkaCruiseControlConfig config = config(LOOSE_BALANCE_THRESHOLD, STRICT_BALANCE_THRESHOLD);
    BalancingConstraint constraint = new BalancingConstraint(config);
    ClusterModel clusterModel = unbalanced4();
    assertTrue(clusterModel.getClusterStats(constraint, OPTIMIZATION_OPTIONS).numUnbalancedDisks() > 0);

    Map<TopicPartition, String> logDirsBefore = logDirByPartition(clusterModel);
    assertTrue(intraBrokerDiskUsageDistributionGoal(config).optimize(clusterModel, Collections.emptySet(), OPTIMIZATION_OPTIONS));
    // Disks are unbalanced wrt the intra-broker disk balance threshold, hence replicas should be moved between disks.
    assertNotEquals(logDirsBefore, logDirByPartition(clusterModel));
    assertEquals(0, clusterModel.getClusterStats(constraint, OPTIMIZATION_OPTIONS).numUnbalancedDisks());
  }

  private static KafkaCruiseControlConfig config(double diskBalanceThreshold, Double intraBrokerDiskBalanceThreshold) {
    Properties props = KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties();
    props.setProperty(AnalyzerConfig.DISK_BALANCE_THRESHOLD_CONFIG, Double.toString(diskBalanceThreshold));
    if (intraBrokerDiskBalanceThreshold != null) {
      props.setProperty(AnalyzerConfig.INTRA_BROKER_DISK_BALANCE_THRESHOLD_CONFIG, Double.toString(intraBrokerDiskBalanceThreshold));
    }
    return new KafkaCruiseControlConfig(props);
  }

  private static IntraBrokerDiskUsageDistributionGoal intraBrokerDiskUsageDistributionGoal(KafkaCruiseControlConfig config) {
    // Configure the goal the same way Cruise Control does, i.e. with the merged config values.
    IntraBrokerDiskUsageDistributionGoal goal = new IntraBrokerDiskUsageDistributionGoal();
    goal.configure(config.mergedConfigValues());
    return goal;
  }

  private static Map<TopicPartition, String> logDirByPartition(ClusterModel clusterModel) {
    Map<TopicPartition, String> logDirByPartition = new HashMap<>();
    for (Replica replica : clusterModel.leaderReplicas()) {
      logDirByPartition.put(replica.topicPartition(), replica.disk().logDir());
    }
    return logDirByPartition;
  }
}
