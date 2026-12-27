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

package com.linkedin.kafka.cruisecontrol.detector;

import com.linkedin.cruisecontrol.detector.Anomaly;
import com.linkedin.kafka.cruisecontrol.KafkaCruiseControl;
import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.executor.ExecutorState;
import com.linkedin.kafka.cruisecontrol.monitor.LoadMonitor;
import com.linkedin.kafka.cruisecontrol.monitor.ModelGeneration;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeLogDirsResult;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.easymock.EasyMock;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.monitor.task.LoadMonitorTaskRunner.LoadMonitorTaskRunnerState.RUNNING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DiskFailureDetectorTest {
  private static final String TOPIC = "topic";
  private static final String FAILED_LOGDIR = "/failed-logdir";
  private static final String HEALTHY_LOGDIR = "/healthy-logdir";
  private static final long NOW_MS = 100L;
  private static final Node NODE_0 = new Node(0, "host0", 9092);
  private static final Node NODE_1 = new Node(1, "host1", 9092);

  @Test
  public void testEmptiedFailedDiskIsNotReported() {
    PartitionInfo partition = new PartitionInfo(TOPIC, 0, NODE_1, new Node[]{NODE_0, NODE_1}, new Node[]{NODE_0, NODE_1}, new Node[0]);

    Queue<Anomaly> anomalies = runDetector(partition, Set.of(0));

    assertTrue(anomalies.isEmpty());
  }

  @Test
  public void testFailedDiskWithOfflineReplicasIsFixable() {
    PartitionInfo partition = new PartitionInfo(TOPIC, 0, NODE_1, new Node[]{NODE_0, NODE_1}, new Node[]{NODE_1}, new Node[]{NODE_0});

    Queue<Anomaly> anomalies = runDetector(partition, Set.of(0, 1));

    assertEquals(1, anomalies.size());
    DiskFailures diskFailures = (DiskFailures) anomalies.poll();
    assertEquals(Map.of(0, Map.of(FAILED_LOGDIR, NOW_MS)), diskFailures.failedDisks());
    assertTrue(diskFailures.fixable());
  }

  @Test
  public void testFailedDiskWithOnlyLeaderlessOfflineReplicasIsUnfixable() {
    PartitionInfo partition = new PartitionInfo(TOPIC, 0, null, new Node[]{NODE_0}, new Node[0], new Node[]{NODE_0});

    Queue<Anomaly> anomalies = runDetector(partition, Set.of(0));

    assertEquals(1, anomalies.size());
    DiskFailures diskFailures = (DiskFailures) anomalies.poll();
    assertEquals(Map.of(0, Map.of(FAILED_LOGDIR, NOW_MS)), diskFailures.failedDisks());
    assertFalse(diskFailures.fixable());
  }

  private Queue<Anomaly> runDetector(PartitionInfo partition, Set<Integer> brokersWithFailedDisk) {
    Cluster cluster = new Cluster("cluster", List.of(NODE_0, NODE_1), List.of(partition), Set.of(), Set.of());
    Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> logDirsByBroker = new HashMap<>();
    for (Node node : cluster.nodes()) {
      Map<String, LogDirDescription> logDirs = new HashMap<>();
      logDirs.put(HEALTHY_LOGDIR, new LogDirDescription(null, Map.of()));
      if (brokersWithFailedDisk.contains(node.id())) {
        logDirs.put(FAILED_LOGDIR, new LogDirDescription(new KafkaStorageException("Disk failed."), Map.of()));
      }
      logDirsByBroker.put(node.id(), KafkaFuture.completedFuture(logDirs));
    }
    DescribeLogDirsResult describeLogDirsResult = EasyMock.mock(DescribeLogDirsResult.class);
    EasyMock.expect(describeLogDirsResult.descriptions()).andReturn(logDirsByBroker);
    Admin adminClient = EasyMock.mock(Admin.class);
    EasyMock.expect(adminClient.describeLogDirs(Set.of(0, 1))).andReturn(describeLogDirsResult);

    LoadMonitor loadMonitor = EasyMock.mock(LoadMonitor.class);
    EasyMock.expect(loadMonitor.clusterModelGeneration()).andReturn(new ModelGeneration(1, 1L)).anyTimes();
    EasyMock.expect(loadMonitor.deadBrokersWithReplicas(EasyMock.anyLong())).andReturn(Set.of());

    KafkaCruiseControlConfig config = new KafkaCruiseControlConfig(KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties());
    KafkaCruiseControl kafkaCruiseControl = EasyMock.mock(KafkaCruiseControl.class);
    EasyMock.expect(kafkaCruiseControl.adminClient()).andReturn(adminClient);
    EasyMock.expect(kafkaCruiseControl.config()).andReturn(config).anyTimes();
    EasyMock.expect(kafkaCruiseControl.loadMonitor()).andReturn(loadMonitor).anyTimes();
    EasyMock.expect(kafkaCruiseControl.getLoadMonitorTaskRunnerState()).andReturn(RUNNING);
    EasyMock.expect(kafkaCruiseControl.executionState()).andReturn(ExecutorState.State.NO_TASK_IN_PROGRESS);
    EasyMock.expect(kafkaCruiseControl.kafkaCluster()).andReturn(cluster);
    EasyMock.expect(kafkaCruiseControl.timeMs()).andReturn(NOW_MS).anyTimes();
    EasyMock.replay(describeLogDirsResult, adminClient, loadMonitor, kafkaCruiseControl);

    Queue<Anomaly> anomalies = new LinkedList<>();
    new DiskFailureDetector(anomalies, kafkaCruiseControl).run();

    EasyMock.verify(describeLogDirsResult, adminClient, loadMonitor, kafkaCruiseControl);
    return anomalies;
  }
}
