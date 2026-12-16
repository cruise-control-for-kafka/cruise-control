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

package com.linkedin.kafka.cruisecontrol.common;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.easymock.EasyMock;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.*;


public class MetadataAdminClientTest {
  private static final String CLUSTER_ID = "test-cluster-id";
  private static final String TOPIC_0 = "test-topic-0";
  private static final Node NODE_0 = new Node(0, "host0", 9092);
  private static final Node NODE_1 = new Node(1, "host1", 9092);
  private static final Node NODE_2 = new Node(2, "host2", 9092);

  private Admin _mockAdmin;
  private Consumer<?, ?> _mockConsumer;

  /**
   * Setup the unit test.
   */
  @Before
  public void setup() {
    _mockAdmin = EasyMock.mock(Admin.class);
    _mockConsumer = EasyMock.mock(Consumer.class);
  }

  /**
   * Tear down the unit test.
   */
  @After
  public void tearDown() {
    // Clear the interrupt flag so InterruptedException tests don't leak state to other tests.
    Thread.interrupted();
  }

  private Cluster setupAndFetchCluster(PartitionInfo partitionInfo, Collection<Node> clusterNodes) {
    Map<String, List<PartitionInfo>> topicMap = Collections.singletonMap(TOPIC_0, Collections.singletonList(partitionInfo));
    EasyMock.expect(_mockConsumer.listTopics()).andReturn(topicMap).anyTimes();

    DescribeClusterResult describeClusterResult = EasyMock.mock(DescribeClusterResult.class);
    EasyMock.expect(describeClusterResult.nodes()).andReturn(KafkaFuture.completedFuture(clusterNodes)).anyTimes();
    EasyMock.expect(describeClusterResult.clusterId()).andReturn(KafkaFuture.completedFuture(CLUSTER_ID)).anyTimes();

    EasyMock.expect(_mockAdmin.describeCluster()).andReturn(describeClusterResult).anyTimes();

    EasyMock.replay(_mockAdmin, _mockConsumer, describeClusterResult);

    Cluster cluster = new MetadataAdminClient(_mockAdmin, _mockConsumer, 0).cluster();

    EasyMock.verify(_mockAdmin, _mockConsumer, describeClusterResult);

    return cluster;
  }

  private void clusterFallsBackToCacheOnException(Exception exception, boolean expectInterrupted) throws Exception {
    List<Node> nodes = Arrays.asList(NODE_0, NODE_1);
    PartitionInfo pi = new PartitionInfo(TOPIC_0, 0, NODE_0,
      new Node[]{NODE_0, NODE_1}, new Node[]{NODE_0, NODE_1});
    Map<String, List<PartitionInfo>> topicMap = Collections.singletonMap(TOPIC_0, Collections.singletonList(pi));
    EasyMock.expect(_mockConsumer.listTopics()).andReturn(topicMap).anyTimes();

    DescribeClusterResult describeClusterResult1 = EasyMock.mock(DescribeClusterResult.class);
    EasyMock.expect(describeClusterResult1.nodes()).andReturn(KafkaFuture.completedFuture(nodes)).anyTimes();
    EasyMock.expect(describeClusterResult1.clusterId()).andReturn(KafkaFuture.completedFuture(CLUSTER_ID)).anyTimes();

    DescribeClusterResult describeClusterResult2 = EasyMock.mock(DescribeClusterResult.class);
    KafkaFuture<Collection<Node>> failingFuture = EasyMock.mock(KafkaFuture.class);
    EasyMock.expect(failingFuture.get()).andThrow(exception).anyTimes();
    EasyMock.expect(describeClusterResult2.nodes()).andReturn(failingFuture).anyTimes();

    EasyMock.expect(_mockAdmin.describeCluster())
      .andReturn(describeClusterResult1)
      .andReturn(describeClusterResult2).anyTimes();

    EasyMock.replay(_mockAdmin, _mockConsumer, describeClusterResult1, describeClusterResult2, failingFuture);

    MetadataAdminClient client = new MetadataAdminClient(_mockAdmin, _mockConsumer, 0);
    Cluster firstCluster = client.cluster();

    Cluster cachedCluster = client.cluster();
    assertSame(firstCluster, cachedCluster);

    if (expectInterrupted) {
      assertTrue(Thread.currentThread().isInterrupted());
    }

    EasyMock.verify(_mockAdmin, _mockConsumer, describeClusterResult1, describeClusterResult2, failingFuture);
  }

  private void clusterThrowsOnExceptionWithNoCache(Exception exception, boolean expectInterrupted) throws Exception {
    KafkaFuture<Collection<Node>> failingFuture = EasyMock.mock(KafkaFuture.class);
    EasyMock.expect(failingFuture.get()).andThrow(exception);

    DescribeClusterResult describeClusterResult = EasyMock.mock(DescribeClusterResult.class);
    EasyMock.expect(describeClusterResult.nodes()).andReturn(failingFuture);

    EasyMock.expect(_mockAdmin.describeCluster()).andReturn(describeClusterResult);

    EasyMock.replay(_mockAdmin, _mockConsumer, describeClusterResult, failingFuture);

    RuntimeException ex = assertThrows(RuntimeException.class, () -> new MetadataAdminClient(_mockAdmin, _mockConsumer, 0));
    assertTrue(ex.getMessage().contains("no cached metadata available"));
    assertEquals(exception.getClass(), ex.getCause().getClass());

    if (expectInterrupted) {
      assertTrue(Thread.currentThread().isInterrupted());
    }

    EasyMock.verify(_mockAdmin, _mockConsumer, describeClusterResult, failingFuture);
  }

  @Test
  public void testCluster() {
    List<Node> nodes = Arrays.asList(NODE_0, NODE_1);
    PartitionInfo pi = new PartitionInfo(TOPIC_0, 0, NODE_0,
      new Node[]{NODE_0, NODE_1}, new Node[]{NODE_0, NODE_1});

    Cluster cluster = setupAndFetchCluster(pi, nodes);

    assertNotNull(cluster);
    assertEquals(CLUSTER_ID, cluster.clusterResource().clusterId());
  }

  @Test
  public void testClusterWithOfflineReplicas() {
    PartitionInfo partitionInfo = new PartitionInfo(TOPIC_0, 0, NODE_0,
      new Node[]{NODE_0, NODE_1, NODE_2}, new Node[]{NODE_0, NODE_1}, new Node[]{NODE_2});

    Cluster cluster = setupAndFetchCluster(partitionInfo, Arrays.asList(NODE_0, NODE_1));

    PartitionInfo pi = cluster.partitionsForTopic(TOPIC_0).get(0);
    assertEquals(NODE_0, pi.leader());
    assertEquals(3, pi.replicas().length);
    assertEquals(2, pi.inSyncReplicas().length);
    assertEquals(1, pi.offlineReplicas().length);
    assertEquals(2, pi.offlineReplicas()[0].id());
  }

  @Test
  public void testClusterThrowsOnExecutionExceptionWithNoCache() throws Exception {
    clusterThrowsOnExceptionWithNoCache(
      new ExecutionException(new RuntimeException("connection failed")), false);
  }

  @Test
  public void testClusterThrowsOnInterruptedExceptionWithNoCache() throws Exception {
    clusterThrowsOnExceptionWithNoCache(new InterruptedException("interrupted"), true);
  }

  @Test
  public void testClusterFallsBackToCacheOnExecutionException() throws Exception {
    clusterFallsBackToCacheOnException(
      new ExecutionException(new RuntimeException("connection failed")), false);
  }

  @Test
  public void testClusterFallsBackToCacheOnInterruptedException() throws Exception {
    clusterFallsBackToCacheOnException(new InterruptedException("interrupted"), true);
  }
}
