/*
 * Copyright 2019 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
 *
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

package com.linkedin.kafka.cruisecontrol.monitor;

import com.linkedin.kafka.cruisecontrol.common.MetadataAdminClient;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.clients.CommonClientConfigs;
import java.util.Properties;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.easymock.EasyMock;


public final class MonitorUnitTestUtils {
  public static final long METADATA_REFRESH_BACKOFF = 10L;
  public static final long METADATA_REFRESH_BACKOFF_MAX = CommonClientConfigs.DEFAULT_RETRY_BACKOFF_MAX_MS;
  public static final long METADATA_EXPIRY_MS = 10L;
  // Kafka's org.apache.kafka.common.record.RecordBatch moved to an internal package in 4.3; -1 is the stable
  // sentinel value Kafka uses for "no partition leader epoch".
  public static final int NO_PARTITION_LEADER_EPOCH = -1;
  public static final Node NODE_0 = new Node(0, "localhost", 100, "rack0");
  public static final Node NODE_1 = new Node(1, "localhost", 100, "rack1");
  public static final Node NODE_2 = new Node(2, "localhost", 100, "rack2");
  private static final Node[] NODES = {NODE_0, NODE_1};

  private MonitorUnitTestUtils() {
  }

  /**
   * @return The clone of the nodes in the {@link #getCluster(Collection)}.
   */
  public static Node[] nodes() {
    return NODES.clone();
  }

  /**
   * @return The clone of the nodes in the {@link #getCluster(Collection)}.
   */
  public static List<Integer> nodeIds() {
    return Arrays.stream(NODES).map(Node::id).collect(Collectors.toList());
  }

  /**
   * Get cluster that consists of {@link #NODE_0} and {@link #NODE_1} to be used in tests.
   * Partitions to be queried all have leader replica at {@link #NODE_0} and replicas/ISR at {@link #NODES}.
   *
   * @param partitions Partitions to include in the cluster.
   * @return Cluster that consists of {@link #NODE_0} and {@link #NODE_1} to be used in tests.
   */
  public static Cluster getCluster(Collection<TopicPartition> partitions) {
    Set<Node> allNodes = Set.of(NODE_0, NODE_1);
    Set<PartitionInfo> partitionInfo = new HashSet<>();
    for (TopicPartition tp : partitions) {
      partitionInfo.add(new PartitionInfo(tp.topic(), tp.partition(), NODE_0, NODES, NODES));
    }
    return new Cluster("cluster_id", allNodes, partitionInfo, Collections.emptySet(), Collections.emptySet());
  }

  /**
   * Creates a mock {@link Consumer} for metadata fetches that returns an empty topic map.
   *
   * @return A replayed EasyMock of {@link Consumer}.
   */
  public static Consumer<?, ?> mockMetadataConsumer() {
    Consumer<?, ?> mock = EasyMock.mock(Consumer.class);
    EasyMock.expect(mock.listTopics()).andReturn(Collections.emptyMap()).anyTimes();
    EasyMock.replay(mock);
    return mock;
  }

  /**
   * Creates a real {@link Consumer} connected to an embedded cluster for metadata fetches in integration tests.
   *
   * @param bootstrapServers The bootstrap servers of the embedded cluster.
   * @return A new Consumer instance configured for metadata fetches.
   */
  public static Consumer<byte[], byte[]> createTestMetadataConsumer(String bootstrapServers) {
    Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    return new KafkaConsumer<>(props);
  }

  /**
   * Creates a mock {@link MetadataAdminClient} backed by a {@link Cluster} instance for use in tests.
   *
   * @param cluster The cluster instance to back the mock.
   * @return A replayed EasyMock of {@link MetadataAdminClient}.
   */
  public static MetadataAdminClient mockMetadataAdminClient(Cluster cluster) {
    MetadataAdminClient mock = EasyMock.mock(MetadataAdminClient.class);
    EasyMock.expect(mock.cluster()).andReturn(cluster).anyTimes();
    EasyMock.expect(mock.cachedCluster()).andReturn(cluster).anyTimes();
    EasyMock.expect(mock.clusterAndGeneration())
            .andReturn(new MetadataAdminClient.ClusterAndGeneration(cluster, 0))
            .anyTimes();
    EasyMock.replay(mock);
    return mock;
  }
}
