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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import com.linkedin.kafka.cruisecontrol.monitor.MonitorUtils;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Client for fetching Kafka cluster metadata using Kafka Admin APIs.
 *
 * This replaces the use of MetadataClient which relies on internal Kafka APIs.
 */
public class MetadataAdminClient {
  private static final Logger LOG = LoggerFactory.getLogger(MetadataAdminClient.class);

  private final Admin _adminClient;
  private volatile ClusterAndGeneration _cachedCluster;
  private final long _metadataTTL;
  private final AtomicInteger _metadataGeneration;
  private long _lastRefreshMs;

  /**
   * Creates a new MetadataAdminClient.
   *
   * @param adminClient The Admin client to use for fetching cluster metadata.
   * @param metadataTTL Maximum age of cached metadata in milliseconds before a refresh is triggered.
   */
  public MetadataAdminClient(Admin adminClient, long metadataTTL) {
    _adminClient = adminClient;
    _metadataTTL = metadataTTL;
    _metadataGeneration = new AtomicInteger(0);
    _lastRefreshMs = -1;
    // Ensure that the initial cluster metadata is valid.
    cluster();
  }

  /**
   * Fetches the current metadata for the Kafka cluster.
   * Falls back to cached metadata if the refresh fails or if the TTL has not expired.
   *
   * @return a {@link Cluster} containing the cluster ID, broker nodes, and partition information for all topics.
   */
  public synchronized Cluster cluster() {
    long now = System.currentTimeMillis();
    if (_cachedCluster != null && (now - _lastRefreshMs) < _metadataTTL) {
      return _cachedCluster.cluster();
    }

    try {
      Set<String> topicNames = _adminClient.listTopics(new ListTopicsOptions().listInternal(true)).names().get();

      Map<String, TopicDescription> topicDescriptions = _adminClient.describeTopics(topicNames).allTopicNames().get();

      DescribeClusterResult describeResult = _adminClient.describeCluster();
      Collection<Node> nodes = describeResult.nodes().get();
      String clusterId = describeResult.clusterId().get();

      List<PartitionInfo> partitionInfos = new ArrayList<>();

      for (TopicDescription desc : topicDescriptions.values()) {
        for (TopicPartitionInfo partInfo : desc.partitions()) {

          Node leader = partInfo.leader();
          List<Node> replicaList = partInfo.replicas();

          Node[] replicas = replicaList.toArray(Node[]::new);
          Node[] isr = partInfo.isr().toArray(Node[]::new);

          // TopicPartitionInfo doesn't expose offline replicas directly, so treat any replica
          // not in the ISR as offline. This catches both dead brokers and disk failures on live brokers.
          Set<Integer> isrIds = partInfo.isr().stream().map(Node::id).collect(Collectors.toSet());
          Node[] offlineReplicas = replicaList.stream()
              .filter(r -> !isrIds.contains(r.id()))
              .toArray(Node[]::new);

          partitionInfos.add(new PartitionInfo(desc.name(), partInfo.partition(), leader, replicas, isr, offlineReplicas));
        }
      }

      Cluster newCluster = new Cluster(clusterId, nodes, partitionInfos, Collections.emptySet(), Collections.emptySet());
      Cluster previousCluster = _cachedCluster != null ? _cachedCluster.cluster() : null;
      if (previousCluster != null && MonitorUtils.metadataChanged(previousCluster, newCluster)) {
        _metadataGeneration.incrementAndGet();
      }
      _cachedCluster = new ClusterAndGeneration(newCluster, _metadataGeneration.get());
      _lastRefreshMs = System.currentTimeMillis();
      return _cachedCluster.cluster();
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        if (_cachedCluster == null) {
          throw new RuntimeException("Failed to refresh cluster metadata and no cached metadata available", e);
        }
        LOG.warn("Interrupted while fetching cluster metadata, using cached cluster metadata", e);
    } catch (ExecutionException e) {
        if (_cachedCluster == null) {
          throw new RuntimeException("Failed to refresh cluster metadata and no cached metadata available", e);
        }
        LOG.warn("ExecutionException while fetching cluster metadata, using cached cluster metadata", e);
    }
    return _cachedCluster.cluster();
  }

  /**
   * Refresh the metadata if the TTL has expired and return the cluster and generation.
   *
   * @return The {@link ClusterAndGeneration} with cluster and generation.
   */
  public synchronized ClusterAndGeneration refreshMetadata() {
    cluster();
    return _cachedCluster;
  }

  /**
   * @return The current cluster and generation.
   */
  public synchronized ClusterAndGeneration clusterAndGeneration() {
    return _cachedCluster;
  }

  public static class ClusterAndGeneration {
    private final Cluster _cluster;
    private final int _generation;

    public ClusterAndGeneration(Cluster cluster, int generation) {
      _cluster = cluster;
      _generation = generation;
    }

    /**
     * @return Kafka cluster.
     */
    public Cluster cluster() {
      return _cluster;
    }

    /**
     * @return Model generation of the cluster
     */
    public int generation() {
      return _generation;
    }
  }
}
