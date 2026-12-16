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

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import com.linkedin.kafka.cruisecontrol.monitor.MonitorUtils;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Client for fetching Kafka cluster metadata using the Admin API for cluster
 * information and a Consumer for partition metadata including offline replicas.
 */
public class MetadataAdminClient implements Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(MetadataAdminClient.class);

  private final Admin _adminClient;
  private final Consumer<?, ?> _metadataConsumer;
  private final long _metadataTTL;
  private volatile Cluster _cachedCluster;
  private final AtomicInteger _metadataGeneration;
  private long _lastRefreshMs;

  /**
   * Creates a new MetadataAdminClient.
   *
   * @param adminClient The Admin client to use for fetching cluster metadata.
   * @param metadataConsumer The Consumer client to use for fetching partition metadata including offline replicas.
   * @param metadataTTL Maximum age of cached metadata in milliseconds before a refresh is triggered.
   */
  public MetadataAdminClient(Admin adminClient, Consumer<?, ?> metadataConsumer, long metadataTTL) {
    _adminClient = adminClient;
    _metadataConsumer = metadataConsumer;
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
   * @return a {@link Cluster} containing the cluster ID, broker nodes, and partition information for all topics
   */
  public synchronized Cluster cluster() {
    long now = System.currentTimeMillis();
    if (_cachedCluster != null && (now - _lastRefreshMs) < _metadataTTL) {
      return _cachedCluster;
    }

    try {
      DescribeClusterResult describeResult = _adminClient.describeCluster();
      Collection<Node> nodes = describeResult.nodes().get();
      String clusterId = describeResult.clusterId().get();
      List<PartitionInfo> partitionInfos = new ArrayList<>();

      for (List<PartitionInfo> infos : _metadataConsumer.listTopics().values()) {
        partitionInfos.addAll(infos);
      }

      Cluster newCluster = new Cluster(clusterId, nodes, partitionInfos, Collections.emptySet(), Collections.emptySet());
      if (_cachedCluster != null && MonitorUtils.metadataChanged(_cachedCluster, newCluster)) {
        _metadataGeneration.incrementAndGet();
      }
      _cachedCluster = newCluster;
      _lastRefreshMs = System.currentTimeMillis();
      return _cachedCluster;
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
    return _cachedCluster;
  }

  /**
   * @return The current cluster and generation.
   */
  public synchronized ClusterAndGeneration clusterAndGeneration() {
    return new ClusterAndGeneration(cluster(), _metadataGeneration.get());
  }

  @Override
  public void close() {
    _metadataConsumer.close();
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
