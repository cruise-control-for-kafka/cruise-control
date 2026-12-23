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

package com.linkedin.kafka.cruisecontrol.monitor;

import com.linkedin.cruisecontrol.monitor.sampling.aggregator.AggregatedMetricValues;
import com.linkedin.cruisecontrol.monitor.sampling.aggregator.MetricValues;
import com.linkedin.cruisecontrol.monitor.sampling.aggregator.ValuesAndExtrapolations;
import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.common.Resource;
import com.linkedin.kafka.cruisecontrol.config.BrokerCapacityConfigResolver;
import com.linkedin.kafka.cruisecontrol.config.BrokerCapacityInfo;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.MonitorConfig;
import com.linkedin.kafka.cruisecontrol.metricsreporter.metric.RawMetricType;
import com.linkedin.kafka.cruisecontrol.model.ClusterModel;
import com.linkedin.kafka.cruisecontrol.model.ModelParameters;
import com.linkedin.kafka.cruisecontrol.monitor.metricdefinition.KafkaMetricDef;
import com.linkedin.kafka.cruisecontrol.monitor.sampling.MetricSampler;
import com.linkedin.kafka.cruisecontrol.monitor.sampling.holder.BrokerMetricSample;
import com.linkedin.kafka.cruisecontrol.monitor.sampling.holder.PartitionMetricSample;
import com.linkedin.kafka.cruisecontrol.monitor.sampling.prometheus.DefaultPrometheusQuerySupplier;
import com.linkedin.kafka.cruisecontrol.monitor.sampling.prometheus.PrometheusMetricSampler;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.http.HttpEntityEnclosingRequest;
import org.apache.http.HttpHost;
import org.apache.http.NameValuePair;
import org.apache.http.client.utils.URLEncodedUtils;
import org.apache.http.entity.StringEntity;
import org.apache.http.localserver.LocalServerTestBase;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.easymock.EasyMock;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.common.TestConstants.TOPIC0;
import static com.linkedin.kafka.cruisecontrol.monitor.MonitorUtils.EMPTY_BROKER_CAPACITY;
import static org.junit.Assert.assertEquals;


/**
 * Verify the load of a cluster model that is built from the metrics that {@link PrometheusMetricSampler} retrieves using the
 * {@link DefaultPrometheusQuerySupplier}.
 */
public class PrometheusClusterModelTest extends LocalServerTestBase {
  private static final double DELTA = 1e-6;
  private static final int BYTES_IN_KB = 1024;
  private static final long METRIC_TIME_SECONDS = 1603301400L;
  private static final long METRIC_TIME_MS = METRIC_TIME_SECONDS * 1000;
  // Each broker hosts a replica of each partition, and leads a single partition.
  private static final int NUM_BROKERS = 3;
  private static final int REPLICATION_FACTOR = NUM_BROKERS;
  // Per-broker rates in KB/s.
  private static final double PRODUCE_RATE = 100.0;
  private static final double CONSUME_RATE = 50.0;
  private static final double REPLICATION_RATE = PRODUCE_RATE * (REPLICATION_FACTOR - 1);

  @Test
  public void testNetworkLoadWithTopicLevelReplicationMetrics() throws Exception {
    ModelParameters.init(new KafkaCruiseControlConfig(KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties()));
    HttpHost prometheusServer = startPrometheusServer();
    BrokerCapacityConfigResolver capacityResolver = EasyMock.mock(BrokerCapacityConfigResolver.class);
    EasyMock.expect(capacityResolver.capacityForBroker(EasyMock.anyString(), EasyMock.anyString(), EasyMock.anyInt(),
                                                       EasyMock.anyLong(), EasyMock.anyBoolean()))
            .andReturn(new BrokerCapacityInfo(EMPTY_BROKER_CAPACITY)).anyTimes();
    EasyMock.replay(capacityResolver);

    Cluster cluster = cluster();
    MetricSampler.Samples samples = getSamples(prometheusServer, capacityResolver, cluster);
    assertEquals(NUM_BROKERS, samples.partitionMetricSamples().size());
    assertEquals(NUM_BROKERS, samples.brokerMetricSamples().size());

    ClusterModel clusterModel = new ClusterModel(new ModelGeneration(0, 0L), 1.0);
    for (PartitionMetricSample sample : samples.partitionMetricSamples()) {
      MonitorUtils.populatePartitionLoad(cluster, clusterModel, sample.entity().tp(), toValuesAndExtrapolations(sample), null,
                                         capacityResolver, true);
    }

    double produceRateOfCluster = NUM_BROKERS * PRODUCE_RATE;
    assertEquals(REPLICATION_FACTOR * produceRateOfCluster, clusterModel.load().expectedUtilizationFor(Resource.NW_IN), DELTA);
    assertEquals(NUM_BROKERS * CONSUME_RATE + (REPLICATION_FACTOR - 1) * produceRateOfCluster,
                 clusterModel.load().expectedUtilizationFor(Resource.NW_OUT), DELTA);
    // The replication rates of brokers must be retained.
    for (BrokerMetricSample sample : samples.brokerMetricSamples()) {
      assertEquals(PRODUCE_RATE, sample.metricValue(KafkaMetricDef.LEADER_BYTES_IN), DELTA);
      assertEquals(REPLICATION_RATE, sample.metricValue(KafkaMetricDef.REPLICATION_BYTES_IN_RATE), DELTA);
      assertEquals(REPLICATION_RATE, sample.metricValue(KafkaMetricDef.REPLICATION_BYTES_OUT_RATE), DELTA);
    }
  }

  private static MetricSampler.Samples getSamples(HttpHost prometheusServer,
                                                  BrokerCapacityConfigResolver capacityResolver,
                                                  Cluster cluster) throws Exception {
    Map<String, Object> configs = new HashMap<>();
    configs.put("prometheus.server.endpoint", prometheusServer.toURI());
    configs.put("broker.capacity.config.resolver.object", capacityResolver);
    configs.put(MonitorConfig.SAMPLING_ALLOW_CPU_CAPACITY_ESTIMATION_CONFIG, true);
    Set<TopicPartition> partitions = new HashSet<>();
    cluster.partitionsForTopic(TOPIC0).forEach(info -> partitions.add(new TopicPartition(info.topic(), info.partition())));
    try (PrometheusMetricSampler sampler = new PrometheusMetricSampler()) {
      sampler.configure(configs);
      return sampler.getSamples(cluster, partitions, METRIC_TIME_MS, METRIC_TIME_MS, MetricSampler.SamplingMode.ALL,
                                KafkaMetricDef.commonMetricDef(), 10000L);
    }
  }

  private static ValuesAndExtrapolations toValuesAndExtrapolations(PartitionMetricSample sample) {
    AggregatedMetricValues aggregatedMetricValues = new AggregatedMetricValues();
    sample.allMetricValues().forEach((metricId, value) -> {
      MetricValues metricValues = new MetricValues(1);
      metricValues.set(0, value);
      aggregatedMetricValues.add(metricId, metricValues);
    });
    ValuesAndExtrapolations valuesAndExtrapolations = new ValuesAndExtrapolations(aggregatedMetricValues, Collections.emptyMap());
    valuesAndExtrapolations.setWindows(Collections.singletonList(sample.sampleTime()));
    return valuesAndExtrapolations;
  }

  private static Cluster cluster() {
    Node[] nodes = new Node[NUM_BROKERS];
    for (int i = 0; i < NUM_BROKERS; i++) {
      nodes[i] = new Node(i, host(i), 9092, "rack" + i);
    }
    List<PartitionInfo> partitions = new ArrayList<>();
    for (int i = 0; i < NUM_BROKERS; i++) {
      partitions.add(new PartitionInfo(TOPIC0, i, nodes[i], nodes, nodes));
    }
    return new Cluster("cluster", List.of(nodes), partitions, Collections.emptySet(), Collections.emptySet());
  }

  private static String host(int brokerId) {
    return "broker-" + brokerId;
  }

  /**
   * Start a server that responds to the queries of {@link DefaultPrometheusQuerySupplier}, including the ones for the topic-level
   * replication metrics.
   *
   * @return The host of the started server.
   */
  private HttpHost startPrometheusServer() throws Exception {
    DefaultPrometheusQuerySupplier querySupplier = new DefaultPrometheusQuerySupplier();
    querySupplier.configure(Collections.emptyMap());
    Map<String, RawMetricType> typeByQuery = new HashMap<>();
    querySupplier.get().forEach((type, query) -> typeByQuery.put(query, type));

    serverBootstrap.registerHandler("/api/v1/query_range", (request, response, context) -> {
      List<NameValuePair> parameters = URLEncodedUtils.parse(((HttpEntityEnclosingRequest) request).getEntity());
      String query = parameters.stream().filter(p -> "query".equals(p.getName())).findFirst().orElseThrow().getValue();
      response.setEntity(new StringEntity(queryResponse(typeByQuery.get(query)), StandardCharsets.UTF_8));
    });
    return start();
  }

  private static String queryResponse(RawMetricType type) {
    List<String> results = new ArrayList<>();
    for (int brokerId = 0; brokerId < NUM_BROKERS; brokerId++) {
      switch (type.metricScope()) {
        case BROKER -> results.add(queryResult(brokerId, "", type));
        case TOPIC -> results.add(queryResult(brokerId, String.format(",\"topic\":\"%s\"", TOPIC0), type));
        case PARTITION -> {
          for (int partition = 0; partition < NUM_BROKERS; partition++) {
            results.add(queryResult(brokerId, String.format(",\"topic\":\"%s\",\"partition\":\"%d\"", TOPIC0, partition), type));
          }
        }
        default -> throw new IllegalArgumentException("Unexpected metric scope " + type.metricScope());
      }
    }
    return String.format("{\"status\":\"success\",\"data\":{\"resultType\":\"matrix\",\"result\":[%s]}}", String.join(",", results));
  }

  private static String queryResult(int brokerId, String labels, RawMetricType type) {
    return String.format("{\"metric\":{\"instance\":\"%s:11001\"%s},\"values\":[[%d,\"%s\"]]}",
                         host(brokerId), labels, METRIC_TIME_SECONDS, metricValue(type));
  }

  private static double metricValue(RawMetricType type) {
    return switch (type) {
      case ALL_TOPIC_BYTES_IN, TOPIC_BYTES_IN -> PRODUCE_RATE * BYTES_IN_KB;
      case ALL_TOPIC_BYTES_OUT, TOPIC_BYTES_OUT -> CONSUME_RATE * BYTES_IN_KB;
      case ALL_TOPIC_REPLICATION_BYTES_IN, TOPIC_REPLICATION_BYTES_IN, ALL_TOPIC_REPLICATION_BYTES_OUT, TOPIC_REPLICATION_BYTES_OUT ->
          REPLICATION_RATE * BYTES_IN_KB;
      default -> 0.5;
    };
  }
}
