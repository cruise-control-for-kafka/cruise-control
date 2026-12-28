/*
 * Copyright 2017 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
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

package com.linkedin.kafka.cruisecontrol.metricsreporter;

import com.linkedin.kafka.cruisecontrol.metricsreporter.metric.CruiseControlMetric;
import com.linkedin.kafka.cruisecontrol.metricsreporter.metric.MetricSerde;
import com.linkedin.kafka.cruisecontrol.metricsreporter.utils.CCKafkaClientsIntegrationTestHarness;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.Before;
import org.junit.Test;
import org.testcontainers.kafka.KafkaContainer;

import static com.linkedin.kafka.cruisecontrol.metricsreporter.CruiseControlMetricsReporter.DEFAULT_BOOTSTRAP_SERVERS_HOST;
import static com.linkedin.kafka.cruisecontrol.metricsreporter.CruiseControlMetricsReporter.DEFAULT_BOOTSTRAP_SERVERS_PORT;
import static com.linkedin.kafka.cruisecontrol.metricsreporter.CruiseControlMetricsReporterConfig.CRUISE_CONTROL_METRICS_TOPIC_AUTO_CREATE_CONFIG;
import static com.linkedin.kafka.cruisecontrol.metricsreporter.CruiseControlMetricsReporterConfig.CRUISE_CONTROL_METRICS_TOPIC_MIN_INSYNC_REPLICAS_CONFIG;
import static com.linkedin.kafka.cruisecontrol.metricsreporter.CruiseControlMetricsReporterConfig.CRUISE_CONTROL_METRICS_TOPIC_NUM_PARTITIONS_CONFIG;
import static com.linkedin.kafka.cruisecontrol.metricsreporter.CruiseControlMetricsReporterConfig.CRUISE_CONTROL_METRICS_TOPIC_REPLICATION_FACTOR_CONFIG;
import static com.linkedin.kafka.cruisecontrol.metricsreporter.metric.RawMetricType.*;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class CruiseControlMetricsReporterTest extends CCKafkaClientsIntegrationTestHarness {
  /**
   * Setup the unit test.
   */
  @Before
  public void setUp() {
    super.setUp();
    Properties props = new Properties();
    props.setProperty(ProducerConfig.ACKS_CONFIG, "-1");
    AtomicInteger failed = new AtomicInteger(0);
    try (Producer<String, String> producer = createProducer(props)) {
      for (int i = 0; i < 10; i++) {
        producer.send(new ProducerRecord<>("TestTopic", Integer.toString(i)), (recordMetadata, e) -> {
          if (e != null) {
            failed.incrementAndGet();
          }
        });
      }
    }
    assertEquals(0, failed.get());
  }

  @Test
  public void testReportingMetrics() {
    Properties props = new Properties();
    props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers());
    props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, MetricSerde.class.getName());
    props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "testReportingMetrics");
    props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    setSecurityConfigs(props, "consumer");
    Consumer<String, CruiseControlMetric> consumer = new KafkaConsumer<>(props);

    consumer.subscribe(Set.of(TOPIC));
    long startMs = System.currentTimeMillis();
    Set<Integer> expectedMetricTypes = Set.of((int) ALL_TOPIC_BYTES_IN.id(),
                                              (int) ALL_TOPIC_BYTES_OUT.id(),
                                              (int) TOPIC_BYTES_IN.id(),
                                              (int) TOPIC_BYTES_OUT.id(),
                                              (int) PARTITION_SIZE.id(),
                                              (int) BROKER_CPU_UTIL.id(),
                                              (int) ALL_TOPIC_REPLICATION_BYTES_IN.id(),
                                              (int) ALL_TOPIC_REPLICATION_BYTES_OUT.id(),
                                              (int) ALL_TOPIC_PRODUCE_REQUEST_RATE.id(),
                                              (int) ALL_TOPIC_FETCH_REQUEST_RATE.id(),
                                              (int) ALL_TOPIC_MESSAGES_IN_PER_SEC.id(),
                                              (int) TOPIC_PRODUCE_REQUEST_RATE.id(),
                                              (int) TOPIC_FETCH_REQUEST_RATE.id(),
                                              (int) TOPIC_MESSAGES_IN_PER_SEC.id(),
                                              (int) BROKER_PRODUCE_REQUEST_RATE.id(),
                                              (int) BROKER_CONSUMER_FETCH_REQUEST_RATE.id(),
                                              (int) BROKER_FOLLOWER_FETCH_REQUEST_RATE.id(),
                                              (int) BROKER_REQUEST_HANDLER_AVG_IDLE_PERCENT.id(),
                                              (int) BROKER_REQUEST_QUEUE_SIZE.id(),
                                              (int) BROKER_RESPONSE_QUEUE_SIZE.id(),
                                              (int) BROKER_PRODUCE_REQUEST_QUEUE_TIME_MS_MAX.id(),
                                              (int) BROKER_PRODUCE_REQUEST_QUEUE_TIME_MS_MEAN.id(),
                                              (int) BROKER_CONSUMER_FETCH_REQUEST_QUEUE_TIME_MS_MAX.id(),
                                              (int) BROKER_CONSUMER_FETCH_REQUEST_QUEUE_TIME_MS_MEAN.id(),
                                              (int) BROKER_FOLLOWER_FETCH_REQUEST_QUEUE_TIME_MS_MAX.id(),
                                              (int) BROKER_FOLLOWER_FETCH_REQUEST_QUEUE_TIME_MS_MEAN.id(),
                                              (int) BROKER_PRODUCE_TOTAL_TIME_MS_MAX.id(),
                                              (int) BROKER_PRODUCE_TOTAL_TIME_MS_MEAN.id(),
                                              (int) BROKER_CONSUMER_FETCH_TOTAL_TIME_MS_MAX.id(),
                                              (int) BROKER_CONSUMER_FETCH_TOTAL_TIME_MS_MEAN.id(),
                                              (int) BROKER_FOLLOWER_FETCH_TOTAL_TIME_MS_MAX.id(),
                                              (int) BROKER_FOLLOWER_FETCH_TOTAL_TIME_MS_MEAN.id(),
                                              (int) BROKER_PRODUCE_LOCAL_TIME_MS_MAX.id(),
                                              (int) BROKER_PRODUCE_LOCAL_TIME_MS_MEAN.id(),
                                              (int) BROKER_CONSUMER_FETCH_LOCAL_TIME_MS_MAX.id(),
                                              (int) BROKER_CONSUMER_FETCH_LOCAL_TIME_MS_MEAN.id(),
                                              (int) BROKER_FOLLOWER_FETCH_LOCAL_TIME_MS_MAX.id(),
                                              (int) BROKER_FOLLOWER_FETCH_LOCAL_TIME_MS_MEAN.id(),
                                              (int) BROKER_LOG_FLUSH_RATE.id(),
                                              (int) BROKER_LOG_FLUSH_TIME_MS_MAX.id(),
                                              (int) BROKER_LOG_FLUSH_TIME_MS_MEAN.id(),
                                              (int) BROKER_PRODUCE_REQUEST_QUEUE_TIME_MS_50TH.id(),
                                              (int) BROKER_PRODUCE_REQUEST_QUEUE_TIME_MS_999TH.id(),
                                              (int) BROKER_CONSUMER_FETCH_REQUEST_QUEUE_TIME_MS_50TH.id(),
                                              (int) BROKER_CONSUMER_FETCH_REQUEST_QUEUE_TIME_MS_999TH.id(),
                                              (int) BROKER_FOLLOWER_FETCH_REQUEST_QUEUE_TIME_MS_50TH.id(),
                                              (int) BROKER_FOLLOWER_FETCH_REQUEST_QUEUE_TIME_MS_999TH.id(),
                                              (int) BROKER_PRODUCE_TOTAL_TIME_MS_50TH.id(),
                                              (int) BROKER_PRODUCE_TOTAL_TIME_MS_999TH.id(),
                                              (int) BROKER_CONSUMER_FETCH_TOTAL_TIME_MS_50TH.id(),
                                              (int) BROKER_CONSUMER_FETCH_TOTAL_TIME_MS_999TH.id(),
                                              (int) BROKER_FOLLOWER_FETCH_TOTAL_TIME_MS_50TH.id(),
                                              (int) BROKER_FOLLOWER_FETCH_TOTAL_TIME_MS_999TH.id(),
                                              (int) BROKER_PRODUCE_LOCAL_TIME_MS_50TH.id(),
                                              (int) BROKER_PRODUCE_LOCAL_TIME_MS_999TH.id(),
                                              (int) BROKER_CONSUMER_FETCH_LOCAL_TIME_MS_50TH.id(),
                                              (int) BROKER_CONSUMER_FETCH_LOCAL_TIME_MS_999TH.id(),
                                              (int) BROKER_FOLLOWER_FETCH_LOCAL_TIME_MS_50TH.id(),
                                              (int) BROKER_FOLLOWER_FETCH_LOCAL_TIME_MS_999TH.id(),
                                              (int) BROKER_LOG_FLUSH_TIME_MS_50TH.id(),
                                              (int) BROKER_LOG_FLUSH_TIME_MS_999TH.id());
    Set<Integer> metricTypes = new HashSet<>();
    ConsumerRecords<String, CruiseControlMetric> records;
    while (metricTypes.size() < expectedMetricTypes.size() && System.currentTimeMillis() < startMs + 15000) {
      records = consumer.poll(Duration.ofMillis(10L));
      for (ConsumerRecord<String, CruiseControlMetric> record : records) {
        metricTypes.add((int) record.value().rawMetricType().id());
      }
    }
    assertEquals("Expected " + expectedMetricTypes + ", but saw " + metricTypes, expectedMetricTypes, metricTypes);
  }

  @Test
  public void testUpdatingMetricsTopicConfig() throws Exception {
    assertEquals("2", minInsyncReplicasAfterMetricsTopicUpdate("2"));
  }

  @Test
  public void testMinInsyncReplicasAboveReplicationFactorIsNotApplied() throws Exception {
    // The existing topic has two replicas, so the topic keeps the default of the cluster.
    assertEquals("1", minInsyncReplicasAfterMetricsTopicUpdate("3"));
  }

  /**
   * Restart a broker with an updated config for the existing metrics topic, and wait until the reporter updates the topic.
   *
   * @param minInsyncReplicas The minISR and the replication factor to configure for the metrics topic.
   * @return The minISR of the metrics topic after the update.
   */
  private String minInsyncReplicasAfterMetricsTopicUpdate(String minInsyncReplicas) throws Exception {
    Map<String, TopicDescription> topicDescriptions =
      _cluster.waitForTopicMetadata(List.of(TOPIC), Duration.ofSeconds(5), Duration.ofSeconds(30), td -> true);
    TopicDescription topicDescription = topicDescriptions.get(TOPIC);
    assertEquals(1, topicDescription.partitions().size());
    assertEquals(2, topicDescription.partitions().get(0).replicas().size());

    KafkaContainer broker = _cluster.getBrokers().get(0);

    // Shutdown broker
    broker.stop();

    // Change broker config
    Map<Object, Object> brokerConfig = _cluster.getBrokerConfigs().get(0);
    brokerConfig.put(CRUISE_CONTROL_METRICS_TOPIC_AUTO_CREATE_CONFIG, "true");
    brokerConfig.put(CRUISE_CONTROL_METRICS_TOPIC_NUM_PARTITIONS_CONFIG, "2");
    brokerConfig.put(CRUISE_CONTROL_METRICS_TOPIC_REPLICATION_FACTOR_CONFIG, minInsyncReplicas);
    brokerConfig.put(CRUISE_CONTROL_METRICS_TOPIC_MIN_INSYNC_REPLICAS_CONFIG, minInsyncReplicas);

    _cluster.overrideBrokerConfig(broker, brokerConfig);

    // Restart broker
    broker.start();

    // Wait for topic metadata configuration change to propagate
    int oldPartitionCount = topicDescription.partitions().size();
    Map<String, TopicDescription> newTopicDescriptions = _cluster.waitForTopicMetadata(
      List.of(TOPIC), Duration.ofSeconds(5), Duration.ofSeconds(30), td -> td.partitions().size() != oldPartitionCount);
    TopicDescription newTopicDescription = newTopicDescriptions.get(TOPIC);
    assertEquals(2, newTopicDescription.partitions().size());

    // The reporter updates the topic config before it increases the partition count.
    ConfigResource topicResource = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC);
    return _cluster.adminClient().describeConfigs(Set.of(topicResource)).all().get(30, TimeUnit.SECONDS)
                   .get(topicResource).get(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG).value();
  }

  @Test
  public void testGetKafkaBootstrapServersConfigure() {
    // Test with a "listeners" config with a host
    Map<Object, Object> brokerConfig = _cluster.getBrokerConfigs().get(0);
    Map<String, Object> listenersMap = Map.of("listeners", brokerConfig.get("listeners"));
    String bootstrapServers = CruiseControlMetricsReporter.getBootstrapServers(listenersMap);
    String urlParse = "\\[?([0-9a-zA-Z\\-%._:]*)]?:(-?[0-9]+)";
    Pattern urlParsePattern = Pattern.compile(urlParse);
    assertTrue(urlParsePattern.matcher(bootstrapServers).matches());
    assertEquals("0.0.0.0", bootstrapServers.split(":")[0]);

    // Test with a "listeners" config without a host in the first listener.
    String listeners = "SSL://:1234,PLAINTEXT://myhost:4321";
    listenersMap = Map.of("listeners", listeners);
    bootstrapServers = CruiseControlMetricsReporter.getBootstrapServers(listenersMap);
    assertTrue(urlParsePattern.matcher(bootstrapServers).matches());
    assertEquals(DEFAULT_BOOTSTRAP_SERVERS_HOST, bootstrapServers.split(":")[0]);
    assertEquals("1234", bootstrapServers.split(":")[1]);

    // Test with "listeners" and "port" config together.
    listenersMap = Map.of(
      "listeners", listeners,
      "port", "43");
    bootstrapServers = CruiseControlMetricsReporter.getBootstrapServers(listenersMap);
    assertTrue(urlParsePattern.matcher(bootstrapServers).matches());
    assertEquals(DEFAULT_BOOTSTRAP_SERVERS_HOST, bootstrapServers.split(":")[0]);
    assertEquals("43", bootstrapServers.split(":")[1]);

    // Test with null "listeners" and "port" config.
    bootstrapServers = CruiseControlMetricsReporter.getBootstrapServers(Map.of());
    assertTrue(urlParsePattern.matcher(bootstrapServers).matches());
    assertEquals(DEFAULT_BOOTSTRAP_SERVERS_HOST, bootstrapServers.split(":")[0]);
    assertEquals(DEFAULT_BOOTSTRAP_SERVERS_PORT, bootstrapServers.split(":")[1]);
  }
}
