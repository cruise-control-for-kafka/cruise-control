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

package com.linkedin.kafka.cruisecontrol.monitor.sampling;

import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.monitor.sampling.KafkaPartitionMetricSampleOnExecutionStore.*;
import static com.linkedin.kafka.cruisecontrol.monitor.sampling.KafkaSampleStore.*;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Unit test for the min insync replicas config of the topics of {@link KafkaSampleStore} and
 * {@link KafkaPartitionMetricSampleOnExecutionStore}
 */
public class SampleStoreTopicConfigTest {

  @Test
  public void testSampleStoreTopicMinInsyncReplicas() {
    List<NewTopic> topics = new ArrayList<>();
    KafkaSampleStore store = new KafkaSampleStore() {
      @Override
      protected void ensureTopicCreated(Admin adminClient, NewTopic sampleStoreTopic) {
        topics.add(sampleStoreTopic);
      }
    };
    verifyMinInsyncReplicas(store, topics, 2, SAMPLE_STORE_TOPIC_MIN_INSYNC_REPLICAS_CONFIG);
  }

  @Test
  public void testOnExecutionSampleStoreTopicMinInsyncReplicas() {
    List<NewTopic> topics = new ArrayList<>();
    KafkaPartitionMetricSampleOnExecutionStore store = new KafkaPartitionMetricSampleOnExecutionStore() {
      @Override
      protected void ensureTopicCreated(Admin adminClient, NewTopic sampleStoreTopic) {
        topics.add(sampleStoreTopic);
      }
    };
    verifyMinInsyncReplicas(store, topics, 1, PARTITION_METRIC_SAMPLE_STORE_ON_EXECUTION_TOPIC_MIN_INSYNC_REPLICAS_CONFIG);
  }

  private static void verifyMinInsyncReplicas(SampleStore store, List<NewTopic> topics, int expectedNumTopics, String configName) {
    // Not set: the topics follow the config of the Kafka cluster.
    store.configure(configs(Map.of()));
    store.close();
    assertEquals(expectedNumTopics, topics.size());
    for (NewTopic topic : topics) {
      assertFalse(topic.configs().containsKey(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG));
    }

    topics.clear();
    store.configure(configs(Map.of(configName, "1")));
    store.close();
    assertEquals(expectedNumTopics, topics.size());
    for (NewTopic topic : topics) {
      assertEquals("1", topic.configs().get(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG));
    }
  }

  private static Map<String, Object> configs(Map<String, String> overrides) {
    Properties props = KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties();
    props.setProperty(PARTITION_METRIC_SAMPLE_STORE_TOPIC_CONFIG, "partition-samples");
    props.setProperty(BROKER_METRIC_SAMPLE_STORE_TOPIC_CONFIG, "broker-samples");
    props.setProperty(SAMPLE_STORE_TOPIC_REPLICATION_FACTOR_CONFIG, "2");
    props.setProperty(PARTITION_METRIC_SAMPLE_STORE_ON_EXECUTION_TOPIC_CONFIG, "on-execution-samples");
    props.setProperty(PARTITION_METRIC_SAMPLE_STORE_ON_EXECUTION_TOPIC_REPLICATION_FACTOR_CONFIG, "2");
    props.putAll(overrides);
    return new KafkaCruiseControlConfig(props).mergedConfigValues();
  }
}
