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

import com.linkedin.kafka.cruisecontrol.KafkaCruiseControl;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.easymock.EasyMock;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.detector.MaintenanceEventTopicReader.MAINTENANCE_EVENT_TOPIC_MIN_INSYNC_REPLICAS_CONFIG;
import static com.linkedin.kafka.cruisecontrol.detector.MaintenanceEventTopicReader.MAINTENANCE_EVENT_TOPIC_REPLICATION_FACTOR_CONFIG;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Unit test for the min insync replicas config of the topic of {@link MaintenanceEventTopicReader}
 */
public class MaintenanceEventTopicConfigTest {

  @Test
  public void testMaintenanceEventTopicMinInsyncReplicas() {
    AtomicReference<NewTopic> topic = new AtomicReference<>();
    MaintenanceEventTopicReader reader = new MaintenanceEventTopicReader() {
      @Override
      protected void maybeCreateOrUpdateTopic(Admin adminClient, NewTopic maintenanceEventTopic) {
        topic.set(maintenanceEventTopic);
      }
    };
    reader._kafkaCruiseControl = EasyMock.niceMock(KafkaCruiseControl.class);
    reader._maintenanceEventTopic = "maintenance-events";
    EasyMock.replay(reader._kafkaCruiseControl);

    // Not set: the topic follows the config of the Kafka cluster.
    reader.ensureTopicCreated(Map.of(MAINTENANCE_EVENT_TOPIC_REPLICATION_FACTOR_CONFIG, "2"));
    assertFalse(topic.get().configs().containsKey(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG));

    reader.ensureTopicCreated(Map.of(MAINTENANCE_EVENT_TOPIC_REPLICATION_FACTOR_CONFIG, "2",
                                     MAINTENANCE_EVENT_TOPIC_MIN_INSYNC_REPLICAS_CONFIG, "1"));
    assertEquals("1", topic.get().configs().get(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG));
  }
}
