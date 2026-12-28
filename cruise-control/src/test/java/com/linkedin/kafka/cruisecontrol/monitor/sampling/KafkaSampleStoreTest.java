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

import com.linkedin.cruisecontrol.metricdef.MetricInfo;
import com.linkedin.kafka.cruisecontrol.monitor.metricdefinition.KafkaMetricDef;
import com.linkedin.kafka.cruisecontrol.monitor.sampling.holder.BrokerMetricSample;
import com.linkedin.kafka.cruisecontrol.monitor.sampling.holder.PartitionMetricSample;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Unit test for the failure logs of {@link KafkaSampleStore} and {@link KafkaPartitionMetricSampleOnExecutionStore}
 */
public class KafkaSampleStoreTest {
  private static final NotEnoughReplicasException FIRST_FAILURE = new NotEnoughReplicasException("first");

  @Test
  public void testStoreSamplesLogsFailuresOncePerRound() throws Exception {
    KafkaSampleStore store = new KafkaSampleStore();
    store._partitionMetricSampleStoreTopic = "partition-samples";
    store._brokerMetricSampleStoreTopic = "broker-samples";

    // One of the three samples is stored.
    store._producer = producer(1);
    List<LogEvent> errors = errorsOnStore(store);
    assertEquals(1, errors.size());
    assertEquals("Failed to store 1 of 2 partition metric samples and 1 of 1 broker metric samples to Kafka. First failure:",
                 errors.get(0).getMessage().getFormattedMessage());
    assertSame(FIRST_FAILURE, errors.get(0).getThrown());

    // All samples are stored.
    store._producer = producer(3);
    assertTrue(errorsOnStore(store).isEmpty());
  }

  @Test
  public void testOnExecutionStoreLogsFailuresOncePerRound() throws Exception {
    KafkaPartitionMetricSampleOnExecutionStore store = new KafkaPartitionMetricSampleOnExecutionStore();
    store._partitionMetricSampleStoreTopic = "partition-samples";

    store._producer = producer(0);
    List<LogEvent> errors = errorsOnStore(store);
    assertEquals(1, errors.size());
    assertEquals("Failed to store 2 of 2 partition metric samples to Kafka. First failure:",
                 errors.get(0).getMessage().getFormattedMessage());
    assertSame(FIRST_FAILURE, errors.get(0).getThrown());

    store._producer = producer(2);
    assertTrue(errorsOnStore(store).isEmpty());
  }

  /**
   * @param numSuccesses Number of records that the producer stores before it starts to fail.
   * @return A producer that completes its records on flush.
   */
  private static MockProducer<byte[], byte[]> producer(int numSuccesses) {
    return new MockProducer<>(false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized void flush() {
        for (int i = 0; i < numSuccesses; i++) {
          completeNext();
        }
        RuntimeException failure = FIRST_FAILURE;
        while (errorNext(failure)) {
          failure = new NotEnoughReplicasException("later");
        }
      }
    };
  }

  private static List<LogEvent> errorsOnStore(SampleStore store) throws Exception {
    List<LogEvent> errors = new CopyOnWriteArrayList<>();
    AbstractAppender appender = new AbstractAppender("errors", null, null, true, Property.EMPTY_ARRAY) {
      @Override
      public void append(LogEvent event) {
        if (event.getLevel() == Level.ERROR) {
          errors.add(event.toImmutable());
        }
      }
    };
    appender.start();
    Logger logger = (Logger) LogManager.getLogger(store.getClass());
    logger.addAppender(appender);
    try {
      store.storeSamples(samples());
    } finally {
      logger.removeAppender(appender);
    }
    return errors;
  }

  private static MetricSampler.Samples samples() throws Exception {
    BrokerMetricSample brokerSample = new BrokerMetricSample("host", 0, BrokerMetricSample.LATEST_SUPPORTED_VERSION);
    for (MetricInfo metricInfo : KafkaMetricDef.brokerMetricDef().all()) {
      brokerSample.record(metricInfo, 1.0);
    }
    brokerSample.close(1L);
    return new MetricSampler.Samples(Set.of(partitionSample(0), partitionSample(1)), Set.of(brokerSample));
  }

  private static PartitionMetricSample partitionSample(int partition) {
    PartitionMetricSample sample = new PartitionMetricSample(0, new TopicPartition("topic", partition));
    for (MetricInfo metricInfo : KafkaMetricDef.commonMetricDef().all()) {
      sample.record(metricInfo, 1.0);
    }
    sample.close(1L);
    return sample;
  }
}
