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

package com.linkedin.kafka.cruisecontrol.analyzer;

import com.codahale.metrics.MetricRegistry;
import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.common.TestConstants;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.AnalyzerConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.MonitorConfig;
import com.linkedin.kafka.cruisecontrol.executor.Executor;
import com.linkedin.kafka.cruisecontrol.model.ClusterModel;
import com.linkedin.kafka.cruisecontrol.monitor.LoadMonitor;
import com.linkedin.kafka.cruisecontrol.monitor.ModelCompletenessRequirements;
import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import junit.framework.AssertionFailedError;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.easymock.EasyMock;
import org.junit.Assert;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.monitor.task.LoadMonitorTaskRunner.LoadMonitorTaskRunnerState.RUNNING;


public class GoalOptimizerTest {

  @Test
  public void testNoPreComputingThread() {
    GoalOptimizer goalOptimizer = createGoalOptimizer();
    // Should exit immediately.
    goalOptimizer.run();
  }

  @Test
  public void testGetNoExcludedTopics() {
    GoalOptimizer goalOptimizer = createGoalOptimizer();
    ClusterModel clusterModel = EasyMock.mock(ClusterModel.class);
    EasyMock.expect(clusterModel.topics()).andThrow(new AssertionFailedError("Not expect this method gets called")).anyTimes();
    EasyMock.replay(clusterModel);
    Set<String> excludedTopics = goalOptimizer.excludedTopics(clusterModel, null);
    Assert.assertTrue(excludedTopics.isEmpty());
    EasyMock.verify(clusterModel);

    EasyMock.reset(clusterModel);
    EasyMock.replay(clusterModel);
    Pattern matchNothingPattern = Pattern.compile("");
    excludedTopics = goalOptimizer.excludedTopics(clusterModel, matchNothingPattern);
    Assert.assertTrue(excludedTopics.isEmpty());
    EasyMock.verify(clusterModel);
  }

  @Test
  public void testGetExcludedTopics() {
    // 4 topics in total and 2 of them are excluded
    String excludedTopicPrefix = "excluded_topic_";
    String notExcludedTopicPrefix = "not_excluded_topic_";
    Set<String> expectedExcludedTopics = Set.of(excludedTopicPrefix + 1, excludedTopicPrefix + 2);
    Set<String> allTopics = new HashSet<>(expectedExcludedTopics);
    allTopics.add(notExcludedTopicPrefix + 1);
    allTopics.add(notExcludedTopicPrefix + 2);
    allTopics = Collections.unmodifiableSet(allTopics);
    String topicExcludedFromPartitionMovementPattern = excludedTopicPrefix + ".*";

    // Verify case 1: use default topic name pattern from config
    Properties properties = new Properties();
    properties.put(AnalyzerConfig.TOPICS_EXCLUDED_FROM_PARTITION_MOVEMENT_CONFIG, topicExcludedFromPartitionMovementPattern);
    GoalOptimizer goalOptimizer = createGoalOptimizer(properties);
    ClusterModel clusterModel = EasyMock.mock(ClusterModel.class);
    EasyMock.expect(clusterModel.topics()).andReturn(allTopics).once();
    EasyMock.replay(clusterModel);
    Set<String> excludedTopics = goalOptimizer.excludedTopics(clusterModel, null);

    Assert.assertEquals(expectedExcludedTopics, excludedTopics);
    EasyMock.verify(clusterModel);
    EasyMock.reset(clusterModel);

    // Verify case 2: use topic name pattern passed as argument
    EasyMock.expect(clusterModel.topics()).andReturn(allTopics).once();
    EasyMock.replay(clusterModel);
    goalOptimizer = createGoalOptimizer();
    excludedTopics = goalOptimizer.excludedTopics(clusterModel, Pattern.compile(topicExcludedFromPartitionMovementPattern));
    Assert.assertEquals(expectedExcludedTopics, excludedTopics);
    EasyMock.verify(clusterModel);
  }

  @Test(timeout = 60000)
  public void testPrecomputingContinuesAfterUnexpectedException() {
    Properties props = new Properties();
    props.setProperty(AnalyzerConfig.NUM_PROPOSAL_PRECOMPUTE_THREADS_CONFIG, "1");
    LoadMonitor loadMonitor = EasyMock.mock(LoadMonitor.class);
    GoalOptimizer goalOptimizer = createGoalOptimizer(props, loadMonitor, new MockTime(TimeUnit.MINUTES.toMillis(1)));

    EasyMock.expect(loadMonitor.taskRunnerState()).andReturn(RUNNING).times(2);
    EasyMock.expect(loadMonitor.meetCompletenessRequirements(EasyMock.anyObject(ModelCompletenessRequirements.class)))
            .andThrow(new IllegalArgumentException("Index 22 is out of range [1, 21]"));
    EasyMock.expect(loadMonitor.meetCompletenessRequirements(EasyMock.anyObject(ModelCompletenessRequirements.class)))
            .andAnswer(() -> {
              goalOptimizer.shutdown();
              return false;
            });
    EasyMock.replay(loadMonitor);

    goalOptimizer.run();
    EasyMock.verify(loadMonitor);
  }

  private GoalOptimizer createGoalOptimizer() {
    return createGoalOptimizer(new Properties());
  }

  private GoalOptimizer createGoalOptimizer(Properties overrideProps) {
    return createGoalOptimizer(overrideProps, EasyMock.mock(LoadMonitor.class), Time.SYSTEM);
  }

  private GoalOptimizer createGoalOptimizer(Properties overrideProps, LoadMonitor loadMonitor, Time time) {
    Properties props = new Properties();
    props.setProperty(MonitorConfig.BOOTSTRAP_SERVERS_CONFIG, "bootstrap.servers");
    props.setProperty(AnalyzerConfig.NUM_PROPOSAL_PRECOMPUTE_THREADS_CONFIG, "0");
    props.setProperty(AnalyzerConfig.DEFAULT_GOALS_CONFIG, TestConstants.DEFAULT_GOALS_VALUES);
    String brokerSetsDataFile = Objects.requireNonNull(KafkaCruiseControlUnitTestUtils.class.getClassLoader().getResource(
            TestConstants.DEFAULT_BROKER_SET_RESOLVER_FILE)).getFile();
    props.setProperty(AnalyzerConfig.BROKER_SET_CONFIG_FILE_CONFIG, brokerSetsDataFile);
    props.putAll(overrideProps);
    KafkaCruiseControlConfig config = new KafkaCruiseControlConfig(props);

    return new GoalOptimizer(config, loadMonitor, time, new MetricRegistry(),
                             EasyMock.mock(Executor.class), EasyMock.mock(Admin.class));
  }
}
