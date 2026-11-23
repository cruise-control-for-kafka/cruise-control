/*
 * Copyright 2026 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
 */

package com.linkedin.kafka.cruisecontrol.servlet.parameters;

import com.linkedin.cruisecontrol.http.CruiseControlRequestContext;
import com.linkedin.kafka.cruisecontrol.config.constants.ExecutorConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.MonitorConfig;
import com.linkedin.kafka.cruisecontrol.openapi.CruiseControlOpenApiReader;
import com.linkedin.kafka.cruisecontrol.servlet.CruiseControlEndPoint;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.parameters.Parameter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.easymock.EasyMock;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.servlet.parameters.ParameterUtils.*;
import static org.junit.Assert.assertEquals;


public class OpenApiDefaultsTest {

  /**
   * Every default in the OpenAPI document must be the value that the server uses for a request without that parameter.
   * A parameter may leave its default undocumented.
   */
  @Test
  public void testDocumentedDefaultsMatchParser() {
    Map<String, Object> expected = parserDefaults();
    List<String> mismatches = new ArrayList<>();
    new CruiseControlOpenApiReader().read(Set.of(), Map.of()).getPaths().forEach((path, item) -> {
      for (Operation operation : item.readOperations()) {
        for (Parameter parameter : operation.getParameters()) {
          if (!"query".equals(parameter.getIn())) {
            continue;
          }
          String name = parameter.getName();
          Object server = expected.get(name);
          // Only the cluster model endpoints fall back to a start time. Bootstrap and train do not.
          if (START_MS_PARAM.equals(name) && (path.equals("/load") || path.equals("/partition_load"))) {
            server = DEFAULT_START_TIME_FOR_CLUSTER_MODEL;
          }
          Object documented = parameter.getSchema().getDefault();
          if (documented == null) {
            continue;
          }
          String serverValue = String.valueOf(server);
          String documentedValue = String.valueOf(documented);
          if (!serverValue.equals(documentedValue)) {
            mismatches.add(path + " " + name + ": server=" + serverValue + " documented=" + documentedValue);
          }
        }
      }
    });
    assertEquals(List.of(), mismatches);
  }

  private static Map<String, Object> parserDefaults() {
    CruiseControlRequestContext request = EasyMock.niceMock(CruiseControlRequestContext.class);
    EasyMock.expect(request.getParameterMap()).andReturn(Map.of()).anyTimes();
    EasyMock.replay(request);

    Map<String, Object> defaults = new HashMap<>();
    defaults.put(JSON_PARAM, wantJSON(request));
    defaults.put(GET_RESPONSE_SCHEMA, wantResponseSchema(request));
    defaults.put(ALLOW_CAPACITY_ESTIMATION_PARAM, allowCapacityEstimation(request));
    defaults.put(SKIP_RACK_AWARENESS_CHECK_PARAM, skipRackAwarenessCheck(request));
    defaults.put(STOP_ONGOING_EXECUTION_PARAM, stopOngoingExecution(request));
    defaults.put(EXCLUDE_RECENTLY_DEMOTED_BROKERS_PARAM, excludeRecentlyDemotedBrokers(request));
    defaults.put(EXCLUDE_RECENTLY_REMOVED_BROKERS_PARAM, excludeRecentlyRemovedBrokers(request));
    defaults.put(MAX_LOAD_PARAM, wantMaxLoad(request));
    defaults.put(AVG_LOAD_PARAM, wantAvgLoad(request));
    defaults.put(VERBOSE_PARAM, isVerbose(request));
    defaults.put(SUPER_VERBOSE_PARAM, isSuperVerbose(request));
    defaults.put(CLEAR_METRICS_PARAM, clearMetrics(request));
    defaults.put(KAFKA_ASSIGNER_MODE_PARAM, getBooleanParam(request, KAFKA_ASSIGNER_MODE_PARAM, false));
    defaults.put(REBALANCE_DISK_MODE_PARAM, isRebalanceDiskMode(request));
    defaults.put(POPULATE_DISK_INFO_PARAM, populateDiskInfo(request));
    defaults.put(CAPACITY_ONLY_PARAM, capacityOnly(request));
    defaults.put(IGNORE_PROPOSAL_CACHE_PARAM, ignoreProposalCache(request));
    defaults.put(USE_READY_DEFAULT_GOALS_PARAM, useReadyDefaultGoals(request));
    defaults.put(FAST_MODE_PARAM, fastMode(request));
    defaults.put(DRY_RUN_PARAM, getDryRun(request));
    defaults.put(FORCE_STOP_PARAM, forceExecutionStop(request));
    defaults.put(STOP_EXTERNAL_AGENT_PARAM, stopExternalAgent(request));
    defaults.put(DEVELOPER_MODE_PARAM, developerMode(request));
    defaults.put(THROTTLE_ADDED_BROKER_PARAM, throttleAddedOrRemovedBrokers(request, CruiseControlEndPoint.ADD_BROKER));
    defaults.put(THROTTLE_REMOVED_BROKER_PARAM, throttleAddedOrRemovedBrokers(request, CruiseControlEndPoint.REMOVE_BROKER));
    defaults.put(SKIP_HARD_GOAL_CHECK_PARAM, skipHardGoalCheck(request));
    defaults.put(SKIP_URP_DEMOTION_PARAM, skipUrpDemotion(request));
    defaults.put(EXCLUDE_FOLLOWER_DEMOTION_PARAM, excludeFollowerDemotion(request));
    defaults.put(FETCH_COMPLETED_TASK_PARAM, fetchCompletedTask(request));
    defaults.put(RESOURCE_PARAM, resourceString(request));
    defaults.put(ENTRIES_PARAM, entries(request));
    defaults.put(DATA_FROM_PARAM, getDataFrom(request));
    // The parser returns null for these, and the server then takes the value from its configuration.
    defaults.put(MIN_VALID_PARTITION_RATIO_PARAM, MonitorConfig.DEFAULT_MIN_VALID_PARTITION_RATIO);
    defaults.put(CONCURRENT_PARTITION_MOVEMENTS_PER_BROKER_PARAM,
                 ExecutorConfig.DEFAULT_NUM_CONCURRENT_PARTITION_MOVEMENTS_PER_BROKER);
    defaults.put(CONCURRENT_LEADER_MOVEMENTS_PARAM, ExecutorConfig.DEFAULT_NUM_CONCURRENT_LEADER_MOVEMENTS);
    defaults.put(BROKER_CONCURRENT_LEADER_MOVEMENTS_PARAM, ExecutorConfig.DEFAULT_NUM_CONCURRENT_LEADER_MOVEMENTS_PER_BROKER);
    return defaults;
  }
}
