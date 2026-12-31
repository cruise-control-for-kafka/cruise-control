/*
 * Copyright 2019 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
 */

package com.linkedin.kafka.cruisecontrol.servlet.response;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.linkedin.kafka.cruisecontrol.async.progress.OperationProgress;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.executor.ExecutorState;
import com.linkedin.kafka.cruisecontrol.model.ModelParameters;
import com.linkedin.kafka.cruisecontrol.monitor.LoadMonitorState;
import com.linkedin.kafka.cruisecontrol.monitor.ModelCompletenessRequirements;
import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfo;
import io.github.classgraph.ScanResult;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.media.ArraySchema;
import io.swagger.v3.oas.models.media.BooleanSchema;
import io.swagger.v3.oas.models.media.ComposedSchema;
import io.swagger.v3.oas.models.media.IntegerSchema;
import io.swagger.v3.oas.models.media.MapSchema;
import io.swagger.v3.oas.models.media.NumberSchema;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.media.StringSchema;
import io.swagger.v3.parser.OpenAPIV3Parser;
import io.swagger.v3.parser.core.models.ParseOptions;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.Map;
import java.util.Queue;
import java.util.TreeMap;
import org.junit.Before;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils.OPENAPI_SPEC_PATH;
import static com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils.CRUISE_CONTROL_PACKAGE;
import static com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils.JSON_CONTENT_TYPE;
import static com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils.PLAIN_TEXT_CONTENT_TYPE;
import static com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties;
import static com.linkedin.kafka.cruisecontrol.servlet.response.ResponseUtils.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;


/**
 * Test to check the openAPI spec is consistent with layout defined in Java response classes.
 */
public class ResponseTest {

  private Map<String, Class<?>> _schemaToClass;
  private OpenAPI _openAPI;

  /**
   * Scan all the classes in package {@link com.linkedin.kafka.cruisecontrol} for classes which could be used
   * to build JSON response, which are annotated with {@link JsonResponseClass}.
   *
   * @throws ClassNotFoundException If the definition of the class is not found.
   */
  @Before
  public void scanForResponseClass() throws ClassNotFoundException {
    _schemaToClass = new HashMap<>();
    ScanResult scanResult = new ClassGraph().ignoreClassVisibility()
                                            .enableAnnotationInfo()
                                            .whitelistPackages(CRUISE_CONTROL_PACKAGE)
                                            .scan();
    for (ClassInfo classInfo : scanResult.getClassesWithAnnotation(JsonResponseClass.class.getName())) {
      String className = classInfo.getName();
      _schemaToClass.put(extractSimpleClassName(className), Class.forName(className));
    }
  }

  /**
   * Extract the simple class name from canonical class name.
   *
   * @param className The canonical name.
   * @return The simple class name.
   */
  private String extractSimpleClassName(String className) {
    int startIndex = Math.max(className.lastIndexOf("$"), className.lastIndexOf("."));
    return className.substring(startIndex + 1);
  }

  /**
   * Check the consistency for all POST and GET endpoints defined in OpenAPI spec.
   */
  @Test
  public void checkOpenAPISpec() {
    ParseOptions options = new ParseOptions();
    options.setResolve(true);
    options.setFlatten(true);
    _openAPI = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH, null, options);
    for (PathItem path : _openAPI.getPaths().values()) {
      if (path.getGet() != null) {
        checkOperation(path.getGet());
      }
      if (path.getPost() != null) {
        checkOperation(path.getPost());
      }
    }
  }

  /**
   * Check that cluster standard deviations retain the fractional values emitted by ClusterStats.
   */
  @Test
  public void checkClusterStatsStandardDeviationTypes() {
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    Schema schema = api.getComponents().getSchemas().get("ClusterStats");
    for (String field : Arrays.asList("StdReplicasPerBroker", "StdLeadersPerBroker")) {
      Schema property = (Schema) schema.getProperties().get(field);
      assertEquals(field, "number", property.getType());
      assertEquals(field, "double", property.getFormat());
    }
    Map<String, Object> stats = new ClusterStats(2, Map.of(1, 3, 2, 3), Map.of(1, 2, 2, 1)).getJsonStructure();
    assertEquals(0.5, (Double) stats.get("StdLeadersPerBroker"), 0.0);
  }

  /**
   * Check numeric and boolean wire values without narrowing the existing broad numeric schemas.
   */
  @Test
  public void checkModelCompletenessWireValues() {
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    Schema schema = api.getComponents().getSchemas().get("ModelCompletenessRequirements");
    JsonObject json = new Gson().toJsonTree(new ModelCompletenessRequirements(3, 0.625, true).getJsonStructure())
        .getAsJsonObject();

    assertEquals("number", ((Schema) schema.getProperties().get("requiredNumSnapshots")).getType());
    assertTrue(json.getAsJsonPrimitive("requiredNumSnapshots").isNumber());
    assertEquals(3, json.get("requiredNumSnapshots").getAsBigDecimal().intValueExact());
    assertEquals("number", ((Schema) schema.getProperties().get("minMonitoredPartitionsPercentage")).getType());
    assertTrue(json.getAsJsonPrimitive("minMonitoredPartitionsPercentage").isNumber());
    assertEquals(0.625, json.get("minMonitoredPartitionsPercentage").getAsDouble(), 0.0);
    assertEquals("boolean", ((Schema) schema.getProperties().get("includeAllTopics")).getType());
    assertTrue(json.getAsJsonPrimitive("includeAllTopics").isBoolean());
    assertTrue(json.get("includeAllTopics").getAsBoolean());
    assertFalse(json.has(VERSION));
  }

  /**
   * Check calculated partition counts, percentage units, and optional timestamp-keyed window coverage.
   */
  @Test
  public void checkLoadMonitorCalculatedWireValues() {
    ModelParameters.init(new KafkaCruiseControlConfig(getKafkaCruiseControlProperties()));
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    Schema schema = api.getComponents().getSchemas().get("LoadMonitorState");
    LoadMonitorState state = LoadMonitorState.running(1, new TreeMap<>(Map.of(1234L, 0.625f)), 0.625, 10, 1, null);
    JsonObject json = new Gson().toJsonTree(state.getJsonStructure(true)).getAsJsonObject();

    assertEquals("number", ((Schema) schema.getProperties().get("numValidPartitions")).getType());
    assertTrue(json.getAsJsonPrimitive("numValidPartitions").isNumber());
    assertEquals(6, json.get("numValidPartitions").getAsBigDecimal().intValueExact());
    assertEquals("number", ((Schema) schema.getProperties().get("monitoringCoveragePct")).getType());
    assertTrue(json.getAsJsonPrimitive("monitoringCoveragePct").isNumber());
    assertEquals(62.5, json.get("monitoringCoveragePct").getAsDouble(), 0.0);
    Schema windows = (Schema) schema.getProperties().get("monitoredWindows");
    assertEquals("object", windows.getType());
    assertEquals("number", ((Schema) windows.getAdditionalProperties()).getType());
    JsonObject windowValues = json.getAsJsonObject("monitoredWindows");
    assertEquals(1, windowValues.size());
    assertTrue(windowValues.getAsJsonPrimitive("1234").isNumber());
    assertEquals(0.625, windowValues.get("1234").getAsDouble(), 0.0);
    assertFalse(schema.getRequired().contains("monitoredWindows"));
    assertFalse(state.getJsonStructure(false).containsKey("monitoredWindows"));
    assertFalse(json.has("error"));
  }

  /**
   * Check that the error branch emits text rather than normal monitoring measurements.
   */
  @Test
  public void checkLoadMonitorErrorWireValue() {
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    Schema schema = api.getComponents().getSchemas().get("LoadMonitorState");
    JsonObject json = new Gson().toJsonTree(LoadMonitorState.notStarted().getJsonStructure(true)).getAsJsonObject();

    assertEquals("string", ((Schema) schema.getProperties().get("error")).getType());
    assertFalse(schema.getRequired().contains("error"));
    assertTrue(json.getAsJsonPrimitive("error").isString());
    assertEquals("ILLEGAL_STATE_EXCEPTION", json.get("error").getAsString());
    assertFalse(json.has("monitoredWindows"));
    assertFalse(json.has("monitoringCoveragePct"));
  }

  /**
   * Check that the execution start time is an optional 64-bit timestamp, absent when no execution is in progress.
   */
  @Test
  public void checkExecutorStateTaskStartWireValue() {
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    Schema schema = api.getComponents().getSchemas().get("ExecutorState");
    long startMs = 1_700_000_000_000L;
    ExecutorState state = ExecutorState.executionStarting("uuid", "reason", Collections.emptySet(), Collections.emptySet(), true, startMs);
    JsonObject json = new Gson().toJsonTree(state.getJsonStructure(false)).getAsJsonObject();

    Schema property = (Schema) schema.getProperties().get("taskStartMs");
    assertEquals("integer", property.getType());
    assertEquals("int64", property.getFormat());
    assertFalse(schema.getRequired().contains("taskStartMs"));
    assertEquals(startMs, json.get("taskStartMs").getAsLong());
    assertFalse(ExecutorState.noTaskInProgress(Collections.emptySet(), Collections.emptySet())
                             .getJsonStructure(false).containsKey("taskStartMs"));
  }

  /**
   * Check that partition-load metrics permit the fractional utilization returned by the load model.
   */
  @Test
  public void checkPartitionLoadNumericTypes() {
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    Schema schema = api.getComponents().getSchemas().get("PartitionLoadRecord");
    for (String field : Arrays.asList("cpu", "disk", "networkInbound", "networkOutbound", "msg_in")) {
      Schema property = (Schema) schema.getProperties().get(field);
      assertEquals(field, "number", property.getType());
      assertEquals(field, "double", property.getFormat());
    }
  }

  /**
   * Check that cluster-load requests document asynchronous progress as well as completed results.
   */
  @Test
  public void checkClusterLoadProgressResponse() {
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    assertTrue(api.getPaths().get("/load").getGet().getResponses().containsKey("202"));
  }

  /**
   * Check that review entries are a list, not a single request object.
   */
  @Test
  public void checkReviewResultShape() {
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    Schema schema = api.getComponents().getSchemas().get("ReviewResult");
    assertEquals("array", ((Schema) schema.getProperties().get("RequestInfo")).getType());
    assertTrue(schema.getProperties().keySet().containsAll(schema.getRequired()));
  }

  /**
   * Check the nested progress record against the actual serializer rather than an outer response envelope.
   */
  @Test
  public void checkOperationProgressShape() {
    OpenAPI api = new OpenAPIV3Parser().read(OPENAPI_SPEC_PATH);
    Schema schema = api.getComponents().getSchemas().get("OperationProgress");
    assertEquals(new OperationProgress("Getting load").getJsonStructure().keySet(), schema.getProperties().keySet());
  }

  /**
   * For each endpoint, check all the possible responses defined in OpenAPI spec.
   *
   * @param operation The OpenAPI operation for certain endpoint.
   */
  private void checkOperation(Operation operation) {
    operation.getResponses().forEach((responseStatus, apiResponse) -> apiResponse.getContent().forEach((header, type) -> {
      switch (header) {
        case JSON_CONTENT_TYPE : String refName = type.getSchema().get$ref();
                                 String className = refName.substring(refName.lastIndexOf('/') + 1);
                                 checkSchema(_openAPI.getComponents().getSchemas().get(className), className, true);
                                 break;
        case PLAIN_TEXT_CONTENT_TYPE : assertTrue(type.getSchema() instanceof StringSchema);
                                       break;
        default: fail("Unknown content type " + header);
                 break;
      }
    }));
  }

  /**
   * Check OpenApi's JSON schema definition against with Java response class.
   * The check focus on two things.
   * <ul>
   *   <li>The response hierarchy are the same. In Json response, if a field's value is an array or map, a new layer is
   *   introduced. The check ensures the layout of layer are the same.</li>
   *   <li>Within each layer, the field key set are the same.</li>
   * </ul>
   *
   * @param schema The OpenApi schema
   * @param className The name of corresponding Java response class.
   * @param isOutermost Whether the schema is the outermost layer of the response.
   */
  private void checkSchema(Schema schema, String className, boolean isOutermost) {
    // Get the complete field key set from Java class.
    Map<String, Boolean> fields = extractFieldKeys(_schemaToClass.get(className));

    Map<String, Schema> properties = schema.getProperties();
    if (schema.getRequired() != null) {
      assertTrue(className + " requires an undeclared field.", properties.keySet().containsAll(schema.getRequired()));
    }

    // Check version field.
    // If current schema is the schema for the outermost layer in the response, it must contain version field;
    // otherwise it may contain version field because it can be reused as the outermost layer in another response.
    if (isOutermost) {
      assertEquals(properties.size(), fields.size() + 1);
      assertTrue(properties.get(VERSION) instanceof IntegerSchema);
    } else {
      if (properties.size() - fields.size() == 1) {
        assertTrue(properties.get(VERSION) instanceof IntegerSchema);
      } else {
        assertEquals(className, properties.size(), fields.size());
      }
    }

    // Check other fields
    properties.forEach((k, v) -> {
      //Skip version field here.
      if (!k.equals(VERSION)) {
        // Check key exists.
        assertTrue(k + " does not exist in corresponding Java class.", fields.containsKey(k));
        // Check key's necessity.
        assertEquals(className + ":" + k, fields.get(k), schema.getRequired() != null && schema.getRequired().contains(k));
        // Check value
        checkValueSchema(v);
      }
    });
  }

  private void checkValueSchema(Schema schema) {
    if (schema instanceof ArraySchema) {
      checkValueSchema(((ArraySchema) schema).getItems());
    } else if (schema instanceof MapSchema) {
      checkValueSchema((Schema) schema.getAdditionalProperties());
    } else if (!(schema instanceof StringSchema || schema instanceof IntegerSchema || schema instanceof NumberSchema
        || schema instanceof ComposedSchema || schema instanceof BooleanSchema)) {
      assertNotEquals(null, schema.get$ref());
      String reference = schema.get$ref();
      String name = reference.substring(reference.lastIndexOf('/') + 1);
      Schema referenced = _openAPI.getComponents().getSchemas().get(name);
      assertNotEquals("Unresolved schema: " + name, null, referenced);
      if (_schemaToClass.containsKey(name)) {
        checkSchema(referenced, name, false);
      } else {
        checkValueSchema(referenced);
      }
    }
  }

  /**
   * Extract the JSON field key set from the response class. The keys are identified in two ways.
   * <ul>
   *   <li>Any (static) field in response class or its super class (if exists) and is annotated with {@link JsonResponseField}.</li>
   *   <li>If the response class is annotated with {@link JsonResponseExternalFields} , then any (static) field in the class
   *   referenced by {@link JsonResponseExternalFields#value()} and is annotated with {@link JsonResponseField}.</li>
   * </ul>
   *
   * @param responseClass The Java response class.
   * @return A map of field key to its necessity (i.e. whether it is a required field in JSON response).
   */
  private Map<String, Boolean> extractFieldKeys(Class<?> responseClass) {
    Map<String, Boolean> fields = new HashMap<>();
    Queue<Class<?>> classToScan = new LinkedList<>();
    classToScan.add(responseClass);
    while (!classToScan.isEmpty()) {
      Class<?> currentClass = classToScan.poll();
      Arrays.stream(currentClass.getDeclaredFields())
            .filter(f -> Modifier.isStatic(f.getModifiers()) && f.isAnnotationPresent(JsonResponseField.class))
            .forEach(f -> {
              f.setAccessible(true);
              try {
                fields.put(f.get(null).toString(), f.getAnnotation(JsonResponseField.class).required());
              } catch (IllegalAccessException e) {
              // Not reach here.
              }
            });
      // Scan for super class.
      Class<?> superClass = currentClass.getSuperclass();
      if (superClass != null && superClass.isAnnotationPresent(JsonResponseClass.class)) {
        classToScan.offer(superClass);
      }
      // Scan for referenced class.
      if (currentClass.isAnnotationPresent(JsonResponseExternalFields.class)) {
        classToScan.offer(currentClass.getAnnotation(JsonResponseExternalFields.class).value());
      }
    }
    return fields;
  }
}
