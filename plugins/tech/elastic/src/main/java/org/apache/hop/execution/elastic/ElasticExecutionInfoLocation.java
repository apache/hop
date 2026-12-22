/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.hop.execution.elastic;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.execution.caching.BaseCachingExecutionInfoLocation;
import org.apache.hop.execution.caching.CacheEntry;
import org.apache.hop.execution.caching.DatedId;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPlugin;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.hopgui.HopGui;
import org.eclipse.swt.SWT;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;
import org.json.simple.parser.JSONParser;

@GuiPlugin(description = "Elastic execution information location GUI elements")
@ExecutionInfoLocationPlugin(
    id = "elastic-location",
    name = "Elastic location",
    description = "Aggregates and caches execution information before storing in Elastic")
@Getter
@Setter
public class ElasticExecutionInfoLocation extends BaseCachingExecutionInfoLocation
    implements IExecutionInfoLocation {
  public static final Class<?> PKG = ElasticExecutionInfoLocation.class;

  /** Elastic refuses to return more documents than this for one search. */
  private static final int MAX_RESULT_WINDOW = 10000;

  private static final String CONST_THE_FAILURE_MAPPING_WAS_NOT_ADDED_TO_INDEX =
      "The failure mapping was not added to index ";
  private static final String CONST_NON_FATAL = " (non-fatal): ";
  private static final String CONST_APPLICATION_JSON = "application/json";
  private static final String CONST_CONTENT_TYPE = "Content-Type";
  private static final String CONST_ACCEPT = "Accept";
  private static final String CONST_API_KEY = "ApiKey ";
  private static final String CONST_AUTHORIZATION = "Authorization";
  private static final String CONST_SEARCH = "/_search";

  @GuiWidgetElement(
      id = "url",
      order = "010",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      toolTip = "i18n:org.apache.hop.execution.elastic:ElasticExecutionInfoLocation.Url.Tooltip",
      label = "i18n:org.apache.hop.execution.elastic:ElasticExecutionInfoLocation.Url.Label")
  @HopMetadataProperty
  protected String url;

  @GuiWidgetElement(
      id = "apiKey",
      order = "020",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      password = true,
      toolTip = "i18n:org.apache.hop.execution.elastic:ElasticExecutionInfoLocation.ApiKey.Tooltip",
      label = "i18n:org.apache.hop.execution.elastic:ElasticExecutionInfoLocation.ApiKey.Label")
  @HopMetadataProperty
  protected String apiKey;

  @GuiWidgetElement(
      id = "indexName",
      order = "030",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      toolTip =
          "i18n:org.apache.hop.execution.elastic:ElasticExecutionInfoLocation.IndexName.Tooltip",
      label = "i18n:org.apache.hop.execution.elastic:ElasticExecutionInfoLocation.IndexName.Label")
  @HopMetadataProperty
  protected String indexName;

  protected String actualUrl;
  protected String actualApiKey;
  protected String actualIndexName;

  /**
   * The indexes whose failure mapping was dealt with in this JVM, as url and index name. Checked
   * before the first write to an index.
   */
  private static final Set<String> FAILURE_MAPPING_HANDLED = ConcurrentHashMap.newKeySet();

  public ElasticExecutionInfoLocation() {
    super();
  }

  public ElasticExecutionInfoLocation(ElasticExecutionInfoLocation location) {
    super(location);
    this.apiKey = location.apiKey;
    this.actualApiKey = location.actualApiKey;
    this.indexName = location.indexName;
    this.actualIndexName = location.actualIndexName;
    this.url = location.url;
    this.actualUrl = location.actualUrl;
  }

  @Override
  public ElasticExecutionInfoLocation clone() {
    return new ElasticExecutionInfoLocation(this);
  }

  @Override
  public void initialize(IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    // The actual API Key and Index name to use
    //
    actualUrl = variables.resolve(url);
    actualApiKey = variables.resolve(apiKey);
    actualIndexName = variables.resolve(indexName);

    super.initialize(variables, metadataProvider);
  }

  @Override
  protected void persistCacheEntry(CacheEntry cacheEntry) throws HopException {
    ensureFailureMapping();
    try {
      cacheEntry.prepareForPersist();
      // Before writing to disk, we calculate some summaries for convenience of other tools.
      cacheEntry.calculateSummary();

      HttpClient client = HttpClient.newHttpClient();
      URI uri = URI.create(actualUrl);
      URI postUri;

      if (StringUtils.isEmpty(cacheEntry.getInternalId())) {
        postUri = uri.resolve(actualIndexName + "/_doc");
      } else {
        postUri = uri.resolve(actualIndexName + "/_doc/" + cacheEntry.getInternalId());
      }

      ObjectMapper mapper = new ObjectMapper();
      String body = mapper.writeValueAsString(cacheEntry);
      HttpRequest request =
          HttpRequest.newBuilder()
              .uri(postUri)
              .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
              .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
              .header(CONST_AUTHORIZATION, CONST_API_KEY + actualApiKey)
              .POST(HttpRequest.BodyPublishers.ofByteArray(body.getBytes(StandardCharsets.UTF_8)))
              .build();

      // Send to Elastic and get the response.
      //
      HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

      // Verify the 201 from Elastic
      //
      if (response.statusCode() != 201 && response.statusCode() != 200) {
        throw new HopException(
            "Status code "
                + response.statusCode()
                + " received from Elastic with response: "
                + response.body());
      }

      // Get the _id from the body
      //
      JSONParser parser = new JSONParser();
      JSONObject bodyJs = (JSONObject) parser.parse(response.body());
      String elasticId = (String) bodyJs.get("_id");

      // Keep it around in the cache entry
      //
      cacheEntry.setInternalId(elasticId);

      cacheEntry.setLastWritten(new Date());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("Error writing caching file entry to Elastic", e);
    } catch (Exception e) {
      throw new HopException("Error writing caching file entry to Elastic", e);
    }
  }

  @Override
  public void deleteCacheEntry(CacheEntry cacheEntry) throws HopException {
    try {
      // We first search the document ID with the executionId.
      // Then we perform a DELETE /index-name/_doc/_id
      //
      // Search for the document with the given executionId
      //
      HttpClient client = HttpClient.newHttpClient();
      URI uri = URI.create(actualUrl);
      URI postUri = uri.resolve(actualIndexName + CONST_SEARCH);

      String body =
          """
                    {
                      "query": {
                        "query_string": {
                          "query": "executionId"
                        }
                      }, "_source": false
                    }
            """;

      body = body.replace("executionId", cacheEntry.getId());

      HttpRequest request =
          HttpRequest.newBuilder()
              .uri(postUri)
              .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
              .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
              .header(CONST_AUTHORIZATION, CONST_API_KEY + actualApiKey)
              .POST(HttpRequest.BodyPublishers.ofString(body))
              .build();

      // Send to Elastic and get the response.
      //
      HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

      // Get the _id from the response body
      //
      JSONParser parser = new JSONParser();
      JSONObject j = (JSONObject) parser.parse(response.body());
      JSONObject jHitsTop = (JSONObject) j.get("hits");
      if (jHitsTop == null) {
        // Nothing left to do, something went wrong
        return;
      }
      JSONArray jHits = (JSONArray) jHitsTop.get("hits");
      if (Utils.isEmpty(jHits)) {
        // No hits returned
        return;
      }

      // Delete all the hits (in case some duplicates were introduced)
      //
      for (Object hit : jHits) {
        JSONObject jHit = (JSONObject) hit;
        String elasticId = (String) jHit.get("_id");

        URI deleteUri = uri.resolve(actualIndexName + "/_doc/" + elasticId);
        HttpRequest deleteRequest =
            HttpRequest.newBuilder()
                .uri(deleteUri)
                .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
                .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
                .header(CONST_AUTHORIZATION, CONST_API_KEY + actualApiKey)
                .DELETE()
                .build();
        HttpResponse<String> deleteResponse =
            client.send(deleteRequest, HttpResponse.BodyHandlers.ofString());
        if (deleteResponse.statusCode() != 200) {
          throw new HopException(
              "Unable to delete Elastic document with _id : '"
                  + elasticId
                  + "', status code : "
                  + deleteResponse.statusCode());
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("Error deleting caching file entry from Elastic", e);
    } catch (Exception e) {
      throw new HopException("Error deleting caching file entry from Elastic", e);
    }
  }

  protected synchronized CacheEntry loadCacheEntry(String executionId) throws HopException {
    try {
      // Search for the document with the given executionId
      //
      HttpClient client = HttpClient.newHttpClient();
      URI uri = URI.create(actualUrl);
      URI postUri = uri.resolve(actualIndexName + CONST_SEARCH);

      String body =
          """
                {
                   "query": {
                     "match": {
                       "id": "executionId"
                     }
                   }
                 }
            """;

      body = body.replace("executionId", executionId);

      HttpRequest request =
          HttpRequest.newBuilder()
              .uri(postUri)
              .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
              .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
              .header(CONST_AUTHORIZATION, CONST_API_KEY + actualApiKey)
              .POST(HttpRequest.BodyPublishers.ofString(body))
              .build();

      // Send to Elastic and get the response.
      //
      HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

      // Now parse the returned JSON
      //
      JSONParser parser = new JSONParser();
      JSONObject j = (JSONObject) parser.parse(response.body());
      JSONObject jHitsTop = (JSONObject) j.get("hits");
      if (jHitsTop == null) {
        // Nothing left to do, something went wrong
        return null;
      }
      JSONArray jHits = (JSONArray) jHitsTop.get("hits");
      if (Utils.isEmpty(jHits)) {
        // No hits returned
        return null;
      }

      JSONObject jHit = (JSONObject) jHits.get(0);
      JSONObject jSource = (JSONObject) jHit.get("_source");
      if (jSource == null) {
        return null;
      }

      // Convert this source object to CacheEntry
      //
      return cacheEntryFromJson(jSource.toJSONString());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException(
          "Error loading execution information location from Elastic using executionId '"
              + executionId
              + "'",
          e);
    } catch (Exception e) {
      throw new HopException(
          "Error loading execution information location from Elastic using executionId '"
              + executionId
              + "'",
          e);
    }
  }

  @Override
  protected void retrieveIds(
      boolean includeChildren, Set<DatedId> ids, int limit, IExecutionSelector selector)
      throws HopException {
    // Get all the IDs from Elastic if we don't have it in the cache.
    //
    try {
      HttpClient client = HttpClient.newHttpClient();
      URI uri = URI.create(actualUrl);
      URI postUri = uri.resolve(actualIndexName + CONST_SEARCH);

      String body = listQuery(getActiveProjectId(), limit, selector);

      HttpRequest request =
          HttpRequest.newBuilder()
              .uri(postUri)
              .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
              .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
              .header(CONST_AUTHORIZATION, CONST_API_KEY + actualApiKey)
              .POST(HttpRequest.BodyPublishers.ofString(body))
              .build();

      // Send to Elastic and get the response.
      //
      HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

      // Verify the 200 from Elastic
      //
      if (response.statusCode() != 200) {
        throw new HopException(
            "Status code "
                + response.statusCode()
                + " received from Elastic with response: "
                + response.body());
      }

      // Now parse the returned JSON
      //
      JSONParser parser = new JSONParser();
      JSONObject j = (JSONObject) parser.parse(response.body());
      JSONObject jHitsTop = (JSONObject) j.get("hits");
      if (jHitsTop == null) {
        // Nothing left to do, something went wrong
        return;
      }
      JSONArray jHits = (JSONArray) jHitsTop.get("hits");
      if (Utils.isEmpty(jHits)) {
        // No hits returned
        return;
      }

      // This array contains the results wrapped in its own structure.
      // The element fields.id[0] contains the result
      //
      SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'");
      sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
      for (Object hit : jHits) {
        JSONObject jHit = (JSONObject) hit;
        JSONObject jHitsFields = (JSONObject) jHit.get("fields");

        JSONArray jHitsFieldsIds = (JSONArray) jHitsFields.get("id");
        if (Utils.isEmpty(jHitsFieldsIds)) {
          // Skip this one
          continue;
        }
        String id = (String) jHitsFieldsIds.get(0);
        JSONArray jHitsFieldsStart = (JSONArray) jHitsFields.get("execution.executionStartDate");
        if (jHitsFieldsStart != null && !jHitsFieldsStart.isEmpty()) {
          String startDate = (String) jHitsFieldsStart.get(0);
          // Add the dated id
          ids.add(new DatedId(id, sdf.parse(startDate)));
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("Error finding execution ids from Elastic", e);
    } catch (Exception e) {
      throw new HopException("Error finding execution ids from Elastic", e);
    }
  }

  /** A button to create and configure the specified index */
  @GuiWidgetElement(
      id = "createIndexButton",
      order = "035",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.BUTTON,
      label = "i18n::ElasticExecutionInfoLocation.CreateIndex.Label",
      toolTip = "i18n::ElasticExecutionInfoLocation.CreateIndex.Tooltip")
  public void createIndexButton(Object object) {
    HopGui hopGui = HopGui.getInstance();
    ElasticExecutionInfoLocation location = (ElasticExecutionInfoLocation) object;

    try {
      // Resolve variables and so on
      //
      location.initialize(hopGui.getVariables(), hopGui.getMetadataProvider());

      HttpClient client = HttpClient.newHttpClient();
      URI uri = URI.create(location.actualUrl);
      URI createUri = uri.resolve(location.actualIndexName);

      // We add a bunch of settings when we create the index
      //
      String createBody = createIndexBody();

      HttpRequest createRequest =
          HttpRequest.newBuilder()
              .uri(createUri)
              .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
              .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
              .header(CONST_AUTHORIZATION, CONST_API_KEY + location.actualApiKey)
              .PUT(HttpRequest.BodyPublishers.ofString(createBody))
              .build();

      HttpResponse<String> createResponse =
          client.send(createRequest, HttpResponse.BodyHandlers.ofString());

      // A 400 with resource_already_exists_exception means the index is already there.
      // Add the projectId keyword if it is missing. Do not recreate the index.
      //
      if (isIndexAlreadyExists(createResponse.statusCode(), createResponse.body())) {
        URI mappingUri = uri.resolve(location.actualIndexName + "/_mapping");
        HttpRequest mappingRequest =
            HttpRequest.newBuilder()
                .uri(mappingUri)
                .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
                .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
                .header(CONST_AUTHORIZATION, CONST_API_KEY + location.actualApiKey)
                .PUT(HttpRequest.BodyPublishers.ofString(projectIdMappingBody()))
                .build();
        HttpResponse<String> mappingResponse =
            client.send(mappingRequest, HttpResponse.BodyHandlers.ofString());
        if (mappingResponse.statusCode() != 200) {
          throw new HopException(
              "Status code "
                  + mappingResponse.statusCode()
                  + " received from Elastic while adding the projectId mapping, response: "
                  + mappingResponse.body());
        }
        // Fails when a document with a failure was stored before: then it stays as it is
        HttpRequest failureMappingRequest =
            HttpRequest.newBuilder()
                .uri(mappingUri)
                .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
                .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
                .header(CONST_AUTHORIZATION, CONST_API_KEY + location.actualApiKey)
                .PUT(HttpRequest.BodyPublishers.ofString(failureMappingBody()))
                .build();
        HttpResponse<String> failureMappingResponse =
            client.send(failureMappingRequest, HttpResponse.BodyHandlers.ofString());
        if (failureMappingResponse.statusCode() != 200) {
          hopGui
              .getLog()
              .logBasic(
                  CONST_THE_FAILURE_MAPPING_WAS_NOT_ADDED_TO_INDEX
                      + location.actualIndexName
                      + CONST_NON_FATAL
                      + failureMappingResponse.body());
        }
      } else if (createResponse.statusCode() != 200) {
        throw new HopException(
            "Status code "
                + createResponse.statusCode()
                + " received from Elastic with response: "
                + createResponse.body());
      }

      // All done.  The index exists and is configured.
      //
      MessageBox box = new MessageBox(hopGui.getShell(), SWT.OK);
      box.setText("Index ready");
      box.setMessage(
          BaseMessages.getString(
              PKG,
              "ElasticExecutionInfoLocation.IndexCreatedAndConfigured",
              location.actualIndexName));

      box.open();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      new ErrorDialog(
          hopGui.getShell(), "Error", "Error creating Elastic index " + location.indexName, e);
    } catch (Exception e) {
      new ErrorDialog(
          hopGui.getShell(), "Error", "Error creating Elastic index " + location.indexName, e);
    }
  }

  /** List query. An empty project id keeps {@code match_all}, the 2.19.0 query. */
  static String listQuery(String activeProjectId, int limit, IExecutionSelector selector) {
    String limitClause = "";
    if (limit > 0) {
      limitClause = "\"size\": " + Math.min(limit, MAX_RESULT_WINDOW) + ",";
    }
    return """
        {
          %s
          "from": 0,
          "query" : %s,
          "fields": [ "id", "execution.executionStartDate" ],
          "sort" : [ { "execution.executionStartDate" : {"order" : "desc" }} ],
          "_source": false
        }
        """
        .formatted(limitClause, listQueryClause(activeProjectId, selector));
  }

  /**
   * The project and the filters of the selector. The result is filtered again after reading, so a
   * clause may match too much, but never too little.
   */
  static String listQueryClause(String activeProjectId, IExecutionSelector selector) {
    List<String> clauses = new ArrayList<>();
    clauses.add(listQueryClause(activeProjectId));
    if (selector != null) {
      addSelectorClauses(selector, clauses);
    }
    if (clauses.size() == 1) {
      return clauses.getFirst();
    }
    return "{ \"bool\": { \"filter\": [ " + String.join(", ", clauses) + " ] } }";
  }

  private static void addSelectorClauses(IExecutionSelector selector, List<String> clauses) {
    if (selector.isSelectingParents()) {
      clauses.add(
          "{ \"bool\": { \"must_not\": { \"exists\": { \"field\": \"executionState.parentId\" } } } }");
    }
    if (selector.isSelectingFailed()) {
      clauses.add("{ \"term\": { \"executionState.failed\": true } }");
    }
    if (selector.isSelectingRunning()) {
      clauses.add(matchClause("executionState.statusDescription", "running"));
    }
    if (selector.isSelectingFinished()) {
      clauses.add(matchClause("executionState.statusDescription", "finished"));
    }
    if (selector.isSelectingWorkflows()) {
      clauses.add(matchClause("execution.executionType", ExecutionType.Workflow.name()));
    }
    if (selector.isSelectingPipelines()) {
      clauses.add(matchClause("execution.executionType", ExecutionType.Pipeline.name()));
    }
    LastPeriod period = selector.startDateFilter();
    if (period != null && period != LastPeriod.NONE) {
      long from =
          period.calculateStartDate().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
      clauses.add("{ \"range\": { \"execution.executionStartDate\": { \"gte\": " + from + " } } }");
    }
    List<String> words = DefaultExecutionSelector.searchWords(selector.filterText());
    if (!words.isEmpty()) {
      clauses.add(
          "{ \"bool\": { \"minimum_should_match\": 1, \"should\": [ "
              + wordsClause("execution.name", words)
              + ", "
              + wordsClause("execution.id", words)
              + " ] } }");
    }
  }

  private static String matchClause(String field, String value) {
    return "{ \"match\": { \"" + field + "\": \"" + value + "\" } }";
  }

  /** Every word is part of a word in the field. */
  private static String wordsClause(String field, List<String> words) {
    return words.stream()
        .map(word -> "{ \"wildcard\": { \"" + field + "\": { \"value\": \"*" + word + "*\" } } }")
        .collect(Collectors.joining(", ", "{ \"bool\": { \"filter\": [ ", " ] } }"));
  }

  /**
   * Body for {@code _delete_by_query}. A null cutoff deletes every execution that the list query
   * would see for this project. A cutoff also deletes documents that have no start date. The range
   * value is epoch milliseconds, which the date mapping accepts.
   */
  static String deleteByQueryBody(String activeProjectId, Date olderThan) {
    String query;
    if (olderThan == null) {
      query = listQueryClause(activeProjectId);
    } else {
      String range =
          "{ \"bool\": { \"should\": [ "
              + "{ \"range\": { \"execution.executionStartDate\": { \"lt\": "
              + olderThan.getTime()
              + " } } }, "
              + "{ \"bool\": { \"must_not\": { \"exists\": { \"field\": \"execution.executionStartDate\" } } } } "
              + "], \"minimum_should_match\": 1 } }";
      if (StringUtils.isEmpty(activeProjectId)) {
        query = range;
      } else {
        query =
            "{ \"bool\": { \"must\": [ "
                + listQueryClause(activeProjectId)
                + ", "
                + range
                + " ] } }";
      }
    }
    return "{ \"query\": " + query + " }";
  }

  @Override
  public int deleteExecutions(Date olderThan, IProgressMonitor monitor) throws HopException {
    if (monitor != null && monitor.isCanceled()) {
      return 0;
    }
    if (monitor != null) {
      monitor.subTask("Deleting executions from Elastic");
    }
    String body = deleteByQueryBody(getActiveProjectId(), olderThan);
    int deleted = postDeleteByQuery(body);
    clearCaches();
    return deleted;
  }

  private int postDeleteByQuery(String body) throws HopException {
    try {
      HttpClient client = HttpClient.newHttpClient();
      URI uri = URI.create(actualUrl);
      URI postUri =
          uri.resolve(actualIndexName + "/_delete_by_query?conflicts=proceed&refresh=true");
      HttpRequest request =
          HttpRequest.newBuilder()
              .uri(postUri)
              .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
              .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
              .header(CONST_AUTHORIZATION, CONST_API_KEY + actualApiKey)
              .POST(HttpRequest.BodyPublishers.ofString(body))
              .build();
      HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() != 200) {
        throw new HopException(
            "Status code "
                + response.statusCode()
                + " received from Elastic while deleting executions: "
                + response.body());
      }
      JSONParser parser = new JSONParser();
      JSONObject json = (JSONObject) parser.parse(response.body());
      Object deleted = json.get("deleted");
      if (deleted instanceof Number number) {
        return number.intValue();
      }
      return 0;
    } catch (HopException e) {
      throw e;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("Error deleting executions from Elastic", e);
    } catch (Exception e) {
      throw new HopException("Error deleting executions from Elastic", e);
    }
  }

  /**
   * Before the first write to an index in this JVM: store executionState.failure without indexing
   * it. An index created by an older Hop has no mapping for it, and mapping a failure as it comes
   * adds a field for every value in it, up to a few hundred, against the field limit of the index.
   * A write that would go over the limit is refused. Never throws: without the mapping, failures
   * are mapped as they come, as any new field is.
   */
  void ensureFailureMapping() {
    String key = actualUrl + " " + actualIndexName;
    if (!FAILURE_MAPPING_HANDLED.add(key)) {
      return;
    }
    try {
      HttpRequest request =
          HttpRequest.newBuilder()
              .uri(URI.create(actualUrl).resolve(actualIndexName + "/_mapping"))
              .header(CONST_CONTENT_TYPE, CONST_APPLICATION_JSON)
              .header(CONST_ACCEPT, CONST_APPLICATION_JSON)
              .header(CONST_AUTHORIZATION, CONST_API_KEY + actualApiKey)
              .PUT(HttpRequest.BodyPublishers.ofString(failureMappingBody()))
              .build();
      HttpResponse<String> response =
          HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() == 404) {
        // No index yet: the first write creates it, the next one adds the mapping
        FAILURE_MAPPING_HANDLED.remove(key);
      } else if (response.statusCode() != 200) {
        LogChannel.GENERAL.logBasic(
            CONST_THE_FAILURE_MAPPING_WAS_NOT_ADDED_TO_INDEX
                + actualIndexName
                + CONST_NON_FATAL
                + response.body());
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LogChannel.GENERAL.logBasic(
          CONST_THE_FAILURE_MAPPING_WAS_NOT_ADDED_TO_INDEX
              + actualIndexName
              + CONST_NON_FATAL
              + e.getMessage());
    } catch (Exception e) {
      LogChannel.GENERAL.logBasic(
          CONST_THE_FAILURE_MAPPING_WAS_NOT_ADDED_TO_INDEX
              + actualIndexName
              + CONST_NON_FATAL
              + e.getMessage());
    }
  }

  /** Documents written by a newer Hop can carry fields this version does not know. */
  static CacheEntry cacheEntryFromJson(String json) throws IOException {
    ObjectMapper objectMapper =
        new ObjectMapper(HopJson.newFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    return objectMapper.readValue(json, CacheEntry.class);
  }

  static String listQueryClause(String activeProjectId) {
    if (StringUtils.isEmpty(activeProjectId)) {
      return "{ \"match_all\" : {} }";
    }
    return """
        { "bool": {
            "minimum_should_match": 1,
            "should": [
              { "term": { "projectId": "@@PROJECT_ID@@" } },
              { "bool": { "must_not": { "exists": { "field": "projectId" } } } }
            ]
          }
        }
        """
        .replace("@@PROJECT_ID@@", jsonEscape(activeProjectId));
  }

  static String createIndexBody() {
    return """
        {
          "mappings" : {
            "properties": {
              "id": { "type" : "text"},
              "name": { "type" : "text"},
              "projectId": { "type": "keyword" },
              "execution.id": { "type" : "text"},
              "execution.name": { "type" : "text"},
              "execution.filename": { "type" : "text"},
              "execution.executionType": { "type" : "text"},
              "execution.parentId": { "type" : "text"},
              "execution.registrationDate": { "type": "date" },
              "execution.executionStartDate": { "type": "date" },
              "executionState.updateTime": { "type": "date" },
              "executionState.executionEndDate": { "type": "date" },
              "executionState.failure": { "type": "object", "enabled" : false },
              "childExecutions": { "type": "object", "enabled" : false },
              "childExecutionStates": { "type": "object", "enabled" : false },
              "childExecutionData": { "type": "object", "enabled" : false }
            }
          }, "settings": {
            "index.mapping.total_fields.limit": 500
          }
        }
        """;
  }

  /**
   * Stored, not indexed: a chain of failures has many fields, and the index has a field limit. A
   * search on a failure goes through executionState.failed.
   */
  static String failureMappingBody() {
    return """
        { "properties": { "executionState": { "properties": {
            "failure": { "type": "object", "enabled": false } } } } }
        """;
  }

  static String projectIdMappingBody() {
    return """
        { "properties": { "projectId": { "type": "keyword" } } }
        """;
  }

  static boolean isIndexAlreadyExists(int statusCode, String body) {
    return statusCode == 400 && body != null && body.contains("resource_already_exists_exception");
  }

  static String jsonEscape(String value) {
    return value.replace("\\", "\\\\").replace("\"", "\\\"");
  }

  @Override
  public String getPluginId() {
    return "elastic-location";
  }

  public void setPluginId(String pluginId) {
    // Don't set anything
  }

  @Override
  public String getPluginName() {
    return "Elastic location";
  }

  @Override
  public void setPluginName(String pluginName) {
    // Nothing to set
  }
}
