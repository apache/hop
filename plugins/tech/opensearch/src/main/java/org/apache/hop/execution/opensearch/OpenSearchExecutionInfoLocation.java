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

package org.apache.hop.execution.opensearch;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.text.SimpleDateFormat;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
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
import org.apache.hop.execution.ExecutionDeleter;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.execution.caching.BaseCachingExecutionInfoLocation;
import org.apache.hop.execution.caching.CacheEntry;
import org.apache.hop.execution.caching.DatedId;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPlugin;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.ui.core.dialog.EnterTextDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.hopgui.HopGui;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;
import org.json.simple.parser.JSONParser;

@GuiPlugin(description = "OpenSearch execution information location GUI elements")
@ExecutionInfoLocationPlugin(
    id = "opensearch-location",
    name = "OpenSearch location",
    description = "Aggregates and caches execution information before storing in OpenSearch")
@Getter
@Setter
public class OpenSearchExecutionInfoLocation extends BaseCachingExecutionInfoLocation
    implements IExecutionInfoLocation {
  public static final Class<?> PKG = OpenSearchExecutionInfoLocation.class;

  /** OpenSearch refuses to return more documents than this for one search. */
  private static final int MAX_RESULT_WINDOW = 10000;

  private static final String CONST_MAPPING = "/_mapping";
  public static final String STRICT_DATE_OPTIONAL_TIME_FORMAT = "yyyy-MM-dd HH:mm:ss.SSS";

  @GuiWidgetElement(
      id = "url",
      order = "010",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      toolTip =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.Url.Tooltip",
      label = "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.Url.Label")
  @HopMetadataProperty
  protected String url;

  @GuiWidgetElement(
      id = "username",
      order = "020",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      password = false,
      toolTip =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.Username.Tooltip",
      label =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.Username.Label")
  @HopMetadataProperty
  protected String username;

  @GuiWidgetElement(
      id = "password",
      order = "030",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      password = true,
      toolTip =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.Password.Tooltip",
      label =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.Password.Label")
  @HopMetadataProperty
  protected String password;

  @GuiWidgetElement(
      id = "indexName",
      order = "040",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      toolTip =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.IndexName.Tooltip",
      label =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.IndexName.Label")
  @HopMetadataProperty
  protected String indexName;

  @GuiWidgetElement(
      id = "ignoreSsl",
      order = "050",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      toolTip =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.IgnoreSsl.Tooltip",
      label =
          "i18n:org.apache.hop.execution.opensearch:OpenSearchExecutionInfoLocation.IgnoreSsl.Label")
  @HopMetadataProperty
  protected boolean ignoreSsl;

  protected String actualUrl;
  protected String actualUsername;
  protected String actualPassword;
  protected String actualIndexName;

  /**
   * The indexes whose failure mapping was dealt with in this JVM, as url and index name. Checked
   * before the first write to an index.
   */
  private static final Set<String> FAILURE_MAPPING_HANDLED = ConcurrentHashMap.newKeySet();

  public OpenSearchExecutionInfoLocation() {
    super();
  }

  public OpenSearchExecutionInfoLocation(OpenSearchExecutionInfoLocation location) {
    super(location);
    this.url = location.url;
    this.username = location.username;
    this.password = location.password;
    this.indexName = location.indexName;
    this.ignoreSsl = location.ignoreSsl;

    this.actualUrl = location.actualUrl;
    this.actualIndexName = location.actualIndexName;
    this.actualUsername = location.actualUsername;
    this.actualPassword = location.actualPassword;
  }

  @Override
  public OpenSearchExecutionInfoLocation clone() {
    return new OpenSearchExecutionInfoLocation(this);
  }

  @Override
  public void initialize(IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    // The actual API Key and Index name to use
    //
    actualUrl = variables.resolve(url);
    actualUsername = variables.resolve(username);
    actualPassword = variables.resolve(password);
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

      URI uri = URI.create(actualUrl);
      URI postUri = uri.resolve(documentPath(actualIndexName, cacheEntry.getInternalId()));

      ObjectMapper mapper = new ObjectMapper();
      String body = mapper.writeValueAsString(cacheEntry);

      RestCaller restCaller =
          new RestCaller(
              metadataProvider,
              postUri.toString(),
              actualUsername,
              actualPassword,
              "POST",
              body,
              ignoreSsl,
              getHeaders());

      String responseBody = restCaller.execute();
      Long statusCode = restCaller.getStatusCode();

      // Verify the 200/201 from OpenSearch
      //
      checkStatusCode(responseBody, statusCode, 200L, 201L);

      // Get the _id from the body
      //
      JSONParser parser = new JSONParser();
      JSONObject bodyJs = (JSONObject) parser.parse(responseBody);
      String documentId = (String) bodyJs.get("_id");

      // Keep it around in the cache entry
      //
      cacheEntry.setInternalId(documentId);

      cacheEntry.setLastWritten(new Date());
    } catch (Exception e) {
      throw new HopException("Error writing caching file entry to OpenSearch", e);
    }
  }

  private String getAuthorizationHeaderValue(String actualUsername, String actualPassword) {
    String userPass = actualUsername + ':' + actualPassword;
    return "Basic " + Base64.getEncoder().encodeToString(userPass.getBytes());
  }

  @Override
  public void deleteCacheEntry(CacheEntry cacheEntry) throws HopException {
    try {
      // We first search the document ID with the executionId.
      // Then we perform a DELETE /index-name/_doc/_id
      //
      // Search for the document with the given executionId
      //
      URI uri = URI.create(actualUrl);
      URI postUri = uri.resolve(actualIndexName + "/_search?_source=false");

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

      RestCaller restCaller =
          new RestCaller(
              metadataProvider,
              postUri.toString(),
              actualUsername,
              actualPassword,
              "POST",
              body,
              ignoreSsl,
              getHeaders());
      String responseBody = restCaller.execute();
      Long statusCode = restCaller.getStatusCode();

      // Verify the 201 from OpenSearch
      //
      checkStatusCode(responseBody, statusCode, 200L, 201L);

      // Get the _id from the response body
      //
      JSONParser parser = new JSONParser();
      JSONObject j = (JSONObject) parser.parse(responseBody);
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

        RestCaller deleteRestCaller =
            new RestCaller(
                metadataProvider,
                deleteUri.toString(),
                actualUsername,
                actualPassword,
                "DELETE",
                "",
                ignoreSsl,
                getHeaders());
        responseBody = deleteRestCaller.execute();
        // A stale search still returns a document that this loop already deleted. OpenSearch then
        // answers 404. The document is gone, so that is a successful delete.
        checkStatusCode(responseBody, deleteRestCaller.getStatusCode(), 200L, 404L);
      }
    } catch (Exception e) {
      throw new HopException("Error deleting caching file entry from OpenSearch", e);
    } finally {
      cache.remove(cacheEntry.getId());
    }
  }

  private static void checkStatusCode(String responseBody, Long responseCode, Long... statusCodes)
      throws HopException {
    if (responseCode == null) {
      throw new HopException("No status code received with response body: " + responseBody);
    }
    boolean found = false;
    for (Long statusCode : statusCodes) {
      if (statusCode.equals(responseCode)) {
        found = true;
        break;
      }
    }
    if (!found) {
      throw new HopException(
          "Invalid status code received from OpenSearch: '"
              + responseCode
              + "' with response: "
              + responseBody);
    }
  }

  private Map<String, String> getHeaders() {
    return Map.of(
        "Content-Type",
        "application/json",
        "Accept",
        "application/json",
        "Authorization",
        getAuthorizationHeaderValue(actualUsername, actualPassword));
  }

  protected synchronized CacheEntry loadCacheEntry(String executionId) throws HopException {
    try {
      // Search for the document with the given executionId
      //
      URI uri = URI.create(actualUrl);
      URI postUri = uri.resolve(actualIndexName + "/_search");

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

      RestCaller restCaller =
          new RestCaller(
              metadataProvider,
              postUri.toString(),
              actualUsername,
              actualPassword,
              "POST",
              body,
              ignoreSsl,
              getHeaders());
      String responseBody = restCaller.execute();
      Long statusCode = restCaller.getStatusCode();

      checkStatusCode(responseBody, statusCode, 200L, 201L);

      // Now parse the returned JSON
      //
      JSONParser parser = new JSONParser();
      JSONObject j = (JSONObject) parser.parse(responseBody);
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

      return cacheEntryFromSearchHit(jHit);
    } catch (Exception e) {
      throw new HopException(
          "Error loading execution information location from OpenSearch using executionId '"
              + executionId
              + "'",
          e);
    }
  }

  /**
   * Re-read by document id. {@code GET index/_doc/id} returns the latest write. A search can still
   * return the document from before that write.
   */
  @Override
  protected CacheEntry loadFreshCacheEntry(CacheEntry loaded) throws HopException {
    if (loaded != null && StringUtils.isNotEmpty(loaded.getInternalId())) {
      CacheEntry byDocumentId = loadCacheEntryByDocumentId(loaded.getInternalId());
      if (byDocumentId != null) {
        return byDocumentId;
      }
    }
    return super.loadFreshCacheEntry(loaded);
  }

  private CacheEntry loadCacheEntryByDocumentId(String internalId) throws HopException {
    try {
      URI uri = URI.create(actualUrl);
      URI getUri = uri.resolve(documentGetPath(actualIndexName, internalId));
      RestCaller restCaller =
          new RestCaller(
              metadataProvider,
              getUri.toString(),
              actualUsername,
              actualPassword,
              "GET",
              "",
              ignoreSsl,
              getHeaders());
      String responseBody = restCaller.execute();
      Long statusCode = restCaller.getStatusCode();
      if (statusCode != null && statusCode.longValue() == 404L) {
        return null;
      }
      checkStatusCode(responseBody, statusCode, 200L);
      JSONParser parser = new JSONParser();
      JSONObject body = (JSONObject) parser.parse(responseBody);
      if (body == null || Boolean.FALSE.equals(body.get("found"))) {
        return null;
      }
      return cacheEntryFromSearchHit(body);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(
          "Error loading execution information from OpenSearch document '" + internalId + "'", e);
    }
  }

  @Override
  protected void retrieveIds(
      boolean includeChildren, Set<DatedId> ids, int limit, IExecutionSelector selector)
      throws HopException {
    // Get all the IDs from OpenSearch if we don't have it in the cache.
    //
    try {
      URI uri = URI.create(actualUrl);
      URI postUri = uri.resolve("_plugins/_sql");

      String body =
          """
            {
              "query": "SELECT id, creationDate __FROM_CLAUSE__ __WHERE_CLAUSE__ ORDER BY creationDate DESC LIMIT __LIMIT__" }
            }
          """;

      body = body.replace("__FROM_CLAUSE__", "FROM " + actualIndexName);
      int listLimit = limit > 0 ? limit : IExecutionSelector.DEFAULT_LIMIT;
      body = body.replace("__LIMIT__", Integer.toString(Math.min(listLimit, MAX_RESULT_WINDOW)));

      String whereClause = "";
      String projectClause = projectIdWhereClause(getActiveProjectId());
      if (StringUtils.isNotEmpty(projectClause)) {
        whereClause = addToWhereClause(whereClause, projectClause);
      }
      LastPeriod dateFilter = selector != null ? selector.startDateFilter() : null;
      if (dateFilter != null && dateFilter != LastPeriod.NONE) {
        // OpenSearch uses UTC and the GUI runs in local time.
        //
        ZonedDateTime localStartDate =
            dateFilter.calculateStartDate().atZone(ZoneId.systemDefault());
        Date localStart = new Date(localStartDate.toInstant().toEpochMilli());

        SimpleDateFormat whereFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        whereFormat.setTimeZone(TimeZone.getTimeZone("UTC"));
        whereClause =
            addToWhereClause(
                whereClause, "creationDate >= datetime('" + whereFormat.format(localStart) + "') ");
      }

      String searchClause = searchWhereClause(selector);
      if (StringUtils.isNotEmpty(searchClause)) {
        whereClause = addToWhereClause(whereClause, searchClause);
      }

      /*
        // OpenSearch throws some errors on these nested conditions
        //
        if (selector.isSelectingParents()) {
          whereClause = addToWhereClause(whereClause, "e.parentId IS NULL ");
        }
        if (selector.isSelectingPipelines()) {
          whereClause = addToWhereClause(whereClause, "e.executionType = 'Pipeline' ");
        }
        if (selector.isSelectingWorkflows()) {
          whereClause = addToWhereClause(whereClause, "e.executionType = 'Workflows' ");
        }
        if (selector.isSelectingFinished()) {
          whereClause = addToWhereClause(whereClause, "s.statusDescription = 'Finished' ");
        }
      */

      body = body.replace("__WHERE_CLAUSE__", whereClause);

      RestCaller restCaller =
          new RestCaller(
              metadataProvider,
              postUri.toString(),
              actualUsername,
              actualPassword,
              "POST",
              body,
              ignoreSsl,
              getHeaders());
      String responseBody = restCaller.execute();
      Long statusCode = restCaller.getStatusCode();

      checkStatusCode(responseBody, statusCode, 200L, 201L);

      // Now parse the returned JSON
      //
      JSONParser parser = new JSONParser();
      JSONObject j = (JSONObject) parser.parse(responseBody);
      JSONArray dataRows = (JSONArray) j.get("datarows");
      if (dataRows == null) {
        // Nothing left to do, something went wrong
        return;
      }

      // This array contains the results wrapped in its own structure.
      //
      SimpleDateFormat sdf = new SimpleDateFormat(STRICT_DATE_OPTIONAL_TIME_FORMAT);
      sdf.setTimeZone(TimeZone.getTimeZone("UTC"));

      for (Object row : dataRows) {
        JSONArray dataRow = (JSONArray) row;
        String id = (String) dataRow.get(0);
        Object timestamp = dataRow.get(1);
        if (timestamp instanceof Long creationEpoch) {
          Date creationDate = new Date(creationEpoch);
          ids.add(new DatedId(id, creationDate));
        } else if (timestamp instanceof String dtString) {
          Date creationDate = (sdf).parse(dtString);
          ids.add(new DatedId(id, creationDate));
        }
      }
    } catch (Exception e) {
      throw new HopException("Error finding execution ids from OpenSearch", e);
    }
  }

  /**
   * Parent executions to delete. {@code creationDate} is the timestamp this location lists by. A
   * null cutoff keeps every row the project filter allows. A missing creation date is included when
   * a cutoff is set. The limit is the caller's page size, not a fixed 50.
   */
  static String cleanupSql(String indexName, String projectId, Date olderThan, int limit) {
    StringBuilder sql = new StringBuilder();
    sql.append("SELECT id FROM ").append(indexName).append(" WHERE 1=1 ");
    String projectClause = projectIdWhereClause(projectId);
    if (StringUtils.isNotEmpty(projectClause)) {
      sql.append("AND ").append(projectClause).append(' ');
    }
    if (olderThan != null) {
      SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
      format.setTimeZone(TimeZone.getTimeZone("UTC"));
      sql.append("AND (creationDate < datetime('")
          .append(format.format(olderThan))
          .append("') OR creationDate IS NULL) ");
    }
    int page = limit > 0 ? limit : ExecutionDeleter.PAGE_SIZE;
    sql.append("ORDER BY creationDate LIMIT ").append(page);
    return sql.toString();
  }

  static String sqlRequestBody(String sql) {
    return "{ \"query\": \"" + jsonEscape(sql) + "\" }";
  }

  private static String jsonEscape(String value) {
    return value
        .replace("\\", "\\\\")
        .replace("\"", "\\\"")
        .replace("\n", "\\n")
        .replace("\r", "\\r");
  }

  /** Index path of a refresh call. The next SQL page must not see documents just deleted. */
  static String refreshPath(String indexName) {
    return indexName + "/_refresh";
  }

  /**
   * Document path for a create or update. A later re-read uses {@link #documentGetPath} so the
   * latest write is visible without waiting for a refresh on this request.
   */
  static String documentPath(String indexName, String internalId) {
    String path = indexName + "/_doc";
    if (StringUtils.isNotEmpty(internalId)) {
      path = path + "/" + internalId;
    }
    return path;
  }

  /**
   * Realtime read of one document. The get-by-id API returns the latest stored source, including a
   * write that search has not refreshed yet.
   */
  static String documentGetPath(String indexName, String internalId) {
    return indexName + "/_doc/" + internalId;
  }

  /**
   * {@code internalId} is not part of {@code _source}. The search hit {@code _id} is what a later
   * update must post to, or the next save creates a second document.
   */
  static CacheEntry cacheEntryFromSearchHit(JSONObject hit) throws IOException {
    if (hit == null) {
      return null;
    }
    JSONObject source = (JSONObject) hit.get("_source");
    if (source == null) {
      return null;
    }
    // Documents written by a newer Hop can carry fields this version does not know
    ObjectMapper objectMapper =
        new ObjectMapper(HopJson.newFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    CacheEntry entry = objectMapper.readValue(source.toJSONString(), CacheEntry.class);
    Object docId = hit.get("_id");
    if (docId != null) {
      entry.setInternalId(String.valueOf(docId));
    }
    return entry;
  }

  @Override
  public int deleteExecutions(Date olderThan, IProgressMonitor monitor) throws HopException {
    int deleted = 0;
    int failed = 0;
    HopException firstFailure = null;
    List<String> previousIds = List.of();
    while (monitor == null || !monitor.isCanceled()) {
      String sql =
          cleanupSql(actualIndexName, getActiveProjectId(), olderThan, ExecutionDeleter.PAGE_SIZE);
      List<String> ids = queryIds(sql);
      // The same page twice means the refresh did not move the search view. Stop rather than
      // delete the same ids until the client runs out of memory.
      if (ids.isEmpty() || ids.equals(previousIds)) {
        break;
      }
      previousIds = List.copyOf(ids);
      int removed = 0;
      for (String id : ids) {
        if (monitor != null && monitor.isCanceled()) {
          break;
        }
        if (monitor != null) {
          monitor.subTask("Deleting execution " + (deleted + removed + 1) + ": " + id);
        }
        try {
          CacheEntry entry = cache.remove(id);
          if (entry == null) {
            entry = new CacheEntry();
            entry.setId(id);
          }
          deleteCacheEntry(entry);
          removed++;
        } catch (Exception e) {
          failed++;
          if (firstFailure == null) {
            firstFailure =
                new HopException("Error deleting execution " + id + " from OpenSearch", e);
          }
        }
      }
      deleted += removed;
      if (removed == 0) {
        break;
      }
      refreshIndex();
    }
    ExecutionDeleter.throwIfFailed(deleted, failed, firstFailure);
    return deleted;
  }

  /** Make the deletes of the page visible before the next SQL query. */
  private void refreshIndex() throws HopException {
    try {
      URI uri = URI.create(actualUrl);
      URI refreshUri = uri.resolve(refreshPath(actualIndexName));
      RestCaller restCaller =
          new RestCaller(
              metadataProvider,
              refreshUri.toString(),
              actualUsername,
              actualPassword,
              "POST",
              "",
              ignoreSsl,
              getHeaders());
      String responseBody = restCaller.execute();
      checkStatusCode(responseBody, restCaller.getStatusCode(), 200L);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Error refreshing OpenSearch index " + actualIndexName, e);
    }
  }

  private List<String> queryIds(String sql) throws HopException {
    try {
      URI uri = URI.create(actualUrl);
      URI postUri = uri.resolve("_plugins/_sql");
      RestCaller restCaller =
          new RestCaller(
              metadataProvider,
              postUri.toString(),
              actualUsername,
              actualPassword,
              "POST",
              sqlRequestBody(sql),
              ignoreSsl,
              getHeaders());
      String responseBody = restCaller.execute();
      checkStatusCode(responseBody, restCaller.getStatusCode(), 200L, 201L);
      JSONParser parser = new JSONParser();
      JSONObject json = (JSONObject) parser.parse(responseBody);
      JSONArray dataRows = (JSONArray) json.get("datarows");
      List<String> ids = new ArrayList<>();
      if (dataRows == null) {
        return ids;
      }
      for (Object row : dataRows) {
        JSONArray dataRow = (JSONArray) row;
        if (dataRow != null && !dataRow.isEmpty() && dataRow.get(0) != null) {
          ids.add(String.valueOf(dataRow.get(0)));
        }
      }
      return ids;
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Error listing executions to delete from OpenSearch", e);
    }
  }

  /**
   * SQL fragment without {@code WHERE}. Empty when the active project id is empty, so the list
   * query stays the 2.19.0 shape. Single quotes in the id are escaped.
   */
  static String projectIdWhereClause(String activeProjectId) {
    if (StringUtils.isEmpty(activeProjectId)) {
      return "";
    }
    String escaped = activeProjectId.replace("'", "''");
    return "(projectId = '" + escaped + "' OR projectId IS NULL OR projectId = '')";
  }

  /**
   * Search the name and the ID. Both are text fields, which OpenSearch only searches by word: LIKE
   * on LOWER(name) is refused. The words are letters, digits and underscores: nothing to escape.
   *
   * @return the condition, or an empty string when the filter text is left to the selector
   */
  static String searchWhereClause(IExecutionSelector selector) {
    List<String> words =
        selector == null || selector.isSelectingByUuid()
            ? List.of()
            : DefaultExecutionSelector.searchWords(selector.filterText());
    if (words.isEmpty()) {
      return "";
    }
    return "(" + wordsCondition("name", words) + " OR " + wordsCondition("id", words) + ")";
  }

  private static String wordsCondition(String field, List<String> words) {
    return words.stream()
        .map(word -> "wildcard_query(" + field + ", '*" + word + "*')")
        .collect(Collectors.joining(" AND ", "(", ")"));
  }

  static String createIndexBody() {
    return """
        {
          "mappings" : {
            "properties": {
              "id"  : { "type": "text"},
              "name": { "type": "text"},
              "projectId": { "type": "keyword" },
              "creationDate": { "type": "date", "format": "epoch_millis||yyyy-MM-dd HH:mm:ss.SSS||strict_date_optional_time" },
              "summary": {
                "type" : "nested",
                "properties": {
                  "startDate"  : { "type": "date", "format": "yyyy/MM/dd HH:mm:ss.SSS" },
                  "endDate"    : { "type": "date", "format": "yyyy/MM/dd HH:mm:ss.SSS" },
                  "durationMs" : { "type": "long" }
                }
              },
              "execution": {
                "type" : "nested",
                "properties": {
                  "id"              : { "type": "text"} ,
                  "name"            : { "type": "text" },
                  "filename"        : { "type": "text" },
                  "executionType"   : { "type": "text" },
                  "parentId"        : { "type": "text" },
                  "projectId"       : { "type": "keyword" },
                  "registrationDate": { "type": "long" }
                }
              },
              "executionState": {
                "type" : "nested",
                "properties": {
                  "executionStartDate": { "type": "date", "format": "epoch_millis||yyyy-MM-dd HH:mm:ss.SSS||strict_date_optional_time" },
                  "executionEndDate":   { "type": "date", "format": "epoch_millis||yyyy-MM-dd HH:mm:ss.SSS||strict_date_optional_time" },
                  "updateTime":         { "type": "date", "format": "epoch_millis||yyyy-MM-dd HH:mm:ss.SSS||strict_date_optional_time" },
                  "statusDescription":  { "type": "text" },
                  "failure":            { "type": "object", "enabled": false }
                }
              },
              "childExecutions"     : { "type": "object", "enabled": false },
              "childExecutionStates": { "type": "object", "enabled": false },
              "childExecutionData"  : { "type": "object", "enabled": false }
            }
          }, "settings": {
            "index.mapping.total_fields.limit": 500
          }
        }
        """;
  }

  /**
   * Before the first write to an index in this JVM: store executionState.failure without indexing
   * it. An index created by an older Hop has no mapping for it, and mapping a failure as it comes
   * adds a field for every value in it, up to a few hundred, against the field limit of the index.
   * A write that would go over the limit is refused. Create index makes executionState nested; an
   * index created some other way has it as a plain object, so both are tried. Never throws: without
   * the mapping, failures are mapped as they come, as any new field is.
   */
  void ensureFailureMapping() {
    String key = actualUrl + " " + actualIndexName;
    if (!FAILURE_MAPPING_HANDLED.add(key)) {
      return;
    }
    try {
      String mappingUrl = URI.create(actualUrl).resolve(actualIndexName + CONST_MAPPING).toString();
      String lastResponse = null;
      for (String body : List.of(failureMappingBody(), objectFailureMappingBody())) {
        RestCaller restCaller =
            new RestCaller(
                metadataProvider,
                mappingUrl,
                actualUsername,
                actualPassword,
                "PUT",
                body,
                ignoreSsl,
                getHeaders());
        String response = restCaller.execute();
        Long statusCode = restCaller.getStatusCode();
        if (statusCode != null && statusCode == 200L) {
          return;
        }
        if (statusCode != null && statusCode == 404L) {
          // No index yet: the first write creates it, the next one adds the mapping
          FAILURE_MAPPING_HANDLED.remove(key);
          return;
        }
        lastResponse = response;
      }
      LogChannel.GENERAL.logBasic(
          "The failure mapping was not added to index "
              + actualIndexName
              + " (non-fatal): "
              + lastResponse);
    } catch (Exception e) {
      LogChannel.GENERAL.logBasic(
          "The failure mapping was not added to index "
              + actualIndexName
              + " (non-fatal): "
              + e.getMessage());
    }
  }

  /**
   * Stored, not indexed: a chain of failures has many fields, and the index has a field limit. A
   * search on a failure goes through executionState.failed.
   */
  static String failureMappingBody() {
    return """
        { "properties": { "executionState": { "type": "nested", "properties": {
            "failure": { "type": "object", "enabled": false } } } } }
        """;
  }

  /** {@link #failureMappingBody()} for an index where executionState is a plain object. */
  static String objectFailureMappingBody() {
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

  private String addToWhereClause(String whereClause, String clause) {
    String result = whereClause;
    if (StringUtils.isEmpty(whereClause)) {
      result += " WHERE ";
    } else {
      result += " AND ";
    }
    result += clause;
    return result;
  }

  /** A button to create and configure the specified index */
  @GuiWidgetElement(
      id = "createIndexButton",
      order = "035",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.BUTTON,
      label = "i18n::OpenSearchExecutionInfoLocation.CreateIndex.Label",
      toolTip = "i18n::OpenSearchExecutionInfoLocation.CreateIndex.Tooltip")
  public void createIndexButton(Object object) {
    HopGui hopGui = HopGui.getInstance();
    OpenSearchExecutionInfoLocation location = (OpenSearchExecutionInfoLocation) object;

    try {
      location.initialize(hopGui.getVariables(), hopGui.getMetadataProvider());
      String putBody = createIndexBody();
      String result;
      RestCaller restCaller =
          new RestCaller(
              new MemoryMetadataProvider(),
              location.actualUrl + "/" + location.actualIndexName,
              location.actualUsername,
              location.actualPassword,
              "PUT",
              putBody,
              location.ignoreSsl,
              getHeaders());
      result = getResultFromPipeline(restCaller);
      if (isIndexAlreadyExists(
          restCaller.getStatusCode() == null ? 0 : restCaller.getStatusCode().intValue(), result)) {
        putBody = projectIdMappingBody();
        restCaller =
            new RestCaller(
                new MemoryMetadataProvider(),
                location.actualUrl + "/" + location.actualIndexName + CONST_MAPPING,
                location.actualUsername,
                location.actualPassword,
                "PUT",
                putBody,
                location.ignoreSsl,
                getHeaders());
        result = getResultFromPipeline(restCaller);
        // Fails when a document with a failure was stored before: then it stays as it is
        RestCaller failureMappingCaller =
            new RestCaller(
                new MemoryMetadataProvider(),
                location.actualUrl + "/" + location.actualIndexName + CONST_MAPPING,
                location.actualUsername,
                location.actualPassword,
                "PUT",
                failureMappingBody(),
                location.ignoreSsl,
                getHeaders());
        String failureMappingResult = getResultFromPipeline(failureMappingCaller);
        result += Const.CR + "Failure mapping (non-fatal): " + failureMappingResult;
      }
      if (restCaller.getResult() == null || restCaller.getResult().getNrErrors() > 0) {
        result += Const.CR + "Logging: " + restCaller.getLoggingText();
      }
      EnterTextDialog dialog =
          new EnterTextDialog(
              hopGui.getShell(),
              "Results",
              restCaller.getMethod() + " on " + restCaller.getUrl() + ":",
              "Code: "
                  + restCaller.getStatusCode()
                  + Const.CR
                  + Const.NVL(result, "Failed")
                  + Const.CR
                  + Const.CR
                  + "The result of the PUT on : "
                  + restCaller.getUrl()
                  + " with body: "
                  + Const.CR
                  + putBody,
              true);
      dialog.setReadOnly();
      dialog.open();
    } catch (Exception e) {
      new ErrorDialog(
          hopGui.getShell(), "Error", "Error creating OpenSearch index " + location.indexName, e);
    }
  }

  private static String getResultFromPipeline(RestCaller restCaller) {
    String result;
    try {
      result = restCaller.execute();
    } catch (Exception e) {
      result = Const.getSimpleStackTrace(e);
    }
    return result;
  }

  @Override
  public String getPluginId() {
    return "opensearch-location";
  }

  public void setPluginId(String pluginId) {
    // Don't set anything
  }

  @Override
  public String getPluginName() {
    return "OpenSearch location";
  }

  @Override
  public void setPluginName(String pluginName) {
    // Nothing to set
  }
}
