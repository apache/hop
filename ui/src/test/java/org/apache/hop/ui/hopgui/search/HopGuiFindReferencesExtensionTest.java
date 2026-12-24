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
 */

package org.apache.hop.ui.hopgui.search;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointPluginType;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.search.ISearchResult;
import org.apache.hop.core.search.ISearchable;
import org.apache.hop.core.search.ISearchableCallback;
import org.apache.hop.core.search.SearchResult;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.ui.hopgui.search.HopGuiSearchHelper.SearchObjectGroup;
import org.apache.hop.ui.hopgui.search.HopGuiSearchHelper.SearchSection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class HopGuiFindReferencesExtensionTest {

  private static final String EXTENSION_POINT_ID = HopExtensionPoint.HopGuiFindReferences.id;
  private static final String PROJECT_HOME = "/projects/sales";
  private static final String TARGET_FILE = PROJECT_HOME + "/load/load-customers.hpl";

  private final List<String> registeredPluginIds = new ArrayList<>();

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopClientEnvironment.init();
  }

  @AfterEach
  void removeRegisteredListeners() {
    PluginRegistry registry = PluginRegistry.getInstance();
    for (String pluginId : registeredPluginIds) {
      IPlugin plugin = registry.getPlugin(ExtensionPointPluginType.class, pluginId);
      if (plugin != null) {
        registry.removePlugin(ExtensionPointPluginType.class, plugin);
      }
    }
    registeredPluginIds.clear();
  }

  private void registerListener(String pluginId, Class<? extends IExtensionPoint> listener)
      throws Exception {
    ExtensionPointPluginType.getInstance()
        .registerCustom(
            listener,
            "custom",
            pluginId,
            EXTENSION_POINT_ID,
            "find references test listener",
            null);
    registeredPluginIds.add(pluginId);
  }

  private static IVariables projectVariables() {
    Variables variables = new Variables();
    variables.setVariable("PROJECT_HOME", PROJECT_HOME);
    return variables;
  }

  private static ISearchResult simpleResult(
      String type, String name, ISearchableCallback callback) {
    ISearchable<String> searchable =
        new ISearchable<>() {
          @Override
          public String getLocation() {
            return "Test plugin";
          }

          @Override
          public String getName() {
            return name;
          }

          @Override
          public String getType() {
            return type;
          }

          @Override
          public String getFilename() {
            return null;
          }

          @Override
          public String getSearchableObject() {
            return name;
          }

          @Override
          public ISearchableCallback getSearchCallback() {
            return callback;
          }
        };
    return new SearchResult(searchable, name, null, null, null);
  }

  @Test
  void nullResultsBecomeMutableEmptyList() {
    IVariables variables = projectVariables();
    HopGuiFindReferencesExtension extension =
        new HopGuiFindReferencesExtension(TARGET_FILE, variables, null);

    assertEquals(TARGET_FILE, extension.getFilePath());
    assertSame(variables, extension.getVariables());
    assertTrue(extension.getResults().isEmpty());

    ISearchResult added = simpleResult("Schedule", "nightly-load", (s, r) -> {});
    extension.getResults().add(added);
    assertEquals(List.of(added), extension.getResults());
  }

  @Test
  void existingResultsArePreservedWhenNothingIsListening() {
    ILogChannel log = mock(ILogChannel.class);
    ISearchResult builtIn = simpleResult("Pipeline", "parent-loader", (s, r) -> {});
    List<ISearchResult> results = new ArrayList<>(List.of(builtIn));

    List<ISearchResult> returned =
        ReferenceSearchResults.collectPluginReferences(
            log, projectVariables(), TARGET_FILE, results);

    assertSame(results, returned);
    assertEquals(List.of(builtIn), results);
  }

  @Test
  void listenerReceivesFilePathAndVariablesAndCanAddOpenableResults() throws Exception {
    SchedulerListener.seenFilePath = null;
    SchedulerListener.seenResolvedPath = null;
    SchedulerListener.seenCallVariables = null;
    SchedulerListener.callbackInvoked.set(false);
    registerListener("FindReferencesSchedulerTestListener", SchedulerListener.class);

    ILogChannel log = mock(ILogChannel.class);
    IVariables variables = projectVariables();
    ISearchResult builtIn = simpleResult("Pipeline", "parent-loader", (s, r) -> {});
    List<ISearchResult> results = new ArrayList<>(List.of(builtIn));

    ReferenceSearchResults.collectPluginReferences(log, variables, TARGET_FILE, results);

    assertEquals(TARGET_FILE, SchedulerListener.seenFilePath);
    assertEquals(TARGET_FILE, SchedulerListener.seenResolvedPath);
    assertSame(variables, SchedulerListener.seenCallVariables);
    assertEquals(2, results.size());

    List<SearchSection> sections = HopGuiSearchHelper.groupResults(results, Collections.emptyMap());
    assertEquals(1, sections.size());
    assertEquals(2, sections.get(0).getObjectCount());

    SearchObjectGroup scheduleGroup =
        sections.get(0).getTypeGroups().stream()
            .filter(group -> "Schedule".equals(group.getType()))
            .findFirst()
            .orElseThrow()
            .getObjects()
            .get(0);
    assertEquals("nightly-load", scheduleGroup.getSearchable().getName());
    assertTrue(scheduleGroup.getMatches().isEmpty());

    scheduleGroup
        .getSearchable()
        .getSearchCallback()
        .callback(scheduleGroup.getSearchable(), scheduleGroup.getPrimary());
    assertTrue(SchedulerListener.callbackInvoked.get());
  }

  @Test
  void multipleListenersAllContributeResults() throws Exception {
    registerListener("FindReferencesMultiListenerOne", SchedulerListener.class);
    registerListener("FindReferencesMultiListenerTwo", SecondaryListener.class);

    ILogChannel log = mock(ILogChannel.class);
    List<ISearchResult> results =
        ReferenceSearchResults.collectPluginReferences(log, projectVariables(), TARGET_FILE, null);

    assertEquals(2, results.size());
    List<String> names =
        results.stream().map(r -> r.getMatchingSearchable().getName()).sorted().toList();
    assertEquals(List.of("daily-report", "nightly-load"), names);
  }

  @Test
  void throwingListenerIsLoggedAndDoesNotDropBuiltInResults() throws Exception {
    registerListener("FindReferencesThrowingTestListener", ThrowingListener.class);

    ILogChannel log = mock(ILogChannel.class);
    ISearchResult builtIn = simpleResult("Pipeline", "parent-loader", (s, r) -> {});
    List<ISearchResult> results = new ArrayList<>(List.of(builtIn));

    ReferenceSearchResults.collectPluginReferences(log, projectVariables(), TARGET_FILE, results);

    assertEquals(List.of(builtIn), results);
    verify(log).logError(anyString(), any(Exception.class));
  }

  public static class SchedulerListener implements IExtensionPoint<HopGuiFindReferencesExtension> {
    static String seenFilePath;
    static String seenResolvedPath;
    static IVariables seenCallVariables;
    static final AtomicBoolean callbackInvoked = new AtomicBoolean();

    @Override
    public void callExtensionPoint(
        ILogChannel log, IVariables variables, HopGuiFindReferencesExtension extension) {
      seenFilePath = extension.getFilePath();
      seenCallVariables = variables;
      String configuredTask = "${PROJECT_HOME}/load/load-customers.hpl";
      seenResolvedPath = extension.getVariables().resolve(configuredTask);
      if (seenResolvedPath.equals(extension.getFilePath())) {
        extension
            .getResults()
            .add(
                simpleResult(
                    "Schedule", "nightly-load", (searchable, result) -> callbackInvoked.set(true)));
      }
    }
  }

  public static class SecondaryListener implements IExtensionPoint<HopGuiFindReferencesExtension> {
    @Override
    public void callExtensionPoint(
        ILogChannel log, IVariables variables, HopGuiFindReferencesExtension extension) {
      extension
          .getResults()
          .add(simpleResult("Report", "daily-report", (searchable, result) -> {}));
    }
  }

  public static class ThrowingListener implements IExtensionPoint<HopGuiFindReferencesExtension> {
    @Override
    public void callExtensionPoint(
        ILogChannel log, IVariables variables, HopGuiFindReferencesExtension extension)
        throws HopException {
      throw new HopException("scheduler database unavailable");
    }
  }
}
