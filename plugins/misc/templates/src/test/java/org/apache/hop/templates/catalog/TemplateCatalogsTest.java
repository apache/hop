/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.templates.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.TemplateFixtures;
import org.apache.hop.templates.config.TemplateCatalogSource;
import org.apache.hop.templates.engine.TemplatePackage;
import org.apache.hop.templates.model.TemplateCatalog;
import org.apache.hop.templates.model.TemplateYaml;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TemplateCatalogsTest {

  @TempDir Path temp;
  private final IVariables variables = new Variables();
  private TemplateCatalogs catalogs;

  @BeforeAll
  static void beforeAll() {
    HopLogStore.init();
  }

  @BeforeEach
  void setUp() {
    variables.initializeFrom(null);
    catalogs = new TemplateCatalogs(new LogChannel("test"), variables);
  }

  private Path buildCatalog() throws Exception {
    Path sources = temp.resolve("sources");
    TemplateFixtures.writeItemsTemplate(sources.resolve("load-files"), "load-files", "1.0.0");
    Path out = temp.resolve("out");
    List<String> problems = CatalogBuilder.build(sources, out, "Test catalog");
    assertTrue(problems.isEmpty(), problems.toString());
    // a second version, built into the same catalog: the first stays listed
    TemplateFixtures.writeItemsTemplate(sources.resolve("load-files"), "load-files", "1.1.0");
    problems = CatalogBuilder.build(sources, out, null);
    assertTrue(problems.isEmpty(), problems.toString());
    return out;
  }

  @Test
  void buildsReadsAndFetchesACatalog() throws Exception {
    Path out = buildCatalog();
    TemplateCatalog catalog =
        TemplateYaml.readCatalog(
            Files.readString(out.resolve("catalog.yaml"), StandardCharsets.UTF_8), "catalog");
    assertEquals("Test catalog", catalog.getTitle());
    assertEquals(2, catalog.getTemplates().size());
    assertEquals("1.1.0", catalog.getTemplates().get(0).getVersion());

    CatalogListing listing = catalogs.load(new TemplateCatalogSource("local", out.toString()));
    assertNull(listing.getError());
    List<CatalogListing> listings = List.of(listing);
    assertEquals(1, TemplateCatalogs.newest(listings, "2.21.0").size());
    assertEquals(2, TemplateCatalogs.all(listings).size());

    AvailableTemplate newest = TemplateCatalogs.find(listings, "load-files", null, null, "2.21.0");
    assertEquals("1.1.0", newest.getEntry().getVersion());
    AvailableTemplate older = TemplateCatalogs.find(listings, "load-files", null, "1.0.0", null);
    TemplatePackage fetched = catalogs.fetch(older, temp.resolve("work"));
    assertEquals("1.0.0", fetched.getDescriptor().getVersion());
    assertTrue(fetched.getFiles().contains("load.hpl"));
    assertTrue(fetched.getFiles().contains("metadata/rdbms/warehouse.json"));

    HopException missing =
        assertThrows(
            HopException.class, () -> TemplateCatalogs.find(listings, "nope", null, null, null));
    assertEquals("No template 'nope' in the catalogs", missing.getMessage().strip());
  }

  @Test
  void saysWhenNoVersionFitsThisHop() throws Exception {
    Path sources = temp.resolve("sources");
    Path template =
        TemplateFixtures.writeItemsTemplate(sources.resolve("new-only"), "new-only", "1.0.0");
    Files.writeString(
        template.resolve("template.yaml"),
        Files.readString(template.resolve("template.yaml")) + "hop:\n  min: \"2.30.0\"\n");
    Path out = temp.resolve("out");
    assertTrue(CatalogBuilder.build(sources, out, null).isEmpty());
    List<CatalogListing> listings =
        List.of(catalogs.load(new TemplateCatalogSource("local", out.toString())));

    HopException e =
        assertThrows(
            HopException.class,
            () -> TemplateCatalogs.find(listings, "new-only", null, null, "2.21.0"));
    assertTrue(e.getMessage().contains("works with Hop 2.21.0"), e.getMessage());
    assertEquals(
        "1.0.0",
        TemplateCatalogs.find(listings, "new-only", null, "1.0.0", "2.21.0")
            .getEntry()
            .getVersion());
  }

  @Test
  void refusesAnArchiveThatDoesNotMatchItsSha256() throws Exception {
    Path out = buildCatalog();
    Files.write(
        out.resolve("load-files-1.1.0.zip"), new byte[] {1, 2, 3}, StandardOpenOption.APPEND);
    CatalogListing listing = catalogs.load(new TemplateCatalogSource("local", out.toString()));
    AvailableTemplate template =
        TemplateCatalogs.find(List.of(listing), "load-files", null, "1.1.0", null);
    HopException e =
        assertThrows(HopException.class, () -> catalogs.fetch(template, temp.resolve("work")));
    assertTrue(e.getMessage().contains("sha256"), e.getMessage());
  }

  @Test
  void refusesAnArchiveWithoutSha256() throws Exception {
    Path out = buildCatalog();
    Path catalogFile = out.resolve("catalog.yaml");
    String yaml = Files.readString(catalogFile).replaceAll("sha256: [0-9a-f]+", "sha256: ''");
    Files.writeString(catalogFile, yaml);
    CatalogListing listing = catalogs.load(new TemplateCatalogSource("local", out.toString()));
    AvailableTemplate template =
        TemplateCatalogs.find(List.of(listing), "load-files", null, "1.1.0", null);
    assertThrows(HopException.class, () -> catalogs.fetch(template, temp.resolve("work")));
  }

  @Test
  void keepsTheConfiguredLocationUnresolved() throws Exception {
    Path out = buildCatalog();
    variables.setVariable("CATALOG_FOLDER", out.toString());
    CatalogListing listing = catalogs.load(new TemplateCatalogSource("local", "${CATALOG_FOLDER}"));
    assertNull(listing.getError());
    assertTrue(listing.getLocation().contains(out.toString()), listing.getLocation());
    assertEquals("${CATALOG_FOLDER}", listing.getConfiguredUrl());
  }

  @Test
  void anUnreadableCatalogIsListedWithItsReason() {
    CatalogListing listing =
        catalogs.load(new TemplateCatalogSource("gone", temp.resolve("missing").toString()));
    assertTrue(listing.getError() != null);
    assertTrue(TemplateCatalogs.all(List.of(listing)).isEmpty());
  }

  @Test
  void collectsTheSamples() throws Exception {
    Path samples = temp.resolve("samples");
    TemplateFixtures.write(
        samples,
        Map.of(
            ".templates/load-files.template.yaml",
            TemplateFixtures.itemsDescriptor("load-files", "1.0.0")
                + "files:\n  - pipelines/load.hpl\n  - metadata/rdbms\n",
            ".templates/broken.template.yaml",
            "kind: something-else\n",
            "pipelines/load.hpl",
            TemplateFixtures.PIPELINE,
            "pipelines/other.hpl",
            "<pipeline/>",
            "metadata/rdbms/warehouse.json",
            TemplateFixtures.CONNECTION));
    variables.setVariable(TemplateCatalogs.VARIABLE_SAMPLES_FOLDER, samples.toString());

    CatalogListing listing = catalogs.loadSamples();
    assertNull(listing.getError());
    assertEquals(1, listing.getCatalog().getTemplates().size());
    AvailableTemplate sample =
        TemplateCatalogs.find(List.of(listing), "load-files", "samples", null, null);
    TemplatePackage fetched = catalogs.fetch(sample, temp.resolve("work"));
    assertEquals(
        Set.of("pipelines/load.hpl", "metadata/rdbms/warehouse.json"),
        Set.copyOf(fetched.getFiles()));
  }

  @Test
  void aSampleTakesEveryFileButThoseItExcludes() throws Exception {
    Path samples = temp.resolve("samples");
    TemplateFixtures.write(
        samples,
        Map.of(
            ".templates/all.template.yaml",
            TemplateFixtures.itemsDescriptor("all", "1.0.0")
                + "files: [.]\n"
                + "exclude:\n  - needs-setup/\n  - pipelines/other.hpl\n  - not-installed/\n",
            "pipelines/load.hpl",
            TemplateFixtures.PIPELINE,
            "pipelines/other.hpl",
            "<pipeline/>",
            "needs-setup/mail.hwf",
            "<workflow/>",
            "needs-setup-too/kept.hwf",
            "<workflow/>",
            "metadata/rdbms/warehouse.json",
            TemplateFixtures.CONNECTION));
    variables.setVariable(TemplateCatalogs.VARIABLE_SAMPLES_FOLDER, samples.toString());

    CatalogListing listing = catalogs.loadSamples();
    AvailableTemplate sample =
        TemplateCatalogs.find(List.of(listing), "all", "samples", null, null);
    TemplatePackage fetched = catalogs.fetch(sample, temp.resolve("work"));

    // Hidden files, such as the descriptors themselves, are never part of a template
    assertEquals(
        Set.of("pipelines/load.hpl", "needs-setup-too/kept.hwf", "metadata/rdbms/warehouse.json"),
        Set.copyOf(fetched.getFiles()));
  }

  @Test
  void anExcludedPathMayNotLeaveTheTemplate() throws Exception {
    Path samples = temp.resolve("samples");
    TemplateFixtures.write(
        samples,
        Map.of(
            ".templates/all.template.yaml",
            TemplateFixtures.itemsDescriptor("all", "1.0.0")
                + "files: [.]\nexclude:\n  - ../elsewhere\n",
            "pipelines/load.hpl",
            TemplateFixtures.PIPELINE));
    FileObject descriptor =
        HopVfs.getFileObject(samples.resolve(".templates/all.template.yaml").toString());
    FileObject folder = HopVfs.getFileObject(samples.toString());
    HopException e =
        assertThrows(HopException.class, () -> TemplatePackage.fromDescriptor(descriptor, folder));
    assertTrue(e.getMessage().contains("Unsafe"), e.getMessage());
  }
}
