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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.engine.HopVersions;
import org.apache.hop.templates.engine.TemplatePackage;
import org.apache.hop.templates.engine.TemplateValidator;
import org.apache.hop.templates.engine.TemplateZip;
import org.apache.hop.templates.model.CatalogEntry;
import org.apache.hop.templates.model.TemplateCatalog;
import org.apache.hop.templates.model.TemplateDescriptor;
import org.apache.hop.templates.model.TemplateYaml;

/** Packages template folders and writes the catalog that lists them, for template authors. */
public final class CatalogBuilder {

  private CatalogBuilder() {}

  /** The archive name of a template: {@code <id>-<version>.zip}. */
  public static String archiveName(TemplateDescriptor descriptor) {
    return descriptor.getId() + "-" + descriptor.getVersion() + ".zip";
  }

  /** Zip a template folder, with template.yaml at the root of the archive. */
  public static void pack(TemplatePackage templatePackage, Path zip) throws HopException {
    Path folder = localPath(templatePackage.getBaseFolder());
    if (!Files.exists(folder.resolve(TemplateDescriptor.FILENAME))) {
      throw new HopException("Only a template folder with a template.yaml can be packaged");
    }
    List<String> files = new ArrayList<>();
    files.add(TemplateDescriptor.FILENAME);
    files.addAll(templatePackage.getFiles());
    TemplateZip.zip(folder, files, zip);
  }

  /**
   * Validate and package every template folder below {@code templatesFolder} into {@code
   * outFolder}, and write {@code outFolder/catalog.yaml}. Entries of an existing catalog there are
   * kept unless a template of the same id and version replaces them, so older versions stay listed.
   *
   * @return the problems found; nothing is written when there is an error
   */
  public static List<String> build(Path templatesFolder, Path outFolder, String title)
      throws HopException {
    List<String> problems = new ArrayList<>();
    List<TemplatePackage> packages = new ArrayList<>();
    try (var children = Files.list(templatesFolder)) {
      for (Path folder : children.sorted().toList()) {
        if (!Files.exists(folder.resolve(TemplateDescriptor.FILENAME))) {
          continue;
        }
        TemplatePackage templatePackage =
            TemplatePackage.fromFolder(HopVfs.getFileObject(folder.toString()));
        TemplateValidator.Result result = TemplateValidator.validate(templatePackage);
        for (String error : result.getErrors()) {
          problems.add("ERROR " + folder.getFileName() + ": " + error);
        }
        for (String warning : result.getWarnings()) {
          problems.add("WARNING " + folder.getFileName() + ": " + warning);
        }
        packages.add(templatePackage);
      }
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to read " + templatesFolder, e);
    }
    if (problems.stream().anyMatch(p -> p.startsWith("ERROR"))) {
      return problems;
    }
    try {
      Files.createDirectories(outFolder);
      Path catalogFile = outFolder.resolve(TemplateCatalog.FILENAME);
      TemplateCatalog catalog =
          Files.exists(catalogFile)
              ? TemplateYaml.readCatalog(
                  Files.readString(catalogFile, StandardCharsets.UTF_8), catalogFile.toString())
              : new TemplateCatalog();
      if (title != null) {
        catalog.setTitle(title);
      }
      for (TemplatePackage templatePackage : packages) {
        TemplateDescriptor descriptor = templatePackage.getDescriptor();
        Path zip = outFolder.resolve(archiveName(descriptor));
        pack(templatePackage, zip);
        catalog
            .getTemplates()
            .removeIf(
                e ->
                    descriptor.getId().equals(e.getId())
                        && descriptor.getVersion().equals(e.getVersion()));
        catalog.getTemplates().add(entry(descriptor, zip));
      }
      catalog
          .getTemplates()
          .sort(
              Comparator.comparing(CatalogEntry::getId)
                  .thenComparing((a, b) -> HopVersions.compare(b.getVersion(), a.getVersion())));
      Files.writeString(catalogFile, TemplateYaml.write(catalog), StandardCharsets.UTF_8);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to write the catalog in " + outFolder, e);
    }
    return problems;
  }

  static CatalogEntry entry(TemplateDescriptor descriptor, Path zip) throws Exception {
    CatalogEntry entry = new CatalogEntry();
    entry.setId(descriptor.getId());
    entry.setVersion(descriptor.getVersion());
    entry.setType(descriptor.getType());
    entry.setTitle(descriptor.getTitle());
    entry.setDescription(descriptor.getDescription());
    entry.setLicence(descriptor.getLicence());
    entry.setTags(descriptor.getTags());
    entry.setHop(descriptor.getHop());
    entry.setEula(descriptor.getEula());
    entry.setArchive(zip.getFileName().toString());
    entry.setSha256(TemplateCatalogs.sha256(zip));
    entry.setSize(Files.size(zip));
    return entry;
  }

  private static Path localPath(FileObject folder) throws HopException {
    if (!"file".equals(folder.getName().getScheme())) {
      throw new HopException("Templates are packaged from a local folder: " + folder.getName());
    }
    return Path.of(folder.getName().getPath());
  }
}
