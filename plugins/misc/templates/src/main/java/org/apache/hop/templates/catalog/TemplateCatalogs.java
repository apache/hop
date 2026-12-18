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

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.config.TemplateCatalogSource;
import org.apache.hop.templates.config.TemplatesConfig;
import org.apache.hop.templates.engine.HopVersions;
import org.apache.hop.templates.engine.TemplateLocations;
import org.apache.hop.templates.engine.TemplatePackage;
import org.apache.hop.templates.engine.TemplateZip;
import org.apache.hop.templates.model.CatalogEntry;
import org.apache.hop.templates.model.TemplateCatalog;
import org.apache.hop.templates.model.TemplateDescriptor;
import org.apache.hop.templates.model.TemplateYaml;

/** The catalogs Hop reads: the samples that ship with Hop, then the catalogs in hop-config.json. */
public class TemplateCatalogs {

  /** The id of the catalog of samples that ships with Hop. */
  public static final String SAMPLES_ID = "samples";

  /** Overrides where the samples are, for tests and unusual installs. */
  public static final String VARIABLE_SAMPLES_FOLDER = "HOP_TEMPLATES_SAMPLES_FOLDER";

  /** The folder, inside the samples, that holds their template descriptors. */
  public static final String SAMPLES_TEMPLATES_FOLDER = ".templates";

  /** The suffix of a sample's template descriptor. */
  public static final String SAMPLES_DESCRIPTOR_SUFFIX = ".template.yaml";

  private final ILogChannel log;
  private final IVariables variables;

  public TemplateCatalogs(ILogChannel log, IVariables variables) {
    this.log = log;
    this.variables = variables;
  }

  /** The samples folder of this Hop installation. */
  public String samplesFolder() {
    String configured = variables.getVariable(VARIABLE_SAMPLES_FOLDER);
    if (StringUtils.isBlank(configured)) {
      configured = System.getProperty(VARIABLE_SAMPLES_FOLDER);
    }
    if (StringUtils.isNotBlank(configured)) {
      return variables.resolve(configured);
    }
    return System.getProperty("user.dir")
        + Const.FILE_SEPARATOR
        + "config"
        + Const.FILE_SEPARATOR
        + "projects"
        + Const.FILE_SEPARATOR
        + "samples";
  }

  /** The samples catalog first, then each enabled catalog of the configuration. */
  public List<CatalogListing> load(TemplatesConfig config) {
    List<CatalogListing> listings = new ArrayList<>();
    listings.add(loadSamples());
    for (TemplateCatalogSource source : config.getCatalogs()) {
      if (source.isEnabled()) {
        listings.add(load(source));
      }
    }
    return listings;
  }

  /**
   * The samples catalog, put together from the descriptors in {@code samples/.templates}. A plugin
   * installed later brings its own descriptors there, together with its samples.
   */
  public CatalogListing loadSamples() {
    String folder = samplesFolder();
    TemplateCatalogSource source = new TemplateCatalogSource(SAMPLES_ID, folder);
    source.setName("Apache Hop samples");
    TemplateCatalog catalog = new TemplateCatalog();
    catalog.setTitle("Apache Hop samples");
    try {
      FileObject templatesFolder =
          HopVfs.getFileObject(folder).resolveFile(SAMPLES_TEMPLATES_FOLDER);
      if (templatesFolder.exists() && templatesFolder.isFolder()) {
        for (FileObject file : templatesFolder.getChildren()) {
          String name = file.getName().getBaseName();
          if (!file.isFile() || !name.endsWith(SAMPLES_DESCRIPTOR_SUFFIX)) {
            continue;
          }
          try {
            catalog.getTemplates().add(toEntry(TemplatePackage.read(file), file));
          } catch (HopException e) {
            log.logError("Skipping sample template " + name + ": " + e.getMessage());
          }
        }
      }
      catalog.getTemplates().sort(Comparator.comparing(CatalogEntry::getId));
      return new CatalogListing(source, folder, catalog, null);
    } catch (Exception e) {
      return new CatalogListing(
          source, folder, null, "Unable to read the samples: " + e.getMessage());
    }
  }

  private static CatalogEntry toEntry(TemplateDescriptor descriptor, FileObject file) {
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
    entry.setDescriptor(SAMPLES_TEMPLATES_FOLDER + "/" + file.getName().getBaseName());
    return entry;
  }

  /** Read one configured catalog. A catalog that cannot be read is listed with the reason. */
  public CatalogListing load(TemplateCatalogSource source) {
    try {
      String location = TemplateLocations.catalogFile(variables.resolve(source.getUrl()));
      byte[] bytes =
          TemplateLocations.readBytes(
              location, source, location, TemplateLocations.MAX_CATALOG_BYTES);
      TemplateCatalog catalog = TemplateYaml.readCatalog(new ByteArrayInputStream(bytes), location);
      return new CatalogListing(source, location, catalog, null);
    } catch (HopException e) {
      return new CatalogListing(source, source.getUrl(), null, e.getMessage());
    }
  }

  /** Every version of every template in the listings. */
  public static List<AvailableTemplate> all(List<CatalogListing> listings) {
    List<AvailableTemplate> all = new ArrayList<>();
    for (CatalogListing listing : listings) {
      if (listing.getCatalog() == null) {
        continue;
      }
      for (CatalogEntry entry : listing.getCatalog().getTemplates()) {
        if (StringUtils.isNotBlank(entry.getId())) {
          all.add(new AvailableTemplate(listing, entry));
        }
      }
    }
    return all;
  }

  /**
   * The newest version of each template that fits {@code hopVersion}, one per catalog and id, in
   * catalog order.
   */
  public static List<AvailableTemplate> newest(List<CatalogListing> listings, String hopVersion) {
    List<AvailableTemplate> newest = new ArrayList<>();
    for (AvailableTemplate candidate : all(listings)) {
      if (!HopVersions.fits(hopVersion, candidate.getEntry().getHop())) {
        continue;
      }
      Optional<AvailableTemplate> current =
          newest.stream()
              .filter(t -> t.getListing() == candidate.getListing())
              .filter(t -> t.getEntry().getId().equals(candidate.getEntry().getId()))
              .findFirst();
      if (current.isEmpty()) {
        newest.add(candidate);
      } else if (HopVersions.compare(
              candidate.getEntry().getVersion(), current.get().getEntry().getVersion())
          > 0) {
        newest.set(newest.indexOf(current.get()), candidate);
      }
    }
    return newest;
  }

  /**
   * Find a template by id, in one catalog or all of them, in a given version or the newest that
   * fits this Hop.
   */
  public static AvailableTemplate find(
      List<CatalogListing> listings, String id, String catalogId, String version, String hopVersion)
      throws HopException {
    List<AvailableTemplate> matches = new ArrayList<>();
    for (AvailableTemplate candidate :
        StringUtils.isBlank(version) ? newest(listings, hopVersion) : all(listings)) {
      if (!candidate.getEntry().getId().equals(id)) {
        continue;
      }
      if (StringUtils.isNotBlank(catalogId)
          && !candidate.getCatalogId().equalsIgnoreCase(catalogId)) {
        continue;
      }
      if (StringUtils.isNotBlank(version) && !version.equals(candidate.getEntry().getVersion())) {
        continue;
      }
      matches.add(candidate);
    }
    if (matches.isEmpty()) {
      boolean listed =
          all(listings).stream()
              .anyMatch(
                  t ->
                      t.getEntry().getId().equals(id)
                          && (StringUtils.isBlank(catalogId)
                              || t.getCatalogId().equalsIgnoreCase(catalogId)));
      String what =
          "template '"
              + id
              + "'"
              + (StringUtils.isBlank(version) ? "" : " version " + version)
              + (StringUtils.isBlank(catalogId) ? " in the catalogs" : " in catalog " + catalogId);
      throw new HopException(
          listed && StringUtils.isBlank(version)
              ? "No version of " + what + " works with Hop " + hopVersion
              : "No " + what);
    }
    if (matches.size() > 1) {
      List<String> catalogs = matches.stream().map(AvailableTemplate::getCatalogId).toList();
      throw new HopException(
          "Template '" + id + "' is in several catalogs; choose one of " + catalogs);
    }
    return matches.get(0);
  }

  /**
   * Get a template ready to plan: a sample or local folder is read where it is, an archive is
   * downloaded into {@code workFolder}, checked against its sha256 and unzipped there.
   */
  public TemplatePackage fetch(AvailableTemplate template, Path workFolder) throws HopException {
    CatalogEntry entry = template.getEntry();
    CatalogListing listing = template.getListing();
    String location = listing.getLocation();
    if (StringUtils.isNotBlank(entry.getDescriptor())) {
      if (TemplateLocations.isRemote(location)) {
        throw new HopException(
            "Template '" + entry.getId() + "': a remote catalog must point at an archive");
      }
      String descriptor = TemplateLocations.resolve(location, entry.getDescriptor());
      try {
        FileObject file = HopVfs.getFileObject(descriptor);
        if (TemplateDescriptor.FILENAME.equals(file.getName().getBaseName())) {
          return TemplatePackage.fromFolder(file.getParent());
        }
        return TemplatePackage.fromDescriptor(file, file.getParent().getParent());
      } catch (HopException e) {
        throw e;
      } catch (Exception e) {
        throw new HopException("Unable to read template " + descriptor, e);
      }
    }
    if (StringUtils.isBlank(entry.getArchive())) {
      throw new HopException("Template '" + entry.getId() + "' has no archive in its catalog");
    }
    if (StringUtils.isBlank(entry.getSha256()) || !entry.getSha256().matches("(?i)[0-9a-f]{64}")) {
      throw new HopException(
          "Template '" + entry.getId() + "' has no valid sha256 in its catalog, so it is not used");
    }
    String archive = TemplateLocations.resolve(location, entry.getArchive());
    try {
      Files.createDirectories(workFolder);
      Path zip = workFolder.resolve("template.zip");
      TemplateLocations.download(
          archive, listing.getSource(), location, zip, TemplateLocations.MAX_ARCHIVE_BYTES);
      String actual = sha256(zip);
      if (!actual.equalsIgnoreCase(entry.getSha256())) {
        throw new HopException(
            "The archive of template '"
                + entry.getId()
                + "' does not match the sha256 in its catalog; it is not used");
      }
      Path unpacked = workFolder.resolve("template");
      TemplateZip.unzip(zip, unpacked);
      return TemplatePackage.fromFolder(HopVfs.getFileObject(templateRoot(unpacked).toString()));
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to get template '" + entry.getId() + "'", e);
    }
  }

  /** The folder with template.yaml: the archive root, or its only folder. */
  static Path templateRoot(Path unpacked) throws Exception {
    if (Files.exists(unpacked.resolve(TemplateDescriptor.FILENAME))) {
      return unpacked;
    }
    try (var children = Files.list(unpacked)) {
      List<Path> folders = children.filter(Files::isDirectory).toList();
      if (folders.size() == 1
          && Files.exists(folders.get(0).resolve(TemplateDescriptor.FILENAME))) {
        return folders.get(0);
      }
    }
    throw new HopException("The archive has no " + TemplateDescriptor.FILENAME);
  }

  public static String sha256(Path file) throws Exception {
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    try (var in = Files.newInputStream(file)) {
      byte[] buffer = new byte[64 * 1024];
      int read;
      while ((read = in.read(buffer)) >= 0) {
        digest.update(buffer, 0, read);
      }
    }
    return HexFormat.of().formatHex(digest.digest()).toLowerCase(Locale.ROOT);
  }
}
