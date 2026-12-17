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

package org.apache.hop.templates.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.nodes.Tag;
import org.yaml.snakeyaml.representer.Representer;
import org.yaml.snakeyaml.resolver.Resolver;

/** Reads and writes template descriptors and catalogs as YAML. */
public final class TemplateYaml {

  /** Catalogs and descriptors are small: anything larger is not one. */
  static final int MAX_CODE_POINTS = 5 * 1024 * 1024;

  private TemplateYaml() {}

  public static TemplateDescriptor readDescriptor(InputStream in, String source)
      throws HopException {
    TemplateDescriptor descriptor = read(in, source, TemplateDescriptor.class);
    if (!TemplateDescriptor.KIND.equals(descriptor.getKind())) {
      throw new HopException(
          source + " is not a template descriptor: kind must be '" + TemplateDescriptor.KIND + "'");
    }
    return descriptor;
  }

  public static TemplateCatalog readCatalog(InputStream in, String source) throws HopException {
    TemplateCatalog catalog = read(in, source, TemplateCatalog.class);
    if (!TemplateCatalog.KIND.equals(catalog.getKind())) {
      throw new HopException(
          source + " is not a template catalog: kind must be '" + TemplateCatalog.KIND + "'");
    }
    return catalog;
  }

  public static TemplateDescriptor readDescriptor(String yaml, String source) throws HopException {
    return readDescriptor(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)), source);
  }

  public static TemplateCatalog readCatalog(String yaml, String source) throws HopException {
    return readCatalog(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)), source);
  }

  private static <T> T read(InputStream in, String source, Class<T> type) throws HopException {
    try {
      LoaderOptions options = new LoaderOptions();
      options.setCodePointLimit(MAX_CODE_POINTS);
      options.setAllowDuplicateKeys(false);
      Object loaded =
          new Yaml(
                  new SafeConstructor(options),
                  new Representer(new DumperOptions()),
                  new DumperOptions(),
                  options,
                  new TextScalars())
              .load(in);
      if (!(loaded instanceof Map)) {
        throw new HopException(source + " must be a YAML mapping");
      }
      return HopJson.newMapper().convertValue(loaded, type);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to read " + source + ": " + e.getMessage(), e);
    }
  }

  /**
   * Only booleans and nulls are recognised in plain scalars; numbers and dates stay text. Otherwise
   * {@code version: 1.10} would be read as the number 1.1, and a version or id would silently
   * change.
   */
  private static final class TextScalars extends Resolver {
    @Override
    protected void addImplicitResolvers() {
      addImplicitResolver(Tag.BOOL, BOOL, "yYnNtTfFoO");
      addImplicitResolver(Tag.NULL, NULL, "~nN\0");
      addImplicitResolver(Tag.NULL, EMPTY, null);
    }
  }

  /** YAML for a catalog or descriptor; empty and default-less fields are left out. */
  public static String write(Object value) throws HopException {
    try {
      ObjectMapper mapper = HopJson.newMapper();
      mapper.setSerializationInclusion(JsonInclude.Include.NON_EMPTY);
      Object tree = mapper.convertValue(value, Map.class);
      DumperOptions options = new DumperOptions();
      options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
      options.setIndent(2);
      options.setIndicatorIndent(0);
      options.setPrettyFlow(true);
      return new Yaml(options).dump(tree);
    } catch (Exception e) {
      throw new HopException("Unable to write YAML", e);
    }
  }
}
