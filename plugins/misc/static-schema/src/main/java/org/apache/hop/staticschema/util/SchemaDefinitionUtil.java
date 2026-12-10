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

package org.apache.hop.staticschema.util;

import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.datacatalog.IDeclaresDatasetFields;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.staticschema.metadata.SchemaDefinition;

public class SchemaDefinitionUtil {

  private static final Class<?> PKG = SchemaDefinitionUtil.class;

  public SchemaDefinition loadSchemaDefinition(
      IHopMetadataProvider metadataProvider, String schemaDefinitionName)
      throws HopTransformException {
    if (StringUtils.isEmpty(schemaDefinitionName)) {
      throw new HopTransformException("No schema definition name provided");
    }
    SchemaDefinition schemaDefinition;
    try {
      IHopMetadataSerializer<SchemaDefinition> serializer =
          metadataProvider.getSerializer(SchemaDefinition.class);
      schemaDefinition = serializer.load(schemaDefinitionName);
    } catch (Exception e) {
      throw new HopTransformException(
          "Unable to schema definition '" + schemaDefinitionName + "' from the metadata", e);
    }
    if (schemaDefinition == null) {
      throw new HopTransformException(
          "Unable to find schema definition '" + schemaDefinitionName + "' in the metadata");
    }

    try {
      schemaDefinition.validate();
    } catch (Exception e) {
      throw new HopTransformException(
          "There was an error validating file definition " + schemaDefinition.getName(), e);
    }

    return schemaDefinition;
  }

  /**
   * The fields a schema definition declares.
   *
   * @param definitionName the name of the schema definition, with variables resolved
   * @throws HopException when the schema definition can't be loaded or declares no fields
   */
  public static IRowMeta declaredFields(
      IHopMetadataProvider metadataProvider, String definitionName) throws HopException {
    IRowMeta declared =
        new SchemaDefinitionUtil()
            .loadSchemaDefinition(metadataProvider, definitionName)
            .getRowMeta();
    if (declared.isEmpty()) {
      throw new HopException(
          BaseMessages.getString(PKG, "SchemaDefinitionUtil.Error.NoFields", definitionName));
    }
    return declared;
  }

  /**
   * The fields of a schema definition, for the check against a data catalog: the whole layout of
   * the table a transform reads or writes.
   *
   * @param definitionName the name of the schema definition, with variables resolved
   * @param read true for a transform that reads the table, false for one that writes it
   * @return the fields, or null when the schema definition can't be loaded or has no fields: the
   *     transform's own check reports that
   */
  public static IDeclaresDatasetFields.DeclaredFields declaredFields(
      IHopMetadataProvider metadataProvider, String definitionName, boolean read) {
    if (metadataProvider == null || StringUtils.isBlank(definitionName)) {
      return null;
    }
    try {
      return new IDeclaresDatasetFields.DeclaredFields(
          read, declaredFields(metadataProvider, definitionName));
    } catch (Exception e) {
      return null;
    }
  }

  /**
   * Reads the columns of the database table a schema definition describes.
   *
   * @throws HopException when the schema definition has no connection or table, the connection is
   *     not in the project, or the table does not exist
   */
  public static IRowMeta readTableFields(
      ILoggingObject parent,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      SchemaDefinition schemaDefinition)
      throws HopException {
    String definitionName = schemaDefinition.getName();
    String connectionName = variables.resolve(schemaDefinition.getConnection());
    if (StringUtils.isBlank(connectionName)) {
      throw new HopException(
          BaseMessages.getString(PKG, "SchemaDefinitionUtil.Error.NoConnection", definitionName));
    }
    String tableName = variables.resolve(schemaDefinition.getTableName());
    if (StringUtils.isBlank(tableName)) {
      throw new HopException(
          BaseMessages.getString(PKG, "SchemaDefinitionUtil.Error.NoTable", definitionName));
    }
    String schemaName = variables.resolve(schemaDefinition.getSchemaName());
    DatabaseMeta databaseMeta = DatabaseMeta.loadDatabase(metadataProvider, connectionName);
    if (databaseMeta == null) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "SchemaDefinitionUtil.Error.MissingConnection", definitionName, connectionName));
    }
    try (Database db = new Database(parent, variables, databaseMeta)) {
      db.connect();
      if (!db.checkTableExists(schemaName, tableName)) {
        throw new HopException(
            BaseMessages.getString(
                PKG,
                "SchemaDefinitionUtil.Error.TableNotFound",
                databaseMeta.getQuotedSchemaTableCombination(variables, schemaName, tableName)));
      }
      return db.getTableFieldsMeta(schemaName, tableName);
    }
  }
}
