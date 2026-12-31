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

package org.apache.hop.pipeline.transforms.dimensionlookup;

import static org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.DimensionUpdateType.INSERT;
import static org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.DimensionUpdateType.PUNCH_THROUGH;
import static org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.StartDateAlternative.COLUMN_VALUE;
import static org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.StartDateAlternative.NONE;
import static org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.StartDateAlternative.NULL;
import static org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.StartDateAlternative.SYSTEM_DATE;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.hash.ByteArrayHashMap;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.DLField;
import org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.DLFields;
import org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.DLKey;
import org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.DimensionUpdateType;
import org.apache.hop.pipeline.transforms.dimensionlookup.DimensionLookupMeta.TechnicalKeyCreationMethod;

/** Manages a slowly changing dimension (lookup or update) */
public class DimensionLookup extends BaseTransform<DimensionLookupMeta, DimensionLookupData> {

  private static final Class<?> PKG = DimensionLookupMeta.class;
  public static final String CONST_DIMENSION_LOOKUP_EXCEPTION_KEY_FIELD_NOT_FOUND =
      "DimensionLookup.Exception.KeyFieldNotFound";
  public static final String CONST_UPDATE = "UPDATE ";
  public static final String CONST_AND = "AND   ";
  public static final String CONST_WHERE = " WHERE ";

  int[] columnLookupArray = null;

  /** Describes the lookup date for the conversion to the cache's date-from type */
  private final IValueMeta lookupDateMeta = new ValueMetaDate("lookupDate");

  public DimensionLookup(
      TransformMeta transformMeta,
      DimensionLookupMeta meta,
      DimensionLookupData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] r = getRow();
    if (r == null) {
      // No more input is to be expected.
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      try {
        data.schemaTable =
            data.databaseMeta.getQuotedSchemaTableCombination(
                this, data.realSchemaName, data.realTableName);

        data.inputRowMeta = getInputRowMeta().clone();
        data.outputRowMeta = getInputRowMeta().clone();
        meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

        DLFields f = meta.getFields();

        validateFieldsAndMetadata(f);

        // Get the fields that need conversion to normal storage...
        // Modify the storage type of the input data...
        //
        data.lazyList = new ArrayList<>();
        for (int i = 0; i < data.inputRowMeta.size(); i++) {
          IValueMeta valueMeta = data.inputRowMeta.getValueMeta(i);
          if (valueMeta.isStorageBinaryString()) {
            data.lazyList.add(i);
            valueMeta.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
          }
        }

        // The start date value column (if applicable)
        //
        data.startDateFieldIndex = -1;
        if (data.startDateAlternative == COLUMN_VALUE) {
          data.startDateFieldIndex = data.inputRowMeta.indexOfValue(meta.getStartDateFieldName());
          if (data.startDateFieldIndex < 0) {
            throw new HopTransformException(
                BaseMessages.getString(
                    PKG,
                    "DimensionLookup.Exception.StartDateValueColumnNotFound",
                    meta.getStartDateFieldName()));
          }
        }

        // Lookup values
        data.keynrs = new int[f.getKeys().size()];
        for (int i = 0; i < data.keynrs.length; i++) {
          DLKey key = f.getKeys().get(i);

          data.keynrs[i] = data.inputRowMeta.indexOfValue(key.getName());
          if (data.keynrs[i] < 0) { // couldn't find field!
            throw new HopTransformException(
                BaseMessages.getString(
                    PKG, CONST_DIMENSION_LOOKUP_EXCEPTION_KEY_FIELD_NOT_FOUND, key.getName()));
          }
        }

        // Return values
        data.fieldnrs = new int[f.getFields().size()];
        for (int i = 0; i < data.fieldnrs.length; i++) {
          DLField field = f.getFields().get(i);
          if (isLookupOrUpdateTypeWithArgument(meta.isUpdate(), field)) {
            data.fieldnrs[i] = data.outputRowMeta.indexOfValue(field.getName());
            if (data.fieldnrs[i] < 0) {
              throw new HopTransformException(
                  BaseMessages.getString(
                      PKG, CONST_DIMENSION_LOOKUP_EXCEPTION_KEY_FIELD_NOT_FOUND, field.getName()));
            }
          } else {
            data.fieldnrs[i] = -1;
          }
        }

        if (!meta.isUpdate() && meta.isPreloadingCache()) {
          preloadCache();
        } else {
          // Caching...
          //
          if (data.cacheKeyRowMeta == null) {
            // KEY : the natural key(s)
            //
            data.cacheKeyRowMeta = new RowMeta();
            for (int i = 0; i < data.keynrs.length; i++) {
              IValueMeta key = data.inputRowMeta.getValueMeta(data.keynrs[i]);
              data.cacheKeyRowMeta.addValueMeta(key.clone());
            }

            data.cache =
                new ByteArrayHashMap(
                    meta.getCacheSize() > 0 ? meta.getCacheSize() : 5000, data.cacheKeyRowMeta);
          }
        }

        if (StringUtils.isNotEmpty(f.getDate().getName())) {
          data.datefieldnr = data.inputRowMeta.indexOfValue(f.getDate().getName());
        } else {
          data.datefieldnr = -1;
        }

        // Initialize the start date value in case we don't have one in the input rows
        //
        data.valueDateNow = determineDimensionUpdatedDate(r);

        if (meta.getFields().getReturns().getCreationMethod() == TechnicalKeyCreationMethod.FIELD) {
          String tkSourceField = resolve(meta.getTkSourceField());
          data.tkFieldIndex = getInputRowMeta().indexOfValue(tkSourceField);
        }

        data.tkFieldType =
            meta.buildTkValueMeta(
                getInputRowMeta(), meta.getFields().getReturns().getKeyField(), this);

        data.notFoundTk =
            determineNotFoundTk(
                data.tkFieldType,
                meta.getFields().getReturns().getCreationMethod(),
                data.databaseMeta);

        if (getCopy() == 0) {
          checkDimZero();
        }

        setDimLookup(data.outputRowMeta);
      } catch (HopException e) {
        logError(
            BaseMessages.getString(
                PKG, "DimensionLookup.Log.TransformCanNotContinueForErrors", e.getMessage()),
            e);
        setErrors(1);
        stopAll();
        setOutputDone();
        return false;
      }
    }

    // convert row to normal storage...
    //
    for (int lazyFieldIndex : data.lazyList) {
      IValueMeta valueMeta = getInputRowMeta().getValueMeta(lazyFieldIndex);
      r[lazyFieldIndex] = valueMeta.convertToNormalStorageType(r[lazyFieldIndex]);
    }

    try {
      Object[] outputRow;
      if (data.useSavepoints) {
        outputRow = data.db.runInSavepoint(() -> lookupValues(data.inputRowMeta, r));
        commitEveryCommitSize();
      } else {
        outputRow = lookupValues(data.inputRowMeta, r); // add new values to the row in rowset[0].
      }
      putRow(data.outputRowMeta, outputRow); // copy row to output rowset(s)

      if (checkFeedback(getLinesRead()) && isBasic()) {
        logBasic(BaseMessages.getString(PKG, "DimensionLookup.Log.LineNumber") + getLinesRead());
      }
    } catch (HopException e) {
      String errorMessage;
      if (getTransformMeta().isDoingErrorHandling()) {
        if (data.useSavepoints) {
          forgetUndoneRow();
        }
        // Simply add this row to the error row
        putError(getInputRowMeta(), r, 1, e.toString(), null, "ISU001");
      } else {
        logError(
            BaseMessages.getString(
                PKG, "DimensionLookup.Log.TransformCanNotContinueForErrors", e.getMessage()));
        if (!(e instanceof HopTransformException)) {
          logError(Const.getStackTracker(e));
        }
        setErrors(1);
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }
    }

    return true;
  }

  public boolean isLookupOrUpdateTypeWithArgument(final boolean update, final DLField field)
      throws HopTransformException {
    // Lookup
    if (!update) {
      return true;
    }

    // Update type field
    DimensionUpdateType updateType = field.getUpdateType();
    if (updateType == null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "DimensionLookup.Exception.MissingUpdateTypeField", field.getName()));
    }
    return updateType.isWithArgument();
  }

  private Date determineDimensionUpdatedDate(Object[] row) throws HopException {
    if (data.datefieldnr < 0) {
      return getPipeline().getExecutionStartDate(); // start of pipeline...
    } else {
      Date rtn = data.inputRowMeta.getDate(row, data.datefieldnr); // Date field in the input row
      if (rtn != null) {
        return rtn;
      } else {
        String inputRowMetaStringMeta;
        try {
          inputRowMetaStringMeta = data.inputRowMeta.toStringMeta();
        } catch (Exception ex) {
          inputRowMetaStringMeta = "No row input meta";
        }
        throw new HopTransformException(
            BaseMessages.getString(
                PKG, "DimensionLookup.Exception.NullDimensionUpdatedDate", inputRowMetaStringMeta));
      }
    }
  }

  public static Object determineNotFoundTk(
      IValueMeta tkValueType,
      TechnicalKeyCreationMethod creationMethod,
      DatabaseMeta databaseMeta) {

    if (creationMethod == null) {
      return null;
    }
    return switch (creationMethod) {
      case AUTO_INCREMENT, TABLE_MAXIMUM, SEQUENCE ->
          (long)
              databaseMeta.getNotFoundTK(
                  creationMethod == TechnicalKeyCreationMethod.AUTO_INCREMENT);
      case UUID -> "00000000-0000-0000-0000-000000000000";
      case FIELD -> determineFieldNotFoundTk(tkValueType);
    };
  }

  public static Object determineFieldNotFoundTk(IValueMeta tkFieldType) {
    if (tkFieldType != null) {
      switch (tkFieldType.getType()) {
        case IValueMeta.TYPE_INTEGER:
          return 0;
        case IValueMeta.TYPE_BINARY:
          if (tkFieldType.getLength() > 0) {
            byte[] zeroes = new byte[tkFieldType.getLength()];
            IntStream.range(0, zeroes.length).forEach(i -> zeroes[i] = (byte) 0);
            return zeroes;
          }
          return new byte[] {(byte) 0};
        case IValueMeta.TYPE_STRING:
          return "?";
        default:
          break;
      }
    }
    return null;
  }

  /**
   * Preload the cache by reading the whole dimension table from disk...
   *
   * @throws HopException in case there is a database or cache problem.
   */
  private void preloadCache() throws HopException {
    try {

      DLFields f = meta.getFields();

      // Retrieve: tk, version, from, to, natural keys, retrieval fields.
      // Store these rows in the cache.
      //
      StringBuilder sql = new StringBuilder();

      sql.append("SELECT ").append(data.databaseMeta.quoteField(f.getReturns().getKeyField()));

      // Add the natural key field in the table.
      //
      for (DLKey key : f.getKeys()) {
        sql.append(", ").append(data.databaseMeta.quoteField(key.getLookup()));
      }

      // Add the extra fields to retrieve.
      //
      for (DLField field : f.getFields()) {
        sql.append(", ").append(data.databaseMeta.quoteField(field.getLookup()));
      }

      // Add the date range fields
      //
      sql.append(", ").append(data.databaseMeta.quoteField(f.getDate().getFrom()));
      sql.append(", ").append(data.databaseMeta.quoteField(f.getDate().getTo()));

      sql.append(" FROM ").append(data.schemaTable);

      if (isDetailed()) {
        logDetailed(
            "Pre-loading cache by reading from database with: " + Const.CR + sql + Const.CR);
      }

      List<Object[]> rows = data.db.getRows(sql.toString(), -1);
      IRowMeta rowMeta = data.db.getReturnRowMeta();

      data.preloadKeyIndexes = new int[f.getKeys().size()];
      for (int i = 0; i < data.preloadKeyIndexes.length; i++) {
        DLKey key = f.getKeys().get(i);
        // The field in the table:
        data.preloadKeyIndexes[i] = rowMeta.indexOfValue(key.getLookup());
        if (data.preloadKeyIndexes[i] < 0) {
          throw new HopTransformException(
              BaseMessages.getString(
                  PKG,
                  "DimensionLookup.Exception.LookupKeyFieldNotFound",
                  key.getLookup(),
                  data.schemaTable));
        }
      }
      data.preloadFromDateIndex = rowMeta.indexOfValue(f.getDate().getFrom());
      if (data.preloadFromDateIndex < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "DimensionLookup.Exception.StartDateFromFieldNotFound",
                f.getDate().getFrom(),
                data.schemaTable));
      }
      data.preloadToDateIndex = rowMeta.indexOfValue(f.getDate().getTo());
      if (data.preloadToDateIndex < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "DimensionLookup.Exception.StartDateToFieldNotFound",
                f.getDate().getTo(),
                data.schemaTable));
      }

      if (meta.isIgnoreZeroLengthValidity()) {
        int originalSize = rows.size();
        rows =
            DimensionCache.excludeZeroLengthValidityRows(
                rowMeta, rows, data.preloadFromDateIndex, data.preloadToDateIndex);
        int skipped = originalSize - rows.size();
        if (skipped > 0 && isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG, "DimensionLookup.Log.SkippedZeroLengthValidityRows", skipped));
        }
        if (rows.isEmpty()) {
          logBasic(BaseMessages.getString(PKG, "DimensionLookup.Log.EmptyPreloadCacheAfterFilter"));
        }
      }

      data.preloadCache =
          new DimensionCache(
              rowMeta, data.preloadKeyIndexes, data.preloadFromDateIndex, data.preloadToDateIndex);
      data.preloadCache.setRowCache(rows);
      data.preloadCache.validateRowsForSort(data.schemaTable);

      if (isDetailed()) {
        logDetailed("Sorting the cache rows...");
      }
      data.preloadCache.sortRows();
      if (isDetailed()) {
        logDetailed("Sorting of cached rows finished.");
      }
      // Look the natural key up in a hash index instead of binary-searching all rows.
      //
      boolean indexed = data.preloadCache.buildIndex();
      if (isDetailed()) {
        logDetailed(
            indexed
                ? "Indexed the cached rows by natural key."
                : "The natural key cannot be indexed, the cached rows are binary-searched.");
      }

      // Also see what indexes to take to populate the lookup row...
      // We only ever compare indexes and the lookup date in the cache, the rest is not needed...
      //
      data.preloadIndexes = new ArrayList<>();
      for (int i = 0; i < f.getKeys().size(); i++) {
        DLKey key = f.getKeys().get(i);
        int index = data.inputRowMeta.indexOfValue(key.getName());
        if (index < 0) {
          // Just to be safe...
          //
          throw new HopTransformException(
              BaseMessages.getString(
                  PKG, CONST_DIMENSION_LOOKUP_EXCEPTION_KEY_FIELD_NOT_FOUND, key.getName()));
        }
        data.preloadIndexes.add(index);
      }

      // This is all for now...
    } catch (HopTransformException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Error encountered during cache pre-load", e);
    }
  }

  /**
   * A technical key described the way the lookup's own row metadata describes it.
   *
   * <p>That metadata comes from the key column, so it says what a SELECT reads back: a
   * numeric(38,0) key reads back as a BigNumber. A generated key is a Long whatever the column is,
   * whether it came from a sequence, from the table maximum, or from the driver's generated keys,
   * so the two disagree the moment a row is inserted. Everything downstream of the insert reads the
   * row through this metadata, the cache included, because it serialises with a clone of it. Issue
   * #8130.
   */
  private Object asLookupType(Object technicalKey) throws HopValueException {
    if (data.returnRowMeta == null || data.returnRowMeta.isEmpty()) {
      return technicalKey;
    }
    return asType(data.returnRowMeta.getValueMeta(0), technicalKey);
  }

  /**
   * A value described the way the given metadata describes it.
   *
   * <p>How the value is read is decided by what it actually is, not by what any row metadata
   * claims. That is the point: the disagreement between the two is exactly what this repairs, so
   * taking either side's word for it would reintroduce the fault.
   *
   * <p>Static and package private so the conversion can be tested on its own: this is the part that
   * used to throw, and it should not take a database to find that out again.
   */
  static Object asType(IValueMeta targetMeta, Object value) throws HopValueException {
    if (value == null || targetMeta == null || isNativeValueOf(targetMeta.getType(), value)) {
      return value;
    }
    IValueMeta actualMeta = ValueMetaFactory.guessValueMetaInterface(value);
    if (actualMeta == null || actualMeta.getType() == targetMeta.getType()) {
      return value;
    }
    return targetMeta.convertData(actualMeta, value);
  }

  /**
   * Whether the value already is what the type stores, decided by what the value is. It runs for
   * every row, so it creates no value metadata: that is expensive to construct.
   */
  private static boolean isNativeValueOf(int type, Object value) {
    return switch (type) {
      case IValueMeta.TYPE_INTEGER -> value instanceof Long;
      case IValueMeta.TYPE_BIGNUMBER -> value instanceof BigDecimal;
      case IValueMeta.TYPE_STRING -> value instanceof String;
      case IValueMeta.TYPE_NUMBER -> value instanceof Double;
      case IValueMeta.TYPE_BINARY -> value instanceof byte[];
      default -> false;
    };
  }

  /**
   * The row to look up in the pre-load cache: the natural key converted to the types of the
   * dimension table's key columns, and the lookup date on the date-from index, converted to the
   * date-from column's type. The cache compares (and indexes) keys in the table's types, so the
   * stream's key is converted once here, whatever type the stream carries it as.
   */
  static Object[] assemblePreloadLookupRow(
      IRowMeta rowMeta,
      Object[] row,
      List<Integer> preloadIndexes,
      DimensionCache preloadCache,
      IValueMeta lookupDateMeta,
      Date valueDate)
      throws HopValueException {
    IRowMeta preloadRowMeta = preloadCache.getRowMeta();
    Object[] lookupRow = new Object[preloadRowMeta.size()];
    int[] keyIndexes = preloadCache.getKeyIndexes();
    for (int i = 0; i < preloadIndexes.size(); i++) {
      int from = preloadIndexes.get(i); // Input row index
      int to = keyIndexes[i]; // Lookup row index
      IValueMeta fromValueMeta = rowMeta.getValueMeta(from);
      IValueMeta toValueMeta = preloadRowMeta.getValueMeta(to);
      lookupRow[to] = toValueMeta.convertData(fromValueMeta, row[from]);
    }

    // Also set the lookup date for the date-range comparison in the cache
    //
    int fromDateIndex = preloadCache.getFromDateIndex();
    lookupRow[fromDateIndex] =
        preloadRowMeta.getValueMeta(fromDateIndex).convertData(lookupDateMeta, valueDate);
    return lookupRow;
  }

  private Object[] lookupValues(IRowMeta rowMeta, Object[] row) throws HopException {
    DLFields f = meta.getFields();

    // Determine the lookup date ("now") if we have a field that carries said
    // date.
    // If not, the system date is taken.
    //
    Date valueDate = determineDimensionUpdatedDate(row);

    IRowMeta lookupRowMeta;
    Object[] lookupRow;
    Object[] returnRow = null;
    if (!meta.isUpdate() && meta.isPreloadingCache()) {
      // Obtain a result row from the pre-load cache...
      //
      // Create a row to compare with
      //
      IRowMeta preloadRowMeta = data.preloadCache.getRowMeta();

      // In this case it's all the same. (simple)
      //
      data.returnRowMeta = data.preloadCache.getRowMeta();
      lookupRowMeta = preloadRowMeta;
      lookupRow =
          assemblePreloadLookupRow(
              rowMeta, row, data.preloadIndexes, data.preloadCache, lookupDateMeta, valueDate);

      // Look up the row in the pre-load cache...
      //
      int index = data.preloadCache.lookupRow(lookupRow);
      if (index >= 0) {
        returnRow = data.preloadCache.getRow(index);
      }
    } else {
      lookupRow = new Object[data.lookupRowMeta.size()];
      lookupRowMeta = data.lookupRowMeta;

      // Construct the lookup row...
      //
      int outputIndex = 0;
      for (int i = 0; i < f.getKeys().size(); i++) {
        lookupRow[outputIndex++] = row[data.keynrs[i]];
      }

      lookupRow[outputIndex++] = valueDate; // ? >= date_from
      lookupRow[outputIndex] = valueDate; // ? < date_to

      if (isDebug()) {
        logDebug(
            BaseMessages.getString(PKG, "DimensionLookup.Log.LookupRow")
                + data.lookupRowMeta.getString(lookupRow));
      }

      // Do the lookup and see if we can find anything in the database.
      // But before that, let's see if we can find anything in the cache
      //
      if (meta.getCacheSize() >= 0) {
        returnRow = getFromCache(lookupRow, valueDate);
      }

      // Nothing found in the cache?
      // Perform the lookup in the database...
      //
      if (returnRow == null) {
        data.db.setValues(data.lookupRowMeta, lookupRow, data.prepStatementLookup);
        returnRow = data.db.getLookup(data.prepStatementLookup);
        data.returnRowMeta = data.db.getReturnRowMeta();

        incrementLinesInput();

        if (returnRow != null && meta.getCacheSize() >= 0) {
          addToCache(lookupRow, returnRow);
        }
      }
    }

    // This next block of code handles the dimension key LOOKUP ONLY.
    // We handle this case where "update = false" first for performance reasons
    //
    if (!meta.isUpdate()) {
      if (returnRow == null) {
        returnRow = new Object[data.returnRowMeta.size()];
        returnRow[0] = asLookupType(data.notFoundTk);

        if (meta.getCacheSize() >= 0) { // need -oo to +oo as well...
          returnRow[returnRow.length - 2] = data.minDate;
          returnRow[returnRow.length - 1] = data.maxDate;
        }
      }
    } else {
      // This is the "update=true" case where we update the dimension table...
      // It is an "Insert - update" algorithm for slowly changing dimensions
      //
      // The dimension entry was not found, we need to add it!
      //
      Long valueVersion;
      Object technicalKey;
      Date valueDateFrom = null;
      Date valueDateTo = null;
      if (returnRow == null) {
        if (isRowLevel()) {
          logRowlevel(
              BaseMessages.getString(PKG, "DimensionLookup.Log.NoDimensionEntryFound")
                  + lookupRowMeta.getString(lookupRow)
                  + ")");
        }

        // Date range: ]-oo,+oo[
        //

        if (data.startDateAlternative == SYSTEM_DATE) {
          // use the time the transform execution begins as the date from.
          // before, the current system time was used. this caused an exclusion of the row in the
          // lookup portion of the transform that uses this 'valueDate' and not the current time.
          // the result was multiple inserts for what should have been 1
          valueDateFrom = valueDate;
        } else {
          valueDateFrom = data.minDate;
        }

        valueDateTo = data.maxDate;
        valueVersion = 1L; // Versions always start at 1.

        // get a new value from the sequence generator chosen.
        //
        TechnicalKeyCreationMethod creationMethod = f.getReturns().getCreationMethod();
        if (creationMethod == null) {
          throw new HopTransformException(
              "Please specify a valid method for creating new technical (surrogate) keys");
        }
        switch (creationMethod) {
          case TABLE_MAXIMUM:
            // What's the next value for the technical key?
            technicalKey =
                data.db.getNextValue(
                    data.realSchemaName, data.realTableName, f.getReturns().getKeyField());
            break;
          case AUTO_INCREMENT:
            technicalKey = null; // Set to null to flag auto-increment usage
            break;
          case SEQUENCE:
            technicalKey =
                data.db.getNextSequenceValue(
                    data.realSchemaName, meta.getSequenceName(), f.getReturns().getKeyField());
            if (technicalKey != null && isRowLevel()) {
              logRowlevel(
                  BaseMessages.getString(PKG, "DimensionLookup.Log.FoundNextSequence")
                      + technicalKey.toString());
            }
            break;
          case FIELD:
            IValueMeta valueMeta = rowMeta.getValueMeta(data.tkFieldIndex);
            Object valueData = row[data.tkFieldIndex];
            technicalKey = valueMeta.getNativeDataType(valueData);
            break;
          case UUID:
            technicalKey = UUID.randomUUID().toString();
            break;
          default:
            throw new HopTransformException(
                "Unknown technical key creation method encountered: " + creationMethod);
        }

        /*
         * INSERT INTO table(version, datefrom, dateto, fieldlookup) VALUES(valueVersion, valueDateFrom, valueDateTo,
         * row.fieldnrs)
         */
        technicalKey =
            asLookupType(
                dimInsert(
                    data.inputRowMeta,
                    row,
                    technicalKey,
                    true,
                    valueVersion,
                    valueDateFrom,
                    valueDateTo));

        incrementLinesOutput();
        returnRow = new Object[data.returnRowMeta.size()];
        int returnIndex = 0;

        returnRow[returnIndex] = technicalKey;

        if (isRowLevel()) {
          logRowlevel(
              BaseMessages.getString(PKG, "DimensionLookup.Log.AddedDimensionEntry")
                  + data.returnRowMeta.getString(returnRow));
        }
      } else {
        //
        // The entry was found: do we need to insert, update or both?
        //
        if (isRowLevel()) {
          logRowlevel(
              BaseMessages.getString(PKG, "DimensionLookup.Log.DimensionEntryFound")
                  + data.returnRowMeta.getString(returnRow));
        }

        // What's the key? The first value of the return row
        IValueMeta tkValueMeta = data.returnRowMeta.getValueMeta(0);
        technicalKey = tkValueMeta.getNativeDataType(returnRow[0]);
        valueVersion = data.returnRowMeta.getInteger(returnRow, 1);

        // Date range: ]-oo,+oo[
        valueDateFrom = data.minDate;
        valueDateTo = data.maxDate;

        // The other values, we compare with
        int cmp;

        // If everything is the same: don't do anything
        // If one of the fields is different: insert or update
        // If all changed fields have update = Y, update
        // If one of the changed fields has update = N, insert

        boolean insert = false;
        boolean identical = true;
        boolean punch = false;

        // Column lookup array : initialize all to -1
        //
        if (columnLookupArray == null) {
          columnLookupArray = new int[f.getFields().size()];
          Arrays.fill(columnLookupArray, -1);
        }
        int returnRowColNum = -1;
        String findColumn = null;
        for (int i = 0; i < f.getFields().size(); i++) {
          DLField field = f.getFields().get(i);
          if (data.fieldnrs[i] >= 0) {
            // Only compare real fields, not last updated row, last version, etc
            //
            IValueMeta v1 = data.outputRowMeta.getValueMeta(data.fieldnrs[i]);
            Object valueData1 = row[data.fieldnrs[i]];
            findColumn = field.getName();
            // find the returnRowMeta based on the field in the fieldLookup list
            IValueMeta v2 = null;
            Object valueData2 = null;
            // See if it's already been computed.
            returnRowColNum = columnLookupArray[i];
            if (returnRowColNum == -1) {
              // It hasn't been found yet - search the list and make sure we're comparing
              // the right column to the right column.
              for (int j = 2;
                  j < data.returnRowMeta.size();
                  j++) { // starting at 2 because I know that 0 and 1 are
                // poked in by Hop.
                v2 = data.returnRowMeta.getValueMeta(j);
                if ((v2.getName() != null)
                    && (v2.getName().equalsIgnoreCase(findColumn))) { // is this the
                  // right column?
                  columnLookupArray[i] =
                      j; // yes - record the "j" into the columnLookupArray at [i] for the next time
                  // through the loop
                  valueData2 = returnRow[j]; // get the valueData2 for comparison
                  break; // get outta here.
                } else {
                  // Reset to null because otherwise, we'll get a false finding at the end.
                  // This could be optimized to use a temporary variable to avoid the repeated set
                  // if necessary
                  // but it will never be as slow as the database lookup anyway
                  v2 = null;
                }
              }
            } else {
              // We have a value in the columnLookupArray - use the value stored there.
              v2 = data.returnRowMeta.getValueMeta(returnRowColNum);
              valueData2 = returnRow[returnRowColNum];
            }
            if (v2 == null) {
              // If we made it here, then maybe someone tweaked the XML in the pipeline.
              // We're matching a stream column to a column that doesn't really exist. Throw an
              // exception.
              //
              throw new HopTransformException(
                  BaseMessages.getString(
                      PKG,
                      "DimensionLookup.Exception.ErrorDetectedInComparingFields",
                      field.getName()));
            }

            try {
              cmp = v1.compare(valueData1, v2, valueData2);
            } catch (ClassCastException e) {
              throw new HopTransformException("Error comparing values", e);
            }

            // Not the same and update = 'N' --> insert
            if (cmp != 0) {
              identical = false;
            }

            // Field flagged for insert: insert
            if ((cmp != 0) && (field.getUpdateType() == INSERT)) {
              insert = true;
            }

            // Field flagged for punch-through (update all versions)
            if (cmp != 0 && field.getUpdateType() == PUNCH_THROUGH) {
              punch = true;
            }

            if (isRowLevel()) {
              logRowlevel(
                  BaseMessages.getString(
                      PKG,
                      "DimensionLookup.Log.ComparingValues",
                      "" + v1,
                      "" + v2,
                      String.valueOf(cmp),
                      String.valueOf(identical),
                      String.valueOf(insert),
                      String.valueOf(punch)));
            }
          }
        }

        // After comparing the record in the database and the data in the input
        // and taking into account the rules of the slowly changing dimension,
        // we found out if we need to perform an insert or an update.
        //
        if (!insert) {
          // We simply perform an update of row at key = valueKey.
          //
          if (!identical) {
            if (isRowLevel()) {
              logRowlevel(
                  BaseMessages.getString(PKG, "DimensionLookup.Log.UpdateRowWithValues")
                      + data.inputRowMeta.getString(row));
            }
            /*
             * UPDATE d_customer SET fieldlookup[] = row.getValue(fieldnrs) WHERE returnkey = dimkey
             */
            dimUpdate(rowMeta, row, technicalKey, valueDate);
            incrementLinesUpdated();

            // We need to capture this change in the cache as well...
            if (meta.getCacheSize() >= 0) {
              Object[] values =
                  getCacheValues(
                      rowMeta, row, technicalKey, valueVersion, valueDateFrom, valueDateTo);
              addToCache(lookupRow, values);
            }
          } else {
            if (isRowLevel()) {
              logRowlevel(BaseMessages.getString(PKG, "DimensionLookup.Log.SkipLine"));
            }
            // Don't do anything, everything is file in de dimension.
            incrementLinesSkipped();
          }
        } else {
          if (isRowLevel()) {
            logRowlevel(
                BaseMessages.getString(PKG, "DimensionLookup.Log.InsertNewVersion")
                    + technicalKey.toString());
          }

          Long valueNewVersion = valueVersion + 1;
          // From date (valueDate) is calculated at the start of this method to
          // be either the system date or the value in a column
          //
          valueDateFrom = valueDate;
          valueDateTo = data.maxDate;
          TechnicalKeyCreationMethod creationMethod =
              meta.getFields().getReturns().getCreationMethod();

          // First try to use an AUTOINCREMENT field
          if (creationMethod == TechnicalKeyCreationMethod.AUTO_INCREMENT
              && data.databaseMeta.supportsAutoinc()
              && isAutoIncrement()) {
            technicalKey = null; // value to accept new key...
          } else if (creationMethod == TechnicalKeyCreationMethod.SEQUENCE
              && data.databaseMeta.supportsSequences()
              // Try to get the value by looking at a SEQUENCE (oracle mostly)
              && meta.getSequenceName() != null
              && !meta.getSequenceName().isEmpty()) {
            technicalKey =
                data.db.getNextSequenceValue(
                    data.realSchemaName, meta.getSequenceName(), f.getReturns().getKeyField());
            if (technicalKey != null && isRowLevel()) {
              logRowlevel(
                  BaseMessages.getString(PKG, "DimensionLookup.Log.FoundNextSequence2")
                      + technicalKey.toString());
            }
          } else if (creationMethod == TechnicalKeyCreationMethod.TABLE_MAXIMUM) {
            // Use our own sequence here...
            // What's the next value for the technical key?
            technicalKey =
                data.db.getNextValue(
                    data.realSchemaName, data.realTableName, f.getReturns().getKeyField());
          } else if (creationMethod == TechnicalKeyCreationMethod.UUID) {
            technicalKey = UUID.randomUUID().toString();
          } else if (creationMethod == TechnicalKeyCreationMethod.FIELD) {
            // Get the value from the input row
            //
            technicalKey = tkValueMeta.getNativeDataType(row[data.tkFieldIndex]);
          }

          // update our technicalKey with the return of the insert
          technicalKey =
              asLookupType(
                  dimInsert(
                      rowMeta,
                      row,
                      technicalKey,
                      false,
                      valueNewVersion,
                      valueDateFrom,
                      valueDateTo));
          incrementLinesOutput();

          // We need to capture this change in the cache as well...
          if (meta.getCacheSize() >= 0) {
            Object[] values =
                getCacheValues(
                    rowMeta, row, technicalKey, valueNewVersion, valueDateFrom, valueDateTo);
            addToCache(lookupRow, values);
          }
        }
        if (punch) { // On of the fields we have to punch through has changed!
          /*
           * This means we have to update all versions:
           *
           * UPDATE dim SET punchf1 = val1, punchf2 = val2, ... WHERE fieldlookup[] = ?
           *
           * --> update ALL versions in the dimension table.
           */
          dimPunchThrough(rowMeta, row);
          incrementLinesUpdated();
        }

        returnRow = new Object[data.returnRowMeta.size()];
        returnRow[0] = technicalKey;
        if (isRowLevel()) {
          logRowlevel(
              BaseMessages.getString(PKG, "DimensionLookup.Log.TechnicalKey") + technicalKey);
        }
      }
    }

    if (isRowLevel()) {
      logRowlevel(
          BaseMessages.getString(PKG, "DimensionLookup.Log.AddValuesToRow")
              + data.returnRowMeta.getString(returnRow));
    }

    // Copy the results to the output row...
    //
    // First copy the input row values to the output..
    //
    Object[] outputRow = RowDataUtil.createResizedCopy(row, data.outputRowMeta.size());

    int outputIndex = rowMeta.size();
    int inputIndex = 0;

    // Then the technical key...
    //
    // The output row declares what the technical key is -- an Integer for the generated methods,
    // a String for UUID, the source field's type for FIELD -- and that declaration is what the
    // rest of the pipeline reads. Convert to it rather than passing on whatever the lookup
    // happened to return, which for a numeric(38,0) key column is a BigDecimal. Issue #8130.
    outputRow[outputIndex] =
        asType(data.outputRowMeta.getValueMeta(outputIndex), returnRow[inputIndex++]);
    outputIndex++;

    // Skip what precedes the "extra fields": a lookup in the table returns the version after the
    // technical key, a row of the preloaded cache the natural keys (see preloadCache()).
    //
    if (!meta.isUpdate() && meta.isPreloadingCache()) {
      inputIndex += data.preloadKeyIndexes.length;
    } else {
      inputIndex++;
    }

    // Then get the "extra fields"...
    // don't return date from-to fields, they can be returned when explicitly
    // specified in lookup fields.
    while (inputIndex < returnRow.length && outputIndex < outputRow.length) {
      outputRow[outputIndex] = returnRow[inputIndex];
      outputIndex++;
      inputIndex++;
    }

    return outputRow;
  }

  /**
   * table: dimension table keys[]: which dim-fields do we use to look up key? retval: name of the
   * key to return datefield: do we have a datefield? datefrom, dateto: date-range, if any.
   */
  private void setDimLookup(IRowMeta rowMeta) throws HopException {
    DLFields f = meta.getFields();

    data.lookupRowMeta = new RowMeta();

    /*
     * DEFAULT, SYSDATE, START_PIPELINE, COLUMN_VALUE :
     *
     * SELECT <tk>, <version>, ... , FROM <table> WHERE key1=keys[1] AND key2=keys[2] ... AND <datefrom> <= <datefield>
     * AND <dateto> > <datefield>
     *
     * NULL :
     *
     * SELECT <tk>, <version>, ... , FROM <table> WHERE key1=keys[1] AND key2=keys[2] ... AND ( <datefrom> is null OR
     * <datefrom> <= <datefield> ) AND <dateto> >= <datefield>
     */
    StringBuilder sql = new StringBuilder();

    sql.append("SELECT ")
        .append(data.databaseMeta.quoteField(f.getReturns().getKeyField()))
        .append(", ")
        .append(data.databaseMeta.quoteField(f.getReturns().getVersionField()));

    for (DLField field : f.getFields()) {
      // Don't retrieve the fields without input
      if (StringUtils.isNotEmpty(field.getLookup())
          && isLookupOrUpdateTypeWithArgument(meta.isUpdate(), field)) {
        sql.append(", ").append(data.databaseMeta.quoteField(field.getLookup()));

        if (StringUtils.isNotEmpty(field.getName()) && !field.getLookup().equals(field.getName())) {
          sql.append(" AS ").append(data.databaseMeta.quoteField(field.getName()));
        }
      }
    }

    if (meta.getCacheSize() >= 0) {
      sql.append(", ")
          .append(data.databaseMeta.quoteField(f.getDate().getFrom()))
          .append(", ")
          .append(data.databaseMeta.quoteField(f.getDate().getTo()));
    }

    sql.append(" FROM ").append(data.schemaTable).append(CONST_WHERE);

    for (int i = 0; i < f.getKeys().size(); i++) {
      DLKey key = f.getKeys().get(i);
      if (i != 0) {
        sql.append(" AND ");
      }
      sql.append(data.databaseMeta.quoteField(key.getLookup())).append(" = ? ");
      data.lookupRowMeta.addValueMeta(rowMeta.getValueMeta(data.keynrs[i]));
    }

    String dateFromField = data.databaseMeta.quoteField(f.getDate().getFrom());
    String dateToField = data.databaseMeta.quoteField(f.getDate().getTo());

    if (meta.isUsingStartDateAlternative() && meta.getStartDateAlternative() == NULL
        || meta.getStartDateAlternative() == COLUMN_VALUE) {
      // Null as a start date is possible...
      //
      sql.append(" AND ( ")
          .append(dateFromField)
          .append(" IS NULL OR ")
          .append(dateFromField)
          .append(" <= ? )")
          .append(Const.CR);
      sql.append(" AND ").append(dateToField).append(" > ?").append(Const.CR);

      data.lookupRowMeta.addValueMeta(new ValueMetaDate(f.getDate().getFrom()));
      data.lookupRowMeta.addValueMeta(new ValueMetaDate(f.getDate().getTo()));
    } else {
      // Null as a start date is NOT possible
      //
      sql.append(" AND ? >= ").append(dateFromField).append(Const.CR);
      sql.append(" AND ? < ").append(dateToField).append(Const.CR);

      data.lookupRowMeta.addValueMeta(new ValueMetaDate(f.getDate().getFrom()));
      data.lookupRowMeta.addValueMeta(new ValueMetaDate(f.getDate().getTo()));
    }

    try {
      if (isDetailed()) {
        logDetailed("Dimension Lookup setting preparedStatement to [" + sql + "]");
      }
      data.prepStatementLookup =
          data.db.getConnection().prepareStatement(data.databaseMeta.stripCR(sql));
      if (data.databaseMeta.supportsSetMaxRows()) {
        data.prepStatementLookup.setMaxRows(1); // alywas get only 1 line back!
      }
      if (data.databaseMeta.getIDatabase().isMySqlVariant()) {
        data.prepStatementLookup.setFetchSize(0); // Make sure to DISABLE Streaming Result sets
      }
      if (isDetailed()) {
        logDetailed("Finished preparing dimension lookup statement.");
      }
    } catch (SQLException ex) {
      throw new HopDatabaseException("Unable to prepare dimension lookup", ex);
    }
  }

  protected boolean isAutoIncrement() {
    return meta.getFields().getReturns().getCreationMethod()
        == TechnicalKeyCreationMethod.AUTO_INCREMENT;
  }

  /**
   * This inserts new record into dimension Optionally, if the entry already exists, update date
   * range from previous version of the entry.
   *
   * @return The technical key
   */
  public Object dimInsert(
      IRowMeta inputRowMeta,
      Object[] row,
      Object technicalKey,
      boolean newEntry,
      Long versionNr,
      Date dateFrom,
      Date dateTo)
      throws HopException {
    DLFields f = meta.getFields();

    if (data.prepStatementInsert == null
        && data.prepStatementUpdate == null) { // first time: construct prepared statement
      IRowMeta insertRowMeta = new RowMeta();

      /*
       * Construct the SQL statement...
       *
       * INSERT INTO d_customer(keyfield, versionfield, datefrom, dateto, key[], fieldlookup[], last_updated,
       * last_inserted, last_version) VALUES (val_key ,val_version , val_datfrom, val_datto, keynrs[], fieldnrs[],
       * last_updated, last_inserted, last_version)
       */

      StringBuilder insertClause = new StringBuilder();

      insertClause.append("INSERT INTO ").append(data.schemaTable).append("( ");

      if (!isAutoIncrement()) {
        // NO AUTOINCREMENT
        insertClause
            .append(data.databaseMeta.quoteField(f.getReturns().getKeyField()))
            .append(", ");
        insertRowMeta.addValueMeta(
            data.outputRowMeta.getValueMeta(inputRowMeta.size())); // the first return value
        // after the input
      } else {
        if (data.databaseMeta.needsPlaceHolder()) {
          insertClause.append("0, "); // placeholder on informix!
        }
      }

      insertClause
          .append(data.databaseMeta.quoteField(f.getReturns().getVersionField()))
          .append(", ")
          .append(data.databaseMeta.quoteField(f.getDate().getFrom()))
          .append(", ")
          .append(data.databaseMeta.quoteField(f.getDate().getTo()));
      insertRowMeta.addValueMeta(new ValueMetaInteger(f.getReturns().getVersionField()));
      insertRowMeta.addValueMeta(new ValueMetaDate(f.getDate().getFrom()));
      insertRowMeta.addValueMeta(new ValueMetaDate(f.getDate().getTo()));

      for (int i = 0; i < f.getKeys().size(); i++) {
        DLKey key = f.getKeys().get(i);
        insertClause.append(", ").append(data.databaseMeta.quoteField(key.getLookup()));
        insertRowMeta.addValueMeta(inputRowMeta.getValueMeta(data.keynrs[i]));
      }

      for (int i = 0; i < f.getFields().size(); i++) {
        DLField field = f.getFields().get(i);
        // Ignore last_version, last_updated etc, they are handled below (at the
        // back of the row).
        //
        if (meta.isUpdate() && field.getUpdateType().isWithArgument()) {
          insertClause.append(", ").append(data.databaseMeta.quoteField(field.getLookup()));
          insertRowMeta.addValueMeta(inputRowMeta.getValueMeta(data.fieldnrs[i]));
        }
      }

      // Finally, the special update fields...
      //
      for (int i = 0; i < f.getFields().size(); i++) {
        DLField field = f.getFields().get(i);
        IValueMeta valueMeta = null;
        switch (field.getUpdateType()) {
          case DATE_INSERTED_UPDATED, DATE_INSERTED:
            valueMeta = new ValueMetaDate(field.getLookup());
            break;
          case LAST_VERSION:
            valueMeta = new ValueMetaBoolean(field.getLookup());
            break;
          default:
            break;
        }
        if (valueMeta != null) {
          insertClause.append(", ").append(data.databaseMeta.quoteField(valueMeta.getName()));
          insertRowMeta.addValueMeta(valueMeta);
        }
      }

      insertClause.append(") VALUES (");

      if (!isAutoIncrement()) {
        insertClause.append("?, ");
      }
      insertClause.append("?, ?, ?");

      insertClause.append(", ?".repeat(data.keynrs.length));

      for (DLField field : f.getFields()) {
        // Ignore last_version, last_updated, etc. These are handled below...
        //
        if (meta.isUpdate() && field.getUpdateType().isWithArgument()) {
          insertClause.append(", ?");
        }
      }

      // The special update fields...
      //
      for (DLField field : f.getFields()) {
        switch (field.getUpdateType()) {
          case DATE_INSERTED_UPDATED, DATE_INSERTED, LAST_VERSION:
            insertClause.append(", ?");
            break;
          default:
            break;
        }
      }

      insertClause.append(" )");

      try {
        if (technicalKey == null && data.databaseMeta.supportsAutoGeneratedKeys()) {
          if (isDetailed()) {
            logDetailed("SQL w/ return keys=[" + insertClause + "]");
          }
          data.prepStatementInsert =
              data.db
                  .getConnection()
                  .prepareStatement(
                      data.databaseMeta.stripCR(insertClause), Statement.RETURN_GENERATED_KEYS);
        } else {
          if (isDetailed()) {
            logDetailed("SQL=[" + insertClause + "]");
          }
          data.prepStatementInsert =
              data.db.getConnection().prepareStatement(data.databaseMeta.stripCR(insertClause));
        }
      } catch (SQLException ex) {
        throw new HopDatabaseException(
            "Unable to prepare dimension insert :" + Const.CR + insertClause, ex);
      }

      /*
       * UPDATE d_customer SET dateto = val_datnow, last_updated = <now> last_version = false WHERE keylookup[] =
       * keynrs[] AND versionfield = val_version - 1
       */
      IRowMeta updateRowMeta = new RowMeta();

      StringBuilder sqlUpdate = new StringBuilder();
      sqlUpdate.append(CONST_UPDATE).append(data.schemaTable).append(Const.CR);

      // The end of the date range
      //
      sqlUpdate
          .append("SET ")
          .append(data.databaseMeta.quoteField(f.getDate().getTo()))
          .append(" = ?")
          .append(Const.CR);
      updateRowMeta.addValueMeta(new ValueMetaDate(f.getDate().getTo()));

      // The special update fields...
      //
      for (DLField field : f.getFields()) {
        IValueMeta valueMeta = null;
        switch (field.getUpdateType()) {
          case DATE_INSERTED_UPDATED, DATE_UPDATED:
            valueMeta = new ValueMetaDate(field.getLookup());
            break;
          case LAST_VERSION:
            valueMeta = new ValueMetaBoolean(field.getLookup());
            break;
          default:
            break;
        }
        if (valueMeta != null) {
          sqlUpdate
              .append(", ")
              .append(data.databaseMeta.quoteField(valueMeta.getName()))
              .append(" = ?")
              .append(Const.CR);
          updateRowMeta.addValueMeta(valueMeta);
        }
      }

      sqlUpdate.append("WHERE ");
      for (int i = 0; i < f.getKeys().size(); i++) {
        DLKey key = f.getKeys().get(i);
        if (i > 0) {
          sqlUpdate.append(CONST_AND);
        }
        sqlUpdate
            .append(data.databaseMeta.quoteField(key.getLookup()))
            .append(" = ?")
            .append(Const.CR);
        updateRowMeta.addValueMeta(inputRowMeta.getValueMeta(data.keynrs[i]));
      }
      sqlUpdate
          .append(CONST_AND)
          .append(data.databaseMeta.quoteField(f.getReturns().getVersionField()))
          .append(" = ? ");
      updateRowMeta.addValueMeta(new ValueMetaInteger(f.getReturns().getVersionField()));

      try {
        if (isDetailed()) {
          logDetailed("Preparing update: " + Const.CR + sqlUpdate + Const.CR);
        }
        data.prepStatementUpdate =
            data.db.getConnection().prepareStatement(data.databaseMeta.stripCR(sqlUpdate));
      } catch (SQLException ex) {
        throw new HopDatabaseException(
            "Unable to prepare dimension update :" + Const.CR + sqlUpdate, ex);
      }

      data.insertRowMeta = insertRowMeta;
      data.updateRowMeta = updateRowMeta;
    }

    Object[] insertRow = new Object[data.insertRowMeta.size()];
    int insertIndex = 0;
    if (!isAutoIncrement()) {
      insertRow[insertIndex++] = technicalKey;
    }

    // Caller is responsible for setting proper version number depending
    // on if newEntry == true
    insertRow[insertIndex++] = versionNr;

    switch (data.startDateAlternative) {
      case NONE:
        insertRow[insertIndex++] = dateFrom;
        break;
      case SYSTEM_DATE:
        // use the time the transform execution begins as the date from (passed in as dateFrom).
        // before, the current system time was used. this caused an exclusion of the row in the
        // lookup portion of the transform that uses this 'valueDate' and not the current time.
        // the result was multiple inserts for what should have been 1
        insertRow[insertIndex++] = dateFrom;
        break;
      case PIPELINE_START:
        insertRow[insertIndex++] = getPipeline().getExecutionStartDate();
        break;
      case NULL:
        insertRow[insertIndex++] = null;
        break;
      case COLUMN_VALUE:
        insertRow[insertIndex++] = inputRowMeta.getDate(row, data.startDateFieldIndex);
        break;
      default:
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "DimensionLookup.Exception.IllegalStartDateSelection",
                data.startDateAlternative.getDescription()));
    }

    insertRow[insertIndex++] = dateTo;

    for (int i = 0; i < data.keynrs.length; i++) {
      insertRow[insertIndex++] = row[data.keynrs[i]];
    }
    for (int i = 0; i < data.fieldnrs.length; i++) {
      if (data.fieldnrs[i] >= 0) {
        // Ignore last_version, last_updated, etc. These are handled below...
        //
        insertRow[insertIndex++] = row[data.fieldnrs[i]];
      }
    }
    // The special update fields...
    //
    for (DLField field : f.getFields()) {
      switch (field.getUpdateType()) {
        case DATE_INSERTED_UPDATED, DATE_INSERTED:
          insertRow[insertIndex++] = new Date();
          break;
        case LAST_VERSION:
          insertRow[insertIndex++] = Boolean.TRUE;
          break; // Always the last version on insert.
        default:
          break;
      }
    }

    if (isDebug()) {
      logDebug(
          "rins, size="
              + data.insertRowMeta.size()
              + ", values="
              + data.insertRowMeta.getString(insertRow));
    }

    // INSERT NEW VALUE!
    data.db.setValues(data.insertRowMeta, insertRow, data.prepStatementInsert);
    data.db.insertRow(data.prepStatementInsert, false, !data.useSavepoints);

    if (isDebug()) {
      logDebug("Row inserted!");
    }
    if (technicalKey == null && data.databaseMeta.supportsAutoGeneratedKeys()) {
      try {
        RowMetaAndData keys = data.db.getGeneratedKeys(data.prepStatementInsert);
        if (!keys.getRowMeta().isEmpty()) {
          technicalKey = keys.getRowMeta().getInteger(keys.getData(), 0);
        } else {
          throw new HopDatabaseException(
              "Unable to retrieve value of auto-generated technical key : no value found!");
        }
      } catch (Exception e) {
        throw new HopDatabaseException(
            "Unable to retrieve value of auto-generated technical key : unexpected error: ", e);
      }
    }

    if (!newEntry) { // we have to update the previous version in the dimension!
      /*
       * UPDATE d_customer SET dateto = val_datfrom , last_updated = <now> , last_version = false WHERE keylookup[] =
       * keynrs[] AND versionfield = val_version - 1
       */
      Object[] updateRow = new Object[data.updateRowMeta.size()];
      int updateIndex = 0;

      switch (data.startDateAlternative) {
        case NONE:
          updateRow[updateIndex++] = dateFrom;
          break;
        case SYSTEM_DATE:
          updateRow[updateIndex++] = new Date();
          break;
        case PIPELINE_START:
          updateRow[updateIndex++] = getPipeline().getExecutionStartDate();
          break;
        case NULL:
          updateRow[updateIndex++] = null;
          break;
        case COLUMN_VALUE:
          updateRow[updateIndex++] = inputRowMeta.getDate(row, data.startDateFieldIndex);
          break;
        default:
          throw new HopTransformException(
              BaseMessages.getString(
                  "DimensionLookup.Exception.IllegalStartDateSelection",
                  data.startDateAlternative.getDescription()));
      }

      // The special update fields...
      //
      for (DLField field : f.getFields()) {
        switch (field.getUpdateType()) {
          case DATE_INSERTED_UPDATED, DATE_UPDATED:
            updateRow[updateIndex++] = new Date();
            break;
          case LAST_VERSION:
            updateRow[updateIndex++] = Boolean.FALSE;
            break; // Never the last version on this update
          default:
            break;
        }
      }

      for (int i = 0; i < data.keynrs.length; i++) {
        updateRow[updateIndex++] = row[data.keynrs[i]];
      }

      updateRow[updateIndex] = versionNr - 1;

      if (isRowLevel()) {
        logRowlevel("UPDATE using rupd=" + data.updateRowMeta.getString(updateRow));
      }

      // UPDATE VALUES

      // set values for update
      //
      data.db.setValues(data.updateRowMeta, updateRow, data.prepStatementUpdate);
      if (isDebug()) {
        logDebug("Values set for update (" + data.updateRowMeta.size() + ")");
      }
      data.db.insertRow(
          data.prepStatementUpdate, false, !data.useSavepoints); // do the actual update
      if (isDebug()) {
        logDebug("Row updated!");
      }
    }

    return technicalKey;
  }

  public void dimUpdate(IRowMeta rowMeta, Object[] row, Object tk, Date valueDate)
      throws HopDatabaseException {
    DLFields f = meta.getFields();

    if (data.prepStatementDimensionUpdate == null) {
      // first time: construct prepared statement
      //
      data.dimensionUpdateRowMeta = new RowMeta();

      // Construct the SQL statement...
      /*
       * UPDATE d_customer SET fieldlookup[] = row.getValue(fieldnrs) , last_updated = <now> WHERE returnkey = dimkey
       */

      StringBuilder sql = new StringBuilder();

      sql.append(CONST_UPDATE).append(data.schemaTable).append(Const.CR).append("SET ");
      boolean comma = false;
      for (int i = 0; i < f.getFields().size(); i++) {
        DLField field = f.getFields().get(i);
        if (meta.isUpdate() && field.getUpdateType().isWithArgument()) {
          if (comma) {
            sql.append(", ");
          } else {
            sql.append("  ");
          }
          comma = true;
          sql.append(data.databaseMeta.quoteField(field.getLookup()))
              .append(" = ?")
              .append(Const.CR);
          data.dimensionUpdateRowMeta.addValueMeta(rowMeta.getValueMeta(data.fieldnrs[i]));
        }
      }

      // The special update fields...
      //
      for (DLField field : f.getFields()) {
        IValueMeta valueMeta = null;
        switch (field.getUpdateType()) {
          case DATE_INSERTED_UPDATED, DATE_UPDATED:
            valueMeta = new ValueMetaDate(field.getLookup());
            break;
          default:
            break;
        }
        if (valueMeta != null) {
          if (comma) {
            sql.append(", ");
          } else {
            sql.append("  ");
          }
          comma = true;
          sql.append(data.databaseMeta.quoteField(valueMeta.getName()))
              .append(" = ?")
              .append(Const.CR);
          data.dimensionUpdateRowMeta.addValueMeta(valueMeta);
        }
      }

      sql.append("WHERE  ")
          .append(data.databaseMeta.quoteField(f.getReturns().getKeyField()))
          .append(" = ?");
      data.dimensionUpdateRowMeta.addValueMeta(
          new ValueMetaInteger(f.getReturns().getKeyField())); // The tk

      try {
        if (isDebug()) {
          logDebug("Preparing statement: [" + sql + "]");
        }
        data.prepStatementDimensionUpdate =
            data.db.getConnection().prepareStatement(data.databaseMeta.stripCR(sql));
      } catch (SQLException ex) {
        throw new HopDatabaseException("Couldn't prepare statement :" + Const.CR + sql, ex);
      }
    }

    // Assemble information
    // New
    Object[] dimensionUpdateRow = new Object[data.dimensionUpdateRowMeta.size()];
    int updateIndex = 0;
    for (int i = 0; i < data.fieldnrs.length; i++) {
      // Ignore last_version, last_updated, etc. These are handled below...
      //
      if (data.fieldnrs[i] >= 0) {
        dimensionUpdateRow[updateIndex++] = row[data.fieldnrs[i]];
      }
    }
    for (DLField field : f.getFields()) {
      switch (field.getUpdateType()) {
        case DATE_INSERTED_UPDATED, DATE_UPDATED:
          dimensionUpdateRow[updateIndex++] = valueDate;
          break;
        default:
          break;
      }
    }
    dimensionUpdateRow[updateIndex] = tk;

    data.db.setValues(
        data.dimensionUpdateRowMeta, dimensionUpdateRow, data.prepStatementDimensionUpdate);
    data.db.insertRow(data.prepStatementDimensionUpdate, false, !data.useSavepoints);
  }

  // This updates all versions of a dimension entry.
  //
  public void dimPunchThrough(IRowMeta rowMeta, Object[] row) throws HopDatabaseException {
    DLFields f = meta.getFields();
    if (data.prepStatementPunchThrough == null) { // first time: construct prepared statement
      data.punchThroughRowMeta = new RowMeta();

      /*
       * UPDATE table SET punchv1 = fieldx, ... , last_updated = <now> WHERE keylookup[] = keynrs[]
       */

      StringBuilder sqlUpdate = new StringBuilder();
      sqlUpdate.append(CONST_UPDATE).append(data.schemaTable).append(Const.CR);
      sqlUpdate.append("SET ");
      boolean first = true;
      for (int i = 0; i < f.getFields().size(); i++) {
        DLField field = f.getFields().get(i);
        if (field.getUpdateType() == PUNCH_THROUGH) {
          if (!first) {
            sqlUpdate.append(", ");
          } else {
            sqlUpdate.append("  ");
          }
          first = false;
          sqlUpdate
              .append(data.databaseMeta.quoteField(field.getLookup()))
              .append(" = ?")
              .append(Const.CR);
          data.punchThroughRowMeta.addValueMeta(rowMeta.getValueMeta(data.fieldnrs[i]));
        }
      }

      // The special update fields...
      //
      for (DLField field : f.getFields()) {
        IValueMeta valueMeta = null;
        switch (field.getUpdateType()) {
          case DATE_INSERTED_UPDATED, DATE_UPDATED:
            valueMeta = new ValueMetaDate(field.getLookup());
            break;
          default:
            break;
        }
        if (valueMeta != null) {
          sqlUpdate
              .append(", ")
              .append(data.databaseMeta.quoteField(valueMeta.getName()))
              .append(" = ?")
              .append(Const.CR);
          data.punchThroughRowMeta.addValueMeta(valueMeta);
        }
      }

      sqlUpdate.append("WHERE ");
      for (int i = 0; i < f.getKeys().size(); i++) {
        DLKey key = f.getKeys().get(i);
        if (i > 0) {
          sqlUpdate.append(CONST_AND);
        }
        sqlUpdate
            .append(data.databaseMeta.quoteField(key.getLookup()))
            .append(" = ?")
            .append(Const.CR);
        data.punchThroughRowMeta.addValueMeta(rowMeta.getValueMeta(data.keynrs[i]));
      }

      try {
        data.prepStatementPunchThrough =
            data.db.getConnection().prepareStatement(data.databaseMeta.stripCR(sqlUpdate));
      } catch (SQLException ex) {
        throw new HopDatabaseException(
            "Unable to prepare dimension punchThrough update statement : " + Const.CR + sqlUpdate,
            ex);
      }
    }

    Object[] punchThroughRow = new Object[data.punchThroughRowMeta.size()];
    int punchIndex = 0;

    for (int i = 0; i < f.getFields().size(); i++) {
      DLField field = f.getFields().get(i);
      switch (field.getUpdateType()) {
        case DATE_INSERTED_UPDATED, DATE_UPDATED:
          punchThroughRow[punchIndex++] = new Date();
          break;
        case PUNCH_THROUGH:
          punchThroughRow[punchIndex++] = row[data.fieldnrs[i]];
          break;
        default:
          break;
      }
    }

    for (int i = 0; i < data.keynrs.length; i++) {
      punchThroughRow[punchIndex++] = row[data.keynrs[i]];
    }

    // UPDATE VALUES
    data.db.setValues(
        data.punchThroughRowMeta,
        punchThroughRow,
        data.prepStatementPunchThrough); // set values for
    // update
    data.db.insertRow(
        data.prepStatementPunchThrough,
        false,
        !data.useSavepoints); // do the actual punch through update
  }

  /**
   * Keys: - natural key fields Values: - Technical key - lookup fields / extra fields (allows us to
   * compare or retrieve) - Date_from - Date_to
   *
   * @param row The input row
   * @param technicalKey the technical key value
   * @param valueDateFrom the start of valid date range
   * @param valueDateTo the end of the valid date range
   * @return the values to store in the cache as a row.
   */
  private Object[] getCacheValues(
      IRowMeta rowMeta,
      Object[] row,
      Object technicalKey,
      Long valueVersion,
      Date valueDateFrom,
      Date valueDateTo) {
    if (data.cacheValueRowMeta == null) {
      return null; // nothing is in the cache.
    }

    Object[] cacheValues = new Object[data.cacheValueRowMeta.size()];
    int cacheIndex = 0;

    cacheValues[cacheIndex++] = technicalKey;

    cacheValues[cacheIndex++] = valueVersion;

    for (int i = 0; i < data.fieldnrs.length; i++) {
      // Ignore last_version, last_updated, etc. These are handled below...
      //
      if (data.fieldnrs[i] >= 0) {
        cacheValues[cacheIndex++] = row[data.fieldnrs[i]];
      }
    }

    cacheValues[cacheIndex++] = valueDateFrom;
    cacheValues[cacheIndex] = valueDateTo;

    return cacheValues;
  }

  /**
   * After a failed row was rolled back to its savepoint: the cache may still hold what the row
   * wrote before a later statement of it failed (a new version, then a punch through), so it is
   * emptied. Misses read the dimension again.
   */
  private void forgetUndoneRow() {
    if (data.cache != null) {
      data.cache.clear();
    }
  }

  /**
   * Commits when the commit size is reached, for rows that run behind a savepoint: those don't let
   * {@link Database#insertRow} commit, since a commit inside the savepoint section would end it.
   */
  private void commitEveryCommitSize() throws HopException {
    data.rowsSinceCommit++;
    if (data.rowsSinceCommit >= meta.getCommitSize()) {
      data.db.commit();
      data.rowsSinceCommit = 0;
    }
  }

  /**
   * Adds a row to the cache In case we are doing updates, we need to store the complete rows from
   * the database. These are the values we need to store
   *
   * <p>Key: - natural key fields Value: - Technical key - lookup fields / extra fields (allows us
   * to compare or retrieve) - Date_from - Date_to
   *
   * @param keyValues The key values
   * @param returnValues The return values
   * @throws HopValueException In case there's an error
   */
  private void addToCache(Object[] keyValues, Object[] returnValues) throws HopValueException {
    if (data.cacheValueRowMeta == null) {
      data.cacheValueRowMeta = assembleCacheValueRowMeta();
    }

    // store it in the cache if needed.
    byte[] keyPart = RowMeta.extractData(data.cacheKeyRowMeta, keyValues);
    byte[] valuePart = RowMeta.extractData(data.cacheValueRowMeta, returnValues);
    data.cache.put(keyPart, valuePart);

    // check if the size is not too big...
    // Allow for a buffer overrun of 20% and then remove those 20% in one go.
    // Just to keep performance in track.
    //
    int tenPercent = meta.getCacheSize() / 10;
    if (meta.getCacheSize() > 0 && data.cache.size() > meta.getCacheSize() + tenPercent) {
      // Which cache entries do we delete here?
      // We delete those with the lowest technical key...
      // Those would arguably be the "oldest" dimension entries.
      // Oh well... Nothing is going to be perfect here...
      //
      // Getting the lowest 20% requires some kind of sorting algorithm and I'm not sure we want to
      // do that.
      // Sorting is slow and even in the best case situation we need to do 2 passes over the cache
      // entries...
      //
      // Perhaps we should get 20% random values and delete everything below the lowest but one TK.
      //
      List<byte[]> keys = data.cache.getKeys();
      int sizeBefore = keys.size();
      List<Long> samples = new ArrayList<>();

      // Take 10 sample technical keys....
      int transformsize = keys.size() / 5;
      if (transformsize < 1) {
        transformsize = 1; // make shure we have no endless loop
      }
      for (int i = 0; i < keys.size(); i += transformsize) {
        byte[] key = keys.get(i);
        byte[] value = data.cache.get(key);
        if (value != null) {
          Object[] values = RowMeta.getRow(data.cacheValueRowMeta, value);
          Long tk = data.cacheValueRowMeta.getInteger(values, 0);
          samples.add(tk);
        }
      }
      // Sort these 5 elements...
      Collections.sort(samples);

      // What is the smallest?
      // Take the second, not the fist in the list, otherwise we would be removing a single entry =
      // not good.
      if (samples.size() > 1) {
        data.smallestCacheKey = samples.get(1);
      } else if (!samples.isEmpty()) { // except when there is only one sample
        data.smallestCacheKey = samples.get(0);
      } else {
        // If no samples found nothing to remove, we're done
        return;
      }

      // Remove anything in the cache <= smallest.
      // This makes it almost single pass...
      // This algorithm is not 100% correct, but I guess it beats sorting the whole cache all the
      // time.
      //
      for (byte[] key : keys) {
        byte[] value = data.cache.get(key);
        if (value != null) {
          Object[] values = RowMeta.getRow(data.cacheValueRowMeta, value);
          long tk = data.cacheValueRowMeta.getInteger(values, 0);
          if (tk <= data.smallestCacheKey) {
            data.cache.remove(key); // this one has to go.
          }
        }
      }

      int sizeAfter = data.cache.size();
      if (isDetailed()) {
        logDetailed("Reduced the lookup cache from " + sizeBefore + " to " + sizeAfter + " rows.");
      }
    }

    if (isRowLevel()) {
      logRowlevel(
          "Cache store: key="
              + Arrays.toString(keyValues)
              + "    values="
              + Arrays.toString(returnValues));
    }
  }

  /**
   * @return the cache value row metadata. The items that are cached is basically the return row
   *     metadata:<br>
   *     - Technical key (Integer) - Version (Integer) -
   */
  private IRowMeta assembleCacheValueRowMeta() {
    // The technical key and version are always an Integer...
    return data.returnRowMeta.clone();
  }

  private Object[] getFromCache(Object[] keyValues, Date dateValue) throws HopValueException {
    if (data.cacheValueRowMeta == null) {
      // nothing in the cache yet, no lookup was ever performed
      if (data.returnRowMeta == null) {
        return null;
      }

      data.cacheValueRowMeta = assembleCacheValueRowMeta();
    }

    byte[] key = RowMeta.extractData(data.cacheKeyRowMeta, keyValues);
    byte[] value = data.cache.get(key);
    if (value != null) {
      Object[] row = RowMeta.getRow(data.cacheValueRowMeta, value);

      // See if the dateValue is between the from and to date ranges...
      // The last 2 values are from and to
      long time = dateValue.getTime();
      long from = 0L;
      long to = 0L;

      Date dateFrom = (Date) row[row.length - 2];
      if (dateFrom != null) {
        from = dateFrom.getTime();
      }
      Date dateTo = (Date) row[row.length - 1];
      if (dateTo != null) {
        to = dateTo.getTime();
      }

      if (time >= from && time < to) { // sanity check to see if we have the right version
        if (isRowLevel()) {
          logRowlevel(
              "Cache hit: key="
                  + data.cacheKeyRowMeta.getString(keyValues)
                  + "  values="
                  + data.cacheValueRowMeta.getString(row));
        }
        return row;
      }
    }
    return null;
  }

  public void checkDimZero() throws HopException {
    // Manually disabled
    if (meta.isUnknownRowCheckDisabled()) {
      return;
    }
    // Don't insert anything when running in lookup mode.
    //
    if (!meta.isUpdate()) {
      return;
    }

    // A single parameter: the not found TK value
    //
    IRowMeta paramsMeta = new RowMeta();
    paramsMeta.addValueMeta(data.tkFieldType);
    Object[] paramsData = {data.notFoundTk};

    DLFields f = meta.getFields();

    if (isAutoIncrement()) {
      // See if there are rows in the table
      // If so, we can't insert the unknown row anymore...
      //
      String sql =
          "SELECT count(*) FROM "
              + data.schemaTable
              + CONST_WHERE
              + data.databaseMeta.quoteField(f.getReturns().getKeyField())
              + " = ?";
      RowMetaAndData r = data.db.getOneRow(sql, paramsMeta, paramsData);
      Long count = r.getRowMeta().getInteger(r.getData(), 0);
      if (count != 0) {
        return; // Can't insert below the rows already in there...
      }
    }

    String sql =
        "SELECT count(*) FROM "
            + data.schemaTable
            + CONST_WHERE
            + data.databaseMeta.quoteField(f.getReturns().getKeyField())
            + " = ?";
    RowMetaAndData r = data.db.getOneRow(sql, paramsMeta, paramsData);
    Long count = r.getRowMeta().getInteger(r.getData(), 0);
    if (count == 0) {
      String insertSql = null;
      try {
        if (!data.databaseMeta.supportsAutoinc() || !isAutoIncrement()) {
          insertSql =
              "insert into "
                  + data.schemaTable
                  + "("
                  + data.databaseMeta.quoteField(f.getReturns().getKeyField())
                  + ", "
                  + data.databaseMeta.quoteField(f.getReturns().getVersionField())
                  + ") values (?, 1)";
        } else {
          insertSql =
              data.databaseMeta.getSqlInsertAutoIncUnknownDimensionRow(
                  data.schemaTable,
                  data.databaseMeta.quoteField(f.getReturns().getKeyField()),
                  data.databaseMeta.quoteField(f.getReturns().getVersionField()));
        }

        data.db.execStatement(data.databaseMeta.stripCR(insertSql), paramsMeta, paramsData);
      } catch (HopException e) {
        throw new HopDatabaseException(
            "Error inserting 'unknown' row in dimension [" + data.schemaTable + "] : " + insertSql,
            e);
      }
    }
  }

  private void validateFieldsAndMetadata(DLFields f) throws HopException {
    // 1. Retrieve target database table fields
    IRowMeta tableFields;
    try {
      tableFields = data.db.getTableFieldsMeta(data.realSchemaName, data.realTableName);
    } catch (Exception e) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "DimensionLookup.Exception.UnableToReadTableMetadata", data.schemaTable),
          e);
    }
    if (tableFields == null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "DimensionLookup.Exception.UnableToReadTableMetadata", data.schemaTable));
    }

    // 2. Validate core database columns exist
    String tkField = f.getReturns().getKeyField();
    if (StringUtils.isNotEmpty(tkField)) {
      if (tableFields.indexOfValue(tkField) < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "DimensionLookup.Exception.TechnicalKeyFieldNotFound",
                tkField,
                data.schemaTable));
      }
    } else {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "DimensionLookupMeta.Error.NoTechnicalKeySpecified"));
    }

    String versionField = f.getReturns().getVersionField();
    if (StringUtils.isNotEmpty(versionField)) {
      if (tableFields.indexOfValue(versionField) < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "DimensionLookup.Exception.VersionFieldNotFound",
                versionField,
                data.schemaTable));
      }
    } else {
      if (meta.isUpdate()) {
        throw new HopTransformException(
            BaseMessages.getString(PKG, "DimensionLookupMeta.CheckResult.VersionKeyRequired"));
      }
    }

    String fromField = f.getDate().getFrom();
    if (StringUtils.isNotEmpty(fromField)) {
      if (tableFields.indexOfValue(fromField) < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "DimensionLookup.Exception.StartDateFromFieldNotFound",
                fromField,
                data.schemaTable));
      }
    } else {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "DimensionLookupMeta.CheckResult.StartKeyRequired"));
    }

    String toField = f.getDate().getTo();
    if (StringUtils.isNotEmpty(toField)) {
      if (tableFields.indexOfValue(toField) < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "DimensionLookup.Exception.StartDateToFieldNotFound",
                toField,
                data.schemaTable));
      }
    } else {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "DimensionLookupMeta.CheckResult.EndKeyRequired"));
    }

    // 3. Validate key lookup columns in database table
    for (DLKey key : f.getKeys()) {
      String keyLookup = key.getLookup();
      if (StringUtils.isNotEmpty(keyLookup)) {
        if (tableFields.indexOfValue(keyLookup) < 0) {
          throw new HopTransformException(
              BaseMessages.getString(
                  PKG,
                  "DimensionLookup.Exception.LookupKeyFieldNotFound",
                  keyLookup,
                  data.schemaTable));
        }
      }
    }

    // 4. Validate output/update lookup columns in database table
    for (DLField field : f.getFields()) {
      if (isLookupOrUpdateTypeWithArgument(meta.isUpdate(), field)) {
        String fieldLookup = field.getLookup();
        if (StringUtils.isNotEmpty(fieldLookup)) {
          if (tableFields.indexOfValue(fieldLookup) < 0) {
            throw new HopTransformException(
                BaseMessages.getString(
                    PKG,
                    "DimensionLookup.Exception.LookupOrUpdateFieldNotFound",
                    fieldLookup,
                    data.schemaTable));
          }
        }
      }
    }

    // 5. Validate input stream fields
    // Date Field
    String dateName = f.getDate().getName();
    if (StringUtils.isNotEmpty(dateName)) {
      if (data.inputRowMeta.indexOfValue(dateName) < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG, "DimensionLookup.Exception.DateFieldNameNotFound", dateName));
      }
    }

    // Technical Key Source Field
    if (f.getReturns().getCreationMethod() == TechnicalKeyCreationMethod.FIELD) {
      String tkSourceField = resolve(meta.getTkSourceField());
      if (StringUtils.isEmpty(tkSourceField) || data.inputRowMeta.indexOfValue(tkSourceField) < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG, "DimensionLookup.Exception.TkSourceFieldNotFound", tkSourceField));
      }
    }

    // Keys in stream
    for (DLKey key : f.getKeys()) {
      if (data.inputRowMeta.indexOfValue(key.getName()) < 0) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG, CONST_DIMENSION_LOOKUP_EXCEPTION_KEY_FIELD_NOT_FOUND, key.getName()));
      }
    }

    // Update source fields in stream (only if update is true)
    if (meta.isUpdate()) {
      for (DLField field : f.getFields()) {
        if (isLookupOrUpdateTypeWithArgument(meta.isUpdate(), field)) {
          if (data.outputRowMeta.indexOfValue(field.getName()) < 0) {
            throw new HopTransformException(
                BaseMessages.getString(
                    PKG, "DimensionLookup.Exception.UpdateSourceFieldNotFound", field.getName()));
          }
        }
      }
    }
  }

  @Override
  public boolean init() {

    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("hop.transform.dimension.update", meta.isUpdate());
    attributes.put("hop.transform.cache.capacity", (long) meta.getCacheSize());
    attributes.put("hop.transform.cache.preload_configured", meta.isPreloadingCache());
    attributes.put("hop.transform.db.commit_size", (long) meta.getCommitSize());
    attributes.put("hop.transform.db.batch_configured", meta.isUseBatchUpdate());
    if (meta.getFields() != null) {
      attributes.put(
          "hop.transform.dimension.key_count",
          (long) (meta.getFields().getKeys() == null ? 0 : meta.getFields().getKeys().size()));
      attributes.put(
          "hop.transform.dimension.field_count",
          (long) (meta.getFields().getFields() == null ? 0 : meta.getFields().getFields().size()));
    }
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);

    if (!super.init()) {
      return false;
    }

    data.minDate = meta.getMinDate();
    data.maxDate = meta.getMaxDate();

    data.realSchemaName = resolve(meta.getSchemaName());
    data.realTableName = resolve(meta.getTableName());

    if (meta.isUsingStartDateAlternative()) {
      data.startDateAlternative = meta.getStartDateAlternative();
    }
    if (data.startDateAlternative == null) {
      data.startDateAlternative = NONE;
    }

    data.databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);

    if (data.databaseMeta == null) {
      logError(
          BaseMessages.getString(
              PKG, "DimensionLookup.Init.ConnectionMissing", getTransformName()));
      return false;
    }
    data.db = new Database(this, this, data.databaseMeta);
    try {
      data.db.connect();

      if (isDetailed()) {
        logDetailed(BaseMessages.getString(PKG, "DimensionLookup.Log.ConnectedToDB"));
      }
      data.db.setCommit(meta.getCommitSize());
      data.useSavepoints = data.db.isUsingRowSavepoints(getTransformMeta().isDoingErrorHandling());

      return true;
    } catch (HopException ke) {
      logError(
          BaseMessages.getString(PKG, "DimensionLookup.Log.ErrorOccurredInProcessing")
              + ke.getMessage());
    }

    return false;
  }

  @Override
  public void dispose() {
    if (data.db != null) {
      try {
        if (!data.db.isAutoCommit()) {
          if (getErrors() == 0) {
            data.db.commit();
          } else {
            data.db.rollback();
          }
        }
      } catch (HopDatabaseException e) {
        logError(
            BaseMessages.getString(PKG, "DimensionLookup.Log.ErrorOccurredInProcessing")
                + e.getMessage());
      } finally {
        for (PreparedStatement statement :
            new PreparedStatement[] {
              data.prepStatementLookup,
              data.prepStatementInsert,
              data.prepStatementUpdate,
              data.prepStatementDimensionUpdate,
              data.prepStatementPunchThrough
            }) {
          try {
            data.db.closePreparedStatement(statement);
          } catch (Exception e) {
            logError("Unable to close a prepared statement", e);
          }
        }
        data.db.disconnect();
      }
    }
    super.dispose();
  }
}
