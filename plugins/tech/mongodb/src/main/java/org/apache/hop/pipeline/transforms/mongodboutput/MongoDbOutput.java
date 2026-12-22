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

package org.apache.hop.pipeline.transforms.mongodboutput;

import com.mongodb.MongoException;
import com.mongodb.MongoExecutionTimeoutException;
import com.mongodb.client.result.InsertManyResult;
import com.mongodb.client.result.UpdateResult;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.mongo.MongoDbException;
import org.apache.hop.mongo.metadata.MongoDbConnection;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.bson.Document;

/**
 * Class providing an output transform for writing data to a MongoDB collection. Supports insert,
 * truncate, upsert, multi-update (update all matching docs) and modifier update (update only
 * certain fields) operations. Can also create and drop indexes based on one or more fields.
 */
public class MongoDbOutput extends BaseTransform<MongoDbOutputMeta, MongoDbOutputData> {
  private static final Class<?> PKG = MongoDbOutputMeta.class;
  private static final String CONST_UNKNOWN = "unknown";

  protected MongoDbOutputData.MongoTopLevel mongoTopLevelStructure =
      MongoDbOutputData.MongoTopLevel.INCONSISTENT;

  /** The batch size to use for insert operation */
  protected int batchInsertSize = 100;

  /** Holds a batch of rows converted to documents */
  protected List<Document> batch;

  /** Holds an original batch of rows (corresponding to the converted documents) */
  protected List<Object[]> batchRows;

  protected int writeRetries = MongoDbOutputMeta.RETRIES;
  protected int writeRetryDelay = MongoDbOutputMeta.RETRY_DELAY;

  public MongoDbOutput(
      TransformMeta transformMeta,
      MongoDbOutputMeta meta,
      MongoDbOutputData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] row = getRow();

    if (row == null) {
      // no more output

      // check any remaining buffered objects
      if (!Utils.isEmpty(batch)) {
        try {
          doBatch();
        } catch (MongoDbException e) {
          throw new HopException(e);
        }
      }

      // INDEXING - http://www.mongodb.org/display/DOCS/Indexes
      // Indexing is computationally expensive - it needs to be
      // done after all data is inserted and done in the BACKGROUND.

      // UNIQUE indexes (prevent duplicates on the
      // keys in the index) and SPARSE indexes (don't index docs that
      // don't have the key field) - current limitation is that SPARSE
      // indexes can only have a single field

      List<MongoDbOutputMeta.MongoIndex> indexes = meta.getMongoIndexes();
      if (!Utils.isEmpty(indexes)) {
        if (isBasic()) {
          logBasic(BaseMessages.getString(PKG, "MongoDbOutput.Messages.ApplyingIndexOpps"));
        }
        try {
          data.applyIndexes(indexes, getLogChannel(), meta.isTruncate());
        } catch (MongoDbException e) {
          throw new HopException(e);
        }
      }

      disconnect();
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;

      batchInsertSize = 100;

      String batchInsert = resolve(meta.getBatchInsertSize());
      if (!StringUtils.isEmpty(batchInsert)) {
        batchInsertSize = Integer.parseInt(batchInsert);
      }
      batch = new ArrayList<>(batchInsertSize);
      ExecutionAttributes.merge(
          this, java.util.Map.of("hop.mongodb.write.batch_size", (long) batchInsertSize));

      batchRows = new ArrayList<>();

      // output the same as the input
      data.setOutputRowMeta(getInputRowMeta());

      // scan for top-level JSON document insert and validate
      // field specification in this case.
      data.hasTopLevelJsonDocInsert =
          MongoDbOutputData.scanForInsertTopLevelJSONDoc(meta.getMongoFields());

      // first check our incoming fields against our meta data for
      // fields to
      // insert
      // this fields is came to transform input
      IRowMeta rmi = getInputRowMeta();

      // this fields we are going to use for mongo output
      List<MongoDbOutputMeta.MongoField> mongoFields = meta.getMongoFields();
      checkInputFieldsMatch(rmi, mongoFields);

      // copy and initialize mongo fields
      data.setMongoFields(meta.getMongoFields());
      data.init(MongoDbOutput.this);

      // check truncate
      if (meta.isTruncate()) {
        try {
          if (isBasic()) {
            logBasic(BaseMessages.getString(PKG, "MongoDbOutput.Messages.TruncatingCollection"));
          }
          data.getCollection().remove();
        } catch (Exception m) {
          disconnect();
          throw new HopException(m.getMessage(), m);
        }
      }
    }

    if (!isStopped()) {

      if (meta.isUpdate()) {
        Document updateQuery =
            MongoDbOutputData.getQueryObject(
                data.getMongoFields(),
                getInputRowMeta(),
                row,
                MongoDbOutput.this,
                mongoTopLevelStructure);

        if (isDebug()) {
          logDebug(
              BaseMessages.getString(
                  PKG, "MongoDbOutput.Messages.Debug.QueryForUpsert", updateQuery));
        }

        if (updateQuery != null) {
          // i.e. we have some non-null incoming query field values
          Document insertUpdate = null;

          // get the record to update the match with
          if (!meta.isModifierUpdate()) {
            // complete record replace or insert

            Object result =
                MongoDbOutputData.hopRowToMongo(
                    data.getMongoFields(),
                    getInputRowMeta(),
                    row,
                    mongoTopLevelStructure,
                    data.hasTopLevelJsonDocInsert);
            if (result instanceof Document) {
              insertUpdate = (Document) result;
            }
            if (isDebug()) {
              logDebug(
                  BaseMessages.getString(
                      PKG, "MongoDbOutput.Messages.Debug.InsertUpsertObject", insertUpdate));
            }

          } else {

            // specific field update (or insert)
            try {
              insertUpdate =
                  data.getModifierUpdateObject(
                      data.getMongoFields(),
                      getInputRowMeta(),
                      row,
                      MongoDbOutput.this,
                      mongoTopLevelStructure);
            } catch (MongoDbException e) {
              throw new HopException(e);
            }
            if (isDebug()) {
              logDebug(
                  BaseMessages.getString(
                      PKG, "MongoDbOutput.Messages.Debug.ModifierUpdateObject", insertUpdate));
            }
          }

          if (insertUpdate != null) {
            commitUpdate(updateQuery, insertUpdate, row);
          }
        }
      } else {
        // straight insert

        Object mongoInsert =
            MongoDbOutputData.hopRowToMongo(
                data.getMongoFields(),
                getInputRowMeta(),
                row,
                mongoTopLevelStructure,
                data.hasTopLevelJsonDocInsert);

        if (mongoInsert != null && mongoInsert instanceof Document) {
          batch.add((Document) mongoInsert);
          batchRows.add(row);
        }
        if (batch.size() == batchInsertSize) {
          if (isDetailed()) {
            logDetailed(BaseMessages.getString(PKG, "MongoDbOutput.Messages.CommitingABatch"));
          }
          try {
            doBatch();
          } catch (MongoDbException e) {
            throw new HopException(e);
          }
        }
      }
      putRow(data.getOutputRowMeta(), row);
      incrementLinesOutput();
    }

    return true;
  }

  protected void commitUpdate(Document updateQuery, Document insertUpdate, Object[] row)
      throws HopException {

    int retrys = 0;
    MongoException lastEx = null;

    while (retrys <= writeRetries && !isStopped()) {
      UpdateResult result = null;
      try {
        // TODO It seems that doing an update() via a secondary node does not
        // generate any sort of exception or error result! (at least via
        // driver version 2.11.1). Pipeline completes successfully
        // but no updates are made to the collection.
        // This is unlike doing an insert(), which generates
        // a MongoException if you are not talking to the primary. So we need
        // some logic to check whether or not the connection configuration
        // contains the primary in the replica set and give feedback if it
        // doesnt
        try {
          result =
              data.getCollection()
                  .update(updateQuery, insertUpdate, meta.isUpsert(), meta.isMulti());
        } catch (MongoDbException e) {
          throw new MongoException(e.getMessage(), e);
        }
      } catch (MongoException me) {
        lastEx = me;
        retrys++;
        if (retrys <= writeRetries) {
          logError(
              BaseMessages.getString(
                  PKG, "MongoDbOutput.Messages.Error.ErrorWritingToMongo", me.toString()));
          if (isBasic()) {
            logBasic(
                BaseMessages.getString(
                    PKG, "MongoDbOutput.Messages.Message.Retry", writeRetryDelay));
          }
          try {
            Thread.sleep(writeRetryDelay * 1000);

          } catch (InterruptedException e) {
            // Do nothing
          }
        }
      }

      if (result != null) {
        break;
      }
    }

    if ((retrys > writeRetries || isStopped()) && lastEx != null) {

      // Send this one to the error stream if doing error handling
      if (getTransformMeta().isDoingErrorHandling()) {
        putError(getInputRowMeta(), row, 1, lastEx.getMessage(), "", "MongoDbOutput");
      } else {
        throw new HopException(lastEx);
      }
    }
  }

  protected UpdateResult batchRetryUsingSave(boolean lastRetry)
      throws MongoException, HopException, MongoDbException {
    UpdateResult result = null;
    int count = 0;
    if (isBasic()) {
      logBasic(
          BaseMessages.getString(PKG, "MongoDbOutput.Messages.CurrentBatchSize", batch.size()));
    }
    for (int i = 0, len = batch.size(); i < len; i++) {
      Document toTry = batch.get(i);
      Object[] correspondingRow = batchRows.get(i);
      try {
        result = data.getCollection().save(toTry);
        count++;
      } catch (MongoException ex) {
        if (!lastRetry) {
          if (isBasic()) {
            logBasic(
                BaseMessages.getString(
                    PKG, "MongoDbOutput.Messages.SuccessfullySavedXDocuments", count));
          }
          batch = copyExceptFirst(count, batch);
          batchRows = copyExceptFirst(count, batchRows);
          throw ex;
        }

        // Send this one to the error stream if doing error handling
        if (getTransformMeta().isDoingErrorHandling()) {
          putError(getInputRowMeta(), correspondingRow, 1, ex.getMessage(), "", "MongoDbOutput");
        } else {
          batch = copyExceptFirst(i + 1, batch);
          batchRows = copyExceptFirst(i + 1, batchRows);
          throw ex;
        }
      }
    }

    batch.clear();
    batchRows.clear();

    if (isBasic()) {
      logBasic(
          BaseMessages.getString(PKG, "MongoDbOutput.Messages.SuccessfullySavedXDocuments", count));
    }

    return result;
  }

  private static <T> List<T> copyExceptFirst(int amount, List<T> list) {
    return new ArrayList<>(list.subList(amount, list.size()));
  }

  /**
   * Writes the documents of the current batch when a batch of rows is complete, such as at the end
   * of a Beam bundle: the next rows may never come.
   */
  @Override
  public void batchComplete() throws HopException {
    if (!Utils.isEmpty(batch)) {
      try {
        doBatch();
      } catch (MongoDbException e) {
        throw new HopException(e);
      }
    }
  }

  protected void doBatch() throws HopException, MongoDbException {
    int retries = 0;
    MongoException lastEx = null;

    while (retries <= writeRetries && !isStopped()) {
      InsertManyResult result = null;
      try {
        if (retries == 0) {
          result = data.getCollection().insert(batch);
        } else {
          // fall back to save
          if (isBasic()) {
            logBasic(
                BaseMessages.getString(
                    PKG, "MongoDbOutput.Messages.SavingIndividualDocsInCurrentBatch"));
          }
          batchRetryUsingSave(retries == writeRetries);
          result = null; // Signal success via different path
          break;
        }
      } catch (MongoException me) {
        // avoid exception if a timeout issue occurred and it was exactly the first attempt
        boolean shouldNotBeAvoided = !isTimeoutException(me) && (retries == 0);
        if (shouldNotBeAvoided) {
          lastEx = me;
        }
        retries++;
        if (retries <= writeRetries) {
          if (shouldNotBeAvoided) {
            // skip logging error
            // however do not skip saving elements separately during next attempt to prevent losing
            // data
            logError(
                BaseMessages.getString(
                    PKG, "MongoDbOutput.Messages.Error.ErrorWritingToMongo", me.toString()));
            if (isBasic()) {
              logBasic(
                  BaseMessages.getString(
                      PKG, "MongoDbOutput.Messages.Message.Retry", writeRetryDelay));
            }
          }
          try {
            Thread.sleep(writeRetryDelay * 1000);

          } catch (InterruptedException e) {
            // Do nothing
          }
        }
      }

      if (result != null) {
        break;
      }
    }

    if ((retries > writeRetries || isStopped()) && lastEx != null) {
      throw new HopException(lastEx);
    }

    batch.clear();
    batchRows.clear();
  }

  private static boolean isTimeoutException(MongoException me) {
    return (me instanceof MongoExecutionTimeoutException);
  }

  @Override
  public boolean init() {
    ExecutionAttributes.merge(
        this,
        java.util.Map.of(
            "hop.mongodb.write.truncate", meta.isTruncate(),
            "hop.mongodb.write.update", meta.isUpdate(),
            "hop.mongodb.write.upsert", meta.isUpsert(),
            "hop.mongodb.write.multi", meta.isMulti(),
            "hop.mongodb.write.modifier_update", meta.isModifierUpdate()));

    if (super.init()) {

      try {
        if (!StringUtils.isEmpty(meta.getWriteRetries())) {
          writeRetries = Const.toInt(meta.getWriteRetries(), MongoDbOutputMeta.RETRIES);
          ExecutionAttributes.merge(
              this, java.util.Map.of("hop.mongodb.write.retry_limit", (long) writeRetries));
        }

        if (!StringUtils.isEmpty(meta.getWriteRetryDelay())) {
          writeRetryDelay = Const.toInt(meta.getWriteRetryDelay(), MongoDbOutputMeta.RETRY_DELAY);
        }

        String connectionName = resolve(meta.getConnectionName());

        try {
          data.connection =
              metadataProvider.getSerializer(MongoDbConnection.class).load(connectionName);
        } catch (Exception e) {
          throw new Exception(
              BaseMessages.getString(
                  PKG, "MongoDbOutput.ErrorMessage.ErrorLoadingMongoDbConnection", connectionName));
        }
        if (data.connection == null) {
          throw new Exception(
              BaseMessages.getString(
                  PKG, "MongoDbOutput.ErrorMessage.MongoDbConnection.NotFound", connectionName));
        }

        String databaseName = resolve(data.connection.getDbName());
        if (StringUtils.isEmpty(databaseName)) {
          throw new Exception(
              BaseMessages.getString(PKG, "MongoDbOutput.ErrorMessage.NoDBSpecified"));
        }

        String collection = resolve(meta.getCollection());
        if (StringUtils.isEmpty(collection)) {
          throw new Exception(
              BaseMessages.getString(PKG, "MongoDbOutput.Messages.Error.NoCollectionSpecified"));
        }

        if (!StringUtils.isEmpty(data.connection.getAuthenticationUser())) {
          if (isBasic()) {
            String authInfo =
                BaseMessages.getString(
                    PKG,
                    "MongoDbOutput.Message.NormalAuthentication",
                    resolve(data.connection.getAuthenticationUser()));

            logBasic(authInfo);
          }
        }

        // init connection constructs a MongoCredentials object if necessary
        data.clientWrapper = data.connection.createWrapper(this, getLogChannel());

        if (StringUtils.isEmpty(collection)) {
          throw new HopException(
              BaseMessages.getString(PKG, "MongoDbOutput.Messages.Error.NoCollectionSpecified"));
        }
        data.createCollection(databaseName, collection);
        data.setCollection(data.getConnection().getCollection(databaseName, collection));

        try {
          mongoTopLevelStructure =
              MongoDbOutputData.checkTopLevelConsistency(meta.getMongoFields(), MongoDbOutput.this);

          if (mongoTopLevelStructure == MongoDbOutputData.MongoTopLevel.INCONSISTENT) {
            logError(
                BaseMessages.getString(
                    PKG, "MongoDbOutput.Messages.Error.InconsistentMongoTopLevel"));
            return false;
          }
        } catch (HopException e) {
          logError(e.getMessage());
          return false;
        }

        return true;
      } catch (UnknownHostException ex) {
        String hostname = data.connection != null ? data.connection.getHostname() : CONST_UNKNOWN;
        logError(
            BaseMessages.getString(PKG, "MongoDbOutput.Messages.Error.UnknownHost", hostname), ex);
        return false;
      } catch (Exception e) {
        String hostname = data.connection != null ? data.connection.getHostname() : CONST_UNKNOWN;
        String port = data.connection != null ? data.connection.getPort() : CONST_UNKNOWN;
        logError(
            BaseMessages.getString(
                PKG, "MongoDbOutput.Messages.Error.ProblemConnecting", hostname, port),
            e);
        return false;
      }
    }

    return false;
  }

  protected void disconnect() {
    if (data != null && data.getConnection() != null) {
      try {
        data.getConnection().dispose();
      } catch (MongoDbException e) {
        logError(e.getMessage());
      }
    }
  }

  @Override
  public void dispose() {
    disconnect();
    super.dispose();
  }

  final void checkInputFieldsMatch(IRowMeta rmi, List<MongoDbOutputMeta.MongoField> mongoFields)
      throws HopException {
    Set<String> expected = new HashSet<>(mongoFields.size(), 1);
    Set<String> actual = new HashSet<>(rmi.getFieldNames().length, 1);
    for (MongoDbOutputMeta.MongoField field : mongoFields) {
      String mongoMatch = resolve(field.incomingFieldName);
      expected.add(mongoMatch);
    }
    for (int i = 0; i < rmi.size(); i++) {
      String metaFieldName = rmi.getValueMeta(i).getName();
      actual.add(metaFieldName);
    }

    // check that all expected fields is available in transform input meta
    if (!actual.containsAll(expected)) {
      // in this case some fields willn't be found in input transform meta
      expected.removeAll(actual);
      StringBuffer b = new StringBuffer();
      for (String name : expected) {
        b.append("'").append(name).append("', ");
      }
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "MongoDbOutput.Messages.MongoField.Error.FieldsNotFoundInMetadata",
              b.toString()));
    }

    boolean found = actual.removeAll(expected);
    if (!found) {
      throw new HopException(
          BaseMessages.getString(PKG, "MongoDbOutput.Messages.Error.NotInsertingAnyFields"));
    }

    if (!actual.isEmpty()) {
      // we have some fields that will not be inserted.
      StringBuffer b = new StringBuffer();
      for (String name : actual) {
        b.append("'").append(name).append("', ");
      }
      // just put a log record on it
      if (isBasic()) {
        logBasic(
            BaseMessages.getString(
                PKG, "MongoDbOutput.Messages.FieldsNotToBeInserted", b.toString()));
      }
    }
  }
}
