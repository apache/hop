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

package org.apache.hop.core.row;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import javax.annotation.Nullable;
import org.apache.avro.generic.GenericRecord;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopEofException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.xml.XmlHandler;
import org.w3c.dom.Node;

public class RowMeta implements IRowMeta {
  public static final String XML_META_TAG = "row-meta";
  public static final String XML_DATA_TAG = "row-data";

  private final ReentrantReadWriteLock lock;
  private final RowMetaCache cache;
  List<IValueMeta> valueMetaList;
  List<Integer> needRealClone;

  /**
   * Immutable view of {@link #valueMetaList}, replaced wholesale under the write lock whenever the
   * list changes. Index and size lookups happen for every field of every row, so they read this
   * instead of taking the read lock; a reader sees either the array from before a mutation or the
   * one from after it, which is the same guarantee the read lock gave. Never null and never mutated
   * in place - always replaced via {@link #refreshSnapshot()}.
   */
  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private volatile IValueMeta[] snapshot;

  public RowMeta() {
    this(new ArrayList<>(), new RowMetaCache());
  }

  /**
   * Copy constructor for clone
   *
   * @param rowMeta
   * @throws HopPluginException
   */
  private RowMeta(RowMeta rowMeta, Integer targetType) throws HopPluginException {
    this(new ArrayList<>(rowMeta.valueMetaList.size()), new RowMetaCache(rowMeta.cache));
    for (IValueMeta iValueMeta : rowMeta.valueMetaList) {
      valueMetaList.add(
          ValueMetaFactory.cloneValueMeta(
              iValueMeta, targetType == null ? iValueMeta.getType() : targetType));
    }
    this.needRealClone = rowMeta.needRealClone;
    // the delegated constructor above snapshotted an empty list; republish now that it is filled
    refreshSnapshot();
  }

  private RowMeta(List<IValueMeta> valueMetaList, RowMetaCache rowMetaCache) {
    lock = new ReentrantReadWriteLock();
    this.cache = rowMetaCache;
    this.valueMetaList = valueMetaList;
    this.needRealClone = new ArrayList<>();
    refreshSnapshot();
  }

  /**
   * Publish the current contents of {@link #valueMetaList} to {@link #snapshot}. Must be called
   * while holding the write lock, after every change to the list, so that lock-free readers cannot
   * observe a snapshot that disagrees with the list.
   */
  private void refreshSnapshot() {
    snapshot = valueMetaList.toArray(new IValueMeta[0]);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RowMeta rowMeta = (RowMeta) o;
    if (valueMetaList.size() != rowMeta.size()) {
      return false;
    }
    for (int i = 0; i < valueMetaList.size(); i++) {
      IValueMeta thisValue = valueMetaList.get(i);
      IValueMeta thatValue = rowMeta.getValueMeta(i);
      if (!thisValue.equals(thatValue)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public int hashCode() {
    return Objects.hash(valueMetaList);
  }

  @Override
  public RowMeta clone() {
    lock.readLock().lock();
    try {
      return new RowMeta(this, null);
    } catch (Exception e) {
      throw new HopRuntimeException(e);
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * This method copies the row metadata and sets all values to the specified type (usually String)
   *
   * @param targetType The target type
   * @return The cloned metadata
   * @throws org.apache.hop.core.exception.HopValueException if the target type could not be loaded
   *     from the plugin registry
   * @deprecated To parse text into these fields, use {@link
   *     org.apache.hop.core.row.value.ValueMetaFactory#createParseRowMeta(IRowMeta)}.
   */
  @Override
  @Deprecated(since = "2.21")
  public IRowMeta cloneToType(int targetType) throws HopValueException {
    lock.readLock().lock();
    try {
      return new RowMeta(this, targetType);
    } catch (HopPluginException e) {
      throw new HopValueException(e);
    } finally {
      lock.readLock().unlock();
    }
  }

  @Override
  public String toString() {
    StringBuilder buffer = new StringBuilder();
    lock.readLock().lock();
    try {
      boolean notFirst = false;
      for (IValueMeta valueMeta : valueMetaList) {
        if (notFirst) {
          buffer.append(", ");
        } else {
          notFirst = true;
        }
        buffer.append("[").append(valueMeta.toString()).append("]");
      }
      return buffer.toString();
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * @return the list of value metadata
   */
  @Override
  public List<IValueMeta> getValueMetaList() {
    List<IValueMeta> copy;

    lock.readLock().lock();
    try {
      copy = new ArrayList<>(valueMetaList);
    } finally {
      lock.readLock().unlock();
    }
    // kept for backward compatibility
    return Collections.unmodifiableList(copy);
  }

  /**
   * @param valueMetaList the list of valueMeta to set
   */
  @Override
  public void setValueMetaList(List<IValueMeta> valueMetaList) {
    lock.writeLock().lock();
    try {
      this.valueMetaList = valueMetaList;
      this.cache.invalidate();
      long nameChanges = ValueMetaBase.getNameChanges();
      for (int i = 0, len = valueMetaList.size(); i < len; i++) {
        IValueMeta valueMeta = valueMetaList.get(i);
        cache.storeMapping(valueMeta.getName(), i);
        cache.knownNames.add(valueMeta.getName());
        cache.noteAdded(valueMeta);
      }
      this.cache.markComplete(nameChanges);
      // The row goes on using the caller's list, which the caller may still change.
      this.cache.externalList = true;
      this.needRealClone = null;
      refreshSnapshot();
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * @return the number of values in the row
   */
  @Override
  public int size() {
    // Read from the snapshot rather than taking the read lock: this runs for every field of every
    // row, and the lock showed up as a measurable share of transform time.
    return snapshot.length;
  }

  /**
   * @return true if there are no elements in the row metadata
   */
  @Override
  @JsonIgnore
  public boolean isEmpty() {
    lock.readLock().lock();
    try {
      return valueMetaList.isEmpty();
    } finally {
      lock.readLock().unlock();
    }
  }

  @Override
  public boolean exists(IValueMeta meta) {
    return (meta != null) && searchValueMeta(meta.getName()) != null;
  }

  /**
   * Resolves an existing column index for duplicate detection. Must be called with the write lock
   * held.
   *
   * <p>A cache hit is checked against the current name, so it is always right. A miss is only
   * trusted when {@link RowMetaCache#isMissProven(String, int)}: the cache is complete for every
   * add, insert and replace, no named value meta has been renamed since it was last checked, and
   * every name involved lower-cases like plain ASCII, so the lower-cased cache keys agree with
   * {@link String#equalsIgnoreCase(String)}. Otherwise the cache is completed once from the list -
   * picking up value metas renamed in place - and asked again, or, for names whose case folding the
   * cache keys cannot represent, the list is scanned as {@link #indexOfValue(String)} does. This
   * avoids scanning on every add (that scan made adding n fields O(n&sup2;)).
   */
  private Integer indexOfExistingValueMetaIgnoreCase(String name) {
    if (Utils.isEmpty(name)) {
      return null;
    }
    Integer index = cache.findAndCompare(name, valueMetaList);
    if (index != null || cache.isMissProven(name, valueMetaList.size())) {
      return index;
    }
    if (RowMetaCache.lowerCasesLikeAscii(name)) {
      cache.revalidate(valueMetaList);
      if (!cache.unsafeNames) {
        return cache.findAndCompare(name, valueMetaList);
      }
    }
    int found = indexOfValue(name);
    return found < 0 ? null : found;
  }

  /**
   * Add a metadata value. If a value with the same name already exists, it gets renamed.
   *
   * @param meta The metadata value to add
   */
  @Override
  public void addValueMeta(IValueMeta meta) {
    if (meta != null) {
      lock.writeLock().lock();
      try {
        IValueMeta newMeta;
        Integer existsIdx = indexOfExistingValueMetaIgnoreCase(meta.getName());
        if (existsIdx == null) {
          newMeta = meta;
        } else {
          newMeta = renameValueMetaIfInRow(meta, null);
        }
        int sz = valueMetaList.size();
        valueMetaList.add(newMeta);
        cache.storeMapping(newMeta.getName(), sz);
        cache.knownNames.add(newMeta.getName());
        cache.noteAdded(newMeta);
        needRealClone = null;
        refreshSnapshot();
      } finally {
        lock.writeLock().unlock();
      }
    }
  }

  /**
   * Add a metadata value on a certain location in the row. If a value with the same name already
   * exists, it gets renamed. Remember to change the data row according to this.
   *
   * @param index The index where the metadata value needs to be put in the row
   * @param meta The metadata value to add to the row
   */
  @Override
  public void addValueMeta(int index, IValueMeta meta) {
    if (meta != null) {
      lock.writeLock().lock();
      try {
        IValueMeta newMeta;
        Integer existsIdx = indexOfExistingValueMetaIgnoreCase(meta.getName());
        if (existsIdx == null) {
          newMeta = meta;
        } else {
          newMeta = renameValueMetaIfInRow(meta, null);
        }
        valueMetaList.add(index, newMeta);
        // If data is inserted at the index position, the subsequent data will be moved one step
        // backwards.
        cache.insertAtMapping(newMeta.getName(), index);
        if (index <= cache.knownNames.size()) {
          cache.knownNames.add(index, newMeta.getName());
        }
        cache.noteAdded(newMeta);
        needRealClone = null;
        refreshSnapshot();
      } finally {
        lock.writeLock().unlock();
      }
    }
  }

  /**
   * Get the value metadata on the specified index.
   *
   * @param index The index to get the value metadata from
   * @return The value metadata specified by the index.
   */
  @Override
  public IValueMeta getValueMeta(int index) {
    // Snapshot read instead of the read lock, for the same reason as size(). Read the volatile
    // once into a local so the bounds check and the access cannot straddle a mutation.
    IValueMeta[] current = snapshot;
    if ((index >= 0) && (index < current.length)) {
      return current[index];
    } else {
      return null;
    }
  }

  /**
   * Like {@link #getValueMeta(int)}, but fails with a clear message instead of returning null when
   * there is no field at the given index.
   *
   * @param index the index of the field
   * @return the value metadata at that index, never null
   * @throws HopValueException when the index is outside of this row metadata
   */
  private IValueMeta getExistingValueMeta(int index) throws HopValueException {
    IValueMeta meta = getValueMeta(index);
    if (meta == null) {
      throw new HopValueException(
          "No field at index " + index + " in a row with " + size() + " field(s)");
    }
    return meta;
  }

  /**
   * Replaces a value meta entry in the row metadata with another one
   *
   * @param index The index in the row to replace at
   * @param valueMeta the metadata to replace with
   */
  @Override
  public void setValueMeta(int index, IValueMeta valueMeta) {
    if (valueMeta != null) {
      lock.writeLock().lock();
      try {
        IValueMeta old = valueMetaList.get(index);
        IValueMeta newMeta = valueMeta;

        // try to check if a ValueMeta with the same name already exists
        int existsIndex = indexOfValue(valueMeta.getName());
        // if it exists and it's not in the requested position
        // we need to take care of renaming
        if (existsIndex >= 0 && existsIndex != index) {
          newMeta = renameValueMetaIfInRow(valueMeta, null);
        }
        valueMetaList.set(index, newMeta);
        cache.replaceMapping(old.getName(), newMeta.getName(), index);
        if (index < cache.knownNames.size()) {
          cache.knownNames.set(index, newMeta.getName());
        }
        cache.noteAdded(newMeta);
        if (!Utils.isEmpty(old.getName()) && !old.getName().equalsIgnoreCase(newMeta.getName())) {
          // The old name's entry is gone; if the row held that name twice (setValueMetaList allows
          // it) the other one is no longer mapped, so the next duplicate check completes the cache.
          cache.complete = false;
        }
        needRealClone = null;
        refreshSnapshot();
      } finally {
        lock.writeLock().unlock();
      }
    }
  }

  /**
   * Get a String value from a row of data. Convert data if this needed.
   *
   * @param dataRow the row of data
   * @param index the index
   * @return The string found on that position in the row
   * @throws HopValueException in case there was a problem converting the data.
   */
  @Override
  public String getString(Object[] dataRow, int index) throws HopValueException {
    if (dataRow == null) {
      return null;
    }
    IValueMeta meta = getExistingValueMeta(index);
    return meta.getString(dataRow[index]);
  }

  /**
   * Get an Integer value from a row of data. Convert data if this needed.
   *
   * @param dataRow the row of data
   * @param index the index
   * @return The integer found on that position in the row
   * @throws HopValueException in case there was a problem converting the data.
   */
  @Override
  public Long getInteger(Object[] dataRow, int index) throws HopValueException {
    if (dataRow == null) {
      return null;
    }
    IValueMeta meta = getExistingValueMeta(index);
    return meta.getInteger(dataRow[index]);
  }

  /**
   * Get a Number value from a row of data. Convert data if this needed.
   *
   * @param dataRow the row of data
   * @param index the index
   * @return The number found on that position in the row
   * @throws HopValueException in case there was a problem converting the data.
   */
  @Override
  public Double getNumber(Object[] dataRow, int index) throws HopValueException {
    if (dataRow == null) {
      return null;
    }
    IValueMeta meta = getExistingValueMeta(index);
    return meta.getNumber(dataRow[index]);
  }

  /**
   * Get a Date value from a row of data. Convert data if this needed.
   *
   * @param dataRow the row of data
   * @param index the index
   * @return The date found on that position in the row
   * @throws HopValueException in case there was a problem converting the data.
   */
  @Override
  public Date getDate(Object[] dataRow, int index) throws HopValueException {
    if (dataRow == null) {
      return null;
    }
    IValueMeta meta = getExistingValueMeta(index);
    return meta.getDate(dataRow[index]);
  }

  /**
   * Get a BigNumber value from a row of data. Convert data if this needed.
   *
   * @param dataRow the row of data
   * @param index the index
   * @return The bignumber found on that position in the row
   * @throws HopValueException in case there was a problem converting the data.
   */
  @Override
  public BigDecimal getBigNumber(Object[] dataRow, int index) throws HopValueException {
    if (dataRow == null) {
      return null;
    }
    IValueMeta meta = getExistingValueMeta(index);
    return meta.getBigNumber(dataRow[index]);
  }

  /**
   * Get a Boolean value from a row of data. Convert data if this needed.
   *
   * @param dataRow the row of data
   * @param index the index
   * @return The boolean found on that position in the row
   * @throws HopValueException in case there was a problem converting the data.
   */
  @Override
  @Nullable
  public Boolean getBoolean(Object[] dataRow, int index) throws HopValueException {
    if (dataRow == null) {
      return null;
    }
    IValueMeta meta = getExistingValueMeta(index);
    return meta.getBoolean(dataRow[index]);
  }

  /**
   * Get a Binary value from a row of data. Convert data if this needed.
   *
   * @param dataRow the row of data
   * @param index the index
   * @return The binary found on that position in the row
   * @throws HopValueException in case there was a problem converting the data.
   */
  @Override
  public byte[] getBinary(Object[] dataRow, int index) throws HopValueException {
    if (dataRow == null) {
      return null;
    }
    IValueMeta meta = getExistingValueMeta(index);
    return meta.getBinary(dataRow[index]);
  }

  /**
   * Estimates the size in bytes of a row from the Java types of its values only. No metadata
   * (IRowMeta / IValueMeta) is used. Strings use getBytes().length; other types use fixed
   * estimates. Use this when you have only the raw row (e.g. from getRowFrom) and no row meta.
   *
   * @param dataRow the row (maybe null)
   * @return estimated size in bytes, or null if row is null (no data)
   */
  public static Long getRowSizeEstimateFromRow(Object[] dataRow) {
    if (dataRow == null) {
      return null;
    }

    long total = 0L;
    for (Object v : dataRow) {
      total += estimateSize(v);
    }
    return total;
  }

  /**
   * Estimates the size in bytes of a row from the Java types of its values only
   *
   * @param v data
   * @return estimated size in bytes
   */
  private static long estimateSize(Object v) {
    if (v == null) {
      return 0;
    }

    return switch (v) {
      case String s -> s.getBytes().length;
      case byte[] b -> b.length;
      case BigDecimal ignored -> 32;
      case Number ignored -> 8;

      case Date ignored -> 8;
      case Boolean ignored -> 1;
      case UUID ignored -> 36;

      case JsonNode jn -> jn.toString().length() * 2L;
      case GenericRecord gr -> gr.toString().length() * 2L;
      case InetAddress ia -> ia.getHostAddress().length() * 2L;

      default -> 64;
    };
  }

  /**
   * Estimates the size in bytes of a row from the Java types of its values only. No metadata
   * (IRowMeta / IValueMeta) is used. Strings use length*2 as a byte estimate (no allocation).
   *
   * @param dataRow the row (may be null)
   * @return estimated size in bytes, or null if row is null (no data)
   */
  @Override
  public Long getRowSizeEstimate(Object[] dataRow) {
    return getRowSizeEstimateFromRow(dataRow);
  }

  /**
   * Determines whether a value in a row is null. A value is null when the object is null or when
   * it's an empty String
   *
   * @param dataRow The row of data
   * @param index the index to reference
   * @return true if the value on the index is null.
   * @throws HopValueException in case there is a conversion error (only thrown in case of lazy
   *     conversion)
   */
  @Override
  public boolean isNull(Object[] dataRow, int index) throws HopValueException {
    if (dataRow == null) {
      // I guess so...
      return true;
    }
    return getExistingValueMeta(index).isNull(dataRow[index]);
  }

  /**
   * @return a cloned Object[] object.
   * @throws HopValueException in case something is not quite right with the expected data
   */
  @Override
  public Object[] cloneRow(Object[] objects) throws HopValueException {
    return cloneRow(objects, objects.clone());
  }

  /**
   * @return a cloned Object[] object.
   * @throws HopValueException in case something is not quite right with the expected data
   */
  @Override
  public Object[] cloneRow(Object[] objects, Object[] newObjects) throws HopValueException {
    lock.readLock().lock();
    try {
      // The list is built once; only take the write lock when it still has to be built,
      // not on every row that gets cloned.
      List<Integer> list = needRealClone;
      if (list == null) {
        lock.readLock().unlock();
        try {
          list = getOrCreateValuesThatNeedRealClone(valueMetaList);
        } finally {
          lock.readLock().lock();
        }
      }
      for (Integer i : list) {
        IValueMeta valueMeta = valueMetaList.get(i);
        newObjects[i] = valueMeta.cloneValueData(objects[i]);
      }
      return newObjects;
    } finally {
      lock.readLock().unlock();
    }
  }

  @VisibleForTesting
  List<Integer> getOrCreateValuesThatNeedRealClone(List<IValueMeta> values) {
    lock.writeLock().lock();
    try {
      if (needRealClone == null) {
        int len = values.size();
        needRealClone = new ArrayList<>(len);
        for (int i = 0; i < len; i++) {
          IValueMeta valueMeta = values.get(i);
          if (valueMeta.requiresRealClone()) {
            needRealClone.add(i);
          }
        }
      }
    } finally {
      lock.writeLock().unlock();
    }
    return needRealClone;
  }

  @Override
  public String getString(Object[] dataRow, String valueName, String defaultValue)
      throws HopValueException {
    int index = indexOfValue(valueName);
    if (index < 0) {
      return defaultValue;
    }
    return getString(dataRow, index);
  }

  @Override
  public Long getInteger(Object[] dataRow, String valueName, Long defaultValue)
      throws HopValueException {
    int index = indexOfValue(valueName);
    if (index < 0) {
      return defaultValue;
    }
    return getInteger(dataRow, index);
  }

  @Override
  public Date getDate(Object[] dataRow, String valueName, Date defaultValue)
      throws HopValueException {
    int index = indexOfValue(valueName);
    if (index < 0) {
      return defaultValue;
    }
    return getDate(dataRow, index);
  }

  @Override
  public Boolean getBoolean(Object[] dataRow, String valueName, Boolean defaultValue)
      throws HopValueException {
    int index = indexOfValue(valueName);
    if (index < 0) {
      return defaultValue;
    }
    return getBoolean(dataRow, index);
  }

  /**
   * Searches the index of a value meta with a given name
   *
   * @param valueName the name of the value metadata to look for
   * @return the index or -1 in case we didn't find the value
   */
  @Override
  public int indexOfValue(String valueName) {
    if (valueName == null) {
      return -1;
    }

    lock.readLock().lock();
    try {
      Integer index = cache.findAndCompare(valueName, valueMetaList);
      for (int i = 0; (index == null) && (i < valueMetaList.size()); i++) {
        if (valueName.equalsIgnoreCase(valueMetaList.get(i).getName())) {
          index = i;
          // it is possible, that several threads can call storing simultaneously
          // but it makes no harm as they will put the same value,
          // because valueMetaList is defended from modifications by read lock
          cache.storeMapping(valueName, index);
          needRealClone = null;
        }
      }
      if (index == null) {
        return -1;
      }
      return index;
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Searches for a value with a certain name in the value meta list
   *
   * @param valueName The value name to search for
   * @return The value metadata or null if nothing was found
   */
  @Override
  public IValueMeta searchValueMeta(String valueName) {
    lock.readLock().lock();
    try {
      Integer index = indexOfValue(valueName);
      if (index < 0) {
        return null;
      }
      return valueMetaList.get(index);
    } finally {
      lock.readLock().unlock();
    }
  }

  @Override
  public void addRowMeta(IRowMeta rowMeta) {
    for (int i = 0; i < rowMeta.size(); i++) {
      addValueMeta(rowMeta.getValueMeta(i));
    }
  }

  /**
   * Merge the values of row r to this Row. The values that are not yet in the row are added
   * unchanged. The values that are in the row are renamed to name_2, name_3, etc.
   *
   * @param r The row to be merged with this row
   */
  @Override
  public void mergeRowMeta(IRowMeta r) {
    mergeRowMeta(r, null);
  }

  /**
   * Merge the values of row r to this Row. The fields that are not yet in the row are added
   * unchanged. The fields that are in the row are renamed to name_2, name_3, etc. If the fields are
   * renamed, the provided originTransformName will be assigned as the origin transform for those
   * fields.
   *
   * @param r The row to be merged with this row
   * @param originTransformName The name to use as the origin transform
   */
  @Override
  public void mergeRowMeta(IRowMeta r, String originTransformName) {
    lock.writeLock().lock();
    try {
      for (int x = 0; x < r.size(); x++) {
        IValueMeta field = r.getValueMeta(x);
        String fieldName = field.getName();
        boolean exists =
            Utils.isEmpty(fieldName)
                ? searchValueMeta(fieldName) != null
                : indexOfExistingValueMetaIgnoreCase(fieldName) != null;
        if (!exists) {
          addValueMeta(field); // Not in list yet: add
        } else {
          // We want to rename the field to Name[2], Name[3], ...
          //
          addValueMeta(renameValueMetaIfInRow(field, originTransformName));
        }
      }
    } finally {
      lock.writeLock().unlock();
    }
  }

  private IValueMeta renameValueMetaIfInRow(IValueMeta valueMeta, String originTransform) {
    // We want to rename the field to Name[2], Name[3], ...
    //
    int index = 1;
    String name = valueMeta.getName() + "_" + index;
    // Called with the write lock held; the candidate is never empty, so the complete-cache lookup
    // answers exactly what searchValueMeta(name) would.
    while (indexOfExistingValueMetaIgnoreCase(name) != null) {
      index++;
      name = valueMeta.getName() + "_" + index;
    }

    // Create a copy of the valueMeta object to make sure we don't rename any other value meta
    // objects.
    // It's only being renamed because of the addition to THIS row metadata object, not another.
    //
    IValueMeta copy = valueMeta.clone();

    // OK, this is the new name and origin to pick
    //
    long nameChangesBefore = ValueMetaBase.getNameChanges();
    copy.setName(name);
    if (copy instanceof ValueMetaBase) {
      // renaming the copy (not in this row) bumped the global counter; don't let our own rename
      // force a full revalidation on the next add
      cache.ownRenameDone(nameChangesBefore);
    }
    if (originTransform != null) {
      copy.setOrigin(originTransform);
    }
    return copy;
  }

  /**
   * Get an array of the names of all the Values in the Row.
   *
   * @return an array of Strings: the names of all the Values in the Row.
   */
  @Override
  @JsonIgnore
  public String[] getFieldNames() {
    lock.readLock().lock();
    try {
      String[] retval = new String[size()];

      for (int i = 0; i < size(); i++) {
        String valueName = getValueMeta(i).getName();
        retval[i] = valueName == null ? "" : valueName;
      }

      return retval;
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Write ONLY the specified data to the outputStream
   *
   * @throws HopFileException in case things go awry
   */
  @Override
  public void writeData(DataOutputStream outputStream, Object[] data) throws HopFileException {
    lock.readLock().lock();
    try {
      // Write all values in the row
      for (int i = 0; i < size(); i++) {
        getValueMeta(i).writeData(outputStream, data[i]);
      }

      // If there are 0 values in the row, we write a marker flag to be able to detect an EOF on the
      // other end (sockets etc.)
      //
      if (size() == 0) {
        try {
          outputStream.writeBoolean(true);
        } catch (IOException e) {
          throw new HopFileException("Error writing marker flag", e);
        }
      }
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Write ONLY the specified metadata to the outputStream
   *
   * @throws HopFileException in case things go awry
   */
  @Override
  public void writeMeta(DataOutputStream outputStream) throws HopFileException {
    lock.readLock().lock();
    try {
      // First handle the number of fields in a row
      try {
        outputStream.writeInt(size());
      } catch (IOException e) {
        throw new HopFileException("Unable to write nr of metadata values", e);
      }

      // Write all values in the row
      for (int i = 0; i < size(); i++) {
        getValueMeta(i).writeMeta(outputStream);
      }
    } finally {
      lock.readLock().unlock();
    }
  }

  public RowMeta(DataInputStream inputStream) throws HopFileException, SocketTimeoutException {
    this();

    int nr;
    try {
      nr = inputStream.readInt();
    } catch (SocketTimeoutException e) {
      throw e;
    } catch (EOFException e) {
      throw new HopEofException(
          "End of file while reading the number of metadata values in the row metadata", e);
    } catch (IOException e) {
      throw new HopFileException("Unable to read nr of metadata values: " + e, e);
    }

    for (int i = 0; i < nr; i++) {
      try {
        int type = inputStream.readInt();
        IValueMeta valueMeta = ValueMetaFactory.createValueMeta(type);
        valueMeta.readMetaData(inputStream);
        addValueMeta(valueMeta);
      } catch (EOFException e) {
        throw new HopEofException(e);
      } catch (Exception e) {
        throw new HopFileException(this + " : Unable to read row metadata from input stream", e);
      }
    }
  }

  @Override
  public Object[] readData(DataInputStream inputStream)
      throws HopFileException, SocketTimeoutException {
    lock.readLock().lock();
    try {
      Object[] data = new Object[size()];
      for (int i = 0; i < size(); i++) {
        data[i] = getValueMeta(i).readData(inputStream);
      }
      if (size() == 0) {
        try {
          inputStream.readBoolean();
        } catch (EOFException e) {
          throw new HopEofException(e);
        } catch (SocketTimeoutException e) {
          throw e;
        } catch (IOException e) {
          throw new HopFileException(
              this + " : Unable to read the marker flag data from input stream", e);
        }
      }
      return data;
    } finally {
      lock.readLock().unlock();
    }
  }

  @Override
  public void clear() {
    lock.writeLock().lock();
    try {
      valueMetaList.clear();
      cache.invalidate();
      cache.markComplete(ValueMetaBase.getNameChanges());
      needRealClone = null;
      refreshSnapshot();
    } finally {
      lock.writeLock().unlock();
    }
  }

  @Override
  public void removeValueMeta(String valueName) throws HopValueException {
    lock.writeLock().lock();
    try {
      int index = indexOfValue(valueName);
      if (index < 0) {
        throw new HopValueException(
            "Unable to find value metadata with name '" + valueName + "', so I can't delete it.");
      }
      removeValueMeta(index);
    } finally {
      lock.writeLock().unlock();
    }
  }

  @Override
  public void removeValueMeta(int index) {
    lock.writeLock().lock();
    try {
      valueMetaList.remove(index);
      cache.invalidate();
      needRealClone = null;
      refreshSnapshot();
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * @return a string with a description of all the metadata values of the complete row of metadata
   */
  @Override
  public String toStringMeta() {
    StringBuilder buffer = new StringBuilder();
    lock.readLock().lock();
    try {
      boolean notFirst = false;
      for (IValueMeta valueMeta : valueMetaList) {
        if (notFirst) {
          buffer.append(", ");
        } else {
          notFirst = true;
        }
        buffer.append("[").append(valueMeta.toStringMeta()).append("]");
      }
      return buffer.toString();
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Get the string representation of the data in a row of data
   *
   * @param row the row of data to convert to string
   * @return the row of data in string form
   * @throws HopValueException in case of a conversion error
   */
  @Override
  public String getString(Object[] row) throws HopValueException {
    lock.readLock().lock();
    try {
      StringBuilder buffer = new StringBuilder();
      for (int i = 0; i < size(); i++) {
        if (i > 0) {
          buffer.append(", ");
        }
        buffer.append("[");
        buffer.append(getString(row, i));
        buffer.append("]");
      }
      return buffer.toString();
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Get an array of strings showing the name of the values in the row padded to a maximum length,
   * followed by the types of the values.
   *
   * @param maxlen The length to which the name will be padded.
   * @return an array of strings: the names and the types of the fieldnames in the row.
   */
  @Override
  public String[] getFieldNamesAndTypes(int maxlen) {
    lock.readLock().lock();
    try {
      final int size = size();
      String[] retval = new String[size];

      for (int i = 0; i < size; i++) {
        IValueMeta v = getValueMeta(i);
        retval[i] = Const.rightPad(v.getName(), maxlen) + "   (" + v.getTypeDesc() + ")";
      }

      return retval;
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Compare 2 rows with each other using certain values in the rows and also considering the
   * specified ascending clauses of the value metadata.
   *
   * @param rowData1 The first row of data
   * @param rowData2 The second row of data
   * @param fieldnrs the fields to compare on (in that order)
   * @return 0 if the rows are considered equal, -1 is data1 is smaller, 1 if data2 is smaller.
   * @throws HopValueException
   */
  @Override
  public int compare(Object[] rowData1, Object[] rowData2, int[] fieldnrs)
      throws HopValueException {
    // No read lock: one snapshot per call is as consistent as the lock was, see #snapshot
    IValueMeta[] valueMetas = snapshot;
    for (int fieldnr : fieldnrs) {
      IValueMeta valueMeta = valueMetas[fieldnr];

      int cmp = valueMeta.compare(rowData1[fieldnr], rowData2[fieldnr]);
      if (cmp != 0) {
        return cmp;
      }
    }

    return 0;
  }

  /**
   * Compare 2 rows with each other for equality using certain values in the rows and also
   * considering the case sensitivity flag.
   *
   * @param rowData1 The first row of data
   * @param rowData2 The second row of data
   * @param fieldnrs the fields to compare on (in that order)
   * @return true if the rows are considered equal, false if they are not.
   * @throws HopValueException
   */
  @Override
  public boolean equals(Object[] rowData1, Object[] rowData2, int[] fieldnrs)
      throws HopValueException {
    // No read lock: one snapshot per call is as consistent as the lock was, see #snapshot
    IValueMeta[] valueMetas = snapshot;
    for (int fieldnr : fieldnrs) {
      IValueMeta valueMeta = valueMetas[fieldnr];

      int cmp = valueMeta.compare(rowData1[fieldnr], rowData2[fieldnr]);
      if (cmp != 0) {
        return false;
      }
    }

    return true;
  }

  /**
   * Compare 2 rows with each other using certain values in the rows and also considering the
   * specified ascending clauses of the value metadata.
   *
   * @param rowData1 The first row of data
   * @param rowData2 The second row of data
   * @param fieldnrs1 The indexes of the values to compare in the first row
   * @param fieldnrs2 The indexes of the values to compare with in the second row
   * @return 0 if the rows are considered equal, -1 is data1 is smaller, 1 if data2 is smaller.
   * @throws HopValueException
   */
  @Override
  public int compare(Object[] rowData1, Object[] rowData2, int[] fieldnrs1, int[] fieldnrs2)
      throws HopValueException {
    int len = Math.min(fieldnrs1.length, fieldnrs2.length);
    // No read lock: one snapshot per call is as consistent as the lock was, see #snapshot
    IValueMeta[] valueMetas = snapshot;
    for (int i = 0; i < len; i++) {
      IValueMeta valueMeta = valueMetas[fieldnrs1[i]];

      int cmp = valueMeta.compare(rowData1[fieldnrs1[i]], rowData2[fieldnrs2[i]]);
      if (cmp != 0) {
        return cmp;
      }
    }

    return 0;
  }

  /**
   * Compare 2 rows with each other using certain values in the rows and also considering the
   * specified ascending clauses of the value metadata.
   *
   * @param rowData1 The first row of data
   * @param rowMeta2 the metadata of the second row of data
   * @param rowData2 The second row of data
   * @param fieldnrs1 The indexes of the values to compare in the first row
   * @param fieldnrs2 The indexes of the values to compare with in the second row
   * @return 0 if the rows are considered equal, -1 is data1 is smaller, 1 if data2 is smaller.
   * @throws HopValueException
   */
  @Override
  public int compare(
      Object[] rowData1, IRowMeta rowMeta2, Object[] rowData2, int[] fieldnrs1, int[] fieldnrs2)
      throws HopValueException {
    int len = Math.min(fieldnrs1.length, fieldnrs2.length);
    // No read lock: one snapshot per call is as consistent as the lock was, see #snapshot
    IValueMeta[] valueMetas = snapshot;
    for (int i = 0; i < len; i++) {
      IValueMeta valueMeta1 = valueMetas[fieldnrs1[i]];
      IValueMeta valueMeta2 = rowMeta2.getValueMeta(fieldnrs2[i]);

      int cmp = valueMeta1.compare(rowData1[fieldnrs1[i]], valueMeta2, rowData2[fieldnrs2[i]]);
      if (cmp != 0) {
        return cmp;
      }
    }

    return 0;
  }

  /**
   * Compare 2 rows with each other using all values in the rows and also considering the specified
   * ascending clauses of the value metadata.
   *
   * @param rowData1 The first row of data
   * @param rowData2 The second row of data
   * @return 0 if the rows are considered equal, -1 is data1 is smaller, 1 if data2 is smaller.
   * @throws HopValueException
   */
  @Override
  public int compare(Object[] rowData1, Object[] rowData2) throws HopValueException {
    // No read lock: one snapshot per call is as consistent as the lock was, see #snapshot
    IValueMeta[] valueMetas = snapshot;
    for (int i = 0; i < valueMetas.length; i++) {
      IValueMeta valueMeta = valueMetas[i];

      int cmp = valueMeta.compare(rowData1[i], rowData2[i]);
      if (cmp != 0) {
        return cmp;
      }
    }

    return 0;
  }

  /**
   * Calculates a simple hashCode of all the native data objects in the supplied row. This method
   * will return a better distribution of values for rows of numbers or rows with the same values in
   * different positions. NOTE: This method performs against the native values, not the values
   * returned by ValueMeta. This means that if you have two rows with different primitive values
   * ['2008-01-01:12:30'] and ['2008-01-01:00:00'] that use a format object to change the value (as
   * Date yyyy-MM-dd), the hashCodes will be different resulting in the two rows not being
   * considered equal via the hashCode even though compare() or equals() might consider them to be.
   *
   * @param rowData The data to calculate a hashCode with
   * @return the calculated hashCode
   * @throws HopValueException in case there is a data conversion error
   */
  @Override
  public int hashCode(Object[] rowData) throws HopValueException {
    // Only the values this row metadata describes: a row is usually longer than its metadata
    // (RowDataUtil.OVER_ALLOCATE_SIZE), and that padding must not change the hash. For a row of
    // exactly size() values the result is the same as Arrays.deepHashCode(rowData).
    int size = size();
    if (rowData != null && rowData.length > size) {
      return Arrays.deepHashCode(Arrays.copyOf(rowData, size));
    }
    return Arrays.deepHashCode(rowData);
  }

  /**
   * Calculates a hashcode of the converted value of all objects in the supplied row. This method
   * returns distinct values for nulls of different data types and will return the same hashCode for
   * different native values that have a ValueMeta converting them into the same value (e.g.
   * ['2008-01-01:12:30'] and ['2008-01-01:00:00'] as Date yyyy-MM-dd)
   *
   * @param rowData The data to calculate a hashCode with
   * @return the calculated hashCode
   * @throws HopValueException in case there is a data conversion error
   */
  @Override
  public int convertedValuesHashCode(Object[] rowData) throws HopValueException {
    if (rowData == null) {
      return 0;
    }

    int result = 1;
    lock.readLock().lock();
    try {
      for (int i = 0; i < rowData.length; i++) {
        result = 31 * result + getValueMeta(i).hashCode();
      }
      return result;
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Serialize a row of data to byte[]
   *
   * @param metadata the metadata to use
   * @param row the row of data
   * @return a serialized form of the data as a byte array
   */
  public static byte[] extractData(IRowMeta metadata, Object[] row) {
    try {
      ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
      DataOutputStream dataOutputStream = new DataOutputStream(byteArrayOutputStream);
      metadata.writeData(dataOutputStream, row);
      dataOutputStream.close();
      byteArrayOutputStream.close();
      return byteArrayOutputStream.toByteArray();
    } catch (Exception e) {
      throw new HopRuntimeException("Error serializing row to byte array", e);
    }
  }

  /**
   * Create a row of data bases on a serialized format (byte[])
   *
   * @param data the serialized data
   * @param metadata the metadata to use
   * @return a new row of data
   */
  public static Object[] getRow(IRowMeta metadata, byte[] data) {
    try {
      ByteArrayInputStream byteArrayInputStream = new ByteArrayInputStream(data);
      DataInputStream dataInputStream = new DataInputStream(byteArrayInputStream);
      return metadata.readData(dataInputStream);
    } catch (Exception e) {
      throw new HopRuntimeException("Error de-serializing row of data from byte array", e);
    }
  }

  /**
   * @return an XML representation of the row metadata
   * @throws IOException Thrown in case there is an (Base64/GZip) encoding problem
   */
  @Override
  @JsonIgnore
  public String getMetaXml() throws IOException {
    StringBuilder xml = new StringBuilder();

    xml.append("<").append(XML_META_TAG).append(">");

    lock.readLock().lock();
    try {
      for (int i = 0; i < size(); i++) {
        xml.append(getValueMeta(i).getMetaXml());
      }
    } finally {
      lock.readLock().unlock();
    }

    xml.append("</").append(XML_META_TAG).append(">");

    return xml.toString();
  }

  /**
   * Create a new row metadata object from XML
   *
   * @param node the XML node to deserialize from
   * @throws org.apache.hop.core.exception.HopException Thrown in case there is an (Base64/GZip)
   *     decoding problem
   */
  public RowMeta(Node node) throws HopException {
    this();

    int nrValues = XmlHandler.countNodes(node, ValueMetaBase.XML_META_TAG);
    for (int i = 0; i < nrValues; i++) {
      Node valueMetaNode = XmlHandler.getSubNodeByNr(node, ValueMetaBase.XML_META_TAG, i);

      // Load the base value metadata from XML. Add it as loaded: copying it through
      // ValueMetaFactory.cloneInfo() would drop the currency symbol, sort order and padding.
      int valueType = ValueMetaBase.getType(XmlHandler.getTagValue(valueMetaNode, "type"));
      IValueMeta valueMeta = ValueMetaFactory.createValueMeta(valueType);
      ValueMetaBase.loadBaseValueMetaFromXml(valueMeta, valueMetaNode);
      addValueMeta(valueMeta);
    }
  }

  /**
   * @param rowData the row of data to serialize as XML
   * @return an XML representation of the row data
   * @throws IOException Thrown in case there is an (Base64/GZip) encoding problem
   */
  @Override
  public String getDataXml(Object[] rowData) throws IOException {
    StringBuilder xml = new StringBuilder();

    xml.append("<").append(XML_DATA_TAG).append(">");

    lock.readLock().lock();
    try {
      for (int i = 0; i < size(); i++) {
        xml.append(getValueMeta(i).getDataXml(rowData[i]));
      }
    } finally {
      lock.readLock().unlock();
    }

    xml.append("</").append(XML_DATA_TAG).append(">");

    return xml.toString();
  }

  /**
   * Convert an XML node into binary data using the row metadata supplied.
   *
   * @param node The data row node
   * @return a row of data, converted from XML
   * @throws org.apache.hop.core.exception.HopException Thrown in case there is an (Base64/GZip)
   *     decoding problem
   */
  @Override
  public Object[] getRow(Node node) throws HopException {
    lock.readLock().lock();
    try {
      Object[] rowData = RowDataUtil.allocateRowData(size());

      for (int i = 0; i < size(); i++) {
        Node valueDataNode = XmlHandler.getSubNodeByNr(node, ValueMetaBase.XML_DATA_TAG, i);
        rowData[i] = getValueMeta(i).getValue(valueDataNode);
      }
      return rowData;
    } finally {
      lock.readLock().unlock();
    }
  }

  @VisibleForTesting
  static class RowMetaCache {
    @VisibleForTesting final Map<String, Integer> mapping;

    /**
     * True when {@link #mapping} holds an entry for every non-empty name in the row, so a miss
     * proves the name is absent. Only read and written with the owning row's write lock held,
     * except that a reader dropping a stale entry may clear it (never set it).
     */
    @VisibleForTesting volatile boolean complete;

    /**
     * True when a name was mapped whose lower-cased key may not agree with {@link
     * String#equalsIgnoreCase(String)}: a name with non-ASCII characters, or a capital I in a
     * default locale that lower-cases it to a dotless i. A miss can then not be trusted.
     */
    volatile boolean unsafeNames;

    /** True when the row uses a list its caller handed in and may still change. */
    volatile boolean externalList;

    /**
     * {@link ValueMetaBase#getNameChanges()} as read just before the cache was last proven
     * complete. If the counter moved since, some value meta may have been renamed in place, so a
     * miss has to be checked against the list again.
     */
    private volatile long validatedAtNameChanges;

    /**
     * True when the row holds a value meta whose renames the counter cannot see: one that does not
     * extend {@link ValueMetaBase}, or one without a name (naming an unnamed value meta does not
     * count as a rename). Misses are then always checked against the list, as before.
     */
    private volatile boolean alwaysValidate;

    /**
     * The name of every value meta, by position, as it was when it went into {@link #mapping}. When
     * renames may have happened, comparing these references with the current names is a cheap way
     * to prove nothing in this row changed, without rebuilding the mapping. Only used with the
     * owning row's write lock held (or its read lock, when cloning).
     */
    final List<String> knownNames;

    RowMetaCache() {
      this(new ConcurrentHashMap<>());
    }

    /**
     * Copy constructor for clone
     *
     * @param rowMetaCache
     */
    @SuppressWarnings("java:S3078") // copies a snapshot, no read-modify-write
    RowMetaCache(RowMetaCache rowMetaCache) {
      this(new ConcurrentHashMap<>(rowMetaCache.mapping));
      this.knownNames.addAll(rowMetaCache.knownNames);
      this.complete = rowMetaCache.complete;
      this.validatedAtNameChanges = rowMetaCache.validatedAtNameChanges;
      this.alwaysValidate = rowMetaCache.alwaysValidate;
      this.unsafeNames = rowMetaCache.unsafeNames;
      this.externalList = false; // the copy gets a list of its own
    }

    RowMetaCache(Map<String, Integer> mapping) {
      this.mapping = mapping;
      this.knownNames = new ArrayList<>();
      this.validatedAtNameChanges = ValueMetaBase.getNameChanges();
      this.complete = mapping.isEmpty();
    }

    /**
     * True when a miss in {@link #mapping} proves that no value meta in the row has the given name.
     *
     * @param name the name that was not found
     * @param listSize the current size of the row's list, which the cache must know in full
     */
    boolean isMissProven(String name, int listSize) {
      return complete
          && !alwaysValidate
          && !unsafeNames
          && !externalList
          && knownNames.size() == listSize
          && validatedAtNameChanges == ValueMetaBase.getNameChanges()
          && lowerCasesLikeAscii(name);
    }

    /**
     * True when the default-locale lower case of the name, which keys {@link #mapping}, matches
     * names exactly as {@link String#equalsIgnoreCase(String)} does: only ASCII characters, and no
     * capital I unless the default locale lower-cases it to a plain i (Turkish and Azerbaijani do
     * not).
     */
    static boolean lowerCasesLikeAscii(String name) {
      boolean capitalI = false;
      for (int i = 0, length = name.length(); i < length; i++) {
        char c = name.charAt(i);
        if (c >= 0x80) {
          return false;
        }
        capitalI |= c == 'I';
      }
      return !capitalI || "i".equals("I".toLowerCase());
    }

    private void noteMapped(String name) {
      if (!lowerCasesLikeAscii(name)) {
        unsafeNames = true;
      }
    }

    /**
     * Make a miss trustworthy again after renames may have happened. If every value meta still
     * carries the very name object it had when it was mapped, the mapping is still exact and only
     * the rename count is refreshed: an O(n) pass of reference checks. Otherwise the mapping is
     * completed from the list.
     */
    @SuppressWarnings("java:S4973") // identity on purpose, see the comment
    void revalidate(List<? extends IValueMeta> metas) {
      // read before checking: a rename during the check must invalidate this result again
      long nameChanges = ValueMetaBase.getNameChanges();
      int size = metas.size();
      if (complete && knownNames.size() == size) {
        boolean unchanged = true;
        for (int i = 0; i < size && unchanged; i++) {
          // identity on purpose: the same String object means setName was not called with a
          // different value since it was mapped; an equal copy only costs a full completion
          unchanged = metas.get(i).getName() == knownNames.get(i);
        }
        if (unchanged) {
          markComplete(nameChanges);
          return;
        }
      }
      complete(metas);
    }

    /** The mapping now covers every name, as of the given rename count. */
    void markComplete(long nameChanges) {
      validatedAtNameChanges = nameChanges;
      complete = true;
    }

    /** Record a value meta that was put in the row, see {@link #alwaysValidate}. */
    void noteAdded(IValueMeta valueMeta) {
      if (!(valueMeta instanceof ValueMetaBase) || Utils.isEmpty(valueMeta.getName())) {
        alwaysValidate = true;
      }
    }

    /**
     * The row renamed a fresh copy, which bumped the rename counter by one. If nothing else was
     * renamed meanwhile, the cache stays proven.
     */
    void ownRenameDone(long nameChangesBefore) {
      if (validatedAtNameChanges == nameChangesBefore
          && ValueMetaBase.getNameChanges() == nameChangesBefore + 1) {
        validatedAtNameChanges = nameChangesBefore + 1;
      }
    }

    /**
     * Fill in the missing names so a miss can be trusted again. Valid entries are kept, stale ones
     * are dropped, and every name not mapped yet gets its first occurrence - the index a scan of
     * the list would have found and cached.
     */
    void complete(List<? extends IValueMeta> metas) {
      // read before scanning: a rename during the scan must invalidate this result again
      long nameChanges = ValueMetaBase.getNameChanges();
      int size = metas.size();
      mapping
          .entrySet()
          .removeIf(
              e ->
                  e.getValue() >= size
                      || !e.getKey().equalsIgnoreCase(metas.get(e.getValue()).getName()));
      boolean unverifiable = false;
      unsafeNames = false;
      for (String key : mapping.keySet()) {
        noteMapped(key);
      }
      knownNames.clear();
      for (int i = 0; i < size; i++) {
        IValueMeta valueMeta = metas.get(i);
        String name = valueMeta.getName();
        knownNames.add(name);
        if (Utils.isEmpty(name)) {
          unverifiable = true;
        } else {
          mapping.putIfAbsent(name.toLowerCase(), i);
          noteMapped(name);
          unverifiable |= !(valueMeta instanceof ValueMetaBase);
        }
      }
      alwaysValidate = unverifiable;
      markComplete(nameChanges);
    }

    void invalidate() {
      mapping.clear();
      knownNames.clear();
      complete = false;
      // nothing is mapped any more; recomputed by complete() or noteAdded()
      alwaysValidate = false;
      unsafeNames = false;
    }

    void storeMapping(String name, int index) {
      if (Utils.isEmpty(name)) {
        return;
      }
      noteMapped(name);
      mapping.put(name.toLowerCase(), index);
    }

    void replaceMapping(String old, String current, int index) {
      if (!Utils.isEmpty(old)) {
        mapping.remove(old.toLowerCase());
      }
      storeMapping(current, index);
    }

    void insertAtMapping(String name, int index) {
      if (Utils.isEmpty(name) || index < 0) {
        return;
      }

      noteMapped(name);
      String key = name.toLowerCase();
      // For all values that are greater than or equal to the index, increment them by 1.
      mapping.replaceAll((k, v) -> v >= index ? v + 1 : v);
      mapping.put(key, index);
    }

    Integer findAndCompare(String name, List<? extends IValueMeta> metas) {
      if (Utils.isEmpty(name)) {
        return null;
      }

      name = name.toLowerCase();
      Integer index = mapping.get(name);
      if (index != null) {
        IValueMeta value = metas.get(index);
        if (!name.equalsIgnoreCase(value.getName())) {
          mapping.remove(name);
          complete = false;
          index = null;
        }
      }
      return index;
    }
  }
}
