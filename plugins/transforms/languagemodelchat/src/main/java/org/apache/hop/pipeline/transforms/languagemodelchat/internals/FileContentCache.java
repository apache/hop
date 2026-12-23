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
package org.apache.hop.pipeline.transforms.languagemodelchat.internals;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A bounded least-recently-used cache of file content read for prompt file references, keyed by the
 * resolved VFS path and validated against the last-modified time. Thread-safe: prompt rows resolve
 * on the transform's worker threads.
 */
public class FileContentCache {

  public static final int MAX_ENTRIES = 100;

  /** The cached content of one file. */
  @SuppressWarnings("java:S6218") // a value holder, never compared or hashed
  public record Entry(long lastModified, byte[] data, String mimeType) {}

  private final Map<String, Entry> entries = newEntriesMap();

  private static Map<String, Entry> newEntriesMap() {
    return new LinkedHashMap<>(16, 0.75f, true) {
      private static final long serialVersionUID = 1L;

      @Override
      protected boolean removeEldestEntry(Map.Entry<String, Entry> eldest) {
        return size() > MAX_ENTRIES;
      }
    };
  }

  /**
   * The cached entry for {@code path}, or null when absent or stale (the last-modified time
   * changed).
   */
  public synchronized Entry get(String path, long lastModified) {
    Entry entry = entries.get(path);
    return entry != null && entry.lastModified() == lastModified ? entry : null;
  }

  public synchronized void put(String path, Entry entry) {
    entries.put(path, entry);
  }

  /** The number of cached files. */
  public synchronized int size() {
    return entries.size();
  }
}
