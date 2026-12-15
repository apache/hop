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
package org.apache.hop.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.scope.IHopScope;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class DbCacheTest {

  @AfterEach
  void restoreTheProcessWideCache() {
    DbCache.setScope(null);
  }

  @Test
  void entriesAreRemovedPerConnection() {
    DbCache cache = DbCache.getInstance();
    cache.clear(null);

    cache.put(new DbCacheEntry("one", "select * from t"), rowMeta());
    cache.put(new DbCacheEntry("two", "select * from t"), rowMeta());

    cache.clear("ONE");

    assertNull(cache.get(new DbCacheEntry("one", "select * from t")));
    assertNotNull(cache.get(new DbCacheEntry("two", "select * from t")));
  }

  @Test
  void aRowQueriedAcrossAClearIsNotStored() {
    DbCache cache = DbCache.getInstance();
    cache.clear(null);
    int generation = cache.getGeneration();
    cache.clear(null);

    assertFalse(
        cache.putIfCurrent(new DbCacheEntry("one", "select * from t"), rowMeta(), generation));
    assertNull(cache.get(new DbCacheEntry("one", "select * from t")));
  }

  @Test
  void aRowQueriedAfterAClearIsStored() {
    DbCache cache = DbCache.getInstance();
    cache.clear(null);
    int generation = cache.getGeneration();

    assertTrue(
        cache.putIfCurrent(new DbCacheEntry("one", "select * from t"), rowMeta(), generation));
    assertEquals(
        "a", cache.get(new DbCacheEntry("one", "select * from t")).getValueMeta(0).getName());
  }

  @Test
  void clearingBumpsTheGeneration() {
    DbCache cache = DbCache.getInstance();

    int before = cache.getGeneration();
    cache.put(new DbCacheEntry("one", "select * from t"), rowMeta());
    assertEquals(before, cache.getGeneration(), "storing an entry is not a change of generation");

    cache.clear(null);
    int afterClearAll = cache.getGeneration();
    assertNotEquals(before, afterClearAll);

    cache.clear("one");
    assertNotEquals(afterClearAll, cache.getGeneration(), "clearing one connection counts as well");
  }

  @Test
  void concurrentClearsAreAllCounted() throws Exception {
    DbCache cache = DbCache.getInstance();
    int threads = 8;
    int clearsPerThread = 1000;
    int before = cache.getGeneration();

    ExecutorService executor = Executors.newFixedThreadPool(threads);
    CountDownLatch start = new CountDownLatch(1);
    List<Future<Void>> futures = new ArrayList<>();
    try {
      for (int t = 0; t < threads; t++) {
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  assertSame(cache, DbCache.getInstance());
                  for (int i = 0; i < clearsPerThread; i++) {
                    cache.clear("one");
                  }
                  return null;
                }));
      }
      start.countDown();
    } finally {
      executor.shutdown();
    }
    assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
    for (Future<Void> future : futures) {
      future.get(); // rethrows any assertion failure from the worker threads
    }

    assertEquals(before + threads * clearsPerThread, cache.getGeneration());
  }

  @Test
  void everyTenantHasACacheOfItsOwn() {
    DbCache.setScope(new PlainThreadScope());
    DbCacheEntry entry = new DbCacheEntry("crm", "same", "select * from t");
    DbCache tenantA = new DbCache();
    DbCache tenantB = new DbCache();

    DbCache.setInstance(tenantA);
    DbCache.getInstance().put(entry, rowMeta());

    DbCache.setInstance(tenantB);
    assertNull(DbCache.getInstance().get(entry), "the same entry of another tenant");
    DbCache.clearAll();

    DbCache.setInstance(tenantA);
    assertNotNull(DbCache.getInstance().get(entry), "cleared by another tenant");
  }

  @Test
  void nothingIsCachedWithoutACacheInScope() {
    DbCache.setScope(new PlainThreadScope());
    DbCacheEntry entry = new DbCacheEntry("crm", "same", "select * from t");
    DbCache cache = DbCache.getInstance();
    cache.setActive(true);

    cache.put(entry, rowMeta());

    assertFalse(cache.putIfCurrent(entry, rowMeta(), cache.getGeneration()));
    assertNull(cache.get(entry));
    assertEquals(0, cache.size());
  }

  @Test
  void aPooledThreadDoesNotKeepTheCacheOfAnEarlierTask() throws Exception {
    DbCache.setScope(new PlainThreadScope());
    DbCacheEntry entry = new DbCacheEntry("crm", "same", "select * from t");
    DbCache.setInstance(new DbCache());
    DbCache.getInstance().put(entry, rowMeta());

    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      assertNull(pool.submit(() -> DbCache.getInstance().get(entry)).get(), "from the submitter");
      pool.submit(
              () -> {
                DbCache.setInstance(new DbCache());
                DbCache.getInstance().put(entry, rowMeta());
                DbCache.setInstance(null);
              })
          .get();
      assertNull(pool.submit(() -> DbCache.getInstance().get(entry)).get(), "from the last task");
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void twoCachesAreNeverAtTheSameGeneration() {
    DbCache one = new DbCache();
    DbCache two = new DbCache();
    assertNotEquals(one.getGeneration(), two.getGeneration());

    one.clear(null);
    two.clear(null);
    assertNotEquals(one.getGeneration(), two.getGeneration());
  }

  @Test
  void theLeastRecentlyUsedEntryMakesRoom() {
    DbCache cache = new DbCache();
    for (int i = 0; i < DbCache.MAX_ENTRIES; i++) {
      cache.put(new DbCacheEntry("one", "select " + i), rowMeta());
    }
    assertNotNull(cache.get(new DbCacheEntry("one", "select 0")));

    cache.put(new DbCacheEntry("one", "one more"), rowMeta());

    assertEquals(DbCache.MAX_ENTRIES, cache.size());
    assertNotNull(cache.get(new DbCacheEntry("one", "select 0")));
    assertNull(cache.get(new DbCacheEntry("one", "select 1")));
  }

  /** What a runtime with pooled request threads installs: nothing is inherited. */
  private static class PlainThreadScope implements IHopScope<DbCache> {
    private final ThreadLocal<DbCache> value = new ThreadLocal<>();

    @Override
    public DbCache get() {
      return value.get();
    }

    @Override
    public void set(DbCache dbCache) {
      value.set(dbCache);
    }

    @Override
    public void remove() {
      value.remove();
    }
  }

  private RowMeta rowMeta() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("a"));
    return rowMeta;
  }
}
