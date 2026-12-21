/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.lucene.benchmark.jmh;

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.math3.distribution.ZipfDistribution;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.LRUQueryCache;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.util.BitDocIdSet;
import org.apache.lucene.util.FixedBitSet;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

@State(Scope.Group)
@Warmup(iterations = 5, time = 5)
@Measurement(iterations = 5, time = 5)
@Fork(
    value = 5,
    jvmArgsAppend = {"-Xmx1g", "-Xms1g", "-XX:+AlwaysPreTouch"})
public class LRUQueryCacheBenchmark {
  private static final int MAX_SIZE = 50000;
  private static final int MAX_SIZE_IN_BYTES = 10048576; // 10MB

  private static final int SEGMENTS = 50;

  // 16 = partitioned; 1 = single global lock (proxy for the pre-partition 10.x cache).
  @Param({"16", "1"})
  public int numberOfPartitions;

  private Query[] queries;
  private IndexReader.CacheHelper[] cacheHelpers;

  private LRUQueryCache.CacheAndCount sampleCacheAndCount;
  private LRUQueryCache queryCache;
  // Small cap so the working set overflows and eviction fires continuously.
  private static final long EVICTING_MAX_RAM_BYTES = 8L * 1024 * 1024; // 8MB
  private LRUQueryCache evictingCache;
  private int[] zipfKeys;
  private int[] zipfKeysForInvalidation;
  private AtomicBoolean[] invalidated;
  private final AtomicLong lastInvalidateNs = new AtomicLong(0);
  private static final long INVALIDATE_INTERVAL_NS = TimeUnit.MILLISECONDS.toNanos(2000);
  // Keep this small so background cleanup actually runs during a benchmark iteration.
  private static final long CACHE_BACKGROUND_CLEANUP_INTERVAL_MS = 100;
  private ScheduledExecutorService cleanUpScheduler;

  @Setup
  public void setup() {
    ZipfDistribution zipf = new ZipfDistribution(MAX_SIZE, 1.2);
    zipfKeys = new int[100_000];
    for (int i = 0; i < zipfKeys.length; i++) {
      zipfKeys[i] = zipf.sample() - 1;
    }
    ZipfDistribution zipfForInvalidation = new ZipfDistribution(MAX_SIZE / 100, 1.2);
    zipfKeysForInvalidation = new int[100_000];
    for (int i = 0; i < zipfKeys.length; i++) {
      zipfKeysForInvalidation[i] = zipfForInvalidation.sample() - 1;
    }
    invalidated = new AtomicBoolean[MAX_SIZE];
    for (int i = 0; i < MAX_SIZE; i++) {
      invalidated[i] = new AtomicBoolean(false);
    }
    queryCache =
        new LRUQueryCache(
            LRUQueryCache.Config.builder(MAX_SIZE * SEGMENTS * 16, MAX_SIZE_IN_BYTES * 16)
                .leavesToCache(_ -> true)
                .skipCacheFactor(100000)
                .numberOfPartitions(numberOfPartitions)
                .build());
    cleanUpScheduler =
        Executors.newSingleThreadScheduledExecutor(new DefaultCleanUpThreadFactory());
    cleanUpScheduler.scheduleWithFixedDelay(
        queryCache::cleanUp,
        CACHE_BACKGROUND_CLEANUP_INTERVAL_MS,
        CACHE_BACKGROUND_CLEANUP_INTERVAL_MS,
        TimeUnit.MILLISECONDS);

    evictingCache =
        new LRUQueryCache(
            LRUQueryCache.Config.builder(MAX_SIZE, EVICTING_MAX_RAM_BYTES)
                .leavesToCache(_ -> true)
                .skipCacheFactor(100000)
                .numberOfPartitions(numberOfPartitions)
                .build());

    this.queries = new Query[MAX_SIZE];
    for (int i = 0; i < MAX_SIZE; i++) {
      queries[i] = new TermQuery(new Term("field" + i, UUID.randomUUID().toString()));
    }
    this.cacheHelpers = new IndexReader.CacheHelper[SEGMENTS];
    for (int i = 0; i < SEGMENTS; i++) {
      this.cacheHelpers[i] =
          new IndexReader.CacheHelper() {
            private final IndexReader.CacheKey cacheKey = new IndexReader.CacheKey();

            @Override
            public IndexReader.CacheKey getKey() {
              return cacheKey;
            }

            @Override
            public void addClosedListener(IndexReader.ClosedListener listener) {}
          };
    }

    FixedBitSet bitSet = new FixedBitSet(10000);
    int cost = 0;
    final int interval = 12; // to keep it simple
    for (int i = 10; i < bitSet.length(); i += interval) {
      cost++;
      bitSet.set(i);
    }

    this.sampleCacheAndCount =
        new LRUQueryCache.CacheAndCount(
            new BitDocIdSet(bitSet, cost), cost); // Using same value for all cache entries.
  }

  @TearDown(Level.Iteration)
  public void tearDown() throws IOException {
    assert queryCache.getCacheSize() >= 0;
    assert queryCache.getCacheCount() > 0;
    assert queryCache.ramBytesUsed() >= 0;
    evictingCache.clear();
    queryCache.clear();
    assert queryCache.getCacheSize() == 0;
    assert queryCache.ramBytesUsed() == 0;
  }

  @TearDown(Level.Trial)
  public void shutDownCleanUpScheduler() {
    cleanUpScheduler.shutdownNow();
  }

  @Benchmark
  @Group("concurrent_putIfAbsent")
  @GroupThreads(8)
  public void testConcurrentPutIfAbsent() {
    int random = ThreadLocalRandom.current().nextInt(MAX_SIZE);
    queryCache.putIfAbsent(
        queries[random], this.sampleCacheAndCount, cacheHelpers[random & (SEGMENTS - 1)]);
  }

  // Eviction under contention: random (query, segment) over the full space against a small cache,
  // so the working set overflows and evictIfNecessary fires on almost every insert. Put-heavy.
  @Benchmark
  @Group("evictionHeavy")
  @GroupThreads(8)
  public void evictionHeavy_putIfAbsent() {
    int q = ThreadLocalRandom.current().nextInt(MAX_SIZE);
    int seg = ThreadLocalRandom.current().nextInt(SEGMENTS);
    evictingCache.putIfAbsent(queries[q], this.sampleCacheAndCount, cacheHelpers[seg]);
  }

  @Benchmark
  @Group("evictionHeavy")
  @GroupThreads(2)
  public LRUQueryCache.CacheAndCount evictionHeavy_get() {
    int q = ThreadLocalRandom.current().nextInt(MAX_SIZE);
    int seg = ThreadLocalRandom.current().nextInt(SEGMENTS);
    return evictingCache.get(queries[q], cacheHelpers[seg]);
  }

  // Worst case for query-only routing: one hot query, so all its entries share a single partition.
  @Benchmark
  @Group("hotSingleQuery")
  @GroupThreads(6)
  public LRUQueryCache.CacheAndCount hotSingleQuery_get() {
    int seg = ThreadLocalRandom.current().nextInt(SEGMENTS);
    return queryCache.get(queries[0], cacheHelpers[seg]);
  }

  @Benchmark
  @Group("hotSingleQuery")
  @GroupThreads(4)
  public void hotSingleQuery_putIfAbsent() {
    int seg = ThreadLocalRandom.current().nextInt(SEGMENTS);
    queryCache.putIfAbsent(queries[0], this.sampleCacheAndCount, cacheHelpers[seg]);
  }

  @Benchmark
  @Group("concurrentGetAndPuts_uniform")
  @GroupThreads(6)
  public LRUQueryCache.CacheAndCount concurrentGetAndPuts_get() {
    int random = ThreadLocalRandom.current().nextInt(MAX_SIZE);
    return queryCache.get(queries[random], cacheHelpers[random & (SEGMENTS - 1)]);
  }

  @Benchmark
  @Group("concurrentGetAndPuts_uniform")
  @GroupThreads(4)
  public void concurrentGetAndPuts_putIfAbsent() {
    int random = ThreadLocalRandom.current().nextInt(MAX_SIZE);
    queryCache.putIfAbsent(
        queries[random], this.sampleCacheAndCount, cacheHelpers[random & (SEGMENTS - 1)]);
  }

  @Benchmark
  @Group("concurrentGetAndPuts_zipf")
  @GroupThreads(6)
  public LRUQueryCache.CacheAndCount concurrentGetAndPuts_Zipf_get() {
    int key = zipfKeys[ThreadLocalRandom.current().nextInt(zipfKeys.length)];
    return queryCache.get(queries[key], cacheHelpers[key & (SEGMENTS - 1)]);
  }

  @Benchmark
  @Group("concurrentGetAndPuts_zipf")
  @GroupThreads(4)
  public void concurrentGetAndPuts_Zipf_putIfAbsent() {
    int key = zipfKeys[ThreadLocalRandom.current().nextInt(zipfKeys.length)];
    queryCache.putIfAbsent(
        queries[key], this.sampleCacheAndCount, cacheHelpers[key & (SEGMENTS - 1)]);
  }

  @Benchmark
  @Group("concurrentGetAndPutsWithInvalidate_zipf")
  @GroupThreads(6)
  public LRUQueryCache.CacheAndCount concurrentGetAndPutsWithInvalidate_get() {
    int k = zipfKeys[ThreadLocalRandom.current().nextInt(zipfKeys.length)];
    if (!invalidated[k].get()) {
      return queryCache.get(queries[k], cacheHelpers[k & (SEGMENTS - 1)]);
    } else {
      return null;
    }
  }

  @Benchmark
  @Group("concurrentGetAndPutsWithInvalidate_zipf")
  @GroupThreads(3)
  public void concurrentGetAndPutsWithInvalidate_putIfAbsent() {
    int k = zipfKeys[ThreadLocalRandom.current().nextInt(zipfKeys.length)];
    if (!invalidated[k].get()) {
      queryCache.putIfAbsent(queries[k], sampleCacheAndCount, cacheHelpers[k & (SEGMENTS - 1)]);
    }
  }

  @Benchmark
  @Group("concurrentGetAndPutsWithInvalidate_zipf")
  @GroupThreads(1)
  public void concurrentGetAndPutsWithInvalidate_invalidate() {
    long now = System.nanoTime();
    long last = lastInvalidateNs.get();

    if (now - last < INVALIDATE_INTERVAL_NS) {
      return; // skip
    }

    if (!lastInvalidateNs.compareAndSet(last, now)) {
      return;
    }
    int k =
        zipfKeysForInvalidation[
            ThreadLocalRandom.current().nextInt(zipfKeysForInvalidation.length)];
    if (!invalidated[k].compareAndSet(false, true)) {
      return; // Skip as already invalidated
    }
    queryCache.clearCoreCacheKey(cacheHelpers[k & (SEGMENTS - 1)].getKey());
    queryCache.clearQuery(queries[k]);
  }

  public static class DefaultCleanUpThreadFactory implements ThreadFactory {
    private final String namePrefix;

    public DefaultCleanUpThreadFactory() {
      this.namePrefix = "query-cache-cleanup-" + UUID.randomUUID();
    }

    @Override
    public Thread newThread(Runnable r) {
      Thread thread = new Thread(r, namePrefix);
      thread.setDaemon(true);
      thread.setPriority(Thread.NORM_PRIORITY);
      thread.setUncaughtExceptionHandler((_, e) -> {
        throw new RuntimeException(e);
      });
      return thread;
    }
  }
}
