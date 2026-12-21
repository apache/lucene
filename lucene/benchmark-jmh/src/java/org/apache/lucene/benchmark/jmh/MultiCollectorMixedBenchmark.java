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
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.MultiCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.SimpleCollector;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.FixedBitSet;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Benchmarks {@link MultiCollector} on a query whose bulk scorer passes matches to collectors in
 * windows of doc IDs via {@link LeafCollector#collect(FixedBitSet, int)}.
 *
 * <p>Sub-collectors either only implement {@link LeafCollector#collect(int)} ({@code perDoc},
 * {@code perDocValues}), and thus rely on the default {@link LeafCollector#collect(FixedBitSet,
 * int)}, or also implement bulk collection ({@code bulk}). {@code mixed} combines all three kinds.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xmx2g", "-Xms2g"})
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class MultiCollectorMixedBenchmark {

  private static final int NUM_DOCS = 1_000_000;
  private static final int NUM_VALUES = 1000;

  @Param({"2", "4"})
  public int numCollectors;

  /** Fraction of documents that match the query. */
  @Param({"0.05", "0.5"})
  public double matchRatio;

  @Param({"perDoc", "perDocValues", "bulk", "mixed"})
  public String subCollector;

  private Directory dir;
  private DirectoryReader reader;
  private IndexSearcher searcher;
  private Query query;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    dir = new ByteBuffersDirectory();
    try (IndexWriter w = new IndexWriter(dir, new IndexWriterConfig())) {
      Random r = new Random(0);
      for (int i = 0; i < NUM_DOCS; ++i) {
        Document doc = new Document();
        doc.add(new IntPoint("f", r.nextInt(NUM_VALUES)));
        doc.add(new NumericDocValuesField("v", r.nextInt(NUM_VALUES)));
        w.addDocument(doc);
      }
      w.forceMerge(1);
    }
    reader = DirectoryReader.open(dir);
    searcher = new IndexSearcher(reader);
    // Make sure that every iteration runs the query, rather than iterating a cached bit set
    searcher.setQueryCache(null);
    query = IntPoint.newRangeQuery("f", 0, (int) Math.round(matchRatio * NUM_VALUES) - 1);

    // This benchmark is only meaningful if hits are collected via bit sets
    BulkCollector check = new BulkCollector();
    searcher.search(query, new SubCollectorManager(List.of(check)));
    if (check.bitSetCalls == 0) {
      throw new IllegalStateException("Expected matches to be collected via bit sets");
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() throws IOException {
    reader.close();
    dir.close();
  }

  @Benchmark
  public long search() throws IOException {
    List<SubCollector> collectors = new ArrayList<>();
    for (int i = 0; i < numCollectors; ++i) {
      collectors.add(newSubCollector(i));
    }
    return searcher.search(query, new SubCollectorManager(collectors));
  }

  private SubCollector newSubCollector(int index) {
    return switch (subCollector) {
      case "perDoc" -> new PerDocCollector();
      case "perDocValues" -> new PerDocValuesCollector();
      case "bulk" -> new BulkCollector();
      case "mixed" ->
          switch (index % 3) {
            case 0 -> new PerDocCollector();
            case 1 -> new PerDocValuesCollector();
            default -> new BulkCollector();
          };
      default -> throw new IllegalArgumentException(subCollector);
    };
  }

  /**
   * Collects into the given sub-collectors, wrapped in a {@link MultiCollector} if there are more
   * than one. Only supports single-threaded searches.
   */
  private static class SubCollectorManager implements CollectorManager<Collector, Long> {

    private final List<SubCollector> collectors;
    private boolean called;

    SubCollectorManager(List<SubCollector> collectors) {
      this.collectors = collectors;
    }

    @Override
    public Collector newCollector() {
      if (called) {
        throw new IllegalStateException("Only single-threaded searches are supported");
      }
      called = true;
      return MultiCollector.wrap(collectors);
    }

    @Override
    public Long reduce(Collection<Collector> unused) {
      long result = 0;
      for (SubCollector collector : collectors) {
        result += collector.result;
      }
      return result;
    }
  }

  private abstract static class SubCollector extends SimpleCollector {
    long result;

    @Override
    public ScoreMode scoreMode() {
      return ScoreMode.COMPLETE_NO_SCORES;
    }
  }

  /** Does a minimal amount of work per doc, and relies on the default bulk collection. */
  private static class PerDocCollector extends SubCollector {
    @Override
    public void collect(int doc) {
      result += doc;
    }
  }

  /** Reads a doc value per doc, and relies on the default bulk collection. */
  private static class PerDocValuesCollector extends SubCollector {
    private NumericDocValues values;

    @Override
    protected void doSetNextReader(LeafReaderContext context) throws IOException {
      values = DocValues.getNumeric(context.reader(), "v");
    }

    @Override
    public void collect(int doc) throws IOException {
      if (values.advanceExact(doc)) {
        result += values.longValue();
      }
    }
  }

  /** Counts hits, and implements bulk collection. */
  private static class BulkCollector extends SubCollector {
    int bitSetCalls;

    @Override
    public void collect(int doc) {
      result++;
    }

    @Override
    public void collect(FixedBitSet bitSet, int docIdBase) {
      bitSetCalls++;
      result += bitSet.cardinality();
    }
  }
}
