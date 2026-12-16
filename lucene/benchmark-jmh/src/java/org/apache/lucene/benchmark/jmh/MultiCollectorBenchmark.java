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
import java.util.concurrent.TimeUnit;
import org.apache.lucene.document.Document;
import org.apache.lucene.facet.FacetsCollector;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.sandbox.search.LargeNumHitsTopDocsCollector;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.CachingCollector;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.ConstantScoreScorerSupplier;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FilterCollector;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.MultiCollector;
import org.apache.lucene.search.PositiveScoresOnlyCollector;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.TopDocsCollector;
import org.apache.lucene.search.TopFieldCollectorManager;
import org.apache.lucene.search.TopScoreDocCollectorManager;
import org.apache.lucene.search.TotalHitCountCollector;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.Bits;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Measures the cost of feeding the batches of matches produced by a bulk scorer to a {@link
 * MultiCollector} wrapping several collectors of one kind. Kinds range from collectors that consume
 * whole batches ({@code totalHitCount}) to collectors that only implement per-doc collection.
 *
 * <p>Note that the bulk scorer is driven directly in no-scores mode, which is more favorable to
 * batching than a real search would be for collectors that need scores.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Threads(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(
    value = 3,
    jvmArgsAppend = {"-Xmx2g", "-Xms2g", "-XX:+AlwaysPreTouch"})
public class MultiCollectorBenchmark {

  @Param({"1000000"})
  int maxDoc;

  @Param({"0.01", "0.1", "0.5"})
  double density;

  /**
   * Number of collectors wrapped in the {@link MultiCollector}; {@code facetsPlusTopScoreDocs} uses
   * {@code numCollectors / 2} (top hits, facets) pairs.
   */
  @Param({"2"})
  int numCollectors;

  @Param({
    "totalHitCount",
    "topScoreDocs",
    "topFieldDocs",
    "largeNumHitsTopDocs",
    "cachingTotalHitCount",
    "positiveScoresOnlyTopScoreDocs",
    "filterTotalHitCount",
    "facets",
    "facetsPlusTopScoreDocs"
  })
  String collectorKind;

  private BitSetIterator iterator;
  private BulkScorer scorer;
  private Directory dir;
  private DirectoryReader reader;
  private LeafReaderContext context;
  private int expectedHitCount;

  /** What is wrapped by the {@link MultiCollector}. */
  private Collector[] collectors;

  /** What to check hit counts on. */
  private Collector[] inner;

  private LeafCollector leafCollector;

  @Setup(Level.Trial)
  public void setupTrial() throws IOException {
    FixedBitSet matchingDocs = new FixedBitSet(maxDoc);
    int gap = Math.max(1, (int) Math.round(1d / density));
    for (int doc = 0; doc < maxDoc; doc += gap) {
      matchingDocs.set(doc);
    }
    expectedHitCount = matchingDocs.cardinality();
    iterator = new BitSetIterator(matchingDocs, expectedHitCount);
    scorer =
        ConstantScoreScorerSupplier.fromIterator(iterator, 1f, ScoreMode.COMPLETE_NO_SCORES, maxDoc)
            .bulkScorer();

    dir = new ByteBuffersDirectory();
    try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
      Document doc = new Document();
      for (int i = 0; i < maxDoc; ++i) {
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
    }
    reader = DirectoryReader.open(dir);
    context = reader.leaves().getFirst();
  }

  @TearDown(Level.Trial)
  public void tearDownTrial() throws IOException {
    reader.close();
    dir.close();
  }

  /**
   * Collectors accumulate state and MultiCollector drops terminated collectors, so every operation
   * needs fresh ones. Creating them inside the measured method, rather than in a Level.Invocation
   * setup, avoids per-invocation timestamping, which skews results of operations this short; their
   * cost is the same for every compared implementation.
   */
  private void resetForNextOperation() throws IOException {
    iterator.setDocId(-1);
    if (collectorKind.equals("facetsPlusTopScoreDocs")) {
      // MultiCollector as built by FacetsCollectorManager.search
      if (numCollectors % 2 != 0) {
        throw new IllegalArgumentException(
            "facetsPlusTopScoreDocs needs an even numCollectors, got " + numCollectors);
      }
      collectors = new Collector[numCollectors];
      inner = new Collector[numCollectors];
      for (int i = 0; i < numCollectors / 2; ++i) {
        collectors[2 * i] =
            inner[2 * i] = new TopScoreDocCollectorManager(10, Integer.MAX_VALUE).newCollector();
        collectors[2 * i + 1] = inner[2 * i + 1] = new FacetsCollector(false);
      }
    } else {
      collectors = new Collector[numCollectors];
      inner = new Collector[numCollectors];
      for (int i = 0; i < numCollectors; ++i) {
        newCollector(i);
      }
    }
    leafCollector = MultiCollector.wrap(collectors).getLeafCollector(context);
  }

  private void newCollector(int i) {
    final Collector c;
    switch (collectorKind) {
      case "totalHitCount" -> collectors[i] = inner[i] = new TotalHitCountCollector();
      case "topScoreDocs" ->
          collectors[i] =
              inner[i] = new TopScoreDocCollectorManager(10, Integer.MAX_VALUE).newCollector();
      case "topFieldDocs" ->
          collectors[i] =
              inner[i] =
                  new TopFieldCollectorManager(Sort.INDEXORDER, 10, Integer.MAX_VALUE)
                      .newCollector();
      case "largeNumHitsTopDocs" -> collectors[i] = inner[i] = new LargeNumHitsTopDocsCollector(10);
      case "cachingTotalHitCount" -> {
        c = new TotalHitCountCollector();
        inner[i] = c;
        collectors[i] = CachingCollector.create(c, false, 64d);
      }
      case "positiveScoresOnlyTopScoreDocs" -> {
        c = new TopScoreDocCollectorManager(10, Integer.MAX_VALUE).newCollector();
        inner[i] = c;
        collectors[i] = new PositiveScoresOnlyCollector(c);
      }
      case "facets" -> collectors[i] = inner[i] = new FacetsCollector(false);
      case "filterTotalHitCount" -> {
        c = new TotalHitCountCollector();
        inner[i] = c;
        collectors[i] = new FilterCollector(c) {};
      }
      default -> throw new IllegalArgumentException(collectorKind);
    }
  }

  @Benchmark
  public int score() throws IOException {
    resetForNextOperation();
    scorer.score(leafCollector, (Bits) null, 0, DocIdSetIterator.NO_MORE_DOCS);
    leafCollector.finish();
    int total = 0;
    for (Collector collector : inner) {
      int hits;
      switch (collector) {
        case TotalHitCountCollector t -> hits = t.getTotalHits();
        case FacetsCollector f -> {
          hits = 0;
          for (FacetsCollector.MatchingDocs matchingDocs : f.getMatchingDocs()) {
            hits += matchingDocs.totalHits();
          }
        }
        case LargeNumHitsTopDocsCollector l -> hits = (int) l.topDocs().totalHits.value();
        case null, default -> hits = ((TopDocsCollector<?>) collector).getTotalHits();
      }
      if (hits != expectedHitCount) {
        throw new AssertionError(
            collectorKind + ": expected " + expectedHitCount + " hits but got " + hits);
      }
      total += hits;
    }
    return total;
  }
}
