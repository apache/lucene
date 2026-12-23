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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.FloatVectorSimilarityQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.IOUtils;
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
 * Benchmarks end-to-end latency of an unfiltered {@link FloatVectorSimilarityQuery} over a single
 * segment, against the fraction of the segment its threshold matches.
 *
 * <p>Parameters explore:
 *
 * <ul>
 *   <li>{@code numDocs} — total number of documents in the segment.
 *   <li>{@code dim} — vector dimension.
 *   <li>{@code matchFraction} — fraction of vectors at or above the query's threshold.
 *   <li>{@code decay} — the query's decay; 1 always scans the segment.
 * </ul>
 *
 * Run with:
 *
 * <pre>
 *   ./gradlew -p lucene/benchmark-jmh assemble
 *   java -jar lucene/benchmark-jmh/build/benchmarks/lucene-benchmark-jmh-*.jar VectorSimilarityQueryBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 4, time = 3)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xmx4g", "-Xms4g"})
public class VectorSimilarityQueryBenchmark {
  private static final String FIELD = "vec";
  private static final int NUM_QUERIES = 32;
  private static final int NUM_CLUSTERS = 2000;
  private static final VectorSimilarityFunction SIM = VectorSimilarityFunction.EUCLIDEAN;

  @Param({"200000"})
  public int numDocs;

  @Param({"128"})
  public int dim;

  @Param({"0.0001", "0.001", "0.01", "0.05", "0.2", "0.5"})
  public double matchFraction;

  @Param({"0.5", "1"})
  public float decay;

  private Path tmpDir;
  private Directory dir;
  private IndexReader reader;
  private IndexSearcher searcher;
  private FloatVectorSimilarityQuery[] queries;
  private int next;

  private static float[] point(Random r, float[][] centers, int dim) {
    float[] c = centers[r.nextInt(centers.length)];
    float[] v = new float[dim];
    for (int i = 0; i < dim; i++) {
      v[i] = c[i] + 0.5f * (float) r.nextGaussian();
    }
    return v;
  }

  @Setup(Level.Trial)
  public void setup() throws IOException {
    Random r = new Random(42);
    float[][] centers = new float[NUM_CLUSTERS][dim];
    for (float[] c : centers) {
      for (int i = 0; i < dim; i++) {
        c[i] = (float) r.nextGaussian();
      }
    }
    float[][] docs = new float[numDocs][];
    for (int i = 0; i < numDocs; i++) {
      docs[i] = point(r, centers, dim);
    }

    tmpDir = Files.createTempDirectory("VectorSimilarityQueryBenchmark");
    dir = MMapDirectory.open(tmpDir);
    try (IndexWriter w = new IndexWriter(dir, new IndexWriterConfig())) {
      for (float[] v : docs) {
        Document d = new Document();
        d.add(new KnnFloatVectorField(FIELD, v, SIM));
        w.addDocument(d);
      }
      w.forceMerge(1);
    }
    reader = DirectoryReader.open(dir);
    searcher = new IndexSearcher(reader);
    searcher.setQueryCache(null);

    queries = new FloatVectorSimilarityQuery[NUM_QUERIES];
    float[] scores = new float[numDocs];
    int rank = Math.max(1, (int) (numDocs * matchFraction));
    for (int q = 0; q < NUM_QUERIES; q++) {
      float[] target = point(r, centers, dim);
      for (int i = 0; i < numDocs; i++) {
        scores[i] = SIM.compare(target, docs[i]);
      }
      Arrays.sort(scores);
      float threshold = scores[numDocs - rank];
      queries[q] = new FloatVectorSimilarityQuery.Adaptive(FIELD, target, threshold, decay, null);
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() throws IOException {
    IOUtils.close(reader, dir);
    IOUtils.rm(tmpDir);
  }

  @Benchmark
  public int count() throws IOException {
    return searcher.count(queries[next++ % NUM_QUERIES]);
  }
}
