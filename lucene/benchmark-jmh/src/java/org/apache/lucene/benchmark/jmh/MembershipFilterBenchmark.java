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
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.codecs.bloom.FuzzySet;
import org.apache.lucene.codecs.fuse.BinaryFuse16;
import org.apache.lucene.codecs.fuse.BinaryFuse8;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Compares binary fuse filters with a Bloom filter ({@link FuzzySet}) sized for a 1% false-positive
 * rate: time to build a filter from terms, and time per lookup of an absent term. Both include
 * hashing the terms.
 */
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class MembershipFilterBenchmark {

  private static final int NUM_QUERIES = 1 << 16;

  @Param({"1000", "10000", "100000", "1000000"})
  int numTerms;

  private BytesRef[] terms;
  private BytesRef[] absentTerms;
  private FuzzySet bloom;
  private BinaryFuse8 fuse8;
  private BinaryFuse16 fuse16;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    Random random = new Random(42);
    terms = randomTerms(random, numTerms, (byte) 'p');
    absentTerms = randomTerms(random, NUM_QUERIES, (byte) 'a');
    bloom = buildBloom();
    fuse8 = buildBinaryFuse8();
    fuse16 = buildBinaryFuse16();
  }

  /** Random 16-byte terms: the first byte keeps present and absent terms disjoint. */
  private static BytesRef[] randomTerms(Random random, int count, byte prefix) {
    BytesRef[] terms = new BytesRef[count];
    for (int i = 0; i < count; i++) {
      byte[] bytes = new byte[16];
      random.nextBytes(bytes);
      bytes[0] = prefix;
      terms[i] = new BytesRef(bytes);
    }
    return terms;
  }

  /** Same hashes as {@code BinaryFuseFilteringPostingsFormat}. */
  private long[] hashes() {
    long[] hashes = new long[terms.length];
    for (int i = 0; i < hashes.length; i++) {
      long[] h = StringHelper.murmurhash3_x64_128(terms[i]);
      hashes[i] = h[0] ^ Long.rotateLeft(h[1], 32);
    }
    return hashes;
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public FuzzySet buildBloom() throws IOException {
    FuzzySet filter = FuzzySet.createOptimalSet(numTerms, 0.01f);
    for (BytesRef term : terms) {
      filter.addValue(term);
    }
    return filter;
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public BinaryFuse8 buildBinaryFuse8() {
    return BinaryFuse8.construct(hashes());
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public BinaryFuse16 buildBinaryFuse16() {
    return BinaryFuse16.construct(hashes());
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.NANOSECONDS)
  @OperationsPerInvocation(NUM_QUERIES)
  public int absentBloom() {
    int count = 0;
    for (BytesRef term : absentTerms) {
      if (bloom.contains(term) == FuzzySet.ContainsResult.MAYBE) {
        count++;
      }
    }
    return count;
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.NANOSECONDS)
  @OperationsPerInvocation(NUM_QUERIES)
  public int absentBinaryFuse8() {
    int count = 0;
    for (BytesRef term : absentTerms) {
      if (fuse8.mayContain(term)) {
        count++;
      }
    }
    return count;
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.NANOSECONDS)
  @OperationsPerInvocation(NUM_QUERIES)
  public int absentBinaryFuse16() {
    int count = 0;
    for (BytesRef term : absentTerms) {
      if (fuse16.mayContain(term)) {
        count++;
      }
    }
    return count;
  }
}
