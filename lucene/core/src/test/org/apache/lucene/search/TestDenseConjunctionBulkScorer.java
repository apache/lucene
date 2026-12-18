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
package org.apache.lucene.search;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.IntPredicate;
import org.apache.lucene.tests.search.AssertingBulkScorer;
import org.apache.lucene.tests.search.RandomApproximationQuery.RandomTwoPhaseView;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;

public class TestDenseConjunctionBulkScorer extends LuceneTestCase {

  public void testSameMatches() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    FixedBitSet clause3 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      clause1.set(i);
      clause2.set(i);
      clause3.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality()),
                new BitSetIterator(clause3, clause3.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    assertEquals(clause1, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality()),
                new BitSetIterator(clause3, clause3.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(clause1.cardinality(), collector.count);
  }

  public void testApplyAcceptDocs() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    clause1.set(0, maxDoc);
    clause2.set(0, maxDoc);
    FixedBitSet acceptDocs = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      acceptDocs.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        acceptDocs,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    assertEquals(acceptDocs, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, acceptDocs, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(acceptDocs.cardinality(), collector.count);
  }

  public void testEmptyIntersection() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc - 1; i += 2) {
      clause1.set(i);
      clause2.set(i + 1);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    assertTrue(result.scanIsEmpty());

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(0, collector.count);
  }

  public void testClustered() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    FixedBitSet clause3 = new FixedBitSet(maxDoc);
    clause1.set(10_000, 90_000);
    clause2.set(0, 80_000);
    clause3.set(20_000, 100_000);
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality()),
                new BitSetIterator(clause3, clause3.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    expected.set(20_000, 80_000);
    assertArrayEquals(expected.getBits(), result.getBits());
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality()),
                new BitSetIterator(clause3, clause3.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testSparseAfter2ndClause() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    FixedBitSet clause3 = new FixedBitSet(maxDoc);
    // 13 and 17 are primes, so their only intersection is on multiples of both 13 and 17
    // Likewise, 19 is prime, so the only intersection of the conjunction is on multiples of 13, 17
    // and 19
    for (int i = 0; i < maxDoc; i += 13) {
      clause1.set(i);
    }
    for (int i = 0; i < maxDoc; i += 17) {
      clause2.set(i);
    }
    for (int i = 0; i < maxDoc; i += 19) {
      clause3.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality()),
                new BitSetIterator(clause3, clause3.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 13 * 17 * 19) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality()),
                new BitSetIterator(clause3, clause3.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testMatchAllNoLiveDocs() throws IOException {
    int maxDoc = 100_000;
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(DocIdSetIterator.all(maxDoc)),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    result.flip(0, maxDoc);
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, result.nextSetBit(0));

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(DocIdSetIterator.all(maxDoc)),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(maxDoc, collector.count);
  }

  public void testMatchAllWithLiveDocs() throws IOException {
    int maxDoc = 100_000;
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(DocIdSetIterator.all(maxDoc)),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet acceptDocs = new FixedBitSet(maxDoc);
    acceptDocs.set(10_000, 20_000);
    for (int i = 30_000; i < maxDoc; i += 3) {
      acceptDocs.set(i);
    }
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        acceptDocs,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    assertEquals(acceptDocs, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(DocIdSetIterator.all(maxDoc)),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, acceptDocs, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(acceptDocs.cardinality(), collector.count);
  }

  public void testOneClauseNoLiveDocs() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      clause1.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(
                new BitSetIterator(clause1, clause1.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    assertEquals(clause1, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(
                new BitSetIterator(clause1, clause1.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(clause1.cardinality(), collector.count);
  }

  public void testOneClauseWithLiveDocs() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      clause1.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(
                new BitSetIterator(clause1, clause1.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet acceptDocs = new FixedBitSet(maxDoc);
    acceptDocs.set(10_000, 20_000);
    for (int i = 30_000; i < maxDoc; i += 3) {
      acceptDocs.set(i);
    }
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        acceptDocs,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    expected.or(acceptDocs);
    expected.and(clause1);
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(
                new BitSetIterator(clause1, clause1.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, acceptDocs, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testStopOnMinCompetitiveScore() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      clause1.set(i);
    }
    for (int i = 0; i < maxDoc; i += 5) {
      clause2.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, clause1.approximateCardinality()),
                new BitSetIterator(clause2, clause2.approximateCardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {

          private Scorable scorable;

          @Override
          public void setScorer(Scorable scorer) throws IOException {
            this.scorable = scorer;
          }

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
            if (doc == 50_000) {
              scorable.setMinCompetitiveScore(Float.MIN_VALUE);
            }
            // It should never go above the doc when setMinCompetitiveScore was called, plus the
            // window size
            assertTrue(doc < 50_000 + DenseConjunctionBulkScorer.WINDOW_SIZE);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);
  }

  /**
   * A two-phase clause that reports a real {@link TwoPhaseIterator#docIDRunEnd() run} — as {@link
   * DocValuesRangeIterator}'s block iterator does for fully-matching YES blocks — must be collected
   * via {@link LeafCollector#collectRange}, never materialized into a bit set or visited per-doc.
   * This guards the collectRange fast path for doc-values ranges: the two-phase unification routes
   * ranges through this scorer as two-phase clauses, so the run has to survive {@code
   * DisiWrapper#docIDRunEnd()} delegating to the two-phase. The existing two-phase tests use {@code
   * RandomTwoPhaseView}, whose approximation reports no run, so they exercise only the bit-set
   * path.
   */
  public void testTwoPhaseRunCollectedAsRange() throws IOException {
    int maxDoc = 100_000;
    TwoPhaseIterator twoPhase =
        new TwoPhaseIterator(DocIdSetIterator.range(10_000, 60_000)) {
          @Override
          public boolean matches() {
            return true; // every doc in the run matches, like a YES block
          }

          @Override
          public float matchCost() {
            return 1f;
          }

          @Override
          public int docIDRunEnd() throws IOException {
            return approximation().docIDRunEnd();
          }
        };
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.emptyList(), Collections.singletonList(twoPhase), maxDoc, 0f);
    int[] collectedViaRange = {0};
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            fail("a fully-matching run must be collected via collectRange, not per-doc");
          }

          @Override
          public void collect(FixedBitSet bits, int base) throws IOException {
            fail("a fully-matching run must be collected via collectRange, not as a bit set");
          }

          @Override
          public void collectRange(int min, int max) throws IOException {
            assertTrue(min >= 10_000);
            assertTrue(max <= 60_000);
            collectedViaRange[0] += max - min;
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(50_000, collectedViaRange[0]);
  }

  /**
   * A two-phase clause that relies on the default {@link TwoPhaseIterator#docIDRunEnd()} — which
   * reports no matching run, because the current approximation doc is only a candidate until {@link
   * TwoPhaseIterator#matches()} confirms it — must produce the same matches however the doc space
   * is split into scoring windows. That partition invariance is what intra-segment search
   * concurrency relies on: a segment scored in one pass and the same segment scored as adjacent
   * sub-ranges must agree. A per-doc (width-1) partition is the strongest such split and forces
   * every window to go through {@link TwoPhaseIterator#matches()} confirmation rather than the
   * {@link LeafCollector#collectRange} fast path, which must never collect an unconfirmed doc.
   */
  public void testTwoPhaseDefaultRunEndIsPartitionInvariant() throws IOException {
    int maxDoc = 5_000;
    // The approximation is positioned on every doc; matches() confirms a non-trivial subset.
    IntPredicate matching = doc -> doc % 3 != 0;

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int doc = 0; doc < maxDoc; doc++) {
      if (matching.test(doc)) {
        expected.set(doc);
      }
    }

    // Whole range in one pass.
    FixedBitSet singlePass = new FixedBitSet(maxDoc);
    newTwoPhaseScorer(maxDoc, matching)
        .score(collectInto(singlePass), null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected, singlePass);

    // Same range as adjacent width-1 windows must collect exactly the same docs.
    FixedBitSet perDoc = new FixedBitSet(maxDoc);
    BulkScorer scorer = newTwoPhaseScorer(maxDoc, matching);
    LeafCollector collector = collectInto(perDoc);
    for (int doc = 0; doc < maxDoc; doc++) {
      scorer.score(collector, null, doc, doc + 1);
    }
    assertEquals(expected, perDoc);
  }

  /** A single dense two-phase clause using the default (unoverridden) {@code docIDRunEnd()}. */
  private static BulkScorer newTwoPhaseScorer(int maxDoc, IntPredicate matching) {
    TwoPhaseIterator twoPhase =
        new TwoPhaseIterator(DocIdSetIterator.all(maxDoc)) {
          @Override
          public boolean matches() {
            return matching.test(approximation().docID());
          }

          @Override
          public float matchCost() {
            return 1f;
          }
        };
    return new DenseConjunctionBulkScorer(
        Collections.emptyList(), Collections.singletonList(twoPhase), maxDoc, 0f);
  }

  /** A collector that records every collected doc, whichever collection path delivers it. */
  private static LeafCollector collectInto(FixedBitSet bitSet) {
    return new LeafCollector() {
      @Override
      public void setScorer(Scorable scorer) throws IOException {}

      @Override
      public void collect(int doc) throws IOException {
        bitSet.set(doc);
      }

      @Override
      public void collect(FixedBitSet bits, int base) throws IOException {
        bits.forEach(0, bits.length(), base, bitSet::set);
      }
    };
  }

  private static class CountingLeafCollector implements LeafCollector {

    int count;

    @Override
    public void setScorer(Scorable scorer) throws IOException {}

    @Override
    public void collect(int doc) throws IOException {
      count++;
    }

    @Override
    public void collect(FixedBitSet bits, int base) throws IOException {
      count += bits.cardinality();
    }
  }

  public void testRangeIntersection() throws IOException {
    int maxDoc = 100_000;
    DocIdSetIterator clause1 = DocIdSetIterator.range(10_000, 60_000);
    DocIdSetIterator clause2 = DocIdSetIterator.range(30_000, 80_000);
    List<DocIdSetIterator> clauses = Arrays.asList(clause1, clause2);
    Collections.shuffle(clauses, random());

    BulkScorer scorer =
        new DenseConjunctionBulkScorer(clauses, Collections.emptyList(), maxDoc, 0f);
    // Matches are collected as a single range
    scorer.score(
        new LeafCollector() {

          private boolean called = false;
          private int expected = 30_000;

          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            fail();
          }

          @Override
          public void collectRange(int min, int max) throws IOException {
            assertFalse(called);
            called = true;
            assertEquals(expected, min);
            expected = max;
          }

          @Override
          public void finish() throws IOException {
            assertEquals(60_001, expected);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    clause1 = DocIdSetIterator.range(10_000, 60_000);
    clause2 = DocIdSetIterator.range(30_000, 80_000);
    clauses = Arrays.asList(clause1, clause2);
    Collections.shuffle(clauses, random());
    scorer = new DenseConjunctionBulkScorer(clauses, Collections.emptyList(), maxDoc, 0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(30_000, collector.count);
  }

  public void testRangeIntersectionWithLiveDocs() throws IOException {
    int maxDoc = 100_000;
    DocIdSetIterator clause1 = DocIdSetIterator.range(10_000, 60_000);
    DocIdSetIterator clause2 = DocIdSetIterator.range(30_000, 80_000);
    List<DocIdSetIterator> clauses = Arrays.asList(clause1, clause2);
    Collections.shuffle(clauses, random());

    FixedBitSet acceptDocs = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      acceptDocs.set(i);
    }

    BulkScorer scorer =
        new DenseConjunctionBulkScorer(clauses, Collections.emptyList(), maxDoc, 0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        acceptDocs,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 30_000; i < 60_000; i += 2) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    clause1 = DocIdSetIterator.range(10_000, 60_000);
    clause2 = DocIdSetIterator.range(30_000, 80_000);
    clauses = Arrays.asList(clause1, clause2);
    Collections.shuffle(clauses, random());
    scorer = new DenseConjunctionBulkScorer(clauses, Collections.emptyList(), maxDoc, 0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, acceptDocs, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testMixedRangeIntersection() throws IOException {
    int maxDoc = 80_000;
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      clause2.set(i);
    }
    DocIdSetIterator rangeIterator =
        new FilterDocIdSetIterator(DocIdSetIterator.range(10_000, 50_000)) {
          @Override
          public int docIDRunEnd() throws IOException {
            return in.docIDRunEnd();
          }

          @Override
          public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
            fail(
                "intoBitSet should not be called if scoring windows get aligned with #docIDRunEnd");
          }
        };
    List<DocIdSetIterator> clauses =
        Arrays.asList(rangeIterator, new BitSetIterator(clause2, 40_000));
    Collections.shuffle(clauses, random());
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(clauses, Collections.emptyList(), maxDoc, 0f);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 10_000; i < 50_000; i += 2) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    clauses =
        Arrays.asList(DocIdSetIterator.range(10_000, 50_000), new BitSetIterator(clause2, 40_000));
    Collections.shuffle(clauses, random());
    scorer = new DenseConjunctionBulkScorer(clauses, Collections.emptyList(), maxDoc, 0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testMixedRangeIntersectionWithLiveDocs() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 3) {
      clause2.set(i);
    }
    List<DocIdSetIterator> clauses =
        Arrays.asList(DocIdSetIterator.range(10_000, 60_000), new BitSetIterator(clause2, 50_000));
    Collections.shuffle(clauses, random());

    FixedBitSet acceptDocs = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      acceptDocs.set(i);
    }

    BulkScorer scorer =
        new DenseConjunctionBulkScorer(clauses, Collections.emptyList(), maxDoc, 0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        acceptDocs,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 10_002; i < 60_000; i += 6) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    clauses =
        Arrays.asList(DocIdSetIterator.range(10_000, 60_000), new BitSetIterator(clause2, 50_000));
    Collections.shuffle(clauses, random());
    scorer = new DenseConjunctionBulkScorer(clauses, Collections.emptyList(), maxDoc, 0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, acceptDocs, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testTwoPhaseIterators() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    FixedBitSet clause3 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 3) {
      clause1.set(i);
    }
    for (int i = 0; i < maxDoc; i += 5) {
      clause2.set(i);
    }
    for (int i = 0; i < maxDoc; i += 7) {
      clause3.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.emptyList(),
            Arrays.asList(
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause1, clause1.approximateCardinality())),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause2, clause2.approximateCardinality())),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause3, clause3.approximateCardinality()))),
            maxDoc,
            0f);
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 3 * 5 * 7) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.emptyList(),
            Arrays.asList(
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause1, clause1.approximateCardinality())),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause2, clause2.approximateCardinality())),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause3, clause3.approximateCardinality()))),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testTwoPhaseIteratorsWithLiveDocs() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 3) {
      clause1.set(i);
    }
    for (int i = 0; i < maxDoc; i += 5) {
      clause2.set(i);
    }
    FixedBitSet acceptDocs = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      acceptDocs.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.emptyList(),
            Arrays.asList(
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause1, clause1.approximateCardinality())),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause2, clause2.approximateCardinality()))),
            maxDoc,
            0f);
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        acceptDocs,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2 * 3 * 5) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.emptyList(),
            Arrays.asList(
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause1, clause1.approximateCardinality())),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause2, clause2.approximateCardinality()))),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, acceptDocs, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testMixedTwoPhaseIterators() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet clause1 = new FixedBitSet(maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    FixedBitSet clause3 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 3) {
      clause1.set(i);
    }
    for (int i = 0; i < maxDoc; i += 5) {
      clause2.set(i);
    }
    for (int i = 0; i < maxDoc; i += 7) {
      clause3.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(
                new BitSetIterator(clause2, clause2.approximateCardinality())),
            Arrays.asList(
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause1, clause1.approximateCardinality())),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause3, clause3.approximateCardinality()))),
            maxDoc,
            0f);
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 3 * 5 * 7) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(
                new BitSetIterator(clause2, clause2.approximateCardinality())),
            Arrays.asList(
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause1, clause1.approximateCardinality())),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause3, clause3.approximateCardinality()))),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testTwoPhaseRangeIntersection() throws IOException {
    int maxDoc = 100_000;
    DocIdSetIterator clause1 = DocIdSetIterator.range(10_000, 60_000);
    DocIdSetIterator clause2 = DocIdSetIterator.range(30_000, 80_000);
    DocIdSetIterator clause3 = DocIdSetIterator.range(20_000, 70_000);
    List<TwoPhaseIterator> clauses =
        Arrays.asList(
            new RandomTwoPhaseView(random(), clause1),
            new RandomTwoPhaseView(random(), clause2),
            new RandomTwoPhaseView(random(), clause3));
    Collections.shuffle(clauses, random());

    BulkScorer scorer =
        new DenseConjunctionBulkScorer(Collections.emptyList(), clauses, maxDoc, 0f);
    // Matches arrive in order, as ranges and/or bit-set windows.
    scorer.score(
        new LeafCollector() {

          private int expected = 30_000;

          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            assertEquals(expected++, doc);
          }

          @Override
          public void collect(FixedBitSet bits, int base) throws IOException {
            bits.forEach(
                0,
                bits.length(),
                base,
                doc -> {
                  assertEquals(expected++, doc);
                });
          }

          @Override
          public void finish() throws IOException {
            assertEquals(60_001, expected);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    clause1 = DocIdSetIterator.range(10_000, 60_000);
    clause2 = DocIdSetIterator.range(30_000, 80_000);
    clause3 = DocIdSetIterator.range(20_000, 70_000);
    clauses =
        Arrays.asList(
            new RandomTwoPhaseView(random(), clause1),
            new RandomTwoPhaseView(random(), clause2),
            new RandomTwoPhaseView(random(), clause3));
    Collections.shuffle(clauses, random());

    scorer = new DenseConjunctionBulkScorer(Collections.emptyList(), clauses, maxDoc, 0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(30_000, collector.count);
  }

  /**
   * When two two-phase clauses tie on approximation cost, the scorer must still confirm the clause
   * with the cheaper {@link TwoPhaseIterator#matchCost()} first, so that it thins out candidates
   * before the more expensive confirmation runs. The clauses are passed to the constructor with the
   * expensive one first, so any observed ordering comes purely from the {@code matchCost}
   * tie-break.
   */
  public void testTwoPhaseIteratorsOrderedByMatchCost() throws IOException {
    int maxDoc = 100_000;

    // A plain (non-two-phase) leading clause that matches every other doc.
    FixedBitSet leadMatches = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      leadMatches.set(i);
    }
    DocIdSetIterator lead = new BitSetIterator(leadMatches, leadMatches.approximateCardinality());

    int[] cheapCalls = {0};
    int[] expensiveCalls = {0};

    // Cheap to confirm, and selective: only matches 1 in 8 candidates.
    TwoPhaseIterator cheap =
        new TwoPhaseIterator(DocIdSetIterator.all(maxDoc)) {
          @Override
          public boolean matches() throws IOException {
            cheapCalls[0]++;
            return approximation().docID() % 8 == 0;
          }

          @Override
          public float matchCost() {
            return 1f;
          }
        };
    // Expensive to confirm, and matches everything it's asked about.
    TwoPhaseIterator expensive =
        new TwoPhaseIterator(DocIdSetIterator.all(maxDoc)) {
          @Override
          public boolean matches() throws IOException {
            expensiveCalls[0]++;
            return true;
          }

          @Override
          public float matchCost() {
            return 1000f;
          }
        };

    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(lead), Arrays.asList(expensive, cheap), maxDoc, 0f);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 8) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // The cheap clause runs first and thins out the candidate set, so the expensive clause -- even
    // though it matches every candidate it's asked about -- gets confirmed less often. Without the
    // matchCost tie-break, both clauses tie on approximation cost and the expensive one would be
    // confirmed just as often as the cheap one.
    assertTrue(
        "expensive matchCost clause should be confirmed less often than the cheap one: cheap="
            + cheapCalls[0]
            + " expensive="
            + expensiveCalls[0],
        expensiveCalls[0] < cheapCalls[0]);
  }

  public void testMixedTwoPhaseRangeIntersection() throws IOException {
    int maxDoc = 100_000;
    DocIdSetIterator clause1 = DocIdSetIterator.range(10_000, 60_000);
    DocIdSetIterator clause2 = DocIdSetIterator.range(30_000, 80_000);
    DocIdSetIterator clause3 = DocIdSetIterator.range(20_000, 70_000);

    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(clause1),
            Arrays.asList(
                new RandomTwoPhaseView(random(), clause2),
                new RandomTwoPhaseView(random(), clause3)),
            maxDoc,
            0f);
    // Matches arrive in order, as ranges and/or bit-set windows.
    scorer.score(
        new LeafCollector() {

          private int expected = 30_000;

          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            assertEquals(expected++, doc);
          }

          @Override
          public void collect(FixedBitSet bits, int base) throws IOException {
            bits.forEach(
                0,
                bits.length(),
                base,
                doc -> {
                  assertEquals(expected++, doc);
                });
          }

          @Override
          public void finish() throws IOException {
            assertEquals(60_001, expected);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    clause1 = DocIdSetIterator.range(10_000, 60_000);
    clause2 = DocIdSetIterator.range(30_000, 80_000);
    clause3 = DocIdSetIterator.range(20_000, 70_000);

    scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(clause1),
            Arrays.asList(
                new RandomTwoPhaseView(random(), clause2),
                new RandomTwoPhaseView(random(), clause3)),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(30_000, collector.count);
  }

  public void testMixedRangeIntersectionTwoPhase1() throws IOException {
    int maxDoc = 100_000;
    DocIdSetIterator clause1 = DocIdSetIterator.range(10_000, 60_000);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      clause2.set(i);
    }

    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(new BitSetIterator(clause2, clause2.cardinality())),
            Collections.singletonList(new RandomTwoPhaseView(random(), clause1)),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 10_000; i < 60_000; i += 2) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    clause1 = DocIdSetIterator.range(10_000, 60_000);
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(new BitSetIterator(clause2, clause2.cardinality())),
            Collections.singletonList(new RandomTwoPhaseView(random(), clause1)),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testMixedRangeIntersectionTwoPhase2() throws IOException {
    int maxDoc = 100_000;
    DocIdSetIterator clause1 = DocIdSetIterator.range(10_000, 60_000);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      clause2.set(i);
    }

    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.emptyList(),
            Arrays.asList(
                new RandomTwoPhaseView(random(), clause1),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause2, clause2.cardinality()))),
            maxDoc,
            0f);
    // AssertingBulkScorer randomly splits the scored range into smaller ranges
    scorer = AssertingBulkScorer.wrap(random(), scorer, maxDoc);
    FixedBitSet result = new FixedBitSet(maxDoc);
    scorer.score(
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            result.set(doc);
          }
        },
        null,
        0,
        DocIdSetIterator.NO_MORE_DOCS);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    for (int i = 10_000; i < 60_000; i += 2) {
      expected.set(i);
    }
    assertEquals(expected, result);

    // Now exercise FixedBitSet#cardinality()
    clause1 = DocIdSetIterator.range(10_000, 60_000);
    scorer =
        new DenseConjunctionBulkScorer(
            Collections.emptyList(),
            Arrays.asList(
                new RandomTwoPhaseView(random(), clause1),
                new RandomTwoPhaseView(
                    random(), new BitSetIterator(clause2, clause2.cardinality()))),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(expected.cardinality(), collector.count);
  }

  public void testLongRunWithLiveDocsIsScannedOnce() throws IOException {
    int maxDoc = 1 << 20;
    ScanCountingBitSet clause = new ScanCountingBitSet(maxDoc);
    clause.in.set(0, maxDoc);
    FixedBitSet acceptDocs = new FixedBitSet(maxDoc);
    acceptDocs.set(0, maxDoc);
    acceptDocs.clear(maxDoc / 2);
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Collections.singletonList(new BitSetIterator(clause, maxDoc)),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, acceptDocs, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(maxDoc - 1, collector.count);
    // Windows are WINDOW_SIZE docs because of deleted docs, the run must not be rescanned for
    // every window.
    assertTrue("scanned " + clause.scannedBits + " bits", clause.scannedBits <= 2L * maxDoc);
  }

  public void testLongRunWithSparseClauseIsScannedOnce() throws IOException {
    int maxDoc = 1 << 20;
    ScanCountingBitSet clause1 = new ScanCountingBitSet(maxDoc);
    clause1.in.set(0, maxDoc);
    FixedBitSet clause2 = new FixedBitSet(maxDoc);
    for (int i = 0; i < maxDoc; i += 2) {
      clause2.set(i);
    }
    BulkScorer scorer =
        new DenseConjunctionBulkScorer(
            Arrays.asList(
                new BitSetIterator(clause1, maxDoc),
                new BitSetIterator(clause2, clause2.cardinality())),
            Collections.emptyList(),
            maxDoc,
            0f);
    CountingLeafCollector collector = new CountingLeafCollector();
    scorer.score(collector, null, 0, DocIdSetIterator.NO_MORE_DOCS);
    assertEquals(maxDoc / 2, collector.count);
    // Windows are WINDOW_SIZE docs because clause2 has no long runs, the run of clause1 must not
    // be rescanned for every window.
    assertTrue("scanned " + clause1.scannedBits + " bits", clause1.scannedBits <= 2L * maxDoc);
  }

  /** A {@link BitSet} that counts how many bits {@link #nextClearBit(int, int)} scans. */
  private static class ScanCountingBitSet extends BitSet {
    final FixedBitSet in;
    long scannedBits;

    ScanCountingBitSet(int length) {
      in = new FixedBitSet(length);
    }

    @Override
    public int nextClearBit(int start, int upperBound) {
      int res = in.nextClearBit(start, upperBound);
      scannedBits += (res == DocIdSetIterator.NO_MORE_DOCS ? upperBound : res + 1) - start;
      return res;
    }

    @Override
    public void set(int i) {
      in.set(i);
    }

    @Override
    public boolean getAndSet(int i) {
      return in.getAndSet(i);
    }

    @Override
    public void clear(int i) {
      in.clear(i);
    }

    @Override
    public void clear(int startIndex, int endIndex) {
      in.clear(startIndex, endIndex);
    }

    @Override
    public int cardinality() {
      return in.cardinality();
    }

    @Override
    public int approximateCardinality() {
      return in.approximateCardinality();
    }

    @Override
    public int prevSetBit(int index) {
      return in.prevSetBit(index);
    }

    @Override
    public int nextSetBit(int start, int end) {
      return in.nextSetBit(start, end);
    }

    @Override
    public boolean get(int index) {
      return in.get(index);
    }

    @Override
    public int length() {
      return in.length();
    }

    @Override
    public long ramBytesUsed() {
      return in.ramBytesUsed();
    }
  }
}
