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
import org.apache.lucene.tests.search.RandomApproximationQuery.RandomTwoPhaseView;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.DocIdSetBuilder;
import org.apache.lucene.util.FixedBitSet;

public class TestReqExclBulkScorer extends LuceneTestCase {

  public void testRandom() throws IOException {
    final int iters = atLeast(10);
    for (int iter = 0; iter < iters; ++iter) {
      doTestRandom(false);
    }
  }

  public void testRandomTwoPhase() throws IOException {
    final int iters = atLeast(20);
    for (int iter = 0; iter < iters; ++iter) {
      doTestRandom(true);
    }
  }

  public void doTestRandom(boolean twoPhase) throws IOException {
    final int maxDoc = TestUtil.nextInt(random(), 1, 1000);
    DocIdSetBuilder reqBuilder = new DocIdSetBuilder(maxDoc);
    DocIdSetBuilder exclBuilder = new DocIdSetBuilder(maxDoc);
    final int numIncludedDocs = TestUtil.nextInt(random(), 1, maxDoc);
    final int numExcludedDocs = TestUtil.nextInt(random(), 1, maxDoc);
    DocIdSetBuilder.BulkAdder reqAdder = reqBuilder.grow(numIncludedDocs);
    for (int i = 0; i < numIncludedDocs; ++i) {
      reqAdder.add(random().nextInt(maxDoc));
    }
    DocIdSetBuilder.BulkAdder exclAdder = exclBuilder.grow(numExcludedDocs);
    for (int i = 0; i < numExcludedDocs; ++i) {
      exclAdder.add(random().nextInt(maxDoc));
    }

    final DocIdSet req = reqBuilder.build();
    final DocIdSet excl = exclBuilder.build();

    final BulkScorer reqBulkScorer = new CountingReqBulkScorer(req.iterator());

    ReqExclBulkScorer reqExcl;
    if (twoPhase) {
      float matchCost = random().nextBoolean() ? 0f : 1_000_000f;
      reqExcl =
          new ReqExclBulkScorer(
              reqBulkScorer,
              new RandomTwoPhaseView(random(), excl.iterator()) {
                @Override
                public float matchCost() {
                  return matchCost;
                }
              },
              maxDoc);
    } else {
      reqExcl = new ReqExclBulkScorer(reqBulkScorer, excl.iterator(), maxDoc);
    }
    final FixedBitSet actualMatches = new FixedBitSet(maxDoc);
    final FixedBitSet acceptedDocs = new FixedBitSet(maxDoc);
    for (int doc = 0; doc < maxDoc; doc++) {
      if (random().nextBoolean()) {
        acceptedDocs.set(doc);
      }
    }
    Bits acceptDocs = random().nextBoolean() ? null : acceptedDocs.asReadOnlyBits();
    scoreRandomly(reqExcl, collector(actualMatches), acceptDocs, maxDoc, 10);

    final FixedBitSet expectedMatches = new FixedBitSet(maxDoc);
    expectedMatches.or(req.iterator());
    FixedBitSet excludedSet = new FixedBitSet(maxDoc);
    excludedSet.or(excl.iterator());
    expectedMatches.andNot(excludedSet);
    if (acceptDocs != null) {
      expectedMatches.and(acceptedDocs);
    }

    assertArrayEquals(expectedMatches.getBits(), actualMatches.getBits());
  }

  public void testDenseScore() throws IOException {
    int maxDoc = 10_000;
    FixedBitSet required = new FixedBitSet(maxDoc);
    FixedBitSet excluded = new FixedBitSet(maxDoc);
    FixedBitSet accepted = null;
    FixedBitSet expected = new FixedBitSet(maxDoc);

    boolean hasDelete = random().nextBoolean();
    if (hasDelete) {
      accepted = new FixedBitSet(maxDoc);
    }

    for (int doc = 0; doc < maxDoc; doc++) {
      if (doc % 3 == 1) {
        required.set(doc);
      }
      if ((doc & 1) == 0) {
        excluded.set(doc);
      }

      if (required.get(doc) && excluded.get(doc) == false) {
        expected.set(doc);
      }

      if (hasDelete) {
        if (doc % 5 != 0) {
          accepted.set(doc);
        } else {
          expected.clear(doc);
        }
      }
    }
    Bits acceptDocs = hasDelete ? accepted.asReadOnlyBits() : null;

    BitSetIterator exclusion = new BitSetIterator(excluded, excluded.cardinality());
    ReqExclBulkScorer scorer =
        new ReqExclBulkScorer(
            new ConstantScoreBulkScorer(
                0f,
                ScoreMode.COMPLETE_NO_SCORES,
                new BitSetIterator(required, required.cardinality())),
            exclusion,
            maxDoc);
    FixedBitSet actual = new FixedBitSet(maxDoc);
    assertEquals(
        DocIdSetIterator.NO_MORE_DOCS,
        scorer.score(
            new LeafCollector() {
              @Override
              public void setScorer(Scorable scorer) {}

              @Override
              public void collect(int doc) {
                actual.set(doc);
              }
            },
            acceptDocs,
            0,
            maxDoc));

    assertArrayEquals(expected.getBits(), actual.getBits());
  }

  public void testSparseScore() throws IOException {
    int maxDoc = 10_000;
    FixedBitSet excluded = new FixedBitSet(maxDoc);
    FixedBitSet accepted = null;
    FixedBitSet expected = new FixedBitSet(maxDoc);
    expected.set(0, maxDoc);

    excluded.set(42);
    excluded.set(600);

    expected.clear(42);
    expected.clear(600);

    boolean hasDelete = random().nextBoolean();
    if (hasDelete) {
      accepted = new FixedBitSet(maxDoc);
      accepted.set(0, maxDoc);
      accepted.clear(42);
      accepted.clear(601);
      expected.clear(42);
      expected.clear(601);
    }

    BitSetIterator exclusion = new BitSetIterator(excluded, excluded.cardinality());
    ReqExclBulkScorer scorer =
        new ReqExclBulkScorer(
            new ConstantScoreBulkScorer(
                0f, ScoreMode.COMPLETE_NO_SCORES, DocIdSetIterator.all(maxDoc)),
            exclusion,
            maxDoc);
    FixedBitSet collected = new FixedBitSet(maxDoc);
    assertEquals(
        DocIdSetIterator.NO_MORE_DOCS,
        scorer.score(
            new LeafCollector() {
              @Override
              public void setScorer(Scorable scorer) {}

              @Override
              public void collect(int doc) {
                collected.set(doc);
              }
            },
            accepted != null ? accepted.asReadOnlyBits() : null,
            0,
            maxDoc));

    assertArrayEquals(expected.getBits(), collected.getBits());
  }

  public void testWindowBitsApplyMask() {
    ReqExclBulkScorer.WindowBits windowBits = new ReqExclBulkScorer.WindowBits();
    windowBits.reset(100, 108, 1_000);
    windowBits.windowMask.set(1);
    windowBits.windowMask.set(3);
    windowBits.windowMask.set(6);

    // intersection
    FixedBitSet target = new FixedBitSet(12);
    target.set(0, 12);
    target.clear(5);
    windowBits.applyMask(target, 98);
    FixedBitSet expected = new FixedBitSet(12);
    // 100+1-98=3
    // 100+6-98=8
    expected.set(3);
    expected.set(8);
    assertArrayEquals(expected.getBits(), target.getBits());

    // no intersection
    target = new FixedBitSet(4);
    target.set(0, target.length());
    windowBits.applyMask(target, 96);
    assertEquals(0, target.cardinality());

    // no intersection
    target = new FixedBitSet(4);
    target.set(0, target.length());
    windowBits.applyMask(target, 108);
    assertEquals(0, target.cardinality());
  }

  public void testSkipsLongExcludedRun() throws IOException {
    int maxDoc = 100_000;
    CountingReqBulkScorer req = new CountingReqBulkScorer(DocIdSetIterator.all(maxDoc));
    DocIdSetIterator excl = DocIdSetIterator.range(1_000, 99_000);
    ReqExclBulkScorer scorer;
    if (random().nextBoolean()) {
      scorer = new ReqExclBulkScorer(req, excl, maxDoc);
    } else {
      // Like a doc-values skipper that proves a fully matching block.
      TwoPhaseIterator twoPhase =
          new TwoPhaseIterator(excl) {
            @Override
            public boolean matches() {
              return true;
            }

            @Override
            public float matchCost() {
              return 0f;
            }

            @Override
            public int docIDRunEnd() throws IOException {
              return approximation.docIDRunEnd();
            }
          };
      scorer = new ReqExclBulkScorer(req, twoPhase, maxDoc);
    }
    FixedBitSet actual = score(scorer, maxDoc);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    expected.set(0, 1_000);
    expected.set(99_000, maxDoc);
    assertArrayEquals(expected.getBits(), actual.getBits());
    // The first window may extend into the run before reaching it, the rest of the run is skipped.
    assertTrue(
        "visited " + req.visitedDocs + " docs",
        req.visitedDocs <= 2_000 + ReqExclBulkScorer.WINDOW_SIZE);
    assertTrue("called req " + req.scoreCalls + " times", req.scoreCalls <= 3);
  }

  public void testDoesNotJumpShortExcludedRuns() throws IOException {
    int maxDoc = 100_000;
    FixedBitSet excluded = new FixedBitSet(maxDoc);
    excluded.set(0, maxDoc);
    for (int doc = 999; doc < maxDoc; doc += 1_000) {
      excluded.clear(doc);
    }
    CountingReqBulkScorer req = new CountingReqBulkScorer(DocIdSetIterator.all(maxDoc));
    int[] runEndCalls = {0};
    // Report runs of a single doc, like disjunctions of interleaved postings do.
    DocIdSetIterator excl =
        new FilterDocIdSetIterator(new BitSetIterator(excluded, excluded.cardinality())) {
          @Override
          public int docIDRunEnd() throws IOException {
            runEndCalls[0]++;
            return super.docIDRunEnd();
          }
        };
    FixedBitSet actual = score(new ReqExclBulkScorer(req, excl, maxDoc), maxDoc);

    FixedBitSet expected = new FixedBitSet(maxDoc);
    expected.set(0, maxDoc);
    expected.andNot(excluded);
    assertArrayEquals(expected.getBits(), actual.getBits());
    int numWindows = (maxDoc + ReqExclBulkScorer.WINDOW_SIZE - 1) / ReqExclBulkScorer.WINDOW_SIZE;
    assertEquals(maxDoc, req.visitedDocs);
    assertTrue("called docIDRunEnd " + runEndCalls[0] + " times", runEndCalls[0] > 0);
    assertTrue("called docIDRunEnd " + runEndCalls[0] + " times", runEndCalls[0] <= numWindows);
    assertTrue("called req " + req.scoreCalls + " times", req.scoreCalls <= numWindows + 1);
  }

  public void testRandomLongExcludedRuns() throws IOException {
    final int iters = atLeast(20);
    for (int iter = 0; iter < iters; ++iter) {
      doTestRandomLongExcludedRuns(random().nextBoolean());
    }
  }

  private void doTestRandomLongExcludedRuns(boolean twoPhase) throws IOException {
    final int windowSize = ReqExclBulkScorer.WINDOW_SIZE;
    final int maxDoc = TestUtil.nextInt(random(), 3 * windowSize, 4 * windowSize);
    FixedBitSet required = new FixedBitSet(maxDoc);
    int requiredInverseDensity = TestUtil.nextInt(random(), 1, 10);
    for (int doc = 0; doc < maxDoc; doc++) {
      if (random().nextInt(requiredInverseDensity) == 0) {
        required.set(doc);
      }
    }
    FixedBitSet excluded = new FixedBitSet(maxDoc);
    int numRuns = TestUtil.nextInt(random(), 1, 3);
    for (int i = 0; i < numRuns; i++) {
      int start = random().nextInt(maxDoc);
      int length = TestUtil.nextInt(random(), windowSize / 2, 2 * windowSize);
      excluded.set(start, Math.min(maxDoc, start + length));
    }
    int numScattered = random().nextInt(100);
    for (int i = 0; i < numScattered; i++) {
      excluded.set(random().nextInt(maxDoc));
    }
    FixedBitSet accepted = new FixedBitSet(maxDoc);
    for (int doc = 0; doc < maxDoc; doc++) {
      if (random().nextInt(10) != 0) {
        accepted.set(doc);
      }
    }
    Bits acceptDocs = random().nextBoolean() ? null : accepted.asReadOnlyBits();

    BulkScorer req =
        new CountingReqBulkScorer(new BitSetIterator(required, required.cardinality()));
    DocIdSetIterator exclIterator = new BitSetIterator(excluded, excluded.cardinality());
    ReqExclBulkScorer scorer;
    if (twoPhase) {
      scorer =
          new ReqExclBulkScorer(
              req,
              new RandomTwoPhaseView(random(), exclIterator) {
                @Override
                public float matchCost() {
                  return 0f;
                }
              },
              maxDoc);
    } else {
      scorer = new ReqExclBulkScorer(req, exclIterator, maxDoc);
    }

    FixedBitSet actual = new FixedBitSet(maxDoc);
    scoreRandomly(scorer, collector(actual), acceptDocs, maxDoc, 2 * windowSize);

    FixedBitSet expected = required.clone();
    expected.andNot(excluded);
    if (acceptDocs != null) {
      expected.and(accepted);
    }
    assertArrayEquals(expected.getBits(), actual.getBits());
  }

  public void testShouldUseWindow() {
    final int maxDoc = 1_000_000;
    // Dense required clause with dense exclusion uses bitset only if refinement is cheap
    assertTrue(ReqExclBulkScorer.shouldUseWindow(maxDoc / 2, maxDoc / 2, 0f, maxDoc));
    assertFalse(ReqExclBulkScorer.shouldUseWindow(maxDoc / 2, maxDoc / 2, Float.MAX_VALUE, maxDoc));

    // Sparse required clause with dense, expensive exclusion should leapfrog
    assertFalse(ReqExclBulkScorer.shouldUseWindow(1000, maxDoc / 2, 10f, maxDoc));

    // Empty required never evaluates exclusions
    assertFalse(ReqExclBulkScorer.shouldUseWindow(0, 1, 0f, maxDoc));
    assertFalse(ReqExclBulkScorer.shouldUseWindow(1, 0, 0f, maxDoc));
  }

  private static FixedBitSet score(BulkScorer scorer, int maxDoc) throws IOException {
    FixedBitSet matches = new FixedBitSet(maxDoc);
    scorer.score(collector(matches), null, 0, DocIdSetIterator.NO_MORE_DOCS);
    return matches;
  }

  private static void scoreRandomly(
      BulkScorer scorer, LeafCollector collector, Bits acceptDocs, int maxDoc, int maxChunk)
      throws IOException {
    if (random().nextBoolean()) {
      scorer.score(collector, acceptDocs, 0, DocIdSetIterator.NO_MORE_DOCS);
    } else {
      int next = 0;
      while (next < maxDoc) {
        int min = next;
        int max = min + random().nextInt(maxChunk);
        next = scorer.score(collector, acceptDocs, min, max);
        assertTrue(next >= max);
      }
    }
  }

  private static LeafCollector collector(FixedBitSet matches) {
    return new LeafCollector() {
      @Override
      public void setScorer(Scorable scorer) {}

      @Override
      public void collect(int doc) {
        matches.set(doc);
      }
    };
  }

  private static class CountingReqBulkScorer extends BulkScorer {
    private final DocIdSetIterator iterator;
    int scoreCalls;
    int visitedDocs;

    CountingReqBulkScorer(DocIdSetIterator iterator) {
      this.iterator = iterator;
    }

    @Override
    public int score(LeafCollector collector, Bits acceptDocs, int min, int max)
        throws IOException {
      scoreCalls++;
      int doc = iterator.docID() < min ? iterator.advance(min) : iterator.docID();
      while (doc < max) {
        visitedDocs++;
        if (acceptDocs == null || acceptDocs.get(doc)) {
          collector.collect(doc);
        }
        doc = iterator.nextDoc();
      }
      return doc;
    }

    @Override
    public long cost() {
      return iterator.cost();
    }
  }
}
