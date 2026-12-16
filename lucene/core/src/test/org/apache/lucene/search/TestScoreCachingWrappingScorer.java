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
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.FixedBitSet;

public class TestScoreCachingWrappingScorer extends LuceneTestCase {

  private static final class SimpleScorer extends Scorer {
    private int idx = 0;
    private int doc = -1;

    @Override
    public float score() {
      // advance idx on purpose, so that consecutive calls to score will get
      // different results. This is to emulate computation of a score. If
      // ScoreCachingWrappingScorer is used, this should not be called more than
      // once per document.
      return idx == scores.length ? Float.NaN : scores[idx++];
    }

    @Override
    public float getMaxScore(int upTo) throws IOException {
      return Float.POSITIVE_INFINITY;
    }

    @Override
    public int docID() {
      return doc;
    }

    @Override
    public DocIdSetIterator iterator() {
      return new DocIdSetIterator() {
        @Override
        public int docID() {
          return doc;
        }

        @Override
        public int nextDoc() {
          return ++doc < scores.length ? doc : NO_MORE_DOCS;
        }

        @Override
        public int advance(int target) {
          doc = target;
          return doc < scores.length ? doc : NO_MORE_DOCS;
        }

        @Override
        public long cost() {
          return scores.length;
        }
      };
    }
  }

  private static final class ScoreCachingCollector implements Collector {

    private int idx = 0;
    private Scorable scorer;
    float[] mscores;

    public ScoreCachingCollector(int numToCollect) {
      mscores = new float[numToCollect];
    }

    @Override
    public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
      return ScoreCachingWrappingScorer.wrap(
          new LeafCollector() {

            @Override
            public void setScorer(Scorable scorer) {
              ScoreCachingCollector.this.scorer = scorer;
            }

            @Override
            public void collect(int doc) throws IOException {
              // just a sanity check to avoid IOOB.
              if (idx == mscores.length) {
                return;
              }

              // just call score() a couple of times and record the score.
              mscores[idx] = scorer.score();
              mscores[idx] = scorer.score();
              mscores[idx] = scorer.score();
              ++idx;
            }
          });
    }

    @Override
    public ScoreMode scoreMode() {
      return ScoreMode.COMPLETE;
    }
  }

  private static final float[] scores =
      new float[] {
        0.7767749f,
        1.7839992f,
        8.9925785f,
        7.9608946f,
        0.07948637f,
        2.6356435f,
        7.4950366f,
        7.1490803f,
        8.108544f,
        4.961808f,
        2.2423935f,
        7.285586f,
        4.6699767f
      };

  public void testGetScores() throws Exception {
    Directory directory = newDirectory();
    RandomIndexWriter writer = new RandomIndexWriter(random(), directory);
    writer.commit();
    IndexReader ir = writer.getReader();
    writer.close();
    Scorer s = new SimpleScorer();
    ScoreCachingCollector scc = new ScoreCachingCollector(scores.length);
    LeafCollector lc = scc.getLeafCollector(null);
    lc.setScorer(s);

    // We need to iterate on the scorer so that its doc() advances.
    int doc;
    while ((doc = s.iterator().nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
      lc.collect(doc);
    }

    for (int i = 0; i < scores.length; i++) {
      assertEquals(scores[i], scc.mscores[i], 0f);
    }
    ir.close();
    directory.close();
  }

  public void testForwardsBitSetBatchesToWrappedCollector() throws IOException {
    List<Integer> receivedDocs = new ArrayList<>();
    LeafCollector inner =
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) {}

          @Override
          public void collect(int doc) {
            fail("batches must not be split into single docs");
          }

          @Override
          public void collect(FixedBitSet bitSet, int docIdBase) throws IOException {
            bitSet.forEach(0, bitSet.length(), docIdBase, receivedDocs::add);
          }
        };
    LeafCollector wrapped = ScoreCachingWrappingScorer.wrap(inner);
    wrapped.setScorer(new SimpleScorable());
    FixedBitSet batch = new FixedBitSet(128);
    batch.set(3);
    batch.set(70);

    wrapped.collect(batch, 1000);

    assertEquals(List.of(1003, 1070), receivedDocs);
  }

  public void testForwardsRangesToWrappedCollector() throws IOException {
    int[] receivedRange = {-1, -1};
    LeafCollector inner =
        new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) {}

          @Override
          public void collect(int doc) {
            fail("ranges must not be split into single docs");
          }

          @Override
          public void collectRange(int min, int max) {
            receivedRange[0] = min;
            receivedRange[1] = max;
          }
        };
    LeafCollector wrapped = ScoreCachingWrappingScorer.wrap(inner);
    wrapped.setScorer(new SimpleScorable());

    wrapped.collectRange(10, 20);

    assertEquals(10, receivedRange[0]);
    assertEquals(20, receivedRange[1]);
  }

  public void testBitSetBatchDoesNotSeeScoreCachedForPreviousDoc() throws IOException {
    SimpleScorable underlying = new SimpleScorable();
    float[] scoreSeenByBatch = {-1};
    LeafCollector inner =
        new LeafCollector() {
          Scorable scorer;

          @Override
          public void setScorer(Scorable scorer) {
            this.scorer = scorer;
          }

          @Override
          public void collect(int doc) throws IOException {
            scorer.score();
          }

          @Override
          public void collect(FixedBitSet bitSet, int docIdBase) throws IOException {
            scoreSeenByBatch[0] = scorer.score();
          }
        };
    LeafCollector wrapped = ScoreCachingWrappingScorer.wrap(inner);
    wrapped.setScorer(underlying);
    underlying.score = 1f;
    wrapped.collect(0);
    underlying.score = 2f;
    FixedBitSet batch = new FixedBitSet(64);
    batch.set(5);

    wrapped.collect(batch, 64);

    assertEquals(2f, scoreSeenByBatch[0], 0f);
  }

  public void testRangeDoesNotSeeScoreCachedForPreviousDoc() throws IOException {
    SimpleScorable underlying = new SimpleScorable();
    float[] scoreSeenByRange = {-1};
    LeafCollector inner =
        new LeafCollector() {
          Scorable scorer;

          @Override
          public void setScorer(Scorable scorer) {
            this.scorer = scorer;
          }

          @Override
          public void collect(int doc) throws IOException {
            scorer.score();
          }

          @Override
          public void collectRange(int min, int max) throws IOException {
            scoreSeenByRange[0] = scorer.score();
          }
        };
    LeafCollector wrapped = ScoreCachingWrappingScorer.wrap(inner);
    wrapped.setScorer(underlying);
    underlying.score = 1f;
    wrapped.collect(0);
    underlying.score = 2f;

    wrapped.collectRange(10, 20);

    assertEquals(2f, scoreSeenByRange[0], 0f);
  }
}
