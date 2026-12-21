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
package org.apache.lucene.tests.search;

import static org.apache.lucene.tests.util.LuceneTestCase.rarely;

import java.io.IOException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FilterDocIdSetIterator;
import org.apache.lucene.search.FilterLeafCollector;
import org.apache.lucene.search.FilterScorer;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.util.FixedBitSet;

/** Wraps another Collector and checks that order is respected. */
class AssertingLeafCollector extends FilterLeafCollector {

  private final int min;
  private final int max;

  private int lastCollected = -1;
  private boolean finishCalled;

  private int batchCollectionDepth;

  AssertingLeafCollector(LeafCollector collector, int min, int max) {
    super(collector);
    this.min = min;
    this.max = max;
  }

  @Override
  public void setScorer(Scorable scorer) throws IOException {
    Scorable wrappedScorer = AssertingScorable.wrap(scorer);
    if (wrappedScorer instanceof Scorer wrappedScorerAsScorer) {
      super.setScorer(
          new FilterScorer(wrappedScorerAsScorer) {
            @Override
            public float score() throws IOException {
              assert batchCollectionDepth == 0
                  : "Scorable.score() must not be called inside collect(FixedBitSet, int) or "
                      + "collectRange() since the scorer is not positioned on individual "
                      + "documents during batch collection";
              return super.score();
            }

            @Override
            public void setMinCompetitiveScore(float minScore) throws IOException {
              in.setMinCompetitiveScore(minScore);
            }

            @Override
            public float getMaxScore(int upTo) throws IOException {
              return in.getMaxScore(upTo);
            }

            @Override
            public int advanceShallow(int target) throws IOException {
              return in.advanceShallow(target);
            }
          });
    } else {
      // Some bulk scorers install synthetic Scorables that are deliberately safe to score during
      // batching, so only iterator-backed Scorers get the batch-position assertion above.
      super.setScorer(wrappedScorer);
    }
  }

  @Override
  public void collect(FixedBitSet bitSet, int docIdBase) throws IOException {
    if (rarely()) {
      bitSet.forEach(0, bitSet.length(), docIdBase, this::collect);
    } else {
      final int first = bitSet.length() == 0 ? DocIdSetIterator.NO_MORE_DOCS : bitSet.nextSetBit(0);
      if (first == DocIdSetIterator.NO_MORE_DOCS) {
        return;
      }
      final int last = bitSet.prevSetBit(bitSet.length() - 1);
      assert docIdBase + first > lastCollected
          : "Out of order : " + lastCollected + " " + (docIdBase + first);
      assert docIdBase + first >= min : "Out of range: " + (docIdBase + first) + " < " + min;
      assert docIdBase + last < max : "Out of range: " + (docIdBase + last) + " >= " + max;
      batchCollectionDepth++;
      try {
        in.collect(bitSet, docIdBase);
      } finally {
        batchCollectionDepth--;
      }
      lastCollected = docIdBase + last;
    }
  }

  @Override
  public void collectRange(int min, int max) throws IOException {
    assert min > lastCollected;
    assert max > min;
    assert min >= this.min : "Out of range: " + min + " < " + this.min;
    assert max <= this.max : "Out of range: " + (max - 1) + " >= " + this.max;
    batchCollectionDepth++;
    try {
      in.collectRange(min, max);
    } finally {
      batchCollectionDepth--;
    }
    lastCollected = max - 1;
  }

  @Override
  public void collect(int doc) throws IOException {
    assert doc > lastCollected : "Out of order : " + lastCollected + " " + doc;
    assert doc >= min : "Out of range: " + doc + " < " + min;
    assert doc < max : "Out of range: " + doc + " >= " + max;
    in.collect(doc);
    lastCollected = doc;
  }

  @Override
  public DocIdSetIterator competitiveIterator() throws IOException {
    final DocIdSetIterator in = this.in.competitiveIterator();
    if (in == null) {
      return null;
    }
    return new FilterDocIdSetIterator(in) {

      @Override
      public int nextDoc() throws IOException {
        assert in.docID() < max
            : "advancing beyond the end of the scored window: docID=" + in.docID() + ", max=" + max;
        return in.nextDoc();
      }

      @Override
      public int advance(int target) throws IOException {
        assert target <= max
            : "advancing beyond the end of the scored window: target=" + target + ", max=" + max;
        return in.advance(target);
      }

      @Override
      public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
        assert upTo <= max
            : "advancing beyond the end of the scored window: upTo=" + upTo + ", max=" + max;
        in.intoBitSet(upTo, bitSet, offset);
        assert in.docID() >= upTo;
      }

      @Override
      public int docIDRunEnd() throws IOException {
        assert docID() != -1;
        assert docID() != NO_MORE_DOCS;
        int nextNonMatchingDocID = in.docIDRunEnd();
        assert nextNonMatchingDocID > docID()
            : "docIDRunEnd=" + nextNonMatchingDocID + ", docID=" + docID();
        return nextNonMatchingDocID;
      }
    };
  }

  @Override
  public void finish() throws IOException {
    assert finishCalled == false;
    finishCalled = true;
    super.finish();
  }
}
