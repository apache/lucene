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
package org.apache.lucene.search.join;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.OrdinalMap;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.util.LongBitSet;
import org.apache.lucene.util.LongValues;

class GlobalOrdinalsWithScoreCollectorManager implements CollectorManager<Collector, Void> {
  // pick a number that reduces contention without creating too many locks
  final String field;
  final ScoreMode scoreMode;
  final boolean doMinMax;
  final int min;
  final int max;
  final long valueCount;
  final OrdinalMap ordinalMap;
  final LongBitSet collectedOrds;
  // note: we only lock when collecting since the operation here is: do all the collection, and then
  // become immutable when we can have any number of concurrent readers.  Locks are per-block, so
  // access to a single lock should generally be by one or two threads since global docids are
  // handled by per-segment threads, which each get contiguous blocks of docids.
  final Lock[] locks;

  // also written concurrently
  protected final Scores scores;
  protected final Occurrences occurrences;

  GlobalOrdinalsWithScoreCollectorManager(
      String field, OrdinalMap ordinalMap, long valueCount, ScoreMode scoreMode, int min, int max) {
    if (valueCount > Integer.MAX_VALUE) {
      // We simply don't support more than
      throw new IllegalStateException("Can't collect more than [" + Integer.MAX_VALUE + "] ids");
    }
    this.field = field;
    this.scoreMode = scoreMode;
    this.doMinMax = min > 1 || max < Integer.MAX_VALUE;
    this.min = min;
    this.max = max;
    this.valueCount = valueCount;
    this.ordinalMap = ordinalMap;
    this.collectedOrds = new LongBitSet(valueCount);
    if (scoreMode != ScoreMode.None) {
      this.scores = new Scores(valueCount, unset());
    } else {
      this.scores = new Scores(0, unset());
    }
    if (scoreMode == ScoreMode.Avg || doMinMax) {
      this.occurrences = new Occurrences(valueCount);
    } else {
      this.occurrences = null;
    }
    this.locks = new Lock[numBlocks(valueCount)];
    for (int i = 0; i < locks.length; i++) {
      locks[i] = new ReentrantLock();
    }
  }

  @Override
  public GlobalOrdinalsWithScoreCollector newCollector() {
    return switch (scoreMode) {
      case Total -> new Sum();
      case Min -> new Min();
      case Max -> new Max();
      case Avg -> new Avg();
      case None -> new NoScore();
    };
  }

  @Override
  public Void reduce(Collection<Collector> collectors) {
    // results are provided via side-effect
    return null;
  }

  public boolean match(int globalOrd) {
    if (collectedOrds.get(globalOrd)) {
      if (doMinMax) {
        final int occurrence = occurrences.getOccurrence(globalOrd);
        return occurrence >= min && occurrence <= max;
      } else {
        return true;
      }
    }
    return false;
  }

  public float score(int globalOrdinal) {
    return switch (scoreMode) {
      case None -> 1f;
      case Avg ->
          (float) (scores.getScore(globalOrdinal) / occurrences.getOccurrence(globalOrdinal));
      case Min, Max, Total -> (float) scores.getScore(globalOrdinal);
    };
  }

  abstract class GlobalOrdinalsWithScoreCollector implements Collector {
    protected abstract void doScore(int globalOrd, double existingScore, double newScore);

    @Override
    public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
      SortedDocValues docTermOrds = DocValues.getSorted(context.reader(), field);
      if (ordinalMap != null) {
        LongValues segmentOrdToGlobalOrdLookup = ordinalMap.getGlobalOrds(context.ord);
        return new OrdinalMapCollector(docTermOrds, segmentOrdToGlobalOrdLookup);
      } else {
        return new SegmentOrdinalCollector(docTermOrds);
      }
    }

    @Override
    public org.apache.lucene.search.ScoreMode scoreMode() {
      return org.apache.lucene.search.ScoreMode.COMPLETE;
    }

    final class OrdinalMapCollector implements LeafCollector {

      private final SortedDocValues docTermOrds;
      private final LongValues segmentOrdToGlobalOrdLookup;
      private Scorable scorer;

      OrdinalMapCollector(SortedDocValues docTermOrds, LongValues segmentOrdToGlobalOrdLookup) {
        this.docTermOrds = docTermOrds;
        this.segmentOrdToGlobalOrdLookup = segmentOrdToGlobalOrdLookup;
      }

      @Override
      public void collect(int doc) throws IOException {
        if (docTermOrds.advanceExact(doc)) {
          final int globalOrd = (int) segmentOrdToGlobalOrdLookup.get(docTermOrds.ordValue());
          Lock lock = locks[globalOrd / arraySize];
          lock.lock();
          try {
            collectedOrds.set(globalOrd);
            double existingScore = scores.getScore(globalOrd);
            double newScore = scorer.score();
            doScore(globalOrd, existingScore, newScore);
            if (occurrences != null) {
              occurrences.increment(globalOrd);
            }
          } finally {
            lock.unlock();
          }
        }
      }

      @Override
      public void setScorer(Scorable scorer) throws IOException {
        this.scorer = scorer;
      }
    }

    final class SegmentOrdinalCollector implements LeafCollector {

      private final SortedDocValues docTermOrds;
      private Scorable scorer;

      SegmentOrdinalCollector(SortedDocValues docTermOrds) {
        this.docTermOrds = docTermOrds;
      }

      @Override
      public void collect(int doc) throws IOException {
        if (docTermOrds.advanceExact(doc)) {
          int segmentOrd = docTermOrds.ordValue();
          // A single segment may still be searched concurrently (intra-segment partitions), so
          // the shared state needs the same locking as in the ordinal map case.
          Lock lock = locks[segmentOrd / arraySize];
          lock.lock();
          try {
            collectedOrds.set(segmentOrd);
            double existingScore = scores.getScore(segmentOrd);
            double newScore = scorer.score();
            doScore(segmentOrd, existingScore, newScore);
            if (occurrences != null) {
              occurrences.increment(segmentOrd);
            }
          } finally {
            lock.unlock();
          }
        }
      }

      @Override
      public void setScorer(Scorable scorer) throws IOException {
        this.scorer = scorer;
      }
    }
  }

  final class Min extends GlobalOrdinalsWithScoreCollector {
    @Override
    protected void doScore(int globalOrd, double existingScore, double newScore) {
      scores.setScore(globalOrd, Math.min(existingScore, newScore));
    }
  }

  final class Max extends GlobalOrdinalsWithScoreCollector {
    @Override
    protected void doScore(int globalOrd, double existingScore, double newScore) {
      scores.setScore(globalOrd, Math.max(existingScore, newScore));
    }
  }

  final class Sum extends GlobalOrdinalsWithScoreCollector {
    @Override
    protected void doScore(int globalOrd, double existingScore, double newScore) {
      scores.setScore(globalOrd, existingScore + newScore);
    }
  }

  final class Avg extends GlobalOrdinalsWithScoreCollector {
    @Override
    protected void doScore(int globalOrd, double existingScore, double newScore) {
      scores.setScore(globalOrd, existingScore + newScore);
    }
  }

  final class NoScore extends GlobalOrdinalsWithScoreCollector {
    @Override
    public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
      SortedDocValues docTermOrds = DocValues.getSorted(context.reader(), field);
      if (ordinalMap != null) {
        LongValues segmentOrdToGlobalOrdLookup = ordinalMap.getGlobalOrds(context.ord);
        return new LeafCollector() {

          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            if (docTermOrds.advanceExact(doc)) {
              final int globalOrd = (int) segmentOrdToGlobalOrdLookup.get(docTermOrds.ordValue());
              Lock lock = locks[globalOrd / arraySize];
              lock.lock();
              try {
                collectedOrds.set(globalOrd);
                occurrences.increment(globalOrd);
              } finally {
                lock.unlock();
              }
            }
          }
        };
      } else {
        return new LeafCollector() {
          @Override
          public void setScorer(Scorable scorer) throws IOException {}

          @Override
          public void collect(int doc) throws IOException {
            if (docTermOrds.advanceExact(doc)) {
              int segmentOrd = docTermOrds.ordValue();
              Lock lock = locks[segmentOrd / arraySize];
              lock.lock();
              try {
                collectedOrds.set(segmentOrd);
                occurrences.increment(segmentOrd);
              } finally {
                lock.unlock();
              }
            }
          }
        };
      }
    }

    @Override
    protected void doScore(int globalOrd, double existingScore, double newScore) {}

    @Override
    public org.apache.lucene.search.ScoreMode scoreMode() {
      return org.apache.lucene.search.ScoreMode.COMPLETE_NO_SCORES;
    }
  }

  double unset() {
    return switch (scoreMode) {
      case Avg, Total, None -> 0;
      case Min -> Double.POSITIVE_INFINITY;
      case Max -> Double.NEGATIVE_INFINITY;
    };
  }

  // Because the global ordinal is directly used as a key to a score we should be somewhat smart
  // about allocating the scores array. Most of the times not all docs match so splitting the scores
  // array up in blocks can prevent creation of huge arrays.  Also working with smaller arrays is
  // supposed to be more gc friendly.
  //
  // At first a hash map implementation would make sense, but in the case that more than half of
  // docs match this becomes more expensive then just using an array.

  // Note: because the lock-striping is done over a BitSet build over longs, this number must be a
  // multiple of 64. Otherwise a long could be split between two locks and two threads could acquire
  // a lock on the same long in the BitSet.  If this were ever made into a parameter we'd want to
  // elevate that to a runtime exception (ecjLint won't allow us to assert or test this assertion
  // since it's constant).
  //
  // assert arraySize % Long.SIZE != 0: "arraySize (number of locks) must be a multiple of 64";
  static final int arraySize = 4096;

  static final class Scores {

    // Accumulated in double precision because float addition isn't associative, so summing the
    // same per-document scores in a different order may round to a different float.
    final double[][] blocks;
    final double unset;

    private Scores(long valueCount, double unset) {
      blocks = new double[numBlocks(valueCount)][];
      this.unset = unset;
    }

    public void setScore(int globalOrdinal, double score) {
      int block = globalOrdinal / arraySize;
      int offset = globalOrdinal % arraySize;
      double[] scores = blocks[block];
      if (scores == null) {
        blocks[block] = scores = new double[arraySize];
        if (unset != 0d) {
          Arrays.fill(scores, unset);
        }
      }
      scores[offset] = score;
    }

    public double getScore(int globalOrdinal) {
      int block = globalOrdinal / arraySize;
      int offset = globalOrdinal % arraySize;
      if (blocks.length > 0 && blocks[block] != null) {
        return blocks[block][offset];
      } else {
        return unset;
      }
    }
  }

  static final class Occurrences {

    final int[][] blocks;

    private Occurrences(long valueCount) {
      blocks = new int[numBlocks(valueCount)][];
    }

    public void increment(int globalOrdinal) {
      int block = globalOrdinal / arraySize;
      int offset = globalOrdinal % arraySize;
      int[] occurrences = blocks[block];
      if (occurrences == null) {
        blocks[block] = occurrences = new int[arraySize];
      }
      occurrences[offset]++;
    }

    public int getOccurrence(int globalOrdinal) {
      int block = globalOrdinal / arraySize;
      int offset = globalOrdinal % arraySize;
      int[] occurrences = blocks[block];
      return occurrences[offset];
    }
  }

  private static int numBlocks(long valueCount) {
    long blockSize = valueCount + arraySize - 1;
    return (int) (blockSize / arraySize);
  }
}
