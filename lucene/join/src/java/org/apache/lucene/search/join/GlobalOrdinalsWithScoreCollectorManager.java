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
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.LongBitSet;
import org.apache.lucene.util.LongValues;
import org.apache.lucene.util.RamUsageEstimator;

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
  // become immutable when we can have any number of concurrent readers. Locks are per-block and
  // guard the match bits, scores and occurrence counts of that block together. Several slices can
  // collect concurrently, including different partitions of the same segment, so this is needed
  // with or without an ordinal map.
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

  private LongValues globalOrds(LeafReaderContext context) {
    // With a single segment there is no ordinal map: segment ordinals are the global ordinals.
    return ordinalMap == null ? LongValues.IDENTITY : ordinalMap.getGlobalOrds(context.ord);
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
      return new OrdinalCollector(docTermOrds, globalOrds(context));
    }

    @Override
    public org.apache.lucene.search.ScoreMode scoreMode() {
      return org.apache.lucene.search.ScoreMode.COMPLETE;
    }

    final class OrdinalCollector implements LeafCollector {

      private final SortedDocValues docTermOrds;
      private final LongValues segmentOrdToGlobalOrdLookup;
      private Scorable scorer;

      OrdinalCollector(SortedDocValues docTermOrds, LongValues segmentOrdToGlobalOrdLookup) {
        this.docTermOrds = docTermOrds;
        this.segmentOrdToGlobalOrdLookup = segmentOrdToGlobalOrdLookup;
      }

      @Override
      public void collect(int doc) throws IOException {
        if (docTermOrds.advanceExact(doc)) {
          final int globalOrd = (int) segmentOrdToGlobalOrdLookup.get(docTermOrds.ordValue());
          // The scorer is owned by this leaf collector, so score outside the lock.
          final double newScore = scorer.score();
          Lock lock = locks[globalOrd / arraySize];
          lock.lock();
          try {
            collectOrd(globalOrd, newScore);
          } finally {
            lock.unlock();
          }
        }
      }

      private void collectOrd(int globalOrd, double newScore) {
        collectedOrds.set(globalOrd);
        double existingScore = scores.getScore(globalOrd);
        doScore(globalOrd, existingScore, newScore);
        if (occurrences != null) {
          occurrences.increment(globalOrd);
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
      LongValues segmentOrdToGlobalOrdLookup = globalOrds(context);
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
              collectOrd(globalOrd);
            } finally {
              lock.unlock();
            }
          }
        }

        private void collectOrd(int globalOrd) {
          collectedOrds.set(globalOrd);
          occurrences.increment(globalOrd);
        }
      };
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

  // Scores and Occurrences only allocate the blocks that collection touches, so their size is
  // computed by walking the blocks once. Call ramBytesUsed() only after collection is done.

  static final class Scores implements Accountable {
    private static final long BASE_RAM_BYTES =
        RamUsageEstimator.shallowSizeOfInstance(Scores.class);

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

    @Override
    public long ramBytesUsed() {
      long ramBytesUsed = BASE_RAM_BYTES + RamUsageEstimator.shallowSizeOf(blocks);
      for (double[] block : blocks) {
        if (block != null) {
          ramBytesUsed += RamUsageEstimator.sizeOf(block);
        }
      }
      return ramBytesUsed;
    }
  }

  static final class Occurrences implements Accountable {
    private static final long BASE_RAM_BYTES =
        RamUsageEstimator.shallowSizeOfInstance(Occurrences.class);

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

    @Override
    public long ramBytesUsed() {
      long ramBytesUsed = BASE_RAM_BYTES + RamUsageEstimator.shallowSizeOf(blocks);
      for (int[] block : blocks) {
        if (block != null) {
          ramBytesUsed += RamUsageEstimator.sizeOf(block);
        }
      }
      return ramBytesUsed;
    }
  }

  private static int numBlocks(long valueCount) {
    long blockSize = valueCount + arraySize - 1;
    return (int) (blockSize / arraySize);
  }
}
