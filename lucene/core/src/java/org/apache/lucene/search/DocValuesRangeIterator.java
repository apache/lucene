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

import static org.apache.lucene.search.DocIdSetIterator.NO_MORE_DOCS;

import java.io.IOException;
import java.util.function.LongPredicate;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.internal.hppc.LongHashSet;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IOBooleanSupplier;
import org.apache.lucene.util.LongBitSet;

/**
 * A {@link TwoPhaseIterator} over doc values that skips documents with values that lie outside a
 * specific range, using a {@link SkipBlockRangeIterator} as an approximation
 *
 * @lucene.experimental
 */
public abstract sealed class DocValuesRangeIterator extends TwoPhaseIterator {

  /**
   * Creates a DocValuesRangeIterator over a NumericDocValues instance
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param min skip documents with values lower than this
   * @param max skip documents with values higher than this
   */
  public static DocValuesRangeIterator forRange(
      NumericDocValues values, DocValuesSkipper skipper, long min, long max) {
    return forRange(values, skipper, min, max, NO_MORE_DOCS);
  }

  /**
   * Creates a range iterator with a segment bound for bulk evaluation.
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param min skip documents with values lower than this
   * @param max skip documents with values higher than this
   * @param maxDoc the segment's maximum document ID plus one
   */
  public static DocValuesRangeIterator forRange(
      NumericDocValues values, DocValuesSkipper skipper, long min, long max, int maxDoc) {
    IOBooleanSupplier check =
        () -> {
          long v = values.longValue();
          return v >= min && v <= max;
        };
    return skipper == null
        ? new DocValuesValueRangeIterator(
            values,
            check,
            2,
            maxDoc,
            (from, to, bitSet, offset) ->
                values.rangeIntoBitSet(from, to, min, max, bitSet, offset))
        : new BulkNumericRangeIterator(
            values, new SkipBlockRangeIterator(skipper, min, max), check, 2, min, max);
  }

  /**
   * Creates a DocValuesRangeIterator over a SortedNumericDocValues instance
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param min skip documents with all values lower than this
   * @param max skip documents with all values higher than this
   */
  public static DocValuesRangeIterator forRange(
      SortedNumericDocValues values, DocValuesSkipper skipper, long min, long max) {
    return forRange(values, skipper, min, max, NO_MORE_DOCS);
  }

  /**
   * Creates a range iterator with a segment bound for bulk evaluation.
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param min skip documents with all values lower than this
   * @param max skip documents with all values higher than this
   * @param maxDoc the segment's maximum document ID plus one
   */
  public static DocValuesRangeIterator forRange(
      SortedNumericDocValues values, DocValuesSkipper skipper, long min, long max, int maxDoc) {
    IOBooleanSupplier check =
        () -> {
          for (int i = 0; i < values.docValueCount(); i++) {
            long v = values.nextValue();
            if (v >= min) {
              return v <= max;
            }
          }
          return false;
        };
    return skipper == null
        ? new DocValuesValueRangeIterator(
            values,
            check,
            5,
            maxDoc,
            (from, to, bitSet, offset) ->
                values.rangeIntoBitSet(from, to, min, max, bitSet, offset))
        : new BulkSortedNumericRangeIterator(
            values, new SkipBlockRangeIterator(skipper, min, max), check, 2, min, max);
  }

  /**
   * Creates a DocValuesRangeIterator over a SortedDocValues instance
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param min skip documents with ordinal values lower than this
   * @param max skip documents with ordinal values higher than this
   */
  public static DocValuesRangeIterator forOrdinalRange(
      SortedDocValues values, DocValuesSkipper skipper, long min, long max) {
    return forOrdinalRange(values, skipper, min, max, NO_MORE_DOCS);
  }

  /**
   * Creates an ordinal range iterator with a segment bound for bulk evaluation.
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param min skip documents with ordinal values lower than this
   * @param max skip documents with ordinal values higher than this
   * @param maxDoc the segment's maximum document ID plus one
   */
  public static DocValuesRangeIterator forOrdinalRange(
      SortedDocValues values, DocValuesSkipper skipper, long min, long max, int maxDoc) {
    IOBooleanSupplier check =
        () -> {
          long ord = values.ordValue();
          return ord >= min && ord <= max;
        };
    return skipper == null
        ? new DocValuesValueRangeIterator(
            values,
            check,
            2,
            maxDoc,
            (from, to, bitSet, offset) ->
                values.ordinalRangeIntoBitSet(from, to, min, max, bitSet, offset))
        : new BulkSortedRangeIterator(
            values, new SkipBlockRangeIterator(skipper, min, max), check, 2, min, max);
  }

  /**
   * Creates a DocValuesRangeIterator over a SortedSetDocValues instance
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param min skip documents with all ordinal values lower than this
   * @param max skip documents with all ordinal values higher than this
   */
  public static DocValuesRangeIterator forOrdinalRange(
      SortedSetDocValues values, DocValuesSkipper skipper, long min, long max) {
    IOBooleanSupplier check =
        () -> {
          for (int i = 0; i < values.docValueCount(); i++) {
            long v = values.nextOrd();
            if (v >= min) {
              return v <= max;
            }
          }
          return false;
        };
    return skipper == null
        ? new DocValuesValueRangeIterator(values, check, 5)
        : new BulkOrdinalRangeIterator(
            values, new SkipBlockRangeIterator(skipper, min, max), check, 5);
  }

  /**
   * @param contiguous true iff every ordinal in [min, max] is set, in which case the set is
   *     equivalent to the contiguous range [min, max] and a cheaper range check can be used in
   *     place of the per-doc bit lookup. Computed at construction time so callers don't have to
   *     trust an undocumented invariant about the bounds of set bits in {@code ords}.
   */
  private record OrdinalSet(long min, long max, LongPredicate ords, boolean contiguous) {

    boolean disjoint(DocValuesSkipper skipper) {
      if (skipper == null) {
        return false;
      }
      return min > skipper.maxValue() || max < skipper.minValue();
    }
  }

  private static OrdinalSet buildOrdinalSet(TermsEnum termsEnum) throws IOException {
    if (termsEnum.next() == null) {
      return null;
    }
    long min = termsEnum.ord();
    long max = min;
    long[] collected = new long[] {min};
    int count = 1;
    long prev = min;
    long distinctCount = 1;
    // Track distinct ords because a TermsEnum may yield duplicate ords.
    while (termsEnum.next() != null) {
      long ord = termsEnum.ord();
      if (ord != prev) {
        distinctCount++;
        prev = ord;
      }
      max = ord;
      if (count == collected.length) {
        collected = ArrayUtil.grow(collected);
      }
      collected[count++] = ord;
    }
    boolean contiguous = distinctCount == max - min + 1;
    if (contiguous) {
      return new OrdinalSet(min, max, _ -> true, true);
    }
    LongHashSet ords = new LongHashSet(count);
    for (int i = 0; i < count; i++) {
      ords.add(collected[i]);
    }
    return new OrdinalSet(min, max, ords::contains, false);
  }

  /**
   * Creates a DocValuesRangeIterator over a SortedDocValues instance
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param terms a TermsEnum containing the ordinal values to match
   */
  public static DocValuesRangeIterator forOrdinalSet(
      SortedDocValues values, DocValuesSkipper skipper, TermsEnum terms) throws IOException {
    return forOrdinalSet(values, skipper, terms, NO_MORE_DOCS);
  }

  /**
   * Creates an ordinal set iterator with a segment bound for bulk evaluation of contiguous
   * ordinals.
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param terms a TermsEnum containing the ordinal values to match
   * @param maxDoc the segment's maximum document ID plus one
   */
  public static DocValuesRangeIterator forOrdinalSet(
      SortedDocValues values, DocValuesSkipper skipper, TermsEnum terms, int maxDoc)
      throws IOException {
    OrdinalSet ordinalSet = buildOrdinalSet(terms);
    if (ordinalSet == null || ordinalSet.disjoint(skipper)) {
      return new EmptyRangeIterator();
    }
    if (ordinalSet.contiguous) {
      return forOrdinalRange(values, skipper, ordinalSet.min, ordinalSet.max, maxDoc);
    }
    IOBooleanSupplier check = () -> ordinalSet.ords.test(values.ordValue());
    return skipper == null
        ? new DocValuesValueRangeIterator(values, check, 2)
        : new DocValuesBlockRangeIterator(
            values, new SkipBlockRangeIterator(skipper, ordinalSet.min, ordinalSet.max), check, 2);
  }

  /**
   * Creates a DocValuesRangeIterator over a SortedSetDocValues instance
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param terms a TermsEnum containing the ordinal values to match
   */
  public static DocValuesRangeIterator forOrdinalSet(
      SortedSetDocValues values, DocValuesSkipper skipper, TermsEnum terms) throws IOException {
    OrdinalSet ordinalSet = buildOrdinalSet(terms);
    return forOrdinalSet(values, skipper, ordinalSet);
  }

  /**
   * Creates a DocValuesRangeIterator over a SortedSetDocValues instance
   *
   * @param values the doc values
   * @param skipper an optional skipper to exclude non-matching blocks
   * @param minOrd skip documents with all ordinal values lower than this
   * @param maxOrd skip documents with all ordinal values higher than this
   * @param ords skip documents with all values not in this set
   */
  public static DocValuesRangeIterator forOrdinalSet(
      SortedSetDocValues values,
      DocValuesSkipper skipper,
      long minOrd,
      long maxOrd,
      LongBitSet ords) {
    // Pass contiguous=false: callers of this overload aren't required by the javadoc to keep all
    // set bits within [minOrd, maxOrd], so we can't infer contiguity from cardinality alone.
    return forOrdinalSet(values, skipper, new OrdinalSet(minOrd, maxOrd, ords::get, false));
  }

  private static DocValuesRangeIterator forOrdinalSet(
      SortedSetDocValues values, DocValuesSkipper skipper, OrdinalSet ordinalSet) {
    if (ordinalSet == null || ordinalSet.disjoint(skipper)) {
      return new EmptyRangeIterator();
    }
    if (ordinalSet.contiguous) {
      return forOrdinalRange(values, skipper, ordinalSet.min, ordinalSet.max);
    }
    IOBooleanSupplier check =
        () -> {
          for (int i = 0; i < values.docValueCount(); i++) {
            long v = values.nextOrd();
            if (v > ordinalSet.max) {
              return false;
            }
            if (v >= ordinalSet.min && ordinalSet.ords.test(v)) {
              return true;
            }
          }
          return false;
        };
    return skipper == null
        ? new DocValuesValueRangeIterator(values, check, 5)
        : new DocValuesBlockRangeIterator(
            values, new SkipBlockRangeIterator(skipper, ordinalSet.min, ordinalSet.max), check, 5);
  }

  /**
   * Skip-indexed range iterator that confirms every candidate one doc at a time. Used for arbitrary
   * ordinal sets, where even a YES block (all docs have a value within the [min, max] ord bounds)
   * may contain docs whose ordinals fall in the gaps of the set, so there is no block-level
   * shortcut and {@code intoBitSet} falls back to the per-doc {@link TwoPhaseIterator} default.
   *
   * <p>The block-aware bulk variants extend this class and override {@link #matches()}, {@link
   * #docIDRunEnd()} and {@link #intoBitSet} to exploit the block classification.
   */
  private static sealed class DocValuesBlockRangeIterator extends DocValuesRangeIterator {

    final SkipBlockRangeIterator blockIterator;
    final DocIdSetIterator disi;
    final IOBooleanSupplier predicate;
    private final float matchCost;

    private DocValuesBlockRangeIterator(
        DocIdSetIterator disi,
        SkipBlockRangeIterator blockIterator,
        IOBooleanSupplier predicate,
        float matchCost) {
      super(blockIterator);
      this.disi = disi;
      this.blockIterator = blockIterator;
      this.predicate = predicate;
      this.matchCost = matchCost;
    }

    final boolean advanceDisi(int target) throws IOException {
      if (disi.docID() >= target) {
        return disi.docID() == target;
      }
      return disi.advance(target) == target;
    }

    @Override
    public boolean matches() throws IOException {
      return advanceDisi(blockIterator.docID()) && predicate.get();
    }

    @Override
    public final float matchCost() {
      return matchCost;
    }
  }

  /**
   * Base class for the block-aware variants: a whole YES run is set in one shot, a YES_IF_PRESENT
   * run's present docs are marked via {@link DocIdSetIterator#intoBitSet}, and only MAYBE runs need
   * per-block confirmation. Subclasses supply the MAYBE handling in {@link #intoMaybeBlock}, which
   * is the only piece that depends on the underlying doc-values type.
   */
  private abstract static sealed class BulkBlockRangeIterator extends DocValuesBlockRangeIterator {

    private BulkBlockRangeIterator(
        DocIdSetIterator disi,
        SkipBlockRangeIterator blockIterator,
        IOBooleanSupplier predicate,
        float matchCost) {
      super(disi, blockIterator, predicate, matchCost);
    }

    @Override
    public final boolean matches() throws IOException {
      return switch (blockIterator.getMatch()) {
        case YES -> true;
        case YES_IF_PRESENT -> advanceDisi(blockIterator.docID());
        case MAYBE -> advanceDisi(blockIterator.docID()) && predicate.get();
      };
    }

    @Override
    public final int docIDRunEnd() throws IOException {
      // docIDRunEnd() may be called on non-matches, so only YES proves that the current doc and the
      // rest of the run are actual matches.
      return switch (blockIterator.getMatch()) {
        case YES -> blockIterator.docIDRunEnd();
        case YES_IF_PRESENT, MAYBE -> blockIterator.docID();
      };
    }

    @Override
    public final void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
      while (blockIterator.docID() < upTo) {
        int blockStart = blockIterator.docID();
        SkipBlockRangeIterator.Match match = blockIterator.getMatch();
        int blockEnd = blockEnd(upTo);
        switch (match) {
          case YES -> bitSet.set(blockStart - offset, blockEnd - offset);
          case YES_IF_PRESENT -> {
            // All present values are in range, so mark every doc that has a value. Delegate to
            // intoBitSet so dense codecs can bulk-set the run rather than probing one doc at a
            // time. Only advance forward; a preceding YES block leaves disi behind blockStart,
            // while MAYBE/YES_IF_PRESENT blocks leave it at or past it.
            if (disi.docID() < blockStart) {
              disi.advance(blockStart);
            }
            disi.intoBitSet(blockEnd, bitSet, offset);
          }
          case MAYBE -> intoMaybeBlock(blockStart, blockEnd, bitSet, offset);
        }
        blockIterator.advance(blockEnd);
      }
    }

    /** Confirms the docs of a single MAYBE block in {@code [blockStart, blockEnd)}. */
    abstract void intoMaybeBlock(int blockStart, int blockEnd, FixedBitSet bitSet, int offset)
        throws IOException;

    // For MAYBE/YES_IF_PRESENT blocks this is the block boundary; for YES blocks it may extend
    // further via multi-level run expansion.
    private int blockEnd(int upTo) throws IOException {
      return Math.min(upTo, blockIterator.docIDRunEnd());
    }

    @Override
    public final void applyMask(int upTo, FixedBitSet bitSet, int offset) throws IOException {
      int cursor = offset;
      FixedBitSet scratch = null;
      while (blockIterator.docID() < upTo) {
        int blockStart = blockIterator.docID();
        if (cursor < blockStart) {
          // [cursor, blockStart) doesn't intersect the query range at all -- clear all bits
          // in this range
          bitSet.clear(cursor - offset, blockStart - offset);
        }
        SkipBlockRangeIterator.Match match = blockIterator.getMatch();
        int blockEnd = blockEnd(upTo);

        if (match != SkipBlockRangeIterator.Match.YES
            && bitSet.nextSetBit(blockStart - offset, blockEnd - offset) != NO_MORE_DOCS) {
          int blockLength = blockEnd - blockStart;
          if (scratch == null || scratch.length() < blockLength) {
            scratch = new FixedBitSet(blockLength);
          }
          if (match == SkipBlockRangeIterator.Match.YES_IF_PRESENT) {
            if (disi.docID() < blockStart) {
              disi.advance(blockStart);
            }
            disi.intoBitSet(blockEnd, scratch, blockStart);
          } else {
            intoMaybeBlock(blockStart, blockEnd, scratch, blockStart);
          }
          FixedBitSet.andRange(scratch, 0, bitSet, blockStart - offset, blockLength);
          scratch.clear(0, blockLength);
        }
        cursor = blockEnd;
        blockIterator.advance(blockEnd);
      }
      if (cursor < upTo) {
        // The blockIterator has moved past upTo so any remaining bits above the cursor
        // do not match
        bitSet.clear(cursor - offset, upTo - offset);
      }
    }
  }

  /** Bulk range iterator over single-valued numeric doc values. */
  private static final class BulkNumericRangeIterator extends BulkBlockRangeIterator {

    private final NumericDocValues numericValues;
    private final long minValue;
    private final long maxValue;

    private BulkNumericRangeIterator(
        NumericDocValues values,
        SkipBlockRangeIterator blockIterator,
        IOBooleanSupplier predicate,
        float matchCost,
        long minValue,
        long maxValue) {
      super(values, blockIterator, predicate, matchCost);
      this.numericValues = values;
      this.minValue = minValue;
      this.maxValue = maxValue;
    }

    @Override
    void intoMaybeBlock(int blockStart, int blockEnd, FixedBitSet bitSet, int offset)
        throws IOException {
      // numericValues is the same instance as disi, so a preceding matches() call may have
      // moved it beyond blockStart. Adjust the starting point to keep rangeIntoBitSet's
      // advanceExact calls forward-only.
      int from = Math.max(blockStart, numericValues.docID());
      numericValues.rangeIntoBitSet(from, blockEnd, minValue, maxValue, bitSet, offset);
    }
  }

  /** Bulk range iterator over multi-valued sorted-numeric doc values. */
  private static final class BulkSortedNumericRangeIterator extends BulkBlockRangeIterator {

    private final SortedNumericDocValues sortedNumericValues;
    private final long minValue;
    private final long maxValue;

    private BulkSortedNumericRangeIterator(
        SortedNumericDocValues values,
        SkipBlockRangeIterator blockIterator,
        IOBooleanSupplier predicate,
        float matchCost,
        long minValue,
        long maxValue) {
      super(values, blockIterator, predicate, matchCost);
      this.sortedNumericValues = values;
      this.minValue = minValue;
      this.maxValue = maxValue;
    }

    @Override
    void intoMaybeBlock(int blockStart, int blockEnd, FixedBitSet bitSet, int offset)
        throws IOException {
      // sortedNumericValues is the same instance as disi, so a preceding matches() call may have
      // moved it beyond blockStart. Adjust the starting point to keep rangeIntoBitSet's
      // advanceExact calls forward-only.
      int from = Math.max(blockStart, sortedNumericValues.docID());
      sortedNumericValues.rangeIntoBitSet(from, blockEnd, minValue, maxValue, bitSet, offset);
    }
  }

  /**
   * Bulk range iterator over single-valued sorted (ordinal) doc values. Delegates MAYBE blocks to
   * {@link SortedDocValues#ordinalRangeIntoBitSet} so that dense packed implementations can use
   * direct (SIMD) range evaluation over the ordinal array.
   */
  private static final class BulkSortedRangeIterator extends BulkBlockRangeIterator {

    private final SortedDocValues sortedValues;
    private final long minOrd;
    private final long maxOrd;

    private BulkSortedRangeIterator(
        SortedDocValues values,
        SkipBlockRangeIterator blockIterator,
        IOBooleanSupplier predicate,
        float matchCost,
        long minOrd,
        long maxOrd) {
      super(values, blockIterator, predicate, matchCost);
      this.sortedValues = values;
      this.minOrd = minOrd;
      this.maxOrd = maxOrd;
    }

    @Override
    void intoMaybeBlock(int blockStart, int blockEnd, FixedBitSet bitSet, int offset)
        throws IOException {
      // sortedValues is the same instance as disi, so a preceding matches() call may have
      // moved it beyond blockStart. Adjust the starting point.
      int from = Math.max(blockStart, sortedValues.docID());
      sortedValues.ordinalRangeIntoBitSet(from, blockEnd, minOrd, maxOrd, bitSet, offset);
    }
  }

  /**
   * Bulk range iterator over ordinal (sorted-set) doc values. There is no columnar range-decode
   * like the numeric path, and for multi-valued we must check the predicate (which walks the
   * per-doc ords), so MAYBE blocks confirm by visiting only docs that have a value.
   */
  private static final class BulkOrdinalRangeIterator extends BulkBlockRangeIterator {

    private BulkOrdinalRangeIterator(
        DocIdSetIterator values,
        SkipBlockRangeIterator blockIterator,
        IOBooleanSupplier predicate,
        float matchCost) {
      super(values, blockIterator, predicate, matchCost);
    }

    @Override
    void intoMaybeBlock(int blockStart, int blockEnd, FixedBitSet bitSet, int offset)
        throws IOException {
      if (disi.docID() < blockStart) {
        disi.advance(blockStart);
      }
      for (int doc = disi.docID(); doc < blockEnd; doc = disi.nextDoc()) {
        if (predicate.get()) {
          bitSet.set(doc - offset);
        }
      }
    }
  }

  @FunctionalInterface
  private interface RangeIntoBitSet {

    void intoBitSet(int from, int to, FixedBitSet bitSet, int offset) throws IOException;
  }

  private static final class DocValuesValueRangeIterator extends DocValuesRangeIterator {

    private final IOBooleanSupplier predicate;
    private final float matchCost;
    private final int maxDoc;
    private final RangeIntoBitSet rangeIntoBitSet;

    private DocValuesValueRangeIterator(
        DocIdSetIterator disi, IOBooleanSupplier predicate, float matchCost) {
      this(disi, predicate, matchCost, NO_MORE_DOCS, null);
    }

    private DocValuesValueRangeIterator(
        DocIdSetIterator disi,
        IOBooleanSupplier predicate,
        float matchCost,
        int maxDoc,
        RangeIntoBitSet rangeIntoBitSet) {
      super(disi);
      this.predicate = predicate;
      this.matchCost = matchCost;
      this.maxDoc = maxDoc;
      this.rangeIntoBitSet = maxDoc == NO_MORE_DOCS ? null : rangeIntoBitSet;
    }

    @Override
    public boolean matches() throws IOException {
      return predicate.get();
    }

    @Override
    public float matchCost() {
      return matchCost;
    }

    @Override
    public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
      if (rangeIntoBitSet == null) {
        super.intoBitSet(upTo, bitSet, offset);
        return;
      }
      DocIdSetIterator approximation = approximation();
      int from = Math.max(approximation.docID(), offset);
      int to = Math.min(upTo, maxDoc);
      if (from < to) {
        rangeIntoBitSet.intoBitSet(from, to, bitSet, offset);
      }
      if (approximation.docID() < upTo) {
        approximation.advance(upTo);
      }
    }
  }

  private static final class EmptyRangeIterator extends DocValuesRangeIterator {

    private EmptyRangeIterator() {
      super(DocIdSetIterator.empty());
    }

    @Override
    public boolean matches() throws IOException {
      return false;
    }

    @Override
    public float matchCost() {
      return 0;
    }
  }

  private DocValuesRangeIterator(DocIdSetIterator approximation) {
    super(approximation);
  }
}
