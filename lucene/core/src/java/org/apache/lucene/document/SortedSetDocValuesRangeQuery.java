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
package org.apache.lucene.document;

import java.io.IOException;
import java.util.Objects;
import java.util.function.LongPredicate;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.search.ConstantScoreScorerSupplier;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocValuesRangeIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;

final class SortedSetDocValuesRangeQuery extends Query {

  private final String field;
  private final BytesRef lowerValue;
  private final BytesRef upperValue;
  private final boolean lowerInclusive;
  private final boolean upperInclusive;

  SortedSetDocValuesRangeQuery(
      String field,
      BytesRef lowerValue,
      BytesRef upperValue,
      boolean lowerInclusive,
      boolean upperInclusive) {
    this.field = Objects.requireNonNull(field);
    this.lowerValue = lowerValue;
    this.upperValue = upperValue;
    this.lowerInclusive = lowerInclusive && lowerValue != null;
    this.upperInclusive = upperInclusive && upperValue != null;
  }

  @Override
  public boolean equals(Object obj) {
    if (sameClassAs(obj) == false) {
      return false;
    }
    SortedSetDocValuesRangeQuery that = (SortedSetDocValuesRangeQuery) obj;
    return Objects.equals(field, that.field)
        && Objects.equals(lowerValue, that.lowerValue)
        && Objects.equals(upperValue, that.upperValue)
        && lowerInclusive == that.lowerInclusive
        && upperInclusive == that.upperInclusive;
  }

  @Override
  public int hashCode() {
    return Objects.hash(classHash(), field, lowerValue, upperValue, lowerInclusive, upperInclusive);
  }

  @Override
  public void visit(QueryVisitor visitor) {
    if (visitor.acceptField(field)) {
      visitor.visitLeaf(this);
    }
  }

  @Override
  public String toString(String field) {
    StringBuilder b = new StringBuilder();
    if (this.field.equals(field) == false) {
      b.append(this.field).append(":");
    }
    return b.append(lowerInclusive ? "[" : "{")
        .append(lowerValue == null ? "*" : lowerValue)
        .append(" TO ")
        .append(upperValue == null ? "*" : upperValue)
        .append(upperInclusive ? "]" : "}")
        .toString();
  }

  @Override
  public Query rewrite(IndexSearcher indexSearcher) throws IOException {
    if (lowerValue == null && upperValue == null) {
      return new FieldExistsQuery(field);
    }
    return super.rewrite(indexSearcher);
  }

  @Override
  public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
      throws IOException {
    return new ConstantScoreWeight(this, boost) {
      @Override
      public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
        if (context.reader().getFieldInfos().fieldInfo(field) == null) {
          return null;
        }
        DocValuesSkipper skipper = context.reader().getDocValuesSkipper(field);
        SortedSetDocValues values = DocValues.getSortedSet(context.reader(), field);
        final SortedDocValues singleton = DocValues.unwrapSingleton(values);
        if (singleton != null && skipper != null) {
          SortField primarySortField =
              canUsePrimarySortShortcut(context.reader(), field, skipper.docCount());
          if (primarySortField != null) {
            return getScorerSupplierFromDensePrimarySort(
                singleton, values, skipper, primarySortField);
          }
        }
        // implement ScorerSupplier, since we do some expensive stuff to make a scorer
        return new ConstantScoreScorerSupplier(score(), scoreMode, context.reader().maxDoc()) {
          @Override
          public DocIdSetIterator iterator(long leadCost) throws IOException {

            final long minOrd = minOrd(values);
            final long maxOrd = maxOrd(values);

            // no terms matched in this segment
            if (minOrd > maxOrd
                || (skipper != null
                    && (minOrd > skipper.maxValue() || maxOrd < skipper.minValue()))) {
              return DocIdSetIterator.empty();
            }

            // all terms matched in this segment
            if (skipper != null
                && skipper.docCount() == context.reader().maxDoc()
                && skipper.minValue() >= minOrd
                && skipper.maxValue() <= maxOrd) {
              return DocIdSetIterator.all(skipper.docCount());
            }

            // A single two-phase iterator covers every density: its approximation rides the
            // skipper (no over-scan) and its intoBitSet bulk-evaluates blocks (YES runs set at
            // once, YES_IF_PRESENT runs marked by presence, MAYBE runs confirmed per doc). The bulk
            // scorer unwraps it and picks the right strategy from there.
            if (singleton != null) {
              return TwoPhaseIterator.asDocIdSetIterator(
                  DocValuesRangeIterator.forOrdinalRange(
                      singleton, skipper, minOrd, maxOrd, context.reader().maxDoc()));
            }
            return TwoPhaseIterator.asDocIdSetIterator(
                DocValuesRangeIterator.forOrdinalRange(values, skipper, minOrd, maxOrd));
          }

          @Override
          public long cost() {
            return values.cost();
          }
        };
      }

      @Override
      public int count(LeafReaderContext context) throws IOException {
        if (context.reader().getFieldInfos().fieldInfo(field) == null) {
          return 0;
        }
        SortedSetDocValues values = DocValues.getSortedSet(context.reader(), field);
        final long minOrd = minOrd(values);
        final long maxOrd = maxOrd(values);
        if (minOrd > maxOrd) {
          return 0;
        }
        final DocValuesSkipper skipper = context.reader().getDocValuesSkipper(field);
        if (skipper != null) {
          if (minOrd > skipper.maxValue() || maxOrd < skipper.minValue()) {
            return 0;
          }
          if (skipper.docCount() == context.reader().maxDoc()
              && skipper.minValue() >= minOrd
              && skipper.maxValue() <= maxOrd) {
            return context.reader().numDocs();
          }
        }
        return -1;
      }

      private ScorerSupplier getScorerSupplierFromDensePrimarySort(
          SortedDocValues singleton,
          SortedSetDocValues values,
          DocValuesSkipper skipper,
          SortField sortField) {
        return new SortedSkipperScorerSupplier(skipper, sortField, score(), scoreMode) {
          long minOrd = -1, maxOrd = -1;

          @Override
          protected long getLowerValue() throws IOException {
            if (minOrd == -1) {
              minOrd = minOrd(values);
            }
            return minOrd;
          }

          @Override
          protected long getUpperValue() throws IOException {
            if (maxOrd == -1) {
              maxOrd = maxOrd(values);
            }
            return maxOrd;
          }

          @Override
          protected int nextDoc(int startDocId, LongPredicate predicate) throws IOException {
            int doc = singleton.docID();
            if (startDocId > doc) {
              doc = singleton.advance(startDocId);
            }
            for (; doc < DocIdSetIterator.NO_MORE_DOCS; doc = singleton.nextDoc()) {
              if (predicate.test(singleton.ordValue())) {
                break;
              }
            }
            return doc;
          }
        };
      }

      @Override
      public boolean isCacheable(LeafReaderContext ctx) {
        return DocValues.isCacheable(ctx, field);
      }
    };
  }

  private long minOrd(SortedSetDocValues values) throws IOException {
    final long minOrd;
    if (lowerValue == null) {
      minOrd = 0;
    } else {
      final long ord = values.lookupTerm(lowerValue);
      if (ord < 0) {
        minOrd = -1 - ord;
      } else if (lowerInclusive) {
        minOrd = ord;
      } else {
        minOrd = ord + 1;
      }
    }
    return minOrd;
  }

  private long maxOrd(SortedSetDocValues values) throws IOException {
    final long maxOrd;
    if (upperValue == null) {
      maxOrd = values.getValueCount() - 1;
    } else {
      final long ord = values.lookupTerm(upperValue);
      if (ord < 0) {
        maxOrd = -2 - ord;
      } else if (upperInclusive) {
        maxOrd = ord;
      } else {
        maxOrd = ord - 1;
      }
    }
    return maxOrd;
  }

  /**
   * Returns the primary sort field if it is safe to use the {@link SortedSkipperScorerSupplier}
   * range shortcuts for this query, or {@code null} if the shortcut cannot be applied.
   *
   * <p>The shortcuts assume that docs without a value do not appear before or within the matching
   * doc-ID range. This requires that the field is dense (every doc has a value, {@code docCount ==
   * reader.maxDoc()}).
   */
  private static SortField canUsePrimarySortShortcut(LeafReader reader, String field, int docCount)
      throws IOException {
    SortField sf = Sort.getPrimarySortField(reader);
    if (sf == null || sf.getField().equals(field) == false) {
      return null;
    }
    if (docCount != reader.maxDoc()) {
      return null;
    }
    if (reader.getMetaData().hasBlocks()) {
      // Only the blocks are sorted, by the sort key of their parent. The values of the documents
      // inside a block say nothing about their position, so the matching documents are not a
      // contiguous doc-ID range.
      return null;
    }
    return sf;
  }
}
