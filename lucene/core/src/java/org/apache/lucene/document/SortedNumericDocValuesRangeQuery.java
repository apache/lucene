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
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.ConstantScoreScorerSupplier;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocValuesRangeIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.NumericDocValuesRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;

final class SortedNumericDocValuesRangeQuery extends NumericDocValuesRangeQuery {

  SortedNumericDocValuesRangeQuery(String field, long lowerValue, long upperValue) {
    super(field, lowerValue, upperValue);
  }

  @Override
  public boolean equals(Object obj) {
    if (sameClassAs(obj) == false) {
      return false;
    }
    SortedNumericDocValuesRangeQuery that = (SortedNumericDocValuesRangeQuery) obj;
    return Objects.equals(field, that.field)
        && lowerValue == that.lowerValue
        && upperValue == that.upperValue;
  }

  @Override
  public int hashCode() {
    return Objects.hash(classHash(), field, lowerValue, upperValue);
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
    return b.append("[")
        .append(lowerValue)
        .append(" TO ")
        .append(upperValue)
        .append("]")
        .toString();
  }

  @Override
  public Query rewrite(IndexSearcher indexSearcher) throws IOException {
    if (lowerValue == Long.MIN_VALUE && upperValue == Long.MAX_VALUE) {
      return new FieldExistsQuery(field);
    }
    if (lowerValue > upperValue) {
      return MatchNoDocsQuery.INSTANCE;
    }
    long globalMin = DocValuesSkipper.globalMinValue(indexSearcher.getIndexReader(), field);
    long globalMax = DocValuesSkipper.globalMaxValue(indexSearcher.getIndexReader(), field);
    if (lowerValue > globalMax || upperValue < globalMin) {
      return MatchNoDocsQuery.INSTANCE;
    }
    if (lowerValue <= globalMin && upperValue >= globalMax) {
      if (DocValuesSkipper.globalDocCount(indexSearcher.getIndexReader(), field)
          == indexSearcher.getIndexReader().maxDoc()) {
        return MatchAllDocsQuery.INSTANCE;
      } else {
        return new FieldExistsQuery(field);
      }
    }
    return super.rewrite(indexSearcher);
  }

  @Override
  public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
      throws IOException {
    return new ConstantScoreWeight(this, boost) {

      @Override
      public boolean isCacheable(LeafReaderContext ctx) {
        return DocValues.isCacheable(ctx, field);
      }

      @Override
      public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
        if (context.reader().getFieldInfos().fieldInfo(field) == null) {
          return null;
        }

        int maxDoc = context.reader().maxDoc();
        int count = docCountIgnoringDeletes(context);
        if (count == 0) {
          return null;
        } else if (count == maxDoc) {
          return ConstantScoreScorerSupplier.matchAll(score(), scoreMode, maxDoc);
        }

        SortedNumericDocValues values = DocValues.getSortedNumeric(context.reader(), field);
        final NumericDocValues singleton = DocValues.unwrapSingleton(values);
        final DocValuesSkipper skipper = context.reader().getDocValuesSkipper(field);

        if (singleton != null) {
          if (skipper != null) {
            SortField primarySortField =
                canUsePrimarySortShortcut(context.reader(), field, skipper);
            if (primarySortField != null) {
              return getScorerSupplierFromDensePrimarySort(singleton, skipper, primarySortField);
            }
          }
          // A single two-phase iterator covers every density: its approximation rides the skipper
          // (no over-scan), its intoBitSet bulk-evaluates dense blocks, and YES runs collect as
          // ranges. The bulk scorer unwraps it and picks the right strategy from there.
          return ConstantScoreScorerSupplier.fromIterator(
              TwoPhaseIterator.asDocIdSetIterator(
                  DocValuesRangeIterator.forRange(
                      singleton, skipper, lowerValue, upperValue, maxDoc)),
              score(),
              scoreMode,
              maxDoc);
        }
        return ConstantScoreScorerSupplier.fromIterator(
            TwoPhaseIterator.asDocIdSetIterator(
                DocValuesRangeIterator.forRange(values, skipper, lowerValue, upperValue, maxDoc)),
            score(),
            scoreMode,
            maxDoc);
      }

      @Override
      public int count(LeafReaderContext context) {
        int maxDoc = context.reader().maxDoc();
        int cnt = docCountIgnoringDeletes(context);
        if (cnt == maxDoc) {
          // Return LeafReader#numDocs that accounts for deleted documents as well
          return context.reader().numDocs();
        }
        return cnt;
      }

      /* Returns
       * # docs within the query range ignoring any deleted documents
       * -1 if # docs cannot be determined efficiently
       */
      private int docCountIgnoringDeletes(LeafReaderContext context) {
        final DocValuesSkipper skipper = context.reader().getDocValuesSkipper(field);
        if (skipper != null) {
          if (skipper.minValue() > upperValue || skipper.maxValue() < lowerValue) {
            return 0;
          }
          if (skipper.docCount() == context.reader().maxDoc()
              && skipper.minValue() >= lowerValue
              && skipper.maxValue() <= upperValue) {
            return context.reader().maxDoc();
          }
        }
        return -1;
      }

      private ScorerSupplier getScorerSupplierFromDensePrimarySort(
          NumericDocValues singleton, DocValuesSkipper skipper, SortField sortField) {
        return new SortedSkipperScorerSupplier(skipper, sortField, score(), scoreMode) {

          @Override
          protected long getLowerValue() {
            return lowerValue;
          }

          @Override
          protected long getUpperValue() {
            return upperValue;
          }

          @Override
          protected int nextDoc(int startDocId, LongPredicate predicate) throws IOException {
            int doc = singleton.docID();
            if (startDocId > doc) {
              doc = singleton.advance(startDocId);
            }
            for (; doc < DocIdSetIterator.NO_MORE_DOCS; doc = singleton.nextDoc()) {
              if (predicate.test(singleton.longValue())) {
                break;
              }
            }
            return doc;
          }
        };
      }
    };
  }

  /**
   * Returns the primary sort field if it is safe to use the {@link SortedSkipperScorerSupplier}
   * range shortcuts for this query, or {@code null} if the shortcut cannot be applied.
   *
   * <p>The shortcuts ({@code skipperMinDocId=0} and {@code skipperMaxDocId=docCount}) assume that
   * docs without a value do not appear within or before the matching doc-ID range. This requires
   * that the field is dense (every doc has a value, {@code docCount == reader.maxDoc()}).
   */
  private static SortField canUsePrimarySortShortcut(
      LeafReader reader, String field, DocValuesSkipper skipper) {
    SortField sf = Sort.getPrimarySortField(reader);
    if (sf == null || sf.getField().equals(field) == false) {
      return null;
    }
    if (skipper.docCount() != reader.maxDoc()) {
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
