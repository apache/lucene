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

package org.apache.lucene.monitor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.function.Function;
import org.apache.lucene.index.BaseTermsEnum;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.ImpactsEnum;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefHash;

/**
 * Selects one-dimensional point range and set queries, such as {@code LongPoint.newRangeQuery}, by
 * indexing point values at several precisions, as trie fields did. Without it, such queries are
 * selected for every document.
 *
 * <p>A value is indexed at {@code maxLevels} precisions, from the exact value up, each {@code
 * precisionStep} bits coarser than the one before. A range is split into the fewest terms of those
 * precisions, along its two edges, so a document's value is in the range if and only if one of its
 * terms is in the split. A range that needs a coarser precision than is indexed is selected for
 * every document, so one level only selects exact values and the narrowest ranges.
 *
 * <p>The split is exact, so negated ranges and sets can exclude queries too. Terms are indexed
 * under the field name followed by {@code __cells}, so field names ending in {@code __cells} are
 * reserved. Changing the settings requires re-indexing the queries.
 */
public class PointRangeQueryHandler implements CustomQueryHandler {

  private static final String CELLS_SUFFIX = "__cells";

  private final int precisionStep;
  private final int maxLevels;

  /**
   * @param precisionStep bits per precision, 1 to 4: a range needs up to {@code 2 *
   *     (2^precisionStep - 1)} terms per precision
   * @param maxLevels how many precisions are indexed, from the exact value up; {@link
   *     Integer#MAX_VALUE} for all
   */
  public PointRangeQueryHandler(int precisionStep, int maxLevels) {
    PointCells.checkArgs(precisionStep, maxLevels);
    this.precisionStep = precisionStep;
    this.maxLevels = maxLevels;
  }

  @Override
  public QueryTree handleQuery(Query query, TermWeightor termWeightor) {
    List<Term> terms = extractCellTerms(query);
    if (terms == null) {
      return null;
    }
    List<Function<TermWeightor, QueryTree>> children = new ArrayList<>();
    for (Term term : terms) {
      children.add(w -> QueryTree.term(term, w));
    }
    return QueryTree.disjunction(children, termWeightor);
  }

  @Override
  public QueryTree handleNegatedQuery(Query query, TermWeightor termWeightor) {
    List<Term> terms = extractCellTerms(query);
    if (terms == null) {
      return null;
    }
    return QueryTree.negativeDisjunct(new HashSet<>(terms), termWeightor);
  }

  /**
   * The terms of a one-dimensional point range or set, or null if {@code query} is not one, matches
   * nothing, or needs more precisions than are indexed
   */
  private List<Term> extractCellTerms(Query query) {
    List<Term> terms = new ArrayList<>();
    if (query instanceof PointRangeQuery q && q.getNumDims() == 1) {
      List<BytesRef> split =
          PointCells.splitRange(precisionStep, maxLevels, q.getLowerPoint(), q.getUpperPoint());
      if (split == null) {
        return null;
      }
      for (BytesRef term : split) {
        terms.add(new Term(q.getField() + CELLS_SUFFIX, term));
      }
    } else if (query instanceof PointInSetQuery q && q.getNumDims() == 1) {
      for (byte[] point : q.getPackedPoints()) {
        // the exact value is its first term
        PointCells.valueToPrefixCoded(
            point,
            precisionStep,
            1,
            term -> terms.add(new Term(q.getField() + CELLS_SUFFIX, term)));
      }
    }
    return terms.isEmpty() ? null : terms;
  }

  @Override
  public List<FieldTerms> createFieldTerms(LeafReader reader, FieldInfo field) throws IOException {
    // The cells must come from each document's point values, encoded exactly as the query side's
    // split encodes its bounds. Points index value space, not documents, so there is no way to
    // ask for a document's values; visiting every node of the points tree reads them all, with the
    // exact indexed bytes, of any width. Doc values would be simpler to read, but are optional and
    // not tied to the points' encoding, so cells built from them could silently drop matches.
    PointValues values =
        field.getPointDimensionCount() == 1 ? reader.getPointValues(field.name) : null;
    if (values == null) {
      return List.of();
    }
    CellCollector collector = new CellCollector();
    values.getPointTree().visitDocValues(collector);
    return List.of(new FieldTerms(field.name + CELLS_SUFFIX, collector.terms()));
  }

  /**
   * Collects the cells of every value as (cell, document) pairs, so memory grows with the values
   * seen, not with cells times documents
   */
  private final class CellCollector implements PointValues.IntersectVisitor {

    private final BytesRefHash cells = new BytesRefHash();
    private long[] pairs = new long[16];
    private int numPairs;

    // Only called for cells compare reports as inside, which it never does: visiting a document
    // without its values would miss the cells its queries are selected by.
    @Override
    public void visit(int docID) {
      throw new IllegalStateException("every document must be visited with its values");
    }

    @Override
    public void visit(int docID, byte[] packedValue) {
      PointCells.valueToPrefixCoded(
          packedValue, precisionStep, maxLevels, cell -> addPair(cell, docID));
    }

    // Visiting every value ignores the tree's bounds, except to recheck the leaves of
    // multi-dimensional points; crossing, the neutral answer, keeps every value anyway.
    @Override
    public PointValues.Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
      return PointValues.Relation.CELL_CROSSES_QUERY;
    }

    private void addPair(BytesRef cell, int docID) {
      int id = cells.add(cell);
      if (id < 0) {
        id = -1 - id;
      }
      // the cell id in the high 32 bits, the doc id in the low 32: both are non-negative, so
      // sorting the longs groups the pairs by cell, then document (as ReaderUtil#partitionByLeaf)
      pairs = ArrayUtil.grow(pairs, numPairs + 1);
      pairs[numPairs++] = ((long) id << 32) | (docID & 0xFFFFFFFFL);
    }

    /**
     * The cells, each with the number of documents that have it. A multi-valued document can reach
     * a cell through several values, and documents come in the tree's order, not by doc id; after
     * sorting, such repeats are equal neighbours, so each document counts once. The count matters:
     * a cell that every document of the batch has excludes queries negating it.
     */
    CellTerms terms() {
      int[] docFreqs = new int[cells.size()];
      Arrays.sort(pairs, 0, numPairs);
      for (int i = 0; i < numPairs; i++) {
        if (i == 0 || pairs[i] != pairs[i - 1]) {
          docFreqs[(int) (pairs[i] >>> 32)]++;
        }
      }
      return new CellTerms(cells, docFreqs);
    }
  }

  /** A batch's cells for one field, sorted, with the number of documents that have each */
  private static final class CellTerms extends Terms {

    private final BytesRef[] cells;
    private final int[] docFreqs;

    /** {@code docFreqsById} is indexed by the hash's ids, which sorting the hash reorders */
    CellTerms(BytesRefHash hash, int[] docFreqsById) {
      int[] ids = hash.sort();
      cells = new BytesRef[hash.size()];
      docFreqs = new int[cells.length];
      for (int i = 0; i < cells.length; i++) {
        cells[i] = hash.get(ids[i], new BytesRef());
        docFreqs[i] = docFreqsById[ids[i]];
      }
    }

    @Override
    public TermsEnum iterator() {
      return new BaseTermsEnum() {
        private int ord = -1;

        @Override
        public BytesRef next() {
          return ++ord < cells.length ? cells[ord] : null;
        }

        @Override
        public SeekStatus seekCeil(BytesRef text) {
          int found = Arrays.binarySearch(cells, text);
          ord = found >= 0 ? found : -1 - found;
          if (ord == cells.length) {
            return SeekStatus.END;
          }
          return found >= 0 ? SeekStatus.FOUND : SeekStatus.NOT_FOUND;
        }

        @Override
        public void seekExact(long ord) {
          this.ord = Math.toIntExact(ord);
        }

        @Override
        public BytesRef term() {
          return cells[ord];
        }

        @Override
        public long ord() {
          return ord;
        }

        @Override
        public int docFreq() {
          return docFreqs[ord];
        }

        // without frequencies (hasFreqs is false), each document counts once
        @Override
        public long totalTermFreq() {
          return docFreqs[ord];
        }

        @Override
        public PostingsEnum postings(PostingsEnum reuse, int flags) {
          throw new UnsupportedOperationException("cells have no postings");
        }

        @Override
        public ImpactsEnum impacts(int flags) {
          throw new UnsupportedOperationException("cells have no postings");
        }
      };
    }

    @Override
    public long size() {
      return cells.length;
    }

    @Override
    public long getSumTotalTermFreq() {
      return getSumDocFreq();
    }

    @Override
    public long getSumDocFreq() {
      return Arrays.stream(docFreqs).asLongStream().sum();
    }

    @Override
    public int getDocCount() {
      return -1; // unknown: the per-cell sets are not merged
    }

    @Override
    public boolean hasFreqs() {
      return false;
    }

    @Override
    public boolean hasOffsets() {
      return false;
    }

    @Override
    public boolean hasPositions() {
      return false;
    }

    @Override
    public boolean hasPayloads() {
      return false;
    }
  }
}
