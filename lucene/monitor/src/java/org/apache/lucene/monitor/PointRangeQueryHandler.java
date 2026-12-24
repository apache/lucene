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
import java.util.List;
import java.util.function.Function;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.memory.MemoryIndex;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefHash;

/**
 * Selects one-dimensional point range and set queries, such as {@code LongPoint.newRangeQuery}, by
 * indexing point values at several precisions, as trie fields did.
 *
 * <p>A value is indexed at {@code maxLevels} precisions, from the exact value up, each {@code
 * precisionStep} bits coarser than the one before. A range is split into the fewest terms of those
 * precisions, along its two edges, so a document's value is in the range if and only if one of its
 * terms is among the range's. A range that needs a coarser precision than is indexed is selected
 * for every document, so one level only selects exact values and the narrowest ranges.
 *
 * <p>Negated ranges and sets are not handled, so they never exclude queries. Terms are indexed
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
    // The cells must come from each document's point values, encoded exactly as splitting the
    // query's range encodes its bounds. Points index value space, not documents, so there is no
    // way to ask for a document's values; visiting every node of the points tree reads them all,
    // with the exact indexed bytes, of any width. Doc values would be simpler to read, but are
    // optional and not tied to the points' encoding, so cells built from them could silently drop
    // matches.
    PointValues values =
        field.getPointDimensionCount() == 1 ? reader.getPointValues(field.name) : null;
    if (values == null) {
      return List.of();
    }
    BytesRefHash cells = new BytesRefHash();
    values
        .getPointTree()
        .visitDocValues(
            new PointValues.IntersectVisitor() {
              // Only called for cells compare reports as inside, which it never does: visiting a
              // document without its values would miss the cells its queries are selected by.
              @Override
              public void visit(int docID) {
                throw new IllegalStateException("every document must be visited with its values");
              }

              @Override
              public void visit(int docID, byte[] packedValue) {
                PointCells.valueToPrefixCoded(packedValue, precisionStep, maxLevels, cells::add);
              }

              @Override
              public PointValues.Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
                return PointValues.Relation.CELL_CROSSES_QUERY;
              }
            });
    // The hash holds each distinct cell once, and indexing them sorts them. The index reports a
    // document frequency of 1 for every cell, which is wrong for a batch, but only negated queries
    // read it. To handle them, count each cell's distinct documents here, while uninverting.
    String cellsField = field.name + CELLS_SUFFIX;
    int[] nextId = {0};
    MemoryIndex cellsIndex = new MemoryIndex();
    cellsIndex.addField(
        cellsField,
        new TermsEnumTokenStream(
            () -> nextId[0] < cells.size() ? cells.get(nextId[0]++, new BytesRef()) : null));
    LeafReader cellsReader = (LeafReader) cellsIndex.createSearcher().getIndexReader();
    return List.of(new FieldTerms(cellsField, cellsReader.terms(cellsField)));
  }
}
