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
import java.util.List;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.Query;

/**
 * Builds a {@link QueryTree} for a query that needs custom treatment
 *
 * <p>The default query analyzers will use the QueryVisitor API to extract terms from queries. If
 * different handling is needed, implement a CustomQueryHandler and pass it to the presearcher
 */
public interface CustomQueryHandler {

  /** Builds a {@link QueryTree} node from a query */
  QueryTree handleQuery(Query query, TermWeightor termWeightor);

  /**
   * Builds a {@link QueryTree} node for NOT {@code query}, or returns null if that is not possible,
   * in which case the negated query is selected for every document.
   *
   * <p>The node must select every document that {@code query} does not match. For example, if every
   * document containing any of a set of terms matches {@code query}, a {@link
   * QueryTree#negativeDisjunct(java.util.Set, TermWeightor) negative disjunct} over those terms.
   */
  default QueryTree handleNegatedQuery(Query query, TermWeightor termWeightor) {
    return null;
  }

  /** Adds additional processing to the {@link TokenStream} over a document's terms index */
  default TokenStream wrapTermStream(String field, TokenStream in) {
    return in;
  }

  /**
   * Creates fields of terms for a field of a document batch, such as one indexed as points, which
   * has no terms to select queries by; none by default. Called for every field of the batch.
   *
   * <p>Created fields select queries as the batch's own fields do, but without {@link
   * #wrapTermStream}, so this handler's trees must look for its terms under the created field
   * names. A term's document frequency must be the number of documents in the batch that have it: a
   * term that every document has also excludes queries whose negative disjuncts contain it.
   */
  default List<FieldTerms> createFieldTerms(LeafReader reader, FieldInfo field) throws IOException {
    return List.of();
  }

  /** The terms of a field that a handler creates for a document batch */
  record FieldTerms(String field, Terms terms) {}
}
