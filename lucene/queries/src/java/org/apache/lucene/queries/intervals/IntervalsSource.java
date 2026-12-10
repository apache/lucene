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

package org.apache.lucene.queries.intervals;

import java.io.IOException;
import java.util.Collection;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.MatchesIterator;
import org.apache.lucene.search.QueryVisitor;

/**
 * A helper class for {@link IntervalQuery} that provides an {@link IntervalIterator} for a given
 * field and segment
 *
 * <p>Static constructor functions for various different sources can be found in the {@link
 * Intervals} class
 */
public abstract class IntervalsSource {

  /**
   * Create an {@link IntervalIterator} exposing the minimum intervals defined by this {@link
   * IntervalsSource}
   *
   * <p>Returns {@code null} if no intervals for this field exist in this segment
   *
   * @param field the field to read positions from
   * @param ctx the context for which to return the iterator
   */
  public abstract IntervalIterator intervals(String field, LeafReaderContext ctx)
      throws IOException;

  /**
   * Return a {@link MatchesIterator} over the intervals defined by this {@link IntervalsSource} for
   * a given document and field
   *
   * <p>Returns {@code null} if no intervals exist in the given document and field
   *
   * @param field the field to read positions from
   * @param ctx the document's context
   * @param doc the document to return matches for
   */
  public abstract IntervalMatchesIterator matches(String field, LeafReaderContext ctx, int doc)
      throws IOException;

  /** Expert: visit the tree of sources */
  public abstract void visit(String field, QueryVisitor visitor);

  /** Return the minimum possible width of an interval returned by this source */
  public abstract int minExtent();

  /**
   * Return the maximum possible width of an interval returned by this source, or {@link
   * Integer#MAX_VALUE} if the width is unbounded
   *
   * <p>Sources whose minimum and maximum extents are equal always return intervals of the same
   * width, which allows disjunctions of them to be combined without risking minimization problems.
   * Sources that cannot guarantee a bound should return {@code Integer.MAX_VALUE}
   */
  public abstract int maxExtent();

  /**
   * Expert: return the set of disjunctions that make up this IntervalsSource
   *
   * <p>This allows sources that minimize their intervals (for example Ordered or Unordered) to
   *
   * <p>Alternatives of the same fixed width can never strictly contain one another, so minimizing
   * over a group of them never hides one behind another, and a source may combine them into a
   * single disjunction rather than expand them. A source built over a group of them can still hide
   * intervals: it is wider or narrower depending on which alternative matched, and a narrower one
   * hides a wider one it contains. That is only safe if the source has a fixed width however its
   * alternatives are combined, as a phrase does, or if the parent does not need the wider one.
   *
   * <p>A parent that discards intervals with more than {@code maxGaps} gaps does not need the wider
   * ones. Ordered and unordered sources can apply the limit as they minimize, so that a narrower
   * interval with too many gaps cannot hide a wider one that is within it. They may then combine
   * alternatives freely, and should return sources that apply the limit. A source that wraps
   * another and returns its intervals as they are should pass the limit on; one that looks at the
   * extent of the intervals it wraps needs all of them, so should pull them up without a limit, and
   * then apply it.
   *
   * <p>Sources that combine or wrap other sources should ask them for their disjunctions, and
   * rebuild themselves around each one. Most other implementations can return {@code
   * Collections.singleton(this)}
   *
   * @param maxGaps the most gaps that the parent will accept in an interval of this source, or
   *     {@link Integer#MAX_VALUE} if it does not limit them
   */
  public abstract Collection<IntervalsSource> pullUpDisjunctions(int maxGaps);

  @Override
  public abstract int hashCode();

  @Override
  public abstract boolean equals(Object other);

  @Override
  public abstract String toString();
}
