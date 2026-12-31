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
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;

abstract class MinimizingConjunctionIntervalsSource extends IntervalsSource {

  protected final List<IntervalsSource> subSources;
  // matches with more gaps than this are not accepted, and so cannot hide ones with fewer
  protected final int maxGaps;

  protected MinimizingConjunctionIntervalsSource(List<IntervalsSource> subSources, int maxGaps) {
    assert subSources.size() > 1;
    this.subSources = subSources;
    this.maxGaps = maxGaps;
  }

  private MatchCallback limitGaps(MatchCallback callback) {
    if (maxGaps == Integer.MAX_VALUE) {
      return callback;
    }
    return gaps -> gaps <= maxGaps && callback.onMatch(gaps);
  }

  protected abstract IntervalIterator combine(
      List<IntervalIterator> iterators, MatchCallback onMatch);

  @Override
  public IntervalIterator intervals(String field, LeafReaderContext ctx) throws IOException {
    List<IntervalIterator> subIntervals = new ArrayList<>();
    for (IntervalsSource source : subSources) {
      IntervalIterator it = source.intervals(field, ctx);
      if (it == null) {
        return null;
      }
      subIntervals.add(it);
    }
    return combine(subIntervals, limitGaps(MatchCallback.NO_OP));
  }

  @Override
  public IntervalMatchesIterator matches(String field, LeafReaderContext ctx, int doc)
      throws IOException {
    List<CachingMatchesIterator> subs = new ArrayList<>();
    for (IntervalsSource source : subSources) {
      IntervalMatchesIterator mi = source.matches(field, ctx, doc);
      if (mi == null) {
        return null;
      }
      subs.add(new CachingMatchesIterator(mi));
    }
    IntervalIterator it =
        combine(
            subs.stream().map(m -> IntervalMatches.wrapMatches(m, doc)).toList(),
            limitGaps(cacheIterators(subs)));
    if (it.advance(doc) != doc) {
      return null;
    }
    if (it.nextInterval() == IntervalIterator.NO_MORE_INTERVALS) {
      return null;
    }
    return new ConjunctionMatchesIterator(it, subs);
  }

  @Override
  public void visit(String field, QueryVisitor visitor) {
    Query parent = new IntervalQuery(field, this);
    QueryVisitor v = visitor.getSubVisitor(BooleanClause.Occur.MUST, parent);
    for (IntervalsSource source : subSources) {
      source.visit(field, v);
    }
  }

  interface MatchCallback {

    /**
     * Called when the parent iterator has found a candidate match
     *
     * @param gaps the number of gaps in the candidate
     * @return whether to accept the candidate. An iterator that minimizes returns the narrowest
     *     candidate that is accepted, so one that is not cannot hide a wider one that is
     */
    boolean onMatch(int gaps) throws IOException;

    MatchCallback NO_OP = _ -> true;
  }

  static MatchCallback cacheIterators(Collection<CachingMatchesIterator> its) {
    return _ -> {
      for (CachingMatchesIterator it : its) {
        it.cache();
      }
      return true;
    };
  }
}
