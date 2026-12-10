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
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

class OverlappingIntervalsSource extends ConjunctionIntervalsSource {

  private final IntervalsSource source;
  private final IntervalsSource reference;

  static IntervalsSource build(IntervalsSource source, IntervalsSource reference) {
    return Intervals.or(
        Disjunctions.pullUp(
            Arrays.asList(source, reference),
            Grouping.FIXED,
            ss -> new OverlappingIntervalsSource(ss.get(0), ss.get(1))));
  }

  private OverlappingIntervalsSource(IntervalsSource source, IntervalsSource reference) {
    super(Arrays.asList(source, reference));
    this.source = source;
    this.reference = reference;
  }

  @Override
  protected IntervalIterator combine(List<IntervalIterator> iterators) {
    assert iterators.size() == 2;
    IntervalIterator a = iterators.get(0);
    IntervalIterator b = iterators.get(1);
    return new FilteringIntervalIterator(a, b) {
      @Override
      public int nextInterval() throws IOException {
        if (bpos == false) {
          return IntervalIterator.NO_MORE_INTERVALS;
        }
        while (a.nextInterval() != IntervalIterator.NO_MORE_INTERVALS) {
          while (b.end() < a.start()) {
            if (b.nextInterval() == IntervalIterator.NO_MORE_INTERVALS) {
              bpos = false;
              return IntervalIterator.NO_MORE_INTERVALS;
            }
          }
          if (b.start() <= a.end()) {
            return a.start();
          }
        }
        bpos = false;
        return IntervalIterator.NO_MORE_INTERVALS;
      }
    };
  }

  @Override
  protected IntervalMatchesIterator createMatchesIterator(
      IntervalIterator it, List<IntervalMatchesIterator> subs) {
    assert subs.size() == 2;
    // the only sub source we care is the "real" source
    return new ConjunctionMatchesIterator(it, List.of(subs.get(0)));
  }

  @Override
  public int minExtent() {
    return source.minExtent();
  }

  @Override
  public int maxExtent() {
    return source.maxExtent();
  }

  @Override
  public Collection<IntervalsSource> pullUpDisjunctions(Grouping grouping) {
    Grouping expanded = grouping instanceof Grouping.MaxGaps ? Grouping.FIXED : grouping;
    List<IntervalsSource> pulledUp =
        Disjunctions.pullUp(
            Arrays.asList(source, reference),
            expanded,
            ss -> new OverlappingIntervalsSource(ss.get(0), ss.get(1)));
    if (grouping instanceof Grouping.MaxGaps maxGaps) {
      // the expanded sources have nothing left to expand, so this only applies the limit
      List<IntervalsSource> limited = new ArrayList<>();
      for (IntervalsSource overlapping : pulledUp) {
        OverlappingIntervalsSource o = (OverlappingIntervalsSource) overlapping;
        for (IntervalsSource limitedSource : Disjunctions.limitGaps(List.of(o.source), maxGaps)) {
          limited.add(new OverlappingIntervalsSource(limitedSource, o.reference));
        }
      }
      return limited;
    }
    return pulledUp;
  }

  @Override
  public int hashCode() {
    return Objects.hash(this.subSources);
  }

  @Override
  public boolean equals(Object other) {
    if (other instanceof OverlappingIntervalsSource o) {
      return Objects.equals(this.subSources, o.subSources);
    }
    return false;
  }

  @Override
  public String toString() {
    return "OVERLAPPING(" + source + "," + reference + ")";
  }
}
