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

class ContainedByIntervalsSource extends ConjunctionIntervalsSource {

  static IntervalsSource build(IntervalsSource small, IntervalsSource big) {
    return Intervals.or(
        Disjunctions.pullUpThrough(
            big, Disjunctions.UNLIMITED_GAPS, s -> new ContainedByIntervalsSource(small, s)));
  }

  private final IntervalsSource small;
  private final IntervalsSource big;

  private ContainedByIntervalsSource(IntervalsSource small, IntervalsSource big) {
    super(Arrays.asList(small, big));
    this.small = small;
    this.big = big;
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
          while (b.end() < a.end()) {
            if (b.nextInterval() == IntervalIterator.NO_MORE_INTERVALS) {
              bpos = false;
              return IntervalIterator.NO_MORE_INTERVALS;
            }
          }
          if (b.start() <= a.start()) {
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
    // the only sub source we care is the "small" source
    return new ConjunctionMatchesIterator(it, List.of(subs.get(0)));
  }

  @Override
  public int minExtent() {
    return small.minExtent();
  }

  @Override
  public int maxExtent() {
    return small.maxExtent();
  }

  @Override
  public Collection<IntervalsSource> pullUpDisjunctions(int maxGaps) {
    // the gaps are those of small, but it is big that needs all of its intervals
    Collection<IntervalsSource> smalls =
        maxGaps == Disjunctions.UNLIMITED_GAPS ? List.of(small) : small.pullUpDisjunctions(maxGaps);
    List<IntervalsSource> pulledUp = new ArrayList<>();
    for (IntervalsSource s : smalls) {
      pulledUp.addAll(
          Disjunctions.pullUpThrough(
              big, Disjunctions.UNLIMITED_GAPS, b -> new ContainedByIntervalsSource(s, b)));
    }
    return pulledUp;
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(subSources);
  }

  @Override
  public boolean equals(Object other) {
    if (other instanceof ContainedByIntervalsSource o) {
      return Objects.equals(this.subSources, o.subSources);
    }
    return false;
  }

  @Override
  public String toString() {
    return "CONTAINED_BY(" + small + "," + big + ")";
  }
}
