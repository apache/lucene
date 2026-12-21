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

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.lucene.search.IndexSearcher;

final class Disjunctions {

  /** The limit on gaps to pass for a parent that does not limit them */
  static final int UNLIMITED_GAPS = Integer.MAX_VALUE;

  // Given a list of sources that contain disjunctions, and a combiner function,
  // pulls the disjunctions to the top of the source tree

  // eg FUNC(a, b, OR(c, "d e")) => [FUNC(a, b, c), FUNC(a, b, "d e")]

  // Alternatives of the same fixed width are combined into one disjunction, but only in a
  // combination of sources that all have a fixed width. Otherwise the alternative that is chosen
  // can change the widths of the other sources, and with them the gaps of the combined source, so
  // a match that is there when each alternative is combined separately can be missed when they are
  // combined together. A source that cannot combine alternatives even then, such as an ordered
  // source that does not limit gaps, passes false for groupFixedWidthSources.
  // If expanding the combinations that cannot be grouped would make too many sources, then they are
  // grouped anyway, rather than failing, which may miss matches

  static List<IntervalsSource> pullUp(
      List<IntervalsSource> sources,
      boolean groupFixedWidthSources,
      Function<List<IntervalsSource>, IntervalsSource> combiner) {
    List<List<GroupedSources>> clauses = new ArrayList<>();
    for (IntervalsSource source : sources) {
      // maxGaps is applied only at the top level
      clauses.add(groupByWidth(source.pullUpDisjunctions(UNLIMITED_GAPS)));
    }

    List<List<GroupedSources>> combinations = new ArrayList<>();
    combinations.add(new ArrayList<>());
    for (List<GroupedSources> alternatives : clauses) {
      if (alternatives.size() == 1) {
        combinations.forEach(l -> l.add(alternatives.getFirst()));
      } else {
        checkSize(combinations.size() * alternatives.size());
        List<List<GroupedSources>> toAdd = new ArrayList<>();
        for (GroupedSources alternative : alternatives) {
          // clone the combinations so far, then append the alternative
          for (List<GroupedSources> combination : combinations) {
            List<GroupedSources> l = new ArrayList<>(combination);
            l.add(alternative);
            toAdd.add(l);
          }
        }
        combinations = toAdd;
      }
    }

    long expandedSize = 0;
    for (List<GroupedSources> combination : combinations) {
      expandedSize +=
          keepsGroups(combination, groupFixedWidthSources) ? 1 : expandedSize(combination);
    }
    boolean tooMany = expandedSize > IndexSearcher.getMaxClauseCount();

    List<IntervalsSource> rewritten = new ArrayList<>();
    for (List<GroupedSources> combination : combinations) {
      if (tooMany || keepsGroups(combination, groupFixedWidthSources)) {
        rewritten.add(combine(combination, combiner));
      } else {
        expand(combination, combiner, rewritten);
      }
    }
    return rewritten;
  }

  private static boolean keepsGroups(
      List<GroupedSources> combination, boolean groupFixedWidthSources) {
    return combination.stream().noneMatch(GroupedSources::isGroup)
        || (groupFixedWidthSources && combination.stream().allMatch(GroupedSources::fixedWidth));
  }

  // The number of sources that a combination makes when its groups are expanded
  private static long expandedSize(List<GroupedSources> combination) {
    long size = 1;
    for (GroupedSources group : combination) {
      size *= group.sources().size();
      if (size > Integer.MAX_VALUE) {
        return Integer.MAX_VALUE;
      }
    }
    return size;
  }

  private static IntervalsSource combine(
      List<GroupedSources> combination, Function<List<IntervalsSource>, IntervalsSource> combiner) {
    return combiner.apply(combination.stream().map(GroupedSources::combined).toList());
  }

  private static void expand(
      List<GroupedSources> combination,
      Function<List<IntervalsSource>, IntervalsSource> combiner,
      List<IntervalsSource> out) {
    List<List<IntervalsSource>> product = new ArrayList<>();
    product.add(new ArrayList<>());
    for (GroupedSources group : combination) {
      List<List<IntervalsSource>> next = new ArrayList<>();
      for (IntervalsSource member : group.sources()) {
        for (List<IntervalsSource> prefix : product) {
          List<IntervalsSource> l = new ArrayList<>(prefix);
          l.add(member);
          next.add(l);
        }
      }
      product = next;
    }
    for (List<IntervalsSource> sources : product) {
      out.add(combiner.apply(sources));
    }
  }

  private static void checkSize(int size) {
    if (size > IndexSearcher.getMaxClauseCount()) {
      throw new IllegalArgumentException("Too many disjunctions to expand");
    }
  }

  // Sources that all have the same fixed width, so can be combined into one disjunction. A source
  // without a fixed width, or with no others of its width, is on its own
  private record GroupedSources(List<IntervalsSource> sources) {

    boolean isGroup() {
      return sources.size() > 1;
    }

    boolean fixedWidth() {
      return isFixedWidth(sources.getFirst());
    }

    IntervalsSource combined() {
      return isGroup() ? Intervals.or(sources) : sources.getFirst();
    }
  }

  /**
   * Pulls up the disjunctions of a wrapped source, groups them by fixed width, and re-combines each
   * group using the function.
   *
   * <p>A limit on gaps is passed on to the wrapped source, which may then group its own
   * alternatives. Sources that need to apply the limit after all expansions should use {@link
   * #pullUpThenLimitGaps}.
   */
  static List<IntervalsSource> pullUpThrough(
      IntervalsSource source, int maxGaps, Function<IntervalsSource, IntervalsSource> function) {
    return pullUpThrough(source.pullUpDisjunctions(maxGaps), function);
  }

  private static List<IntervalsSource> pullUpThrough(
      Collection<IntervalsSource> disjuncts, Function<IntervalsSource, IntervalsSource> function) {
    List<IntervalsSource> pulledUp = new ArrayList<>();
    for (GroupedSources group : groupByWidth(disjuncts)) {
      pulledUp.add(function.apply(group.combined()));
    }
    return pulledUp;
  }

  /**
   * Like {@link #pullUpThrough}, but a limit on gaps is applied after wrapped sources are expanded.
   *
   * <p>The wrapped source is pulled up with no limit, so it expands its disjunctions in full and
   * nothing under it is grouped, and the limit is then applied to each of the expanded
   * alternatives. Used by sources that look at the extent of the intervals they wrap, such as
   * {@code containing} or the not-sources: if the wrapped source grouped its alternatives, a
   * narrower interval could hide a wider one that the source would have accepted.
   */
  static List<IntervalsSource> pullUpThenLimitGaps(
      IntervalsSource source, int maxGaps, Function<IntervalsSource, IntervalsSource> function) {
    if (maxGaps != UNLIMITED_GAPS) {
      return pullUpThrough(limitGaps(source.pullUpDisjunctions(UNLIMITED_GAPS), maxGaps), function);
    }
    return pullUpThrough(source, maxGaps, function);
  }

  /**
   * Applies a limit on gaps to sources whose disjunctions have already been expanded. Pulling up
   * such a source cannot expand anything further, it only returns it with the limit applied
   */
  static List<IntervalsSource> limitGaps(Collection<IntervalsSource> expanded, int maxGaps) {
    List<IntervalsSource> limited = new ArrayList<>();
    for (IntervalsSource source : expanded) {
      limited.addAll(source.pullUpDisjunctions(maxGaps));
    }
    return limited;
  }

  private static boolean isFixedWidth(IntervalsSource source) {
    return source.minExtent() == source.maxExtent();
  }

  // Group clauses that always match intervals of the same fixed width by that width.
  // Variable-width clauses each form their own GroupedSources.
  private static List<GroupedSources> groupByWidth(Collection<IntervalsSource> disjuncts) {
    List<GroupedSources> grouped = new ArrayList<>();
    Map<Integer, List<IntervalsSource>> fixedByWidth = new LinkedHashMap<>();
    List<IntervalsSource> variableWidth = new ArrayList<>();
    for (IntervalsSource disj : disjuncts) {
      if (isFixedWidth(disj)) {
        fixedByWidth.computeIfAbsent(disj.minExtent(), _ -> new ArrayList<>()).add(disj);
      } else {
        variableWidth.add(disj);
      }
    }
    for (List<IntervalsSource> sources : fixedByWidth.values()) {
      grouped.add(new GroupedSources(sources));
    }
    for (IntervalsSource disj : variableWidth) {
      grouped.add(new GroupedSources(List.of(disj)));
    }
    return grouped;
  }
}
