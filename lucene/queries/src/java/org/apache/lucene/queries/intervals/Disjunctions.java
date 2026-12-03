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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.lucene.search.IndexSearcher;

final class Disjunctions {

  private static final class TooManyDisjunctionsException extends IllegalArgumentException {
    TooManyDisjunctionsException() {
      super("Too many disjunctions to expand");
    }
  }

  /**
   * What a parent needs from the disjunctions pulled up out of a source, which decides whether
   * fixed-width alternatives may be grouped into a single disjunction
   */
  enum Grouping {
    /**
     * Only the minimal intervals of the source matter. Alternatives of equal fixed width can never
     * strictly contain one another, so minimization over a group of them never hides a match.
     */
    BY_WIDTH,
    /**
     * The gaps of the source's intervals are counted, as by {@link Intervals#maxgaps}. Grouping is
     * still safe in a combination whose sub-sources are all fixed width: the sum of their widths is
     * then the same whichever alternative matched, so a shorter interval always has fewer gaps.
     */
    GAPS,
    /**
     * Every interval of the source matters, not only the minimal ones: wider intervals may have
     * fewer gaps in an enclosing combination. Nothing below a combination is grouped.
     */
    NONE
  }

  // Given a list of sources that contain disjunctions, and a combiner function,
  // pulls the disjunctions to the top of the source tree

  // eg FUNC(a, b, OR(c, "d e")) => [FUNC(a, b, c), FUNC(a, b, "d e")]

  public static List<IntervalsSource> pullUp(
      List<IntervalsSource> sources, Function<List<IntervalsSource>, IntervalsSource> function) {
    return pullUp(sources, Grouping.BY_WIDTH, function);
  }

  /**
   * Pulls up the disjunctions of a combination of sources. With {@link Grouping#GAPS}, the gaps of
   * the combination are taken to depend on the widths of its sub-sources, as they do for ordered
   * and unordered intervals.
   */
  static List<IntervalsSource> pullUp(
      List<IntervalsSource> sources,
      Grouping grouping,
      Function<List<IntervalsSource>, IntervalsSource> function) {
    List<List<IntervalsSource>> grouped =
        crossProduct(
            splitAll(sources, grouping == Grouping.NONE ? Grouping.NONE : Grouping.BY_WIDTH));
    List<List<IntervalsSource>> rewritten = grouped;
    if (grouping == Grouping.GAPS) {
      try {
        rewritten = splitWhereGapsDiffer(grouped);
      } catch (TooManyDisjunctionsException _) {
        // Expanding every combination that needs it would be too large, so fall back to grouping
        // by width, which may miss some matches in combinations with variable-width sub-sources
        // but does not fail the query
      }
    }
    if (rewritten.size() == 1) {
      return Collections.singletonList(function.apply(rewritten.get(0)));
    }
    return rewritten.stream().map(function).toList();
  }

  // A combination with a variable-width sub-source counts that sub-source's inner gaps as part of
  // its width, so a wider combined interval can have fewer gaps than a narrower one it contains.
  // Such combinations must not group, and their variable-width sub-sources must not hide wider
  // intervals either, so they are expanded completely. Combinations whose sub-sources are all fixed
  // width keep their groups.
  private static List<List<IntervalsSource>> splitWhereGapsDiffer(
      List<List<IntervalsSource>> grouped) {
    List<List<IntervalsSource>> rewritten = new ArrayList<>();
    for (List<IntervalsSource> combination : grouped) {
      List<List<IntervalsSource>> split =
          allFixedWidth(combination)
              ? List.of(combination)
              : crossProduct(splitAll(combination, Grouping.NONE));
      if (rewritten.size() + split.size() > IndexSearcher.getMaxClauseCount()) {
        throw new TooManyDisjunctionsException();
      }
      rewritten.addAll(split);
    }
    return rewritten;
  }

  private static List<List<IntervalsSource>> splitAll(
      List<IntervalsSource> sources, Grouping grouping) {
    List<List<IntervalsSource>> split = new ArrayList<>();
    for (IntervalsSource source : sources) {
      split.add(splitDisjunctions(source, grouping));
    }
    return split;
  }

  // Every combination of one disjunct from each list
  private static List<List<IntervalsSource>> crossProduct(
      List<List<IntervalsSource>> disjunctions) {
    List<List<IntervalsSource>> rewritten = new ArrayList<>();
    rewritten.add(new ArrayList<>());
    for (List<IntervalsSource> disjuncts : disjunctions) {
      if (disjuncts.size() == 1) {
        rewritten.forEach(l -> l.add(disjuncts.get(0)));
      } else {
        if (rewritten.size() * disjuncts.size() > IndexSearcher.getMaxClauseCount()) {
          throw new TooManyDisjunctionsException();
        }
        List<List<IntervalsSource>> toAdd = new ArrayList<>();
        for (IntervalsSource disj : disjuncts) {
          // clone the rewritten list, then append the disjunct
          for (List<IntervalsSource> subList : rewritten) {
            List<IntervalsSource> l = new ArrayList<>(subList);
            l.add(disj);
            toAdd.add(l);
          }
        }
        rewritten = toAdd;
      }
    }
    return rewritten;
  }

  private static boolean allFixedWidth(List<IntervalsSource> sources) {
    for (IntervalsSource source : sources) {
      if (isFixedWidth(source) == false) {
        return false;
      }
    }
    return true;
  }

  private static boolean isFixedWidth(IntervalsSource source) {
    return source.minExtent() == source.maxExtent();
  }

  // Given a source containing disjunctions, and a mapping function,
  // pulls the disjunctions to the top of the source tree
  public static List<IntervalsSource> pullUp(
      IntervalsSource source, Function<IntervalsSource, IntervalsSource> function) {
    return pullUp(source, Grouping.BY_WIDTH, function);
  }

  static List<IntervalsSource> pullUp(
      IntervalsSource source,
      Grouping grouping,
      Function<IntervalsSource, IntervalsSource> function) {
    List<IntervalsSource> disjuncts = splitDisjunctions(source, grouping);
    if (disjuncts.size() == 1) {
      return Collections.singletonList(function.apply(disjuncts.get(0)));
    }
    return disjuncts.stream().map(function).toList();
  }

  /**
   * Returns the disjunctions of a source, as required by the given grouping. A fixed-width source
   * returns the same intervals however its disjunctions are grouped inside it, so it is always
   * asked to group by width.
   */
  static Collection<IntervalsSource> pullUpDisjunctions(IntervalsSource source, Grouping grouping) {
    return source.pullUpDisjunctions(isFixedWidth(source) ? Grouping.BY_WIDTH : grouping);
  }

  // Separate out disjunctions into individual sources
  // Unless grouping is NONE, clauses that always match intervals of the same fixed width are
  // grouped together by width and treated as a single source, as intervals of equal width can
  // never strictly contain one another, so minimization cannot cause one to hide another. This
  // covers single terms (width 1) and, for example, phrases of the same length. Variable-width
  // clauses are kept separate.
  private static List<IntervalsSource> splitDisjunctions(
      IntervalsSource source, Grouping grouping) {
    Collection<IntervalsSource> disjuncts = pullUpDisjunctions(source, grouping);
    if (grouping == Grouping.NONE) {
      return new ArrayList<>(disjuncts);
    }
    Map<Integer, List<IntervalsSource>> fixedByWidth = new LinkedHashMap<>();
    List<IntervalsSource> variableWidth = new ArrayList<>();
    for (IntervalsSource disj : disjuncts) {
      if (isFixedWidth(disj)) {
        fixedByWidth.computeIfAbsent(disj.minExtent(), _ -> new ArrayList<>()).add(disj);
      } else {
        variableWidth.add(disj);
      }
    }
    List<IntervalsSource> split = new ArrayList<>();
    for (List<IntervalsSource> group : fixedByWidth.values()) {
      split.add(group.size() == 1 ? group.get(0) : Intervals.or(group));
    }
    split.addAll(variableWidth);
    return split;
  }
}
