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
import org.apache.lucene.queries.intervals.IntervalsSource.Grouping;
import org.apache.lucene.search.IndexSearcher;

final class Disjunctions {

  // Given a list of sources that contain disjunctions, and a combiner function,
  // pulls the disjunctions to the top of the source tree

  // eg FUNC(a, b, OR(c, "d e")) => [FUNC(a, b, c), FUNC(a, b, "d e")]

  // Alternatives of the same fixed width are combined into one disjunction where the grouping
  // allows it, see Grouping

  static List<IntervalsSource> pullUp(
      List<IntervalsSource> sources,
      Grouping grouping,
      Function<List<IntervalsSource>, IntervalsSource> function) {

    boolean group = grouping instanceof Grouping.None == false;
    List<List<Choice>> choices = new ArrayList<>();
    for (IntervalsSource source : sources) {
      choices.add(choicesOf(pullUpChild(source), group));
    }

    List<List<Choice>> combinations = new ArrayList<>();
    combinations.add(new ArrayList<>());
    for (List<Choice> options : choices) {
      if (options.size() == 1) {
        combinations.forEach(l -> l.add(options.get(0)));
      } else {
        checkSize(combinations.size() * options.size());
        List<List<Choice>> toAdd = new ArrayList<>();
        for (Choice option : options) {
          // clone the combinations so far, then append the option
          for (List<Choice> combination : combinations) {
            List<Choice> l = new ArrayList<>(combination);
            l.add(option);
            toAdd.add(l);
          }
        }
        combinations = toAdd;
      }
    }

    List<IntervalsSource> rewritten = new ArrayList<>();
    for (List<Choice> combination : combinations) {
      IntervalsSource combined =
          function.apply(combination.stream().map(Choice::combined).toList());
      boolean keepGroups =
          combination.stream().noneMatch(Choice::isGroup)
              || grouping instanceof Grouping.MaxGaps
              || isFixedWidth(combined);
      if (keepGroups) {
        rewritten.add(combined);
      } else {
        expand(combination, function, rewritten);
      }
    }
    return rewritten;
  }

  // The disjunctions of a source that is combined with others. Whether it is combined with
  // others, or wrapped, the parent needs every interval of a variable-width source, so nothing
  // below it may be grouped. A fixed-width source returns the same intervals however its
  // disjunctions are grouped inside it, so it may group them
  private static Collection<IntervalsSource> pullUpChild(IntervalsSource child) {
    return child.pullUpDisjunctions(isFixedWidth(child) ? Grouping.FIXED : Grouping.NONE);
  }

  private static void expand(
      List<Choice> combination,
      Function<List<IntervalsSource>, IntervalsSource> function,
      List<IntervalsSource> out) {
    List<List<IntervalsSource>> product = new ArrayList<>();
    product.add(new ArrayList<>());
    for (Choice choice : combination) {
      checkSize(product.size() * choice.members.size());
      List<List<IntervalsSource>> next = new ArrayList<>();
      for (IntervalsSource member : choice.members) {
        for (List<IntervalsSource> prefix : product) {
          List<IntervalsSource> l = new ArrayList<>(prefix);
          l.add(member);
          next.add(l);
        }
      }
      product = next;
    }
    for (List<IntervalsSource> sources : product) {
      out.add(function.apply(sources));
    }
  }

  private static void checkSize(int size) {
    if (size > IndexSearcher.getMaxClauseCount()) {
      throw new IllegalArgumentException("Too many disjunctions to expand");
    }
  }

  // One alternative of a clause: either a single source, or a group of fixed-width sources of the
  // same width that can be combined into one disjunction
  private record Choice(IntervalsSource combined, List<IntervalsSource> members) {

    boolean isGroup() {
      return members.size() > 1;
    }
  }

  /**
   * Pulls the disjunctions of a source that is wrapped, so that its intervals are returned as they
   * are or filtered, up through a source made by the function
   */
  static List<IntervalsSource> pullUpThrough(
      IntervalsSource source,
      Grouping grouping,
      Function<IntervalsSource, IntervalsSource> function) {
    return pullUpThrough(pullUpDisjunctions(source, grouping), grouping, function);
  }

  private static List<IntervalsSource> pullUpThrough(
      Collection<IntervalsSource> disjuncts,
      Grouping grouping,
      Function<IntervalsSource, IntervalsSource> function) {
    List<IntervalsSource> pulledUp = new ArrayList<>();
    for (Choice choice : choicesOf(disjuncts, grouping instanceof Grouping.None == false)) {
      pulledUp.add(function.apply(choice.combined));
    }
    return pulledUp;
  }

  /**
   * As {@link #pullUpThrough}, for a source that is sensitive to the extent of the intervals it
   * wraps, such as one that checks whether they contain something. Intervals may be hidden by
   * narrower ones if the source below it is grouped, so a limit on gaps is applied after the
   * disjunctions have been expanded, rather than while they are grouped.
   */
  static List<IntervalsSource> pullUpObserving(
      IntervalsSource source,
      Grouping grouping,
      Function<IntervalsSource, IntervalsSource> function) {
    if (grouping instanceof Grouping.MaxGaps maxGaps) {
      return pullUpThrough(
          limitGaps(pullUpDisjunctions(source, Grouping.FIXED), maxGaps), grouping, function);
    }
    return pullUpThrough(source, grouping, function);
  }

  /**
   * Applies a limit on gaps to sources whose disjunctions have already been expanded. Pulling up
   * such a source cannot expand anything further, it only returns it with the limit applied
   */
  static List<IntervalsSource> limitGaps(
      Collection<IntervalsSource> expanded, Grouping.MaxGaps maxGaps) {
    List<IntervalsSource> limited = new ArrayList<>();
    for (IntervalsSource source : expanded) {
      limited.addAll(pullUpDisjunctions(source, maxGaps));
    }
    return limited;
  }

  /**
   * Returns the disjunctions of a source, as required by the given grouping. A fixed-width source
   * returns the same intervals however its disjunctions are grouped inside it, so it is always
   * asked to group where it can
   */
  static Collection<IntervalsSource> pullUpDisjunctions(IntervalsSource source, Grouping grouping) {
    return source.pullUpDisjunctions(isFixedWidth(source) ? Grouping.FIXED : grouping);
  }

  private static boolean isFixedWidth(IntervalsSource source) {
    return source.minExtent() == source.maxExtent();
  }

  // Combine clauses that always match intervals of the same fixed width into a single source per
  // width, unless grouping is turned off. Variable-width clauses are kept separate.
  private static List<Choice> choicesOf(Collection<IntervalsSource> disjuncts, boolean group) {
    List<Choice> choices = new ArrayList<>();
    if (group == false) {
      for (IntervalsSource disj : disjuncts) {
        choices.add(new Choice(disj, List.of(disj)));
      }
      return choices;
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
    for (List<IntervalsSource> members : fixedByWidth.values()) {
      choices.add(
          new Choice(members.size() == 1 ? members.get(0) : Intervals.or(members), members));
    }
    for (IntervalsSource disj : variableWidth) {
      choices.add(new Choice(disj, List.of(disj)));
    }
    return choices;
  }
}
