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

import static org.apache.lucene.queries.intervals.Intervals.containedBy;
import static org.apache.lucene.queries.intervals.Intervals.containing;
import static org.apache.lucene.queries.intervals.Intervals.fixField;
import static org.apache.lucene.queries.intervals.Intervals.maxgaps;
import static org.apache.lucene.queries.intervals.Intervals.maxwidth;
import static org.apache.lucene.queries.intervals.Intervals.notContainedBy;
import static org.apache.lucene.queries.intervals.Intervals.notContaining;
import static org.apache.lucene.queries.intervals.Intervals.or;
import static org.apache.lucene.queries.intervals.Intervals.ordered;
import static org.apache.lucene.queries.intervals.Intervals.phrase;
import static org.apache.lucene.queries.intervals.Intervals.prefix;
import static org.apache.lucene.queries.intervals.Intervals.term;

import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.tests.util.LuceneTestCase;

public class TestDisjunctionRewrites extends LuceneTestCase {

  public void testDisjunctionSuffix() {

    // BLOCK(a,or(b, BLOCK(b, c))) => or(BLOCK(a, b), BLOCK(a, b, c))
    IntervalsSource actual =
        Intervals.phrase(
            Intervals.term("a"), Intervals.or(Intervals.term("b"), Intervals.phrase("b", "c")));
    IntervalsSource expected =
        Intervals.or(Intervals.phrase("a", "b"), Intervals.phrase("a", "b", "c"));
    assertEquals(expected, actual);
  }

  public void testPhraseDisjunctionWithDifferentLengthClauses() {

    // BLOCK(a, or(b, BLOCK(b, c)), d) => or(BLOCK(a, b, d), BLOCK(a, b, c, d))

    IntervalsSource actual =
        Intervals.phrase(
            Intervals.term("a"),
            Intervals.or(
                Intervals.term("b"), Intervals.phrase(Intervals.term("b"), Intervals.term("c"))),
            Intervals.term("d"));

    IntervalsSource expected =
        Intervals.or(Intervals.phrase("a", "b", "d"), Intervals.phrase("a", "b", "c", "d"));

    assertEquals(expected, actual);
  }

  public void testPhraseDisjunctionWithNestedDifferentLengthClauses() {

    // BLOCK(a, or(ORDERED(or(b, c), d), b, p, q), f, g)
    //  => or(BLOCK(a, or(b, p, q), f, g), BLOCK(a, ORDERED(or(b, c), d), f, g))

    IntervalsSource expected =
        Intervals.or(
            Intervals.phrase(
                Intervals.term("a"),
                Intervals.or(Intervals.term("b"), Intervals.term("p"), Intervals.term("q")),
                Intervals.term("f"),
                Intervals.term("g")),
            Intervals.phrase(
                Intervals.term("a"),
                Intervals.ordered(
                    Intervals.or(Intervals.term("b"), Intervals.term("c")), Intervals.term("d")),
                Intervals.term("f"),
                Intervals.term("g")));

    IntervalsSource actual =
        Intervals.phrase(
            Intervals.term("a"),
            Intervals.or(
                Intervals.ordered(
                    Intervals.or(Intervals.term("b"), Intervals.term("c")), Intervals.term("d")),
                Intervals.term("b"),
                Intervals.term("p"),
                Intervals.term("q")),
            Intervals.term("f"),
            Intervals.term("g"));

    assertEquals(expected, actual);
  }

  public void testDisjunctionRewritePreservesFilters() {

    // Both alternatives have the same fixed width, so no rewrite is needed
    // BLOCK(a, MAXGAPS/3(OR(BLOCK(a, b), BLOCK(c, d))), c)
    // => BLOCK(a, MAXGAPS/3(OR(BLOCK(a, b), BLOCK(c, d))), c)

    IntervalsSource actual =
        Intervals.phrase(
            Intervals.term("a"),
            Intervals.maxgaps(
                3, Intervals.or(Intervals.phrase("a", "b"), Intervals.phrase("c", "d"))),
            Intervals.term("c"));

    IntervalsSource expected =
        Intervals.phrase(
            Intervals.term("a"),
            Intervals.maxgaps(
                3, Intervals.or(Intervals.phrase("a", "b"), Intervals.phrase("c", "d"))),
            Intervals.term("c"));

    assertEquals(expected, actual);
  }

  public void testNestedMaxGaps() {
    // MAXGAPS/3(ORDERED(MAXGAPS/4(ORDERED(a, or(b, BLOCK(c, d)))), e)
    // => or(MAXGAPS/3(ORDERED(MAXGAPS/4(ORDERED(a, b)), e)), MAXGAPS/3(ORDERED(MAXGAPS/4(ORDERED(a,
    // BLOCK(c, d))), e)))
    IntervalsSource actual =
        maxgaps(
            3, ordered(maxgaps(4, ordered(term("a"), or(term("b"), phrase("c", "d")))), term("e")));
    IntervalsSource expected =
        or(
            maxgaps(3, ordered(maxgaps(4, ordered(term("a"), term("b"))), term("e"))),
            maxgaps(3, ordered(maxgaps(4, ordered(term("a"), phrase("c", "d"))), term("e"))));
    assertEquals(expected, actual);
  }

  public void testNestedMaxWidth() {
    // maxwidth does not automatically pull up disjunctions at construction time, so we need to
    // check
    // that it does the right thing if wrapped by something that does need exact internal accounting
    // PHRASE(a, MAXWIDTH(4, OR(ORDERED(b, c), ORDERED(d, e))), f)
    // => or(PHRASE(a, MAXWIDTH(4, ORDERED(b, c)), f), PHRASE(a, MAXWIDTH(4, ORDERED(d, e)), f))
    IntervalsSource actual =
        phrase(
            term("a"),
            maxwidth(4, or(ordered(term("b"), term("c")), ordered(term("d"), term("e")))),
            term("f"));
    IntervalsSource expected =
        or(
            phrase(term("a"), maxwidth(4, ordered(term("b"), term("c"))), term("f")),
            phrase(term("a"), maxwidth(4, ordered(term("d"), term("e"))), term("f")));
    assertEquals(expected, actual);
  }

  public void testNestedFixField() {
    // PHRASE(a, FIXFIELD(field, or(PHRASE(a, b), b)), c)
    // => or(PHRASE(a, FIXFIELD(PHRASE(a, b)), c), PHRASE(a, FIXFIELD(b), c))
    IntervalsSource actual =
        phrase(term("a"), fixField("field", or(phrase("a", "b"), term("b"))), term("c"));
    IntervalsSource expected =
        or(
            phrase(term("a"), fixField("field", phrase("a", "b")), term("c")),
            phrase(term("a"), fixField("field", term("b")), term("c")));
    assertEquals(expected, actual);
  }

  public void testContainedBy() {
    // the 'big' interval should not be minimized, the 'small' one should be
    // CONTAINED_BY(or("s", BLOCK("s", "t")), MAXGAPS/4(or(ORDERED("a", "b"), ORDERED("c", "d"))))
    // => or(CONTAINED_BY(or("s", BLOCK("s", "t")), MAXGAPS/4(ORDERED("a", "b"))),
    //       CONTAINED_BY(or("s", BLOCK("s", "t")), MAXGAPS/4(ORDERED("c", "d"))))
    IntervalsSource actual =
        containedBy(
            or(term("s"), phrase("s", "t")),
            maxgaps(4, or(ordered(term("a"), term("b")), ordered(term("c"), term("d")))));
    IntervalsSource expected =
        or(
            containedBy(or(term("s"), phrase("s", "t")), maxgaps(4, ordered(term("a"), term("b")))),
            containedBy(
                or(term("s"), phrase("s", "t")), maxgaps(4, ordered(term("c"), term("d")))));
    assertEquals(expected, actual);
  }

  public void testContaining() {
    // the 'big' interval should not be minimized, the 'small' one should be
    // CONTAINING(MAXGAPS/4(or(ORDERED("a", "b"), ORDERED("c", "d"))), or("s", BLOCK("s", "t")))
    // => or(CONTAINING(MAXGAPS/4(ORDERED("a", "b")), or("s", BLOCK("s", "t"))),
    //       CONTAINING(MAXGAPS/4(ORDERED("c", "d")), or("s", BLOCK("s", "t"))))
    IntervalsSource actual =
        containing(
            maxgaps(4, or(ordered(term("a"), term("b")), ordered(term("c"), term("d")))),
            or(term("s"), phrase("s", "t")));
    IntervalsSource expected =
        or(
            containing(maxgaps(4, ordered(term("a"), term("b"))), or(term("s"), phrase("s", "t"))),
            containing(maxgaps(4, ordered(term("c"), term("d"))), or(term("s"), phrase("s", "t"))));
    assertEquals(expected, actual);
  }

  public void testNotContainedBy() {
    // the 'small' alternatives are separate sources, but an interval of one survives only if it is
    // not contained by any of the 'big' alternatives, so those exclusions are applied in turn
    // NOT_CONTAINED_BY(or(BLOCK("a", "b"), "a"), or(BLOCK("c", "d"), "d"))
    // => or(NOT_CONTAINED_BY(NOT_CONTAINED_BY(BLOCK("a", "b"), ...), ...),
    // NOT_CONTAINED_BY(NOT_CONTAINED_BY("a", ...), ...))
    IntervalsSource actual =
        notContainedBy(or(phrase("a", "b"), term("a")), or(phrase("c", "d"), term("d")));
    assertEquals(2, alternatives(actual));
    assertTrue(actual.toString(), actual.toString().contains("NOT_CONTAINED_BY(NOT_CONTAINED_BY("));
  }

  public void testNotContaining() {
    // the 'big' interval should not be minimized, the 'small' one should be
    // NOT_CONTAINING(or(BLOCK("a", "b"), "a"), or(BLOCK("c", "d"), "d"))
    // => or(NOT_CONTAINING(BLOCK("a", "b"), or(BLOCK("c", "d"), "d")), NOT_CONTAINING("a",
    // or(BLOCK("c", "d"), "d")))
    IntervalsSource actual =
        notContaining(or(phrase("a", "b"), term("a")), or(phrase("c", "d"), term("d")));
    IntervalsSource expected =
        or(
            notContaining(phrase("a", "b"), or(phrase("c", "d"), term("d"))),
            notContaining(term("a"), or(phrase("c", "d"), term("d"))));
    assertEquals(expected, actual);
  }

  public void testBlockedRewrites() {
    IntervalsSource actual = phrase(term("a"), or(false, phrase("b", "c"), term("c")));
    IntervalsSource ifRewritten = or(phrase("a", "b", "c"), phrase("a", "c"));
    assertNotEquals(ifRewritten, actual);
  }

  // The number of separate sources that a maxgaps source was rewritten into
  private static int alternatives(IntervalsSource source) {
    return source instanceof DisjunctionIntervalsSource disjunction
        ? disjunction.subSources.size()
        : 1;
  }

  public void testFixedWidthAlternativesAreGrouped() {
    IntervalsSource source =
        maxgaps(
            5,
            Intervals.unordered(
                term("a"), or(phrase("b", "c"), phrase("d", "e"), term("f"), term("g"))));
    // one group of width 2, one of width 1
    assertEquals(2, alternatives(source));
  }

  public void testFixedWidthGroupingShrinksCrossProduct() {
    IntervalsSource left =
        or(
            term("a"),
            prefix(new org.apache.lucene.util.BytesRef("b")),
            phrase("c", "d"),
            phrase("e", "f"),
            phrase("g", "h", "i"));
    IntervalsSource right =
        or(phrase("j", "k"), phrase("l", "m"), term("n"), phrase("o", "p", "q"));
    // 3 widths on each side
    assertEquals(9, alternatives(maxgaps(3, Intervals.unordered(left, right))));
  }

  public void testFixedWidthIsCarriedThroughWrappers() {
    IntervalsSource wrapped =
        or(maxgaps(0, phrase("a", "b")), containing(phrase("c", "d"), term("c")), phrase("e", "f"));
    assertEquals(1, alternatives(maxgaps(3, Intervals.unordered(term("x"), wrapped))));
  }

  public void testVariableWidthAlternativesAreNotGrouped() {
    IntervalsSource variable = or(maxwidth(5, Intervals.ordered(term("a"), term("b"))), term("c"));
    IntervalsSource variable2 = Intervals.ordered(term("d"), term("e"));
    assertEquals(
        4,
        alternatives(
            maxgaps(3, Intervals.unordered(term("x"), or(variable, variable2, phrase("f", "g"))))));
  }

  public void testMaxExtent() {
    assertEquals(1, term("a").maxExtent());
    assertEquals(2, phrase("a", "b").maxExtent());
    assertEquals(3, or(term("a"), phrase("a", "b", "c")).maxExtent());
    assertEquals(Integer.MAX_VALUE, Intervals.ordered(term("a"), term("b")).maxExtent());
    assertEquals(4, maxwidth(4, Intervals.ordered(term("a"), term("b"))).maxExtent());
    assertEquals(2, containing(phrase("a", "b"), term("a")).maxExtent());
    assertEquals(
        Integer.MAX_VALUE,
        Intervals.extend(Intervals.ordered(term("a"), term("b")), 1, 1).maxExtent());
  }

  public void testExtendedBeforeIsNotFixedWidth() {
    // extend(court, 1, 0) is clamped at the start of a document, so it must not be grouped with
    // the fixed-width phrase(court, order)
    IntervalsSource disjunction =
        or(Intervals.extend(term("court"), 1, 0), phrase("court", "order"));
    IntervalsSource source = Intervals.unordered(disjunction, term("ruling"));
    assertEquals(2, alternatives(maxgaps(2, source)));
  }

  public void testMaxGapsExpandsNextToVariableWidthClause() {
    IntervalsSource source =
        Intervals.unordered(or(term("a"), term("b")), term("c"), ordered(term("e"), term("f")));
    // which of a and b is chosen can change the gaps around the variable-width clause
    assertEquals(2, alternatives(maxgaps(2, source)));
    // without a limit the unordered source never groups
    assertEquals(2, source.pullUpDisjunctions(Integer.MAX_VALUE).size());
    assertEquals(2, alternatives(containing(source, term("x"))));
    assertEquals(2, alternatives(maxgaps(2, containing(source, term("x")))));
  }

  public void testMaxGapsGroupsOnlyCombinationsOfFixedWidthSources() {
    IntervalsSource source =
        Intervals.unordered(
            or(term("a"), term("b")), or(term("c"), term("d"), ordered(term("e"), term("f"))));
    // [or(a,b), or(c,d)] is grouped, [or(a,b), ORDERED(e,f)] is split into a and b
    assertEquals(3, alternatives(maxgaps(2, source)));
  }

  public void testExpansionFallsBackToGroupingWhenTooLarge() {
    IntervalsSource source =
        Intervals.unordered(
            or(term("a"), term("b"), term("c")),
            or(term("d"), term("e"), term("f")),
            ordered(term("x"), term("y")));
    int maxClauseCount = IndexSearcher.getMaxClauseCount();
    try {
      IndexSearcher.setMaxClauseCount(4);
      // splitting 3 x 3 alternatives would make too many sources, so they stay grouped
      assertEquals(1, alternatives(maxgaps(2, source)));
      assertEquals(1, alternatives(containing(source, term("x"))));
    } finally {
      IndexSearcher.setMaxClauseCount(maxClauseCount);
    }
  }

  public void testNestedExpansionFallsBackToGroupingWhenTooLarge() {
    IntervalsSource inner =
        Intervals.ordered(or(term("a"), term("b"), term("c")), or(term("d"), term("e"), term("f")));
    int maxClauseCount = IndexSearcher.getMaxClauseCount();
    try {
      IndexSearcher.setMaxClauseCount(4);
      assertEquals(1, alternatives(maxgaps(2, Intervals.ordered(inner, term("x")))));
    } finally {
      IndexSearcher.setMaxClauseCount(maxClauseCount);
    }
  }

  public void testExpansionIsCountedAcrossWidthGroups() {
    // two groups of alternatives that would each make 4 sources, which is 8 in all
    IntervalsSource source =
        Intervals.ordered(
            or(term("a"), term("b"), phrase("a", "a"), phrase("b", "b")), or(term("c"), term("d")));
    int maxClauseCount = IndexSearcher.getMaxClauseCount();
    try {
      IndexSearcher.setMaxClauseCount(4);
      assertEquals(2, alternatives(containing(source, term("x"))));
    } finally {
      IndexSearcher.setMaxClauseCount(maxClauseCount);
    }
  }
}
