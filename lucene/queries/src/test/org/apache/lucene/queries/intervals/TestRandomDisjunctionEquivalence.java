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
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.analysis.MockTokenizer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.BytesRef;

/**
 * Checks that combining fixed-width disjunction alternatives into a single source gives the same
 * minimal matches as fully expanding the cross product of all alternatives
 */
public class TestRandomDisjunctionEquivalence extends LuceneTestCase {

  private static final String FIELD = "f";
  private static final String[] VOCAB = {
    "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"
  };
  private static final int TERMS_PER_CLAUSE = 3;

  // Each clause draws from its own terms: if clauses can match the same term, the expanded form
  // deduplicates identical sources and so is not comparable

  public void testGroupedMatchesFullyExpanded() throws IOException {
    try (Directory dir = newDirectory()) {
      indexRandomDocs(dir);
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        int iters = atLeast(300);
        for (int i = 0; i < iters; i++) {
          boolean ordered = random().nextBoolean();
          int clauseCount = org.apache.lucene.tests.util.TestUtil.nextInt(random(), 2, 4);
          // optionally make one clause variable width: under maxgaps, its inner gaps then count
          // as width, so the grouped alternatives next to it must be split
          int variableClause = random().nextBoolean() ? random().nextInt(clauseCount) : -1;
          List<List<IntervalsSource>> alternatives = new ArrayList<>();
          for (int c = 0; c < clauseCount; c++) {
            if (c == variableClause) {
              List<IntervalsSource> alts = randomAlternatives(c, 1);
              alts.add(randomVariableWidthAlternative(c));
              alternatives.add(alts);
            } else {
              // with a variable-width clause, make sure there is something to group
              alternatives.add(randomAlternatives(c, variableClause >= 0 ? 2 : 1));
            }
          }
          // -1 means no gap limit
          int maxGaps = random().nextInt(7) - 1;
          Function<IntervalsSource, IntervalsSource> wrapper = randomWrapper();
          IntervalsSource actual =
              wrapper.apply(combine(ordered, maxGaps, toDisjunctions(alternatives)));
          IntervalsSource expected = expand(ordered, maxGaps, alternatives, wrapper);
          for (LeafReaderContext ctx : reader.leaves()) {
            assertEquals(
                actual + " maxGaps=" + maxGaps + " clauses=" + alternatives,
                minimalMatches(expected, ctx),
                minimalMatches(actual, ctx));
          }
        }
      }
    }
  }

  // Grouping single-term alternatives next to a variable-width clause under maxgaps hides the only
  // match: the grouped form minimizes to b[2] + "e f"[6,7] + c[8], which has 3 gaps, while the
  // expanded a-branch keeps a[0] + "e x x f"[1,5] + c[8], which has 2
  public void testGroupedTermsNextToVariableWidthClauseUnderMaxGaps() throws IOException {
    IntervalsSource ef = Intervals.ordered(Intervals.term("e"), Intervals.term("f"));
    assertSameMatchesAsExpanded(
        "a e b x x f e f c",
        false,
        2,
        List.of(
            List.of(Intervals.term("a"), Intervals.term("b")),
            List.of(Intervals.term("c")),
            List.of(ef)));
  }

  // As above, with phrases of the same length as the grouped alternatives
  public void testGroupedPhrasesNextToVariableWidthClauseUnderMaxGaps() throws IOException {
    IntervalsSource ef = Intervals.ordered(Intervals.term("e"), Intervals.term("f"));
    assertSameMatchesAsExpanded(
        "a a e b b x x f e f c",
        false,
        2,
        List.of(
            List.of(Intervals.phrase("a", "a"), Intervals.phrase("b", "b")),
            List.of(Intervals.term("c")),
            List.of(ef)));
  }

  // The grouped alternatives sit inside a variable-width clause: minimizing that clause keeps
  // only b[5] + c[6], which leaves 2 gaps to "e f"[1,2], while the expanded a-branch
  // a[0] + c[6] encloses "e f" and leaves none
  public void testGroupedTermsNestedInVariableWidthClauseUnderMaxGaps() throws IOException {
    IntervalsSource ef = Intervals.ordered(Intervals.term("e"), Intervals.term("f"));
    IntervalsSource grouped =
        Intervals.maxgaps(
            1,
            Intervals.unordered(
                Intervals.ordered(
                    Intervals.or(Intervals.term("a"), Intervals.term("b")), Intervals.term("c")),
                ef));
    IntervalsSource expanded =
        Intervals.or(
            false,
            Intervals.maxgaps(
                1,
                Intervals.unordered(
                    Intervals.ordered(Intervals.term("a"), Intervals.term("c")), ef)),
            Intervals.maxgaps(
                1,
                Intervals.unordered(
                    Intervals.ordered(Intervals.term("b"), Intervals.term("c")), ef)));
    assertSameMatches("a e f x x b c", grouped, expanded);
  }

  // Grouping the alternatives in the middle of a variable-width clause and a following clause
  // only finds the chain through the first of them, which has too many gaps, where choosing the c
  // and the second e..f leaves exactly three
  public void testGroupedAlternativesBeforeVariableWidthClauseUnderMaxGaps() throws IOException {
    IntervalsSource ef = Intervals.ordered(Intervals.term("e"), Intervals.term("f"));
    assertSameMatchesAsExpanded(
        "a b e f c e x x x f d",
        true,
        3,
        List.of(
            List.of(Intervals.term("a")),
            List.of(Intervals.term("b"), Intervals.term("c")),
            List.of(ef),
            List.of(Intervals.term("d"))));
  }

  // The interval a..c contains x, so x must not be returned, even though b..c is not there
  public void testNotContainedByIsExcludedByEveryAlternative() throws IOException {
    IntervalsSource big =
        Intervals.ordered(
            Intervals.or(Intervals.term("a"), Intervals.term("b")), Intervals.term("c"));
    assertTrue(matchesIn("a x c", Intervals.notContainedBy(Intervals.term("x"), big)).isEmpty());
    // only a..c and b..c contain an x, and the b..c interval hides a..c if they are not separate
    assertEquals(
        Set.of("0:0-0"),
        matchesIn("x a x b c", Intervals.notContainedBy(Intervals.term("x"), big)));
  }

  // maxwidth does not stop the gap limit from reaching the source it wraps: the interval [0,8] has
  // 2 gaps and is 9 wide, but minimizing to [2,8] without the limit hides it
  public void testMaxWidthPassesGapLimitThrough() throws IOException {
    IntervalsSource q =
        Intervals.ordered(
            Intervals.term("a"),
            Intervals.ordered(Intervals.term("e"), Intervals.term("f")),
            Intervals.term("c"));
    String text = "a e a x x f e f c";
    assertEquals(Set.of("0:0-8"), matchesIn(text, Intervals.maxgaps(2, q)));
    assertEquals(Set.of("0:0-8"), matchesIn(text, Intervals.maxgaps(2, Intervals.maxwidth(9, q))));
  }

  private static Set<String> matchesIn(String text, IntervalsSource source) throws IOException {
    try (Directory dir = newDirectory()) {
      try (RandomIndexWriter writer =
          new RandomIndexWriter(
              random(),
              dir,
              newIndexWriterConfig(new MockAnalyzer(random(), MockTokenizer.WHITESPACE, false)))) {
        Document doc = new Document();
        doc.add(new TextField(FIELD, text, Field.Store.NO));
        writer.addDocument(doc);
      }
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        return minimalMatches(source, reader.leaves().get(0));
      }
    }
  }

  private static void assertSameMatchesAsExpanded(
      String text, boolean ordered, int maxGaps, List<List<IntervalsSource>> alternatives)
      throws IOException {
    assertSameMatches(
        text,
        combine(ordered, maxGaps, toDisjunctions(alternatives)),
        expand(ordered, maxGaps, alternatives, s -> s));
  }

  private static void assertSameMatches(
      String text, IntervalsSource actual, IntervalsSource expected) throws IOException {
    try (Directory dir = newDirectory()) {
      try (RandomIndexWriter writer =
          new RandomIndexWriter(
              random(),
              dir,
              newIndexWriterConfig(new MockAnalyzer(random(), MockTokenizer.WHITESPACE, false)))) {
        Document doc = new Document();
        doc.add(new TextField(FIELD, text, Field.Store.NO));
        writer.addDocument(doc);
      }
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        LeafReaderContext ctx = reader.leaves().get(0);
        Set<String> expectedMatches = minimalMatches(expected, ctx);
        assertFalse("expected a match for " + expected, expectedMatches.isEmpty());
        assertEquals(actual.toString(), expectedMatches, minimalMatches(actual, ctx));
      }
    }
  }

  // The gap limit has to be applied before minimization. Here the narrowest candidate that ends at
  // the last i is too gappy, but a wider one that uses a different e..f interval is not
  public void testGapLimitIsAppliedBeforeMinimization() throws IOException {
    String text = "c i i c c e b x x x f e f i x c e i";
    try (Directory dir = newDirectory()) {
      try (RandomIndexWriter writer =
          new RandomIndexWriter(
              random(),
              dir,
              newIndexWriterConfig(new MockAnalyzer(random(), MockTokenizer.WHITESPACE, false)))) {
        Document doc = new Document();
        doc.add(new TextField(FIELD, text, Field.Store.NO));
        writer.addDocument(doc);
      }
      IntervalsSource first = Intervals.prefix(new BytesRef("c"));
      IntervalsSource second = Intervals.maxgaps(0, Intervals.term("b"));
      IntervalsSource variable = Intervals.ordered(Intervals.term("e"), Intervals.term("f"));
      IntervalsSource last = Intervals.term("i");
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        for (boolean ordered : new boolean[] {true, false}) {
          IntervalsSource actual =
              combine(ordered, 2, List.of(Intervals.or(first, second), variable, last));
          IntervalsSource expected =
              Intervals.or(
                  false,
                  combine(ordered, 2, List.of(first, variable, last)),
                  combine(ordered, 2, List.of(second, variable, last)));
          LeafReaderContext ctx = reader.leaves().get(0);
          Set<String> expectedMatches = minimalMatches(expected, ctx);
          assertTrue(
              expectedMatches.toString(), expectedMatches.contains(ordered ? "0:4-13" : "0:5-13"));
          assertEquals(expectedMatches, minimalMatches(actual, ctx));
        }
      }
    }
  }

  // Grouping alternatives is only safe if what wraps them cannot be confused by a narrower match
  // hiding a wider one. In this document the narrowest match of the grouped alternatives does not
  // contain the x..x interval, but the wider match of the b alternative does.
  public void testWrapperSeesAlternativesInFull() throws IOException {
    String text = "b x c e x f i f";
    try (Directory dir = newDirectory()) {
      try (RandomIndexWriter writer =
          new RandomIndexWriter(
              random(),
              dir,
              newIndexWriterConfig(new MockAnalyzer(random(), MockTokenizer.WHITESPACE, false)))) {
        Document doc = new Document();
        doc.add(new TextField(FIELD, text, Field.Store.NO));
        writer.addDocument(doc);
      }
      IntervalsSource first = Intervals.prefix(new BytesRef("c"));
      IntervalsSource second = Intervals.term("b");
      IntervalsSource variable = Intervals.ordered(Intervals.term("e"), Intervals.term("f"));
      IntervalsSource last = Intervals.term("i");
      IntervalsSource small = Intervals.ordered(Intervals.term("x"), Intervals.term("x"));
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        for (boolean ordered : new boolean[] {true, false}) {
          for (int maxGaps : new int[] {-1, 2}) {
            Function<IntervalsSource, IntervalsSource> wrapper =
                s -> Intervals.containing(s, small);
            IntervalsSource actual =
                wrapper.apply(
                    combine(
                        ordered, maxGaps, List.of(Intervals.or(first, second), variable, last)));
            IntervalsSource expected =
                Intervals.or(
                    false,
                    wrapper.apply(combine(ordered, maxGaps, List.of(first, variable, last))),
                    wrapper.apply(combine(ordered, maxGaps, List.of(second, variable, last))));
            LeafReaderContext ctx = reader.leaves().get(0);
            Set<String> expectedMatches = minimalMatches(expected, ctx);
            assertTrue(expectedMatches.toString(), expectedMatches.contains("0:0-6"));
            assertEquals(expectedMatches, minimalMatches(actual, ctx));
          }
        }
      }
    }
  }

  // A gap limit around a wrapper has to reach the source it wraps. Here
  // the narrowest match of the grouped alternatives has too many gaps, but a wider one does not
  public void testGapLimitIsPassedThroughWrappers() throws IOException {
    String text = "i f i x b c x b e c i x f e f i f f i";
    try (Directory dir = newDirectory()) {
      try (RandomIndexWriter writer =
          new RandomIndexWriter(
              random(),
              dir,
              newIndexWriterConfig(new MockAnalyzer(random(), MockTokenizer.WHITESPACE, false)))) {
        Document doc = new Document();
        doc.add(new TextField(FIELD, text, Field.Store.NO));
        writer.addDocument(doc);
      }
      IntervalsSource first = Intervals.prefix(new BytesRef("c"));
      IntervalsSource second = Intervals.maxgaps(0, Intervals.term("b"));
      IntervalsSource variable = Intervals.ordered(Intervals.term("e"), Intervals.term("f"));
      IntervalsSource last = Intervals.term("i");
      List<Function<IntervalsSource, IntervalsSource>> wrappers =
          List.of(
              s -> Intervals.fixField(FIELD, s),
              s -> Intervals.extend(s, 0, 1),
              s -> Intervals.maxwidth(20, s),
              s -> Intervals.maxgaps(5, s));
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        for (Function<IntervalsSource, IntervalsSource> wrapper : wrappers) {
          IntervalsSource actual =
              Intervals.maxgaps(
                  2,
                  wrapper.apply(
                      combine(true, -1, List.of(Intervals.or(first, second), variable, last))));
          IntervalsSource expected =
              Intervals.or(
                  false,
                  Intervals.maxgaps(
                      2, wrapper.apply(combine(true, -1, List.of(first, variable, last)))),
                  Intervals.maxgaps(
                      2, wrapper.apply(combine(true, -1, List.of(second, variable, last)))));
          LeafReaderContext ctx = reader.leaves().get(0);
          Set<String> expectedMatches = minimalMatches(expected, ctx);
          assertFalse(expected.toString(), expectedMatches.isEmpty());
          assertEquals(actual.toString(), expectedMatches, minimalMatches(actual, ctx));
        }
      }
    }
  }

  private static List<IntervalsSource> toDisjunctions(List<List<IntervalsSource>> alternatives) {
    List<IntervalsSource> disjunctions = new ArrayList<>();
    for (List<IntervalsSource> alts : alternatives) {
      disjunctions.add(Intervals.or(alts));
    }
    return disjunctions;
  }

  private static IntervalsSource combine(
      boolean ordered, int maxGaps, List<IntervalsSource> clauses) {
    IntervalsSource[] array = clauses.toArray(IntervalsSource[]::new);
    IntervalsSource combined = ordered ? Intervals.ordered(array) : Intervals.unordered(array);
    return maxGaps < 0 ? combined : Intervals.maxgaps(maxGaps, combined);
  }

  // Reference: one source per element of the cross product of the alternatives, with no grouping
  private static IntervalsSource expand(
      boolean ordered,
      int maxGaps,
      List<List<IntervalsSource>> alternatives,
      Function<IntervalsSource, IntervalsSource> wrapper) {
    List<List<IntervalsSource>> product = new ArrayList<>();
    product.add(new ArrayList<>());
    for (List<IntervalsSource> alts : alternatives) {
      List<List<IntervalsSource>> next = new ArrayList<>();
      for (List<IntervalsSource> prefix : product) {
        for (IntervalsSource alt : alts) {
          List<IntervalsSource> extended = new ArrayList<>(prefix);
          extended.add(alt);
          next.add(extended);
        }
      }
      product = next;
    }
    List<IntervalsSource> sources = new ArrayList<>();
    for (List<IntervalsSource> clauses : product) {
      sources.add(wrapper.apply(combine(ordered, maxGaps, clauses)));
    }
    return Intervals.or(false, sources);
  }

  // Wraps the source in something that can be sensitive to the width of the source
  private static Function<IntervalsSource, IntervalsSource> randomWrapper() {
    IntervalsSource other =
        random().nextBoolean()
            ? Intervals.term(VOCAB[random().nextInt(VOCAB.length)])
            : Intervals.ordered(
                Intervals.term(VOCAB[random().nextInt(VOCAB.length)]),
                Intervals.term(VOCAB[random().nextInt(VOCAB.length)]));
    // chosen here so that every source the wrapper is applied to gets the same one
    int amount = random().nextInt(4);
    switch (random().nextInt(13)) {
      case 0:
        return s -> Intervals.containing(s, other);
      case 1:
        return s -> Intervals.containedBy(s, other);
      case 2:
        return s -> Intervals.overlapping(s, other);
      case 3:
        return s -> Intervals.notContaining(s, other);
      case 4:
        return s -> Intervals.notContainedBy(s, other);
      case 5:
        return s -> Intervals.nonOverlapping(s, other);
      case 6:
        return s -> Intervals.extend(s, 0, amount);
      case 7:
        return s -> Intervals.fixField(FIELD, s);
      case 8:
        return s -> Intervals.phrase(other, s);
      case 9:
        return s -> Intervals.ordered(s, other);
      case 10:
        return s -> Intervals.unordered(s, other);
      case 11:
        return s -> Intervals.maxgaps(amount, s);
      default:
        return s -> s;
    }
  }

  private static List<IntervalsSource> randomAlternatives(int clause, int minCount) {
    int count = org.apache.lucene.tests.util.TestUtil.nextInt(random(), minCount, 3);
    List<IntervalsSource> alts = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      alts.add(randomAlternative(clause));
    }
    return alts;
  }

  // Two distinct terms of the clause, with gaps allowed between them
  private static IntervalsSource randomVariableWidthAlternative(int clause) {
    int first = random().nextInt(TERMS_PER_CLAUSE);
    int second = (first + 1 + random().nextInt(TERMS_PER_CLAUSE - 1)) % TERMS_PER_CLAUSE;
    IntervalsSource a = Intervals.term(VOCAB[clause * TERMS_PER_CLAUSE + first]);
    IntervalsSource b = Intervals.term(VOCAB[clause * TERMS_PER_CLAUSE + second]);
    return random().nextBoolean() ? Intervals.ordered(a, b) : Intervals.unordered(a, b);
  }

  private static IntervalsSource randomAlternative(int clause) {
    int length = org.apache.lucene.tests.util.TestUtil.nextInt(random(), 1, 3);
    String[] terms = new String[length];
    for (int i = 0; i < length; i++) {
      terms[i] = VOCAB[clause * TERMS_PER_CLAUSE + random().nextInt(TERMS_PER_CLAUSE)];
    }
    IntervalsSource source = length == 1 ? Intervals.term(terms[0]) : Intervals.phrase(terms);
    switch (random().nextInt(9)) {
      case 0:
        return Intervals.maxgaps(0, source);
      case 1:
        return Intervals.containing(source, Intervals.term(terms[0]));
      case 2:
        return Intervals.extend(source, random().nextInt(2), random().nextInt(3));
      case 3:
        return Intervals.extend(source, 1, random().nextInt(2));
      case 4:
        return Intervals.prefix(new BytesRef(terms[0]));
      default:
        return source;
    }
  }

  // Intervals that do not strictly contain another interval from the same document
  private static Set<String> minimalMatches(IntervalsSource source, LeafReaderContext ctx)
      throws IOException {
    Set<String> result = new TreeSet<>();
    IntervalIterator it = source.intervals(FIELD, ctx);
    if (it == null) {
      return result;
    }
    while (it.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
      List<int[]> intervals = new ArrayList<>();
      while (it.nextInterval() != IntervalIterator.NO_MORE_INTERVALS) {
        intervals.add(new int[] {it.start(), it.end()});
      }
      for (int[] interval : intervals) {
        boolean minimal = true;
        for (int[] other : intervals) {
          boolean contains = interval[0] <= other[0] && other[1] <= interval[1];
          boolean same = interval[0] == other[0] && interval[1] == other[1];
          if (contains && same == false) {
            minimal = false;
            break;
          }
        }
        if (minimal) {
          result.add(it.docID() + ":" + interval[0] + "-" + interval[1]);
        }
      }
    }
    return result;
  }

  private static void indexRandomDocs(Directory dir) throws IOException {
    try (RandomIndexWriter writer =
        new RandomIndexWriter(
            random(),
            dir,
            newIndexWriterConfig(new MockAnalyzer(random(), MockTokenizer.WHITESPACE, false)))) {
      int docs = atLeast(50);
      for (int d = 0; d < docs; d++) {
        StringBuilder text = new StringBuilder();
        int length = org.apache.lucene.tests.util.TestUtil.nextInt(random(), 4, 20);
        for (int i = 0; i < length; i++) {
          text.append(VOCAB[random().nextInt(VOCAB.length)]).append(' ');
        }
        Document doc = new Document();
        doc.add(new TextField(FIELD, text.toString(), Field.Store.NO));
        writer.addDocument(doc);
      }
    }
  }
}
