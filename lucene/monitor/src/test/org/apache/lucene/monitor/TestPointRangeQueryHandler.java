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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.core.WhitespaceAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;

public class TestPointRangeQueryHandler extends LuceneTestCase {

  private static final Analyzer ANALYZER = new WhitespaceAnalyzer();
  private static final int ALL = Integer.MAX_VALUE;

  public void testSelectsRangesAndSets() throws IOException {
    try (Monitor monitor =
        new Monitor(ANALYZER, presearcher(0, new PointRangeQueryHandler(2, ALL), 0))) {
      monitor.register(
          new MonitorQuery("range", IntPoint.newRangeQuery("i", 3, 200)),
          new MonitorQuery("set", LongPoint.newSetQuery("l", 7, 1_700_000_000_000L)),
          new MonitorQuery("other", new TermQuery(new Term("s", "x"))));
      assertEquals(Set.of("range"), selectedIds(monitor, doc(72, 1)));
      assertEquals(Set.of(), selectedIds(monitor, doc(250, 1)));
      assertEquals(Set.of("set"), selectedIds(monitor, doc(250, 1_700_000_000_000L)));
    }
  }

  /** With one level, a wide range is selected for every document, rather than approximated */
  public void testRangeNeedingCoarserLevelsIsSelectedForEveryDocument() throws IOException {
    try (Monitor monitor =
        new Monitor(ANALYZER, presearcher(0, new PointRangeQueryHandler(2, 1), 0))) {
      monitor.register(
          new MonitorQuery("wide", IntPoint.newRangeQuery("i", 3, 200)),
          new MonitorQuery("narrow", IntPoint.newRangeQuery("i", 4, 5)));
      assertEquals(Set.of("wide"), selectedIds(monitor, doc(250, 1)));
      assertEquals(Set.of("wide", "narrow"), selectedIds(monitor, doc(5, 1)));
    }
  }

  public void testNegatedRangeExcludes() throws IOException {
    Query query =
        new BooleanQuery.Builder()
            .add(MatchAllDocsQuery.INSTANCE, BooleanClause.Occur.MUST)
            .add(IntPoint.newRangeQuery("i", 3, 200), BooleanClause.Occur.MUST_NOT)
            .build();
    try (Monitor monitor =
        new Monitor(ANALYZER, presearcher(0, new PointRangeQueryHandler(2, ALL), 1))) {
      monitor.register(new MonitorQuery("not", query));
      assertEquals(Set.of(), selectedIds(monitor, doc(72, 1)));
      assertEquals(Set.of("not"), selectedIds(monitor, doc(250, 1)));
      // in a batch, a cell excludes only if every document has it: 72 and 73 share [64, 127]
      assertEquals(Set.of("not"), selectedIds(monitor, doc(72, 1), doc(250, 1)));
      assertEquals(Set.of(), selectedIds(monitor, doc(72, 1), doc(73, 1)));
      // 4 and 72 are both in the range, but share no cell of its split, so are not excluded
      assertEquals(Set.of("not"), selectedIds(monitor, doc(4, 1), doc(72, 1)));
    }
  }

  /**
   * A large batch of distinct values: memory must grow with the values, not with cells times
   * documents, which would not fit in the test heap here
   */
  public void testLargeBatchOfDistinctValues() throws IOException {
    Query notInRange =
        new BooleanQuery.Builder()
            .add(MatchAllDocsQuery.INSTANCE, BooleanClause.Occur.MUST)
            .add(LongPoint.newRangeQuery("l", 0, Long.MAX_VALUE), BooleanClause.Occur.MUST_NOT)
            .build();
    List<MonitorQuery> queries =
        List.of(
            new MonitorQuery("range", LongPoint.newRangeQuery("l", -1000, 1000)),
            new MonitorQuery("not", notInRange));
    Document[] docs = new Document[20_000];
    for (int i = 0; i < docs.length; i++) {
      docs[i] = new Document();
      docs[i].add(new LongPoint("l", random().nextLong()));
    }
    try (Monitor oracle = new Monitor(ANALYZER, Presearcher.NO_FILTERING);
        Monitor monitor =
            new Monitor(ANALYZER, presearcher(0, new PointRangeQueryHandler(4, ALL), 1))) {
      oracle.register(queries);
      monitor.register(queries);
      MultiMatchingQueries<QueryMatch> expected = oracle.match(docs, QueryMatch.SIMPLE_MATCHER);
      MultiMatchingQueries<QueryMatch> actual = monitor.match(docs, QueryMatch.SIMPLE_MATCHER);
      assertEquals(Map.of(), actual.getErrors());
      for (int i = 0; i < docs.length; i++) {
        assertEquals("doc " + i, matchIds(expected, i), matchIds(actual, i));
      }
    }
  }

  /** The arguments are checked as {@link PointCells} checks them, when the handler is created */
  public void testValidation() {
    expectThrows(IllegalArgumentException.class, () -> new PointRangeQueryHandler(5, ALL));
  }

  /** The fields and value domains of one iteration */
  private record TestConfig(
      int intDomain, long longDomain, int maxValues, double fieldProbability) {

    int intValue(Random r) {
      double u = r.nextDouble();
      return (int) (intDomain * u * u) - intDomain / 4; // skewed, some negative
    }

    long longValue(Random r) {
      return (long) (longDomain * r.nextDouble()) - longDomain / 2;
    }
  }

  private static TestConfig randomTestConfig(Random r) {
    return new TestConfig(
        TestUtil.nextInt(r, 4, r.nextBoolean() ? 64 : 100_000),
        r.nextBoolean() ? 1000 : Long.MAX_VALUE / 2,
        TestUtil.nextInt(r, 1, 3),
        0.3 + 0.7 * r.nextDouble());
  }

  private static Query randomLeaf(Random r, TestConfig config) {
    return switch (r.nextInt(7)) {
      case 0, 1 -> {
        int a = config.intValue(r);
        int b = config.intValue(r);
        yield IntPoint.newRangeQuery("i", Math.min(a, b), Math.max(a, b));
      }
      case 2 -> IntPoint.newExactQuery("i", config.intValue(r));
      case 3 -> IntPoint.newSetQuery("i", config.intValue(r), config.intValue(r));
      case 4 -> {
        long a = config.longValue(r);
        long b = config.longValue(r);
        yield LongPoint.newRangeQuery("l", Math.min(a, b), Math.max(a, b));
      }
      case 5 -> new TermQuery(new Term("s", "v" + r.nextInt(3)));
      default -> MatchAllDocsQuery.INSTANCE;
    };
  }

  private static Query randomQuery(Random r, TestConfig config, int depth) {
    if (depth == 0 || r.nextInt(3) == 0) {
      return randomLeaf(r, config);
    }
    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    for (int i = TestUtil.nextInt(r, 1, 4); i > 0; i--) {
      BooleanClause.Occur occur =
          BooleanClause.Occur.values()[r.nextInt(BooleanClause.Occur.values().length)];
      builder.add(randomQuery(r, config, depth - 1), occur);
    }
    return builder.build();
  }

  private static Document randomDocument(Random r, TestConfig config) {
    Document doc = new Document();
    if (r.nextDouble() < config.fieldProbability()) {
      for (int i = TestUtil.nextInt(r, 1, config.maxValues()); i > 0; i--) {
        doc.add(new IntPoint("i", config.intValue(r)));
      }
    }
    if (r.nextDouble() < config.fieldProbability()) {
      doc.add(new LongPoint("l", config.longValue(r)));
    }
    if (r.nextBoolean()) {
      doc.add(new StringField("s", "v" + r.nextInt(3), Field.Store.NO));
    }
    return doc;
  }

  @Nightly
  public void testNeverDropsMatches() throws IOException {
    Random r = random();
    long filtered = 0;
    long excluded = 0;
    for (int iteration = atLeast(5); iteration > 0; iteration--) {
      TestConfig config = randomTestConfig(r);
      int precisionStep = TestUtil.nextInt(r, 1, 4);
      int maxLevels = r.nextBoolean() ? ALL : TestUtil.nextInt(r, 1, 8);
      PointRangeQueryHandler handler = new PointRangeQueryHandler(precisionStep, maxLevels);
      int passes = r.nextInt(4);
      int maxNegativeDisjuncts = TestUtil.nextInt(r, 1, 2);
      String description =
          config
              + " precisionStep="
              + precisionStep
              + " maxLevels="
              + maxLevels
              + " passes="
              + passes;

      try (Monitor oracle = new Monitor(ANALYZER, Presearcher.NO_FILTERING);
          Monitor withoutHandler = new Monitor(ANALYZER, presearcher(passes, null, 0));
          Monitor positive = new Monitor(ANALYZER, presearcher(passes, handler, 0));
          Monitor negated =
              new Monitor(ANALYZER, presearcher(passes, handler, maxNegativeDisjuncts))) {
        List<MonitorQuery> queries = new ArrayList<>();
        for (int i = 0; i < 150; i++) {
          queries.add(new MonitorQuery(Integer.toString(i), randomQuery(r, config, 3)));
        }
        for (Monitor monitor : List.of(oracle, withoutHandler, positive, negated)) {
          monitor.register(queries);
        }

        for (int batch = 0; batch < 20; batch++) {
          Document[] docs = new Document[TestUtil.nextInt(r, 1, 8)];
          for (int i = 0; i < docs.length; i++) {
            docs[i] = randomDocument(r, config);
          }
          MultiMatchingQueries<QueryMatch> expected = oracle.match(docs, QueryMatch.SIMPLE_MATCHER);
          // a query that fails is reported as an error, not a match, so it would hide in the oracle
          assertEquals(description, Map.of(), expected.getErrors());
          for (Monitor monitor : List.of(positive, negated)) {
            assertNoDroppedMatches(description, queries, docs, expected, monitor);
          }
          Set<String> unfiltered = selectedIds(withoutHandler, docs);
          Set<String> positiveSelected = selectedIds(positive, docs);
          filtered += unfiltered.size() - positiveSelected.size();
          positiveSelected.removeAll(selectedIds(negated, docs));
          excluded += positiveSelected.size();
        }
      }
    }
    assertTrue("Point terms never filtered a query", filtered > 0);
    assertTrue("Negative disjuncts never excluded a query", excluded > 0);
  }

  private static void assertNoDroppedMatches(
      String description,
      List<MonitorQuery> queries,
      Document[] docs,
      MultiMatchingQueries<QueryMatch> expected,
      Monitor monitor)
      throws IOException {
    MultiMatchingQueries<QueryMatch> actual = monitor.match(docs, QueryMatch.SIMPLE_MATCHER);
    assertEquals(description, Map.of(), actual.getErrors());
    for (int i = 0; i < docs.length; i++) {
      Set<String> missing = matchIds(expected, i);
      missing.removeAll(matchIds(actual, i));
      if (missing.isEmpty() == false) {
        StringBuilder message =
            new StringBuilder(description + ": dropped matches for " + docs[i] + "\n");
        for (String id : missing) {
          message.append(id).append(": ").append(queries.get(Integer.parseInt(id)).getQuery());
          message.append('\n');
        }
        fail(message.toString());
      }
    }
  }

  private static Presearcher presearcher(
      int passes, PointRangeQueryHandler handler, int maxNegativeDisjuncts) {
    List<CustomQueryHandler> handlers = handler == null ? List.of() : List.of(handler);
    return passes == 0
        ? new TermFilteredPresearcher(
            TermWeightor.DEFAULT, handlers, Set.of(), maxNegativeDisjuncts)
        : new MultipassTermFilteredPresearcher(
            passes, 0, TermWeightor.DEFAULT, handlers, Set.of(), maxNegativeDisjuncts);
  }

  private static Document doc(int i, long l) {
    Document doc = new Document();
    doc.add(new IntPoint("i", i));
    doc.add(new LongPoint("l", l));
    return doc;
  }

  private static Set<String> matchIds(MultiMatchingQueries<QueryMatch> matches, int doc) {
    Set<String> ids = new HashSet<>();
    for (QueryMatch match : matches.getMatches(doc)) {
      ids.add(match.getQueryId());
    }
    return ids;
  }

  /** The ids of the queries a presearcher selects, without matching them */
  private static Set<String> selectedIds(Monitor monitor, Document... docs) throws IOException {
    Set<String> ids = new HashSet<>();
    monitor.match(
        docs,
        searcher ->
            new CandidateMatcher<>(searcher) {
              @Override
              public void matchQuery(String queryId, Query matchQuery, Map<String, String> md) {
                ids.add(queryId);
              }

              @Override
              public QueryMatch resolve(QueryMatch match1, QueryMatch match2) {
                return match1;
              }
            });
    return ids;
  }
}
