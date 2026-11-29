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
package org.apache.lucene.search;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.function.LongFunction;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.DoubleDocValuesField;
import org.apache.lucene.document.DoublePoint;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.search.QueryUtils;
import org.apache.lucene.tests.util.LuceneTestCaseJupiter;
import org.apache.lucene.tests.util.RandomLongValues;
import org.apache.lucene.tests.util.RandomLongValues.Bounds;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.NumericUtils;
import org.junit.jupiter.api.Test;

public class TestDocValuesQueries extends LuceneTestCaseJupiter {

  private Codec getCodec(Random random) {
    // small interval size to test with many intervals
    return TestUtil.alwaysDocValuesFormat(new Lucene90DocValuesFormat(random.nextInt(4, 16)));
  }

  private Codec getCodec(int skipIntervalSize) {
    // small interval size to test with many intervals
    return TestUtil.alwaysDocValuesFormat(new Lucene90DocValuesFormat(skipIntervalSize));
  }

  @Test
  public void testDuelPointRangeSortedNumericRangeQuery(Random random) throws IOException {
    doTestDuelPointRangeNumericRangeQuery(random, true, 1, false);
  }

  @Test
  public void testDuelPointRangeSortedNumericRangeWithSlipperQuery(Random random)
      throws IOException {
    doTestDuelPointRangeNumericRangeQuery(random, true, 1, true);
  }

  @Test
  public void testDuelPointRangeMultivaluedSortedNumericRangeQuery(Random random)
      throws IOException {
    doTestDuelPointRangeNumericRangeQuery(random, true, 3, false);
  }

  @Test
  public void testDuelPointRangeMultivaluedSortedNumericRangeWithSkipperQuery(Random random)
      throws IOException {
    doTestDuelPointRangeNumericRangeQuery(random, true, 3, true);
  }

  @Test
  public void testDuelPointRangeNumericRangeQuery(Random random) throws IOException {
    doTestDuelPointRangeNumericRangeQuery(random, false, 1, false);
  }

  @Test
  public void testDuelPointRangeNumericRangeWithSkipperQuery(Random random) throws IOException {
    doTestDuelPointRangeNumericRangeQuery(random, false, 1, true);
  }

  @Test
  public void testDuelPointNumericSortedWithSkipperRangeQuery(Random random) throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setIndexSort(new Sort(new SortField("dv", SortField.Type.LONG, random.nextBoolean())));
    RandomIndexWriter iw = new RandomIndexWriter(random, dir, config);
    final int numDocs = atLeast(1000);
    final RandomLongValues values = RandomLongValues.random(random);
    final long[] inputValues = new long[numDocs];
    final int[] valueCounts = new int[numDocs];
    for (int i = 0; i < numDocs; ++i) {
      Document doc = new Document();
      final long value = inputValues[i] = values.nextValue();
      valueCounts[i] = 1;
      doc.add(new NumericDocValuesField("id", i));
      doc.add(NumericDocValuesField.indexedField("dv", value));
      doc.add(new LongPoint("idx", value));
      iw.addDocument(doc);
    }

    final IndexReader reader = iw.getReader();
    final IndexSearcher searcher = newSearcher(reader, false);
    iw.close();

    for (int i = 0; i < 100; ++i) {
      final Bounds bounds = values.nextBound();
      final long min = bounds.min();
      final long max = bounds.max();
      final Query q1 = LongPoint.newRangeQuery("idx", min, max);
      final Query q2 = NumericDocValuesField.newSlowRangeQuery("dv", min, max);
      Set<Integer> expected =
          matchesFromArray(reader, inputValues, valueCounts, min, max, true, true);
      assertSameMatches(searcher, q1, q2, false, expected);
    }
    reader.close();
    dir.close();
  }

  private void doTestDuelPointRangeNumericRangeQuery(
      Random random, boolean sortedNumeric, int maxValuesPerDoc, boolean skypper)
      throws IOException {
    final int iters = atLeast(10);
    for (int iter = 0; iter < iters; ++iter) {
      Directory dir = newDirectory();
      RandomIndexWriter iw;
      if (sortedNumeric || random.nextBoolean()) {
        iw = new RandomIndexWriter(random, dir);
      } else {
        IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
        config.setIndexSort(
            new Sort(new SortField("dv", SortField.Type.LONG, random.nextBoolean())));
        iw = new RandomIndexWriter(random, dir, config);
      }
      final int numDocs = atLeast(500);
      final RandomLongValues values = RandomLongValues.random(random);
      final int minValuesPerDoc = random.nextBoolean() ? 1 : 0;
      final long[] inputValues = new long[numDocs * maxValuesPerDoc];
      final int[] valueCounts = new int[numDocs];
      for (int i = 0; i < numDocs; ++i) {
        Document doc = new Document();
        final int numValues = TestUtil.nextInt(random, minValuesPerDoc, maxValuesPerDoc);
        valueCounts[i] = numValues;
        doc.add(new NumericDocValuesField("id", i));
        for (int j = 0; j < numValues; ++j) {
          final long value = values.nextValue();
          inputValues[i * maxValuesPerDoc + j] = value;
          if (sortedNumeric) {
            if (skypper) {
              doc.add(SortedNumericDocValuesField.indexedField("dv", value));
            } else {
              doc.add(new SortedNumericDocValuesField("dv", value));
            }
          } else {
            if (skypper) {
              doc.add(NumericDocValuesField.indexedField("dv", value));
            } else {
              doc.add(new NumericDocValuesField("dv", value));
            }
          }
          doc.add(new LongPoint("idx", value));
        }
        iw.addDocument(doc);
      }
      if (random.nextBoolean()) {
        iw.deleteDocuments(LongPoint.newRangeQuery("idx", 0L, 10L));
      }
      final IndexReader reader = iw.getReader();
      final IndexSearcher searcher = newSearcher(reader, false);
      iw.close();

      for (int i = 0; i < 100; ++i) {
        final Bounds bounds = values.nextBound();
        final long min = bounds.min();
        final long max = bounds.max();
        final Query q1 = LongPoint.newRangeQuery("idx", min, max);
        final Query q2;
        if (sortedNumeric) {
          q2 = SortedNumericDocValuesField.newSlowRangeQuery("dv", min, max);
        } else {
          q2 = NumericDocValuesField.newSlowRangeQuery("dv", min, max);
        }
        Set<Integer> expected =
            matchesFromArray(reader, inputValues, valueCounts, min, max, true, true);
        assertSameMatches(searcher, q1, q2, false, expected);
      }

      reader.close();
      dir.close();
    }
  }

  private void doTestDuelPointRangeSortedRangeQuery(
      Random random, boolean sortedSet, int maxValuesPerDoc, boolean skypper) throws IOException {
    final int iters = atLeast(10);
    for (int iter = 0; iter < iters; ++iter) {
      Directory dir = newDirectory();
      RandomIndexWriter iw;
      if (sortedSet || random.nextBoolean()) {
        iw = new RandomIndexWriter(random, dir);
      } else {
        IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
        config.setIndexSort(
            new Sort(new SortField("dv", SortField.Type.STRING, random.nextBoolean())));
        iw = new RandomIndexWriter(random, dir, config);
      }
      final int numDocs = atLeast(100);
      final RandomLongValues values = RandomLongValues.random(random);
      final long[] inputValues = new long[numDocs * maxValuesPerDoc];
      final int[] valueCounts = new int[numDocs];
      for (int i = 0; i < numDocs; ++i) {
        Document doc = new Document();
        final int numValues = TestUtil.nextInt(random, 0, maxValuesPerDoc);
        valueCounts[i] = numValues;
        doc.add(new NumericDocValuesField("id", i));
        for (int j = 0; j < numValues; ++j) {
          final long value = values.nextValue();
          inputValues[i * maxValuesPerDoc + j] = value;
          byte[] encoded = new byte[Long.BYTES];
          LongPoint.encodeDimension(value, encoded, 0);
          if (sortedSet) {
            if (skypper) {
              doc.add(SortedSetDocValuesField.indexedField("dv", newBytesRef(encoded)));
            } else {
              doc.add(new SortedSetDocValuesField("dv", newBytesRef(encoded)));
            }
          } else {
            if (skypper) {
              doc.add(SortedDocValuesField.indexedField("dv", newBytesRef(encoded)));
            } else {
              doc.add(new SortedDocValuesField("dv", newBytesRef(encoded)));
            }
          }
          doc.add(new LongPoint("idx", value));
        }
        iw.addDocument(doc);
      }
      if (random.nextBoolean()) {
        iw.deleteDocuments(LongPoint.newRangeQuery("idx", 0L, 10L));
      }
      final IndexReader reader = iw.getReader();
      final IndexSearcher searcher = newSearcher(reader, false);
      iw.close();

      for (int i = 0; i < 100; ++i) {
        final Bounds bounds = values.nextBound();
        long min = bounds.min();
        long max = bounds.max();
        byte[] encodedMin = new byte[Long.BYTES];
        byte[] encodedMax = new byte[Long.BYTES];
        LongPoint.encodeDimension(min, encodedMin, 0);
        LongPoint.encodeDimension(max, encodedMax, 0);
        boolean includeMin = true;
        boolean includeMax = true;
        if (min != Long.MAX_VALUE && random.nextBoolean()) {
          includeMin = false;
          min++;
        }
        if (max != Long.MIN_VALUE && random.nextBoolean()) {
          includeMax = false;
          max--;
        }
        final Query q1 = LongPoint.newRangeQuery("idx", min, max);
        final Query q2;
        if (sortedSet) {
          q2 =
              SortedSetDocValuesField.newSlowRangeQuery(
                  "dv",
                  min == Long.MIN_VALUE && random.nextBoolean() ? null : newBytesRef(encodedMin),
                  max == Long.MAX_VALUE && random.nextBoolean() ? null : newBytesRef(encodedMax),
                  includeMin,
                  includeMax);
        } else {
          q2 =
              SortedDocValuesField.newSlowRangeQuery(
                  "dv",
                  min == Long.MIN_VALUE && random.nextBoolean() ? null : newBytesRef(encodedMin),
                  max == Long.MAX_VALUE && random.nextBoolean() ? null : newBytesRef(encodedMax),
                  includeMin,
                  includeMax);
        }
        Set<Integer> expected =
            matchesFromArray(reader, inputValues, valueCounts, min, max, true, true);
        assertSameMatches(searcher, q1, q2, false, expected);
      }

      reader.close();
      dir.close();
    }
  }

  @Test
  public void testDuelPointRangeSortedSetRangeQuery(Random random) throws IOException {
    doTestDuelPointRangeSortedRangeQuery(random, true, 1, false);
  }

  @Test
  public void testDuelPointRangeSortedSetRangeSkipperQuery(Random random) throws IOException {
    doTestDuelPointRangeSortedRangeQuery(random, true, 1, true);
  }

  @Test
  public void testDuelPointRangeMultivaluedSortedSetRangeQuery(Random random) throws IOException {
    doTestDuelPointRangeSortedRangeQuery(random, true, 3, false);
  }

  @Test
  public void testDuelPointRangeMultivaluedSortedSetRangeSkipperQuery(Random random)
      throws IOException {
    doTestDuelPointRangeSortedRangeQuery(random, true, 3, true);
  }

  @Test
  public void testSortedSetRangeQueryUsesTwoPhaseRangeIteratorWithSkipper() throws IOException {
    assertSortedSetRangeQueryUsesTwoPhaseRangeIteratorWithSkipper(false);
    assertSortedSetRangeQueryUsesTwoPhaseRangeIteratorWithSkipper(true);
  }

  private void assertSortedSetRangeQueryUsesTwoPhaseRangeIteratorWithSkipper(boolean multiValued)
      throws IOException {
    try (Directory dir = newDirectory()) {
      IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(8));
      try (IndexWriter iw = new IndexWriter(dir, config)) {
        for (int i = 0; i < 512; i++) {
          Document doc = new Document();
          addSortedSetValue(doc, i % 100);
          if (multiValued) {
            addSortedSetValue(doc, 100 + (i % 100));
          }
          iw.addDocument(doc);
        }
        iw.forceMerge(1);

        try (IndexReader reader = DirectoryReader.open(iw)) {
          IndexSearcher searcher = newSearcher(reader, false);
          byte[] encodedMin = new byte[Long.BYTES];
          byte[] encodedMax = new byte[Long.BYTES];
          LongPoint.encodeDimension(20, encodedMin, 0);
          LongPoint.encodeDimension(40, encodedMax, 0);
          Query query =
              SortedSetDocValuesField.newSlowRangeQuery(
                  "dv", newBytesRef(encodedMin), newBytesRef(encodedMax), true, true);

          LeafReaderContext leaf = reader.leaves().get(0);
          assertSame(query, searcher.rewrite(query));
          assertNull(leaf.reader().getMetaData().sort());
          assertNotNull(leaf.reader().getDocValuesSkipper("dv"));
          assertEquals(
              multiValued == false,
              DocValues.unwrapSingleton(DocValues.getSortedSet(leaf.reader(), "dv")) != null);

          Weight weight = query.createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
          ScorerSupplier scorerSupplier = weight.scorerSupplier(leaf);

          assertNotNull(scorerSupplier);
          assertTrue(
              scorerSupplier.getClass().getName(),
              scorerSupplier instanceof ConstantScoreScorerSupplier);
          DocIdSetIterator iterator =
              ((ConstantScoreScorerSupplier) scorerSupplier).iterator(Long.MAX_VALUE);
          // The skipper route exposes a two-phase DocValuesRangeIterator whose intoBitSet
          // bulk-evaluates skip blocks, rather than a per-doc plain iterator.
          TwoPhaseIterator twoPhase = TwoPhaseIterator.unwrap(iterator);
          assertNotNull(iterator.getClass().getName(), twoPhase);
          assertTrue(twoPhase.getClass().getName(), twoPhase instanceof DocValuesRangeIterator);
        }
      }
    }
  }

  private void addSortedSetValue(Document doc, long value) {
    byte[] encoded = new byte[Long.BYTES];
    LongPoint.encodeDimension(value, encoded, 0);
    doc.add(SortedSetDocValuesField.indexedField("dv", newBytesRef(encoded)));
  }

  @Test
  public void testDuelPointRangeSortedRangeQuery(Random random) throws IOException {
    doTestDuelPointRangeSortedRangeQuery(random, false, 1, false);
  }

  @Test
  public void testDuelPointRangeSortedRangeSkipperQuery(Random random) throws IOException {
    doTestDuelPointRangeSortedRangeQuery(random, false, 1, true);
  }

  @Test
  public void testDuelPointSortedSetSortedWithSkipperRangeQuery(Random random) throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setIndexSort(new Sort(new SortField("dv", SortField.Type.STRING, random.nextBoolean())));
    RandomIndexWriter iw = new RandomIndexWriter(random, dir, config);
    final int numDocs = atLeast(1000);
    final RandomLongValues values = RandomLongValues.random(random);
    final long[] inputValues = new long[numDocs];
    final int[] valueCounts = new int[numDocs];
    for (int i = 0; i < numDocs; ++i) {
      Document doc = new Document();
      final long value = inputValues[i] = values.nextValue();
      valueCounts[i] = 1;
      doc.add(new NumericDocValuesField("id", i));
      byte[] encoded = new byte[Long.BYTES];
      LongPoint.encodeDimension(value, encoded, 0);
      doc.add(SortedDocValuesField.indexedField("dv", newBytesRef(encoded)));
      doc.add(new LongPoint("idx", value));
      iw.addDocument(doc);
    }

    final IndexReader reader = iw.getReader();
    final IndexSearcher searcher = newSearcher(reader, false);
    iw.close();

    for (int i = 0; i < 100; ++i) {
      final Bounds bounds = values.nextBound();
      long min = bounds.min();
      long max = bounds.max();
      byte[] encodedMin = new byte[Long.BYTES];
      byte[] encodedMax = new byte[Long.BYTES];
      LongPoint.encodeDimension(min, encodedMin, 0);
      LongPoint.encodeDimension(max, encodedMax, 0);
      boolean includeMin = true;
      boolean includeMax = true;
      if (min != Long.MAX_VALUE && random.nextBoolean()) {
        includeMin = false;
        min++;
      }
      if (max != Long.MIN_VALUE && random.nextBoolean()) {
        includeMax = false;
        max--;
      }
      final Query q1 = LongPoint.newRangeQuery("idx", min, max);
      final Query q2 =
          SortedDocValuesField.newSlowRangeQuery(
              "dv",
              min == Long.MIN_VALUE && random.nextBoolean() ? null : newBytesRef(encodedMin),
              max == Long.MAX_VALUE && random.nextBoolean() ? null : newBytesRef(encodedMax),
              includeMin,
              includeMax);
      Set<Integer> expected =
          matchesFromArray(reader, inputValues, valueCounts, min, max, true, true);
      assertSameMatches(searcher, q1, q2, false, expected);
    }
    reader.close();
    dir.close();
  }

  private void assertSameMatches(IndexSearcher searcher, Query q1, Query q2, boolean scores)
      throws IOException {
    assertSameMatches(searcher, q1, q2, scores, null);
  }

  private void assertSameMatches(
      IndexSearcher searcher, Query q1, Query q2, boolean scores, Set<Integer> expected)
      throws IOException {
    assertSameMatchesWithoutScores(searcher, q1, q2, expected);
    final int maxDoc = Math.max(1, searcher.getIndexReader().maxDoc());
    final TopDocs td1 = searcher.search(q1, maxDoc, scores ? Sort.RELEVANCE : Sort.INDEXORDER);
    final TopDocs td2 = searcher.search(q2, maxDoc, scores ? Sort.RELEVANCE : Sort.INDEXORDER);
    assertEquals(td1.totalHits.value(), td2.totalHits.value());
    if (expected != null) {
      assertEquals(q1.toString(), expected.size(), td1.scoreDocs.length);
    }
    for (int i = 0; i < td1.scoreDocs.length; ++i) {
      if (expected != null) {
        assertTrue(q1.toString(), expected.contains(td1.scoreDocs[i].doc));
      }
      assertEquals(td1.scoreDocs[i].doc, td2.scoreDocs[i].doc);
      if (scores) {
        assertEquals(td1.scoreDocs[i].score, td2.scoreDocs[i].score, 10e-7);
      }
    }
    if (expected != null) {
      assertEquals(q1.toString(), expected.size(), searcher.count(q1));
      assertEquals(q2.toString(), expected.size(), searcher.count(q2));
    }
  }

  // Collecting without scores makes bulk scorers use DocIdSetIterator#intoBitSet
  private void assertSameMatchesWithoutScores(
      IndexSearcher searcher, Query q1, Query q2, Set<Integer> expected) throws IOException {
    Set<Integer> docs1 = collectWithoutScores(searcher, q1);
    Set<Integer> docs2 = collectWithoutScores(searcher, q2);
    assertEquals(docs1, docs2);
    if (expected != null) {
      assertEquals(q1.toString(), expected, docs1);
      assertEquals(q2.toString(), expected, docs2);
    }
  }

  private static Set<Integer> matchesFromArray(
      IndexReader reader,
      long[] values,
      int[] valueCounts,
      long min,
      long max,
      boolean includeMin,
      boolean includeMax)
      throws IOException {
    Set<Integer> matches = new HashSet<>();
    int maxValuesPerDoc = values.length / valueCounts.length;
    for (LeafReaderContext context : reader.leaves()) {
      // The id field only maps sorted/merged doc IDs back to the original input array.
      NumericDocValues ids = DocValues.getNumeric(context.reader(), "id");
      for (int doc = ids.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = ids.nextDoc()) {
        if (context.reader().getLiveDocs() != null
            && context.reader().getLiveDocs().get(doc) == false) {
          continue;
        }
        int id = Math.toIntExact(ids.longValue());
        for (int i = 0; i < valueCounts[id]; i++) {
          long value = values[id * maxValuesPerDoc + i];
          if ((value > min || (includeMin && value == min))
              && (value < max || (includeMax && value == max))) {
            matches.add(context.docBase + doc);
            break;
          }
        }
      }
    }
    return matches;
  }

  private static Set<Integer> collectWithoutScores(IndexSearcher searcher, Query query)
      throws IOException {
    return searcher.search(
        query,
        new CollectorManager<NoScoresCollector, Set<Integer>>() {
          @Override
          public NoScoresCollector newCollector() {
            return new NoScoresCollector();
          }

          @Override
          public Set<Integer> reduce(Collection<NoScoresCollector> collectors) {
            Set<Integer> docs = new HashSet<>();
            collectors.forEach(c -> docs.addAll(c.docs));
            return docs;
          }
        });
  }

  private static class NoScoresCollector extends SimpleCollector {
    final Set<Integer> docs = new HashSet<>();
    private int docBase;

    @Override
    protected void doSetNextReader(LeafReaderContext context) {
      docBase = context.docBase;
    }

    @Override
    public void collect(int doc) {
      docs.add(docBase + doc);
    }

    @Override
    public ScoreMode scoreMode() {
      return ScoreMode.COMPLETE_NO_SCORES;
    }
  }

  @Test
  public void testEquals() {
    Query q1 = SortedNumericDocValuesField.newSlowRangeQuery("foo", 3, 5);
    QueryUtils.checkEqual(q1, SortedNumericDocValuesField.newSlowRangeQuery("foo", 3, 5));
    QueryUtils.checkUnequal(q1, SortedNumericDocValuesField.newSlowRangeQuery("foo", 3, 6));
    QueryUtils.checkUnequal(q1, SortedNumericDocValuesField.newSlowRangeQuery("foo", 4, 5));
    QueryUtils.checkUnequal(q1, SortedNumericDocValuesField.newSlowRangeQuery("bar", 3, 5));

    Query q2 =
        SortedSetDocValuesField.newSlowRangeQuery(
            "foo", newBytesRef("bar"), newBytesRef("baz"), true, true);
    QueryUtils.checkEqual(
        q2,
        SortedSetDocValuesField.newSlowRangeQuery(
            "foo", newBytesRef("bar"), newBytesRef("baz"), true, true));
    QueryUtils.checkUnequal(
        q2,
        SortedSetDocValuesField.newSlowRangeQuery(
            "foo", newBytesRef("baz"), newBytesRef("baz"), true, true));
    QueryUtils.checkUnequal(
        q2,
        SortedSetDocValuesField.newSlowRangeQuery(
            "foo", newBytesRef("bar"), newBytesRef("bar"), true, true));
    QueryUtils.checkUnequal(
        q2,
        SortedSetDocValuesField.newSlowRangeQuery(
            "quux", newBytesRef("bar"), newBytesRef("baz"), true, true));
  }

  @Test
  public void testToString() {
    Query q1 = SortedNumericDocValuesField.newSlowRangeQuery("foo", 3, 5);
    assertEquals("foo:[3 TO 5]", q1.toString());
    assertEquals("[3 TO 5]", q1.toString("foo"));
    assertEquals("foo:[3 TO 5]", q1.toString("bar"));

    Query q2 =
        SortedSetDocValuesField.newSlowRangeQuery(
            "foo", newBytesRef("bar"), newBytesRef("baz"), true, true);
    assertEquals("foo:[[62 61 72] TO [62 61 7a]]", q2.toString());
    q2 =
        SortedSetDocValuesField.newSlowRangeQuery(
            "foo", newBytesRef("bar"), newBytesRef("baz"), false, true);
    assertEquals("foo:{[62 61 72] TO [62 61 7a]]", q2.toString());
    q2 =
        SortedSetDocValuesField.newSlowRangeQuery(
            "foo", newBytesRef("bar"), newBytesRef("baz"), false, false);
    assertEquals("foo:{[62 61 72] TO [62 61 7a]}", q2.toString());
    q2 = SortedSetDocValuesField.newSlowRangeQuery("foo", newBytesRef("bar"), null, true, true);
    assertEquals("foo:[[62 61 72] TO *}", q2.toString());
    q2 = SortedSetDocValuesField.newSlowRangeQuery("foo", null, newBytesRef("baz"), true, true);
    assertEquals("foo:{* TO [62 61 7a]]", q2.toString());
    assertEquals("{* TO [62 61 7a]]", q2.toString("foo"));
    assertEquals("foo:{* TO [62 61 7a]]", q2.toString("bar"));
  }

  @Test
  public void testMissingField(Random random) throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter iw = new RandomIndexWriter(random, dir);
    iw.addDocument(new Document());
    IndexReader reader = iw.getReader();
    iw.close();
    IndexSearcher searcher = newSearcher(reader);
    for (Query query :
        Arrays.asList(
            NumericDocValuesField.newSlowRangeQuery("foo", 2, 4),
            SortedNumericDocValuesField.newSlowRangeQuery("foo", 2, 4),
            SortedDocValuesField.newSlowRangeQuery(
                "foo",
                newBytesRef("abc"),
                newBytesRef("bcd"),
                random.nextBoolean(),
                random.nextBoolean()),
            SortedSetDocValuesField.newSlowRangeQuery(
                "foo",
                newBytesRef("abc"),
                newBytesRef("bcd"),
                random.nextBoolean(),
                random.nextBoolean()))) {
      Weight w = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE, 1);
      assertNull(w.scorer(searcher.getIndexReader().leaves().get(0)));
    }
    reader.close();
    dir.close();
  }

  @Test
  public void testSlowRangeQueryRewrite(Random random) throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter iw = new RandomIndexWriter(random, dir);
    IndexReader reader = iw.getReader();
    iw.close();
    IndexSearcher searcher = newSearcher(reader);

    QueryUtils.checkEqual(
        NumericDocValuesField.newSlowRangeQuery("foo", 10, 1).rewrite(searcher),
        MatchNoDocsQuery.INSTANCE);
    QueryUtils.checkEqual(
        NumericDocValuesField.newSlowRangeQuery("foo", Long.MIN_VALUE, Long.MAX_VALUE)
            .rewrite(searcher),
        new FieldExistsQuery("foo"));
    reader.close();
    dir.close();
  }

  @Test
  public void testSortedNumericNPE(Random random) throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter iw = new RandomIndexWriter(random, dir);
    double[] nums = {
      -1.7147449030215377E-208,
      -1.6887024655302576E-11,
      1.534911516604164E113,
      0.0,
      2.6947996404505155E-166,
      -2.649722021970773E306,
      6.138239235731689E-198,
      2.3967090122610808E111
    };
    for (int i = 0; i < nums.length; ++i) {
      Document doc = new Document();
      doc.add(new SortedNumericDocValuesField("dv", NumericUtils.doubleToSortableLong(nums[i])));
      iw.addDocument(doc);
    }
    iw.commit();
    final IndexReader reader = iw.getReader();
    final IndexSearcher searcher = newSearcher(reader);
    iw.close();

    final long lo = NumericUtils.doubleToSortableLong(8.701032080293731E-226);
    final long hi = NumericUtils.doubleToSortableLong(2.0801416404385346E-41);

    Query query = SortedNumericDocValuesField.newSlowRangeQuery("dv", lo, hi);
    assertEquals(
        2, searcher.search(query, searcher.reader.maxDoc(), Sort.INDEXORDER).totalHits.value());

    // swap order, should still work
    query = SortedNumericDocValuesField.newSlowRangeQuery("dv", hi, lo);
    assertEquals(
        0, searcher.search(query, searcher.reader.maxDoc(), Sort.INDEXORDER).totalHits.value());

    reader.close();
    dir.close();
  }

  @Test
  public void testSetEquals(Random random) {
    assertEquals(
        NumericDocValuesField.newSlowSetQuery("field", 17L, 42L),
        NumericDocValuesField.newSlowSetQuery("field", 17L, 42L));
    assertEquals(
        NumericDocValuesField.newSlowSetQuery("field", 17L, 42L, 32416190071L),
        NumericDocValuesField.newSlowSetQuery("field", 17L, 32416190071L, 42L));
    assertNotEquals(
        NumericDocValuesField.newSlowSetQuery("field", 42L),
        NumericDocValuesField.newSlowSetQuery("field2", 42L));
    assertNotEquals(
        NumericDocValuesField.newSlowSetQuery("field", 17L, 42L),
        NumericDocValuesField.newSlowSetQuery("field", 17L, 32416190071L));
  }

  @Test
  public void testDuelSetVsTermsQuery(Random random) throws IOException {
    final int iters = atLeast(2);
    for (int iter = 0; iter < iters; ++iter) {
      final List<Long> allNumbers = new ArrayList<>();
      final int numNumbers = TestUtil.nextInt(random, 1, 1 << TestUtil.nextInt(random, 1, 10));
      for (int i = 0; i < numNumbers; ++i) {
        allNumbers.add(random.nextLong());
      }
      Directory dir = newDirectory();
      RandomIndexWriter iw = new RandomIndexWriter(random, dir);
      final int numDocs = atLeast(100);
      for (int i = 0; i < numDocs; ++i) {
        Document doc = new Document();
        final Long number = allNumbers.get(random.nextInt(allNumbers.size()));
        doc.add(new StringField("text", number.toString(), Field.Store.NO));
        doc.add(new NumericDocValuesField("long", number));
        doc.add(new SortedNumericDocValuesField("twolongs", number));
        doc.add(new SortedNumericDocValuesField("twolongs", number * 2));
        iw.addDocument(doc);
      }
      if (numNumbers > 1 && random.nextBoolean()) {
        iw.deleteDocuments(new TermQuery(new Term("text", allNumbers.get(0).toString())));
      }
      iw.commit();
      final IndexReader reader = iw.getReader();
      final IndexSearcher searcher = newSearcher(reader);
      iw.close();

      if (reader.numDocs() == 0) {
        // may occasionally happen if all documents got the same term
        IOUtils.close(reader, dir);
        continue;
      }

      for (int i = 0; i < 100; ++i) {
        final float boost = random.nextFloat() * 10;
        final int numQueryNumbers =
            TestUtil.nextInt(random, 1, 1 << TestUtil.nextInt(random, 1, 8));
        Set<Long> queryNumbers = new HashSet<>();
        Set<Long> queryNumbersX2 = new HashSet<>();
        for (int j = 0; j < numQueryNumbers; ++j) {
          Long number = allNumbers.get(random.nextInt(allNumbers.size()));
          queryNumbers.add(number);
          queryNumbersX2.add(2 * number);
        }
        long[] queryNumbersArray = queryNumbers.stream().mapToLong(Long::longValue).toArray();
        long[] queryNumbersX2Array = queryNumbersX2.stream().mapToLong(Long::longValue).toArray();
        final BooleanQuery.Builder bq = new BooleanQuery.Builder();
        for (Long number : queryNumbers) {
          bq.add(new TermQuery(new Term("text", number.toString())), BooleanClause.Occur.SHOULD);
        }
        Query q1 = new BoostQuery(new ConstantScoreQuery(bq.build()), boost);

        Query q2 =
            new BoostQuery(NumericDocValuesField.newSlowSetQuery("long", queryNumbersArray), boost);
        assertSameMatches(searcher, q1, q2, true);

        Query q3 =
            new BoostQuery(
                SortedNumericDocValuesField.newSlowSetQuery("twolongs", queryNumbersArray), boost);
        assertSameMatches(searcher, q1, q3, true);

        Query q4 =
            new BoostQuery(
                SortedNumericDocValuesField.newSlowSetQuery("twolongs", queryNumbersX2Array),
                boost);
        assertSameMatches(searcher, q1, q4, true);
      }

      reader.close();
      dir.close();
    }
  }

  @Test
  public void testSortedNumericDocValuesRangeQueryCount(Random random) throws Exception {
    try (Directory dir = newDirectory();
        RandomIndexWriter iw = new RandomIndexWriter(random, dir)) {
      for (int i = 0; i < 100; i++) {
        Document doc = new Document();
        doc.add(SortedNumericDocValuesField.indexedField("with_index", 100 + i));
        doc.add(new SortedNumericDocValuesField("without_index", 100 + i));
        if (i != 55) {
          doc.add(SortedNumericDocValuesField.indexedField("sparse", 100 + i));
        }
        iw.addDocument(doc);
      }
      iw.commit();
      iw.forceMerge(1);

      try (IndexReader reader = iw.getReader()) {
        IndexSearcher searcher = new IndexSearcher(reader);

        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("with_index", 0, 50), 0);
        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("without_index", 0, 50), -1);
        assertCount(searcher, SortedNumericDocValuesField.newSlowRangeQuery("sparse", 0, 50), 0);

        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("with_index", 50, 250), 100);
        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("without_index", 50, 250), -1);
        assertCount(searcher, SortedNumericDocValuesField.newSlowRangeQuery("sparse", 50, 250), -1);

        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("with_index", 150, 250), -1);
        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("without_index", 150, 250), -1);
        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("sparse", 150, 250), -1);

        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("with_index", 250, 350), 0);
        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("without_index", 250, 350), -1);
        assertCount(searcher, SortedNumericDocValuesField.newSlowRangeQuery("sparse", 250, 350), 0);
      }

      iw.deleteDocuments(SortedNumericDocValuesField.newSlowRangeQuery("with_index", 102, 103));
      iw.commit();

      try (IndexReader reader = iw.getReader()) {
        IndexSearcher searcher = new IndexSearcher(reader);

        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("with_index", 0, 50), 0);
        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("with_index", 50, 250), 98);
        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("with_index", 150, 250), -1);
        assertCount(
            searcher, SortedNumericDocValuesField.newSlowRangeQuery("with_index", 250, 350), 0);
      }
    }
  }

  private void assertCount(IndexSearcher searcher, Query query, int expectedCount)
      throws IOException {
    Weight w = searcher.createWeight(query, ScoreMode.COMPLETE, 1.0f);
    assertEquals(expectedCount, w.count(searcher.reader.leaves().getFirst()));
  }

  @Test
  public void testSortedSetDocValuesRangeQueryCount() throws Exception {
    try (Directory dir = newDirectory();
        RandomIndexWriter iw = new RandomIndexWriter(random(), dir)) {
      for (int i = 0; i < 100; i++) {
        String val = String.format(Locale.ROOT, "%03d", i);
        Document doc = new Document();
        doc.add(SortedSetDocValuesField.indexedField("with_index", newBytesRef(val)));
        doc.add(new SortedSetDocValuesField("without_index", newBytesRef(val)));
        if (i != 55) {
          doc.add(SortedSetDocValuesField.indexedField("sparse", newBytesRef(val)));
        }
        iw.addDocument(doc);
      }
      iw.commit();
      iw.forceMerge(1);

      try (IndexReader reader = iw.getReader()) {
        IndexSearcher searcher = new IndexSearcher(reader);

        // Nonexistent field
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "nonexistent", newBytesRef("000"), newBytesRef("099"), true, true),
            0);

        // Below all values: range is entirely before "000"
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("!"), newBytesRef("/"), true, true),
            0);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "without_index", newBytesRef("!"), newBytesRef("/"), true, true),
            0);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "sparse", newBytesRef("!"), newBytesRef("/"), true, true),
            0);

        // Match all values: "000" through "099"
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("000"), newBytesRef("099"), true, true),
            100);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "without_index", newBytesRef("000"), newBytesRef("099"), true, true),
            -1);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "sparse", newBytesRef("000"), newBytesRef("099"), true, true),
            -1);

        // Partial match: "050" through "060" = 11 values
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("050"), newBytesRef("060"), true, true),
            -1);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "without_index", newBytesRef("050"), newBytesRef("060"), true, true),
            -1);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "sparse", newBytesRef("050"), newBytesRef("060"), true, true),
            -1);

        // Partial match with bounds not in the index: "0501" falls between "050" and "051"
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("0501"), newBytesRef("100"), true, true),
            -1);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "without_index", newBytesRef("0501"), newBytesRef("100"), true, true),
            -1);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "sparse", newBytesRef("0501"), newBytesRef("100"), true, true),
            -1);

        // Non-indexed bounds that cover all values: "//" < "000" and "1000" > "099"
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("//"), newBytesRef("1000"), true, true),
            100);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "without_index", newBytesRef("//"), newBytesRef("1000"), true, true),
            -1);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "sparse", newBytesRef("//"), newBytesRef("1000"), true, true),
            -1);

        // Non-indexed bounds that match nothing: "0991" through "0999" are above all values
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("0991"), newBytesRef("0999"), true, true),
            0);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "without_index", newBytesRef("0991"), newBytesRef("0999"), true, true),
            0);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "sparse", newBytesRef("0991"), newBytesRef("0999"), true, true),
            0);

        // Above all values: range is entirely after "099"
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("100"), newBytesRef("199"), true, true),
            0);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "without_index", newBytesRef("100"), newBytesRef("199"), true, true),
            0);
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "sparse", newBytesRef("100"), newBytesRef("199"), true, true),
            0);
      }

      // Delete docs with values "020" through "030" (11 docs)
      iw.deleteDocuments(
          SortedSetDocValuesField.newSlowRangeQuery(
              "with_index", newBytesRef("020"), newBytesRef("030"), true, true));
      iw.commit();

      try (IndexReader reader = iw.getReader()) {
        IndexSearcher searcher = new IndexSearcher(reader);

        // Below all values still matches nothing
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("!"), newBytesRef("/"), true, true),
            0);
        // All values minus 11 deleted = 89
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("000"), newBytesRef("099"), true, true),
            89);
        // Partial match still can't be counted cheaply
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("050"), newBytesRef("060"), true, true),
            -1);
        // Above all values still matches nothing
        assertCount(
            searcher,
            SortedSetDocValuesField.newSlowRangeQuery(
                "with_index", newBytesRef("100"), newBytesRef("199"), true, true),
            0);
      }
    }
  }

  @Test
  public void testSortedNumericDocValuesRangeQueryRewrites(Random random) throws Exception {
    try (Directory dir = newDirectory();
        RandomIndexWriter iw = new RandomIndexWriter(random, dir)) {
      for (int i = 0; i < 100; i++) {
        Document doc = new Document();
        doc.add(SortedNumericDocValuesField.indexedField("with_index", 100 + i));
        doc.add(new SortedNumericDocValuesField("without_index", 100 + i));
        if (i % 17 == 0) {
          iw.commit();
        }
        if (i != 55) {
          doc.add(SortedNumericDocValuesField.indexedField("sparse", 100 + i));
        }
        if (i == 74) {
          doc.add(SortedNumericDocValuesField.indexedField("super_sparse", 174));
        }
        iw.addDocument(doc);
      }
      iw.commit();

      try (IndexReader reader = iw.getReader()) {
        IndexSearcher searcher = new IndexSearcher(reader);
        assertThat(
            searcher.rewrite(SortedNumericDocValuesField.newSlowRangeQuery("with_index", 0, 50)),
            instanceOf(MatchNoDocsQuery.class));
        assertThat(
            searcher.rewrite(SortedNumericDocValuesField.newSlowRangeQuery("with_index", 0, 250)),
            instanceOf(MatchAllDocsQuery.class));
        assertThat(
            searcher.rewrite(SortedNumericDocValuesField.newSlowRangeQuery("sparse", 0, 50)),
            instanceOf(MatchNoDocsQuery.class));
        assertThat(
            searcher.rewrite(SortedNumericDocValuesField.newSlowRangeQuery("super_sparse", 0, 50)),
            instanceOf(MatchNoDocsQuery.class));
        assertThat(
            searcher.rewrite(
                SortedNumericDocValuesField.newSlowRangeQuery("super_sparse", 250, 350)),
            instanceOf(MatchNoDocsQuery.class));
        // A range that covers the field's only value but not every doc rewrites to a
        // FieldExistsQuery (super_sparse has a value on a single doc).
        assertEquals(
            new FieldExistsQuery("super_sparse"),
            searcher.rewrite(
                SortedNumericDocValuesField.newSlowRangeQuery("super_sparse", 174, 174)));
        assertThat(
            searcher
                .rewrite(SortedNumericDocValuesField.newSlowRangeQuery("with_index", 0, 150))
                .getClass()
                .toString(),
            containsString("SortedNumericDocValuesRangeQuery"));
        assertThat(
            searcher
                .rewrite(SortedNumericDocValuesField.newSlowRangeQuery("with_index", 150, 250))
                .getClass()
                .toString(),
            containsString("SortedNumericDocValuesRangeQuery"));
        assertThat(
            searcher
                .rewrite(SortedNumericDocValuesField.newSlowRangeQuery("with_index", 120, 150))
                .getClass()
                .toString(),
            containsString("SortedNumericDocValuesRangeQuery"));
        // A range that covers every value of a sparse field (a value on all but one doc) rewrites
        // to a FieldExistsQuery rather than staying a range query.
        assertEquals(
            new FieldExistsQuery("sparse"),
            searcher.rewrite(SortedNumericDocValuesField.newSlowRangeQuery("sparse", 0, 250)));
      }
    }
  }

  @Test
  public void testDocValueQueryWhenFieldNameIsAlsoUsedForPoints(Random random) throws IOException {
    // GITHUB#16573: a field name used for both DoublePoint and (sorted-)numeric doc values must not
    // let a point-stats-based range rewrite drop matching docs. Each exact-value query must find
    // its
    // one document, whether the doc-values were written as raw double bits (as Solr does) or via
    // DoubleDocValuesField (as Lucene does), and whether or not the query is wrapped in an
    // IndexOrDocValuesQuery.
    final String solrField = "solr_p_d_dv";
    final String luceneField = "lucene_p_d_dv";
    final List<Double> values =
        List.of(
            Double.MIN_VALUE,
            Double.MAX_VALUE,
            Double.NEGATIVE_INFINITY,
            Double.POSITIVE_INFINITY,
            -1D * Double.MIN_VALUE,
            -1D * Double.MAX_VALUE);
    try (Directory dir = newDirectory();
        RandomIndexWriter iw = new RandomIndexWriter(random, dir)) {
      for (double val : values) {
        Document doc = new Document();
        doc.add(new DoublePoint(solrField, val));
        doc.add(new NumericDocValuesField(solrField, Double.doubleToLongBits(val)));
        iw.addDocument(doc);

        doc = new Document();
        doc.add(new DoublePoint(luceneField, val));
        doc.add(new DoubleDocValuesField(luceneField, val));
        iw.addDocument(doc);
      }
      iw.commit();
      iw.forceMerge(1);
      try (IndexReader reader = iw.getReader()) {
        assertEquals(1, reader.leaves().size());
        final IndexSearcher searcher = newSearcher(reader, false);
        final List<String> errors = new ArrayList<>();
        for (double val : values) {
          final long solrBits = Double.doubleToLongBits(val);
          final long luceneBits = Double.doubleToRawLongBits(val);
          for (Query q :
              List.of(
                  SortedNumericDocValuesField.newSlowRangeQuery(
                      luceneField, luceneBits, luceneBits),
                  SortedNumericDocValuesField.newSlowRangeQuery(solrField, solrBits, solrBits),
                  // wrapping in IndexOrDocValuesQuery must not change the result
                  new IndexOrDocValuesQuery(
                      DoublePoint.newRangeQuery(luceneField, val, val),
                      SortedNumericDocValuesField.newSlowRangeQuery(
                          luceneField, luceneBits, luceneBits)),
                  new IndexOrDocValuesQuery(
                      DoublePoint.newRangeQuery(solrField, val, val),
                      SortedNumericDocValuesField.newSlowRangeQuery(
                          solrField, solrBits, solrBits)))) {
            TotalHits h = searcher.search(q, 99999).totalHits;
            if (1 != h.value()) {
              errors.add(q + " => " + h);
            }
          }
        }
        assertEquals(List.of(), errors);
      }
    }
  }

  @Test
  public void testPrimarySortDenseSortedDocValuesExactMatch(Random random) throws IOException {
    doTestPrimarySortDenseExactMatch(
        random,
        SortField.Type.STRING,
        i -> SortedDocValuesField.indexedField("dv", newBytesRef(i + "")),
        i ->
            SortedDocValuesField.newSlowRangeQuery(
                "dv", newBytesRef(i + ""), newBytesRef(i + ""), true, true));
  }

  @Test
  public void testPrimarySortDenseNumericDocValuesExactMatch(Random random) throws IOException {
    doTestPrimarySortDenseExactMatch(
        random,
        SortField.Type.LONG,
        i -> NumericDocValuesField.indexedField("dv", i),
        i -> NumericDocValuesField.newSlowRangeQuery("dv", i, i));
  }

  public void doTestPrimarySortDenseExactMatch(
      Random random,
      SortField.Type type,
      IntFunction<IndexableField> fields,
      IntFunction<Query> queries)
      throws IOException {
    boolean deletes = random.nextBoolean();
    Directory dir = newDirectory();
    int skipIntervalSize = random.nextInt(4, 4096);
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(skipIntervalSize));
    config.setIndexSort(new Sort(new SortField("dv", type, random.nextBoolean())));
    int numBlocks = random.nextInt(4, 16);
    int[] sizes = new int[numBlocks];
    for (int i = 0; i < numBlocks; i++) {
      sizes[i] = random.nextInt(1, 250);
    }
    int[] totalSizes = new int[numBlocks];
    RandomIndexWriter iw = new RandomIndexWriter(random, dir, config);
    for (int i = 0; i < numBlocks; i++) {
      totalSizes[i] = sizes[i];
      for (int j = 0; j < sizes[i]; j++) {
        Document doc = new Document();
        IndexableField dv = fields.apply(i);
        doc.add(dv);
        iw.addDocument(doc);
        if (deletes && random.nextInt(10) == 0) {
          doc = new Document();
          doc.add(dv);
          doc.add(new StringField("id", "to_delete", Field.Store.NO));
          iw.addDocument(doc);
          totalSizes[i]++;
        }
      }
    }
    iw.commit();
    iw.forceMerge(1);

    if (deletes) {
      iw.deleteDocuments(new TermQuery(new Term("id", "to_delete")));
    }

    final IndexReader reader = iw.getReader();
    final IndexSearcher searcher = newSearcher(reader, false);
    iw.close();

    for (int i = 0; i < numBlocks; i++) {
      final Query q = queries.apply(i);
      assertEquals(sizes[i], searcher.count(q));
      assertEquals(sizes[i], searcher.search(q, 1000).totalHits.value());
      // check cost
      assertEquals(1, reader.leaves().size());
      LeafReaderContext ctx = reader.leaves().get(0);
      Query rewritten = searcher.rewrite(q);
      Weight weight = rewritten.createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1.0f);
      ScorerSupplier supplier = weight.scorerSupplier(ctx);
      assertThat(supplier.cost(), greaterThanOrEqualTo((long) sizes[i]));
      assertThat(supplier.cost(), lessThanOrEqualTo(totalSizes[i] + 2L * skipIntervalSize));
    }
    reader.close();
    dir.close();
  }

  /**
   * Verifies that SortedNumericDocValuesRangeQuery can use a secondary sort field to accelerate
   * querying if the primary sort field is single-valued and therefore a no-op
   */
  @Test
  public void testSortedNumericRangeQueryOptimizesWithConstantPrimary(Random random)
      throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setIndexSort(
        new Sort(
            new SortField("primary", SortField.Type.LONG), // constant → no-op
            new SortField("secondary", SortField.Type.LONG))); // varying → effective primary
    IndexWriter iw = new IndexWriter(dir, config);
    for (int i = 0; i < 10; i++) {
      Document doc = new Document();
      doc.add(NumericDocValuesField.indexedField("primary", 42)); // constant, skip index present
      doc.add(NumericDocValuesField.indexedField("secondary", i)); // varying
      iw.addDocument(doc);
    }
    iw.forceMerge(1);
    iw.close();
    DirectoryReader reader = DirectoryReader.open(dir);
    IndexSearcher searcher = new IndexSearcher(reader);

    // primary has a constant value, so getPrimarySortField skips it and returns "secondary".
    // The query on "secondary" should therefore use SortedSkipperScorerSupplier,
    // which yields a plain range iterator with no two-phase iterator.
    Query query = SortedNumericDocValuesField.newSlowRangeQuery("secondary", 3, 7);
    Weight weight = query.createWeight(searcher, ScoreMode.COMPLETE, 1.0f);
    Scorer scorer = weight.scorer(reader.leaves().get(0));
    assertNotNull(scorer);
    assertNull(
        "SortedSkipperScorerSupplier should be used when primary sort is a no-op",
        scorer.twoPhaseIterator());

    reader.close();
    dir.close();
  }

  /**
   * Verifies that SortedNumericDocValuesRangeQuery can use a secondary sort field to accelerate
   * querying if the primary sort field is empty and therefore a no-op
   */
  @Test
  public void testSortedNumericRangeQueryOptimizesWithEmptyPrimary(Random random)
      throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setIndexSort(
        new Sort(
            new SortField("primary", SortField.Type.LONG), // empty → no-op
            new SortField("secondary", SortField.Type.LONG))); // varying → effective primary
    IndexWriter iw = new IndexWriter(dir, config);
    for (int i = 0; i < 10; i++) {
      Document doc = new Document();
      // nothing added for the primary sort field
      doc.add(NumericDocValuesField.indexedField("secondary", i)); // varying
      iw.addDocument(doc);
    }
    iw.forceMerge(1);
    iw.close();
    DirectoryReader reader = DirectoryReader.open(dir);
    IndexSearcher searcher = new IndexSearcher(reader);

    // primary has a constant value, so getPrimarySortField skips it and returns "secondary".
    // The query on "secondary" should therefore use SortedSkipperScorerSupplier,
    // which yields a plain range iterator with no two-phase iterator.
    Query query = SortedNumericDocValuesField.newSlowRangeQuery("secondary", 3, 7);
    Weight weight = query.createWeight(searcher, ScoreMode.COMPLETE, 1.0f);
    Scorer scorer = weight.scorer(reader.leaves().get(0));
    assertNotNull(scorer);
    assertNull(
        "SortedSkipperScorerSupplier should be used when primary sort is a no-op",
        scorer.twoPhaseIterator());

    reader.close();
    dir.close();
  }

  /**
   * Verifies that SortedNumericDocValuesRangeQuery does not use a secondary sort field to
   * accelerate querying if the primary sort field is a genuine sort field.
   */
  @Test
  public void testSortedNumericRangeQueryDoesNotOptimizeWithActivePrimary(Random random)
      throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setIndexSort(
        new Sort(
            new SortField("primary", SortField.Type.LONG), // multiple values → effective primary
            new SortField("secondary", SortField.Type.LONG)));
    IndexWriter iw = new IndexWriter(dir, config);
    for (int i = 0; i < 10; i++) {
      Document doc = new Document();
      doc.add(NumericDocValuesField.indexedField("primary", i)); // varying
      doc.add(NumericDocValuesField.indexedField("secondary", i)); // varying
      iw.addDocument(doc);
    }
    iw.forceMerge(1);
    iw.close();
    DirectoryReader reader = DirectoryReader.open(dir);
    IndexSearcher searcher = new IndexSearcher(reader);

    // primary is active, so getPrimarySortField returns "primary", not "secondary".
    // The query on "secondary" must fall back to the TwoPhaseIterator path.
    Query query = SortedNumericDocValuesField.newSlowRangeQuery("secondary", 3, 7);
    Weight weight = query.createWeight(searcher, ScoreMode.COMPLETE, 1.0f);
    Scorer scorer = weight.scorer(reader.leaves().get(0));
    assertNotNull(scorer);
    assertNotNull(
        "TwoPhaseIterator fallback should be used when secondary is not the effective primary",
        scorer.twoPhaseIterator());

    reader.close();
    dir.close();
  }

  /**
   * Verifies that SortedSetDocValuesRangeQuery can use a secondary sort field to accelerate
   * querying if the primary sort field is single-valued and therefore a no-op
   */
  @Test
  public void testSortedSetRangeQueryOptimizesWithConstantPrimary(Random random)
      throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setIndexSort(
        new Sort(
            new SortField("primary", SortField.Type.STRING), // constant → no-op
            new SortField("secondary", SortField.Type.STRING))); // varying → effective primary
    IndexWriter iw = new IndexWriter(dir, config);
    for (int i = 0; i < 10; i++) {
      Document doc = new Document();
      doc.add(SortedDocValuesField.indexedField("primary", newBytesRef("constant")));
      doc.add(
          SortedDocValuesField.indexedField(
              "secondary", newBytesRef(String.format(Locale.ROOT, "%03d", i))));
      iw.addDocument(doc);
    }
    iw.forceMerge(1);
    iw.close();
    DirectoryReader reader = DirectoryReader.open(dir);
    IndexSearcher searcher = new IndexSearcher(reader);

    // primary has a constant ordinal, so getPrimarySortField skips it and returns "secondary".
    // The query on "secondary" should therefore use SortedSkipperScorerSupplier,
    // which yields a plain range iterator with no two-phase iterator.
    Query query =
        SortedSetDocValuesField.newSlowRangeQuery(
            "secondary", newBytesRef("003"), newBytesRef("007"), true, true);
    Weight weight = query.createWeight(searcher, ScoreMode.COMPLETE, 1.0f);
    Scorer scorer = weight.scorer(reader.leaves().get(0));
    assertNotNull(scorer);
    assertNull(
        "SortedSkipperScorerSupplier should be used when primary sort is a no-op",
        scorer.twoPhaseIterator());

    reader.close();
    dir.close();
  }

  /**
   * Verifies that SortedSetDocValuesRangeQuery can use a secondary sort field to accelerate
   * querying if the primary sort field is empty and therefore a no-op
   */
  @Test
  public void testSortedSetRangeQueryOptimizesWithEmptyPrimary(Random random) throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setIndexSort(
        new Sort(
            new SortField("primary", SortField.Type.STRING), // constant → no-op
            new SortField("secondary", SortField.Type.STRING))); // varying → effective primary
    IndexWriter iw = new IndexWriter(dir, config);
    for (int i = 0; i < 10; i++) {
      Document doc = new Document();
      // no values added for primary field
      doc.add(
          SortedDocValuesField.indexedField(
              "secondary", newBytesRef(String.format(Locale.ROOT, "%03d", i))));
      iw.addDocument(doc);
    }
    iw.forceMerge(1);
    iw.close();
    DirectoryReader reader = DirectoryReader.open(dir);
    IndexSearcher searcher = new IndexSearcher(reader);

    // primary has a constant ordinal, so getPrimarySortField skips it and returns "secondary".
    // The query on "secondary" should therefore use SortedSkipperScorerSupplier,
    // which yields a plain range iterator with no two-phase iterator.
    Query query =
        SortedSetDocValuesField.newSlowRangeQuery(
            "secondary", newBytesRef("003"), newBytesRef("007"), true, true);
    Weight weight = query.createWeight(searcher, ScoreMode.COMPLETE, 1.0f);
    Scorer scorer = weight.scorer(reader.leaves().get(0));
    assertNotNull(scorer);
    assertNull(
        "SortedSkipperScorerSupplier should be used when primary sort is a no-op",
        scorer.twoPhaseIterator());

    reader.close();
    dir.close();
  }

  /**
   * Verifies that SortedSetDocValuesRangeQuery does not use a secondary sort field to accelerate
   * querying if the primary sort field is a genuine sort field.
   */
  @Test
  public void testSortedSetRangeQueryDoesNotOptimizeWithActivePrimary(Random random)
      throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setIndexSort(
        new Sort(
            new SortField("primary", SortField.Type.STRING), // multiple values → effective primary
            new SortField("secondary", SortField.Type.STRING)));
    IndexWriter iw = new IndexWriter(dir, config);
    for (int i = 0; i < 10; i++) {
      String val = String.format(Locale.ROOT, "%03d", i);
      Document doc = new Document();
      doc.add(SortedDocValuesField.indexedField("primary", newBytesRef(val))); // varying
      doc.add(SortedDocValuesField.indexedField("secondary", newBytesRef(val))); // varying
      iw.addDocument(doc);
    }
    iw.forceMerge(1);
    iw.close();
    DirectoryReader reader = DirectoryReader.open(dir);
    IndexSearcher searcher = new IndexSearcher(reader);

    // primary is active, so getPrimarySortField returns "primary", not "secondary".
    // The query on "secondary" must fall back to the TwoPhaseIterator path.
    Query query =
        SortedSetDocValuesField.newSlowRangeQuery(
            "secondary", newBytesRef("003"), newBytesRef("007"), true, true);
    Weight weight = query.createWeight(searcher, ScoreMode.COMPLETE, 1.0f);
    Scorer scorer = weight.scorer(reader.leaves().get(0));
    assertNotNull(scorer);
    assertNotNull(
        "TwoPhaseIterator fallback should be used when secondary is not the effective primary",
        scorer.twoPhaseIterator());

    reader.close();
    dir.close();
  }

  /**
   * With a parent field only the blocks are sorted, by the sort key of their parent, so the value
   * of a child says nothing about its position. The primary-sort shortcut, which derives a
   * contiguous doc-ID range from the skipper, must not be used then, even if every document has a
   * value.
   */
  @Test
  public void testRangeQueryDenseSkipperPrimarySortWithBlocksSortedNumeric(Random random)
      throws IOException {
    for (boolean reverse : new boolean[] {false, true}) {
      doTestRangeQueryWithBlocks(
          random,
          new SortedNumericSortField("field", SortField.Type.LONG, reverse),
          v -> SortedNumericDocValuesField.indexedField("field", v),
          (lo, hi) -> SortedNumericDocValuesField.newSlowRangeQuery("field", lo, hi));
    }
  }

  @Test
  public void testRangeQueryDenseSkipperPrimarySortWithBlocksNumeric(Random random)
      throws IOException {
    for (boolean reverse : new boolean[] {false, true}) {
      doTestRangeQueryWithBlocks(
          random,
          new SortField("field", SortField.Type.LONG, reverse),
          v -> NumericDocValuesField.indexedField("field", v),
          (lo, hi) -> NumericDocValuesField.newSlowRangeQuery("field", lo, hi));
    }
  }

  @Test
  public void testRangeQueryDenseSkipperPrimarySortWithBlocksSortedSet(Random random)
      throws IOException {
    for (boolean reverse : new boolean[] {false, true}) {
      doTestRangeQueryWithBlocks(
          random,
          new SortedSetSortField("field", reverse),
          v -> SortedSetDocValuesField.indexedField("field", new BytesRef(new byte[] {(byte) v})),
          (lo, hi) ->
              SortedSetDocValuesField.newSlowRangeQuery(
                  "field",
                  new BytesRef(new byte[] {(byte) lo}),
                  new BytesRef(new byte[] {(byte) hi}),
                  true,
                  true));
    }
  }

  @Test
  public void testRangeQueryDenseSkipperPrimarySortWithBlocksSorted(Random random)
      throws IOException {
    for (boolean reverse : new boolean[] {false, true}) {
      doTestRangeQueryWithBlocks(
          random,
          new SortField("field", SortField.Type.STRING, reverse),
          v -> SortedDocValuesField.indexedField("field", new BytesRef(new byte[] {(byte) v})),
          (lo, hi) ->
              SortedDocValuesField.newSlowRangeQuery(
                  "field",
                  new BytesRef(new byte[] {(byte) lo}),
                  new BytesRef(new byte[] {(byte) hi}),
                  true,
                  true));
    }
  }

  private interface RangeQueryFactory {
    Query create(long lower, long upper);
  }

  /**
   * Indexes the blocks [child 2, parent 1] and [child 0, parent 0], sorted by the value of the
   * parent, so the values by doc ID are [0, 0, 2, 1] when ascending (and [2, 1, 0, 0] descending).
   * All documents have a value and the field has a skipper.
   */
  private void doTestRangeQueryWithBlocks(
      Random random,
      SortField sortField,
      LongFunction<IndexableField> fieldFactory,
      RangeQueryFactory queryFactory)
      throws IOException {
    Directory dir = newDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec(random));
    config.setParentField("parent");
    config.setIndexSort(new Sort(sortField));
    RandomIndexWriter iw = new RandomIndexWriter(random, dir, config);

    // id -> value
    long[][] blocks = {{0, 2, 1, 1}, {2, 0, 3, 0}};
    for (long[] b : blocks) {
      Document child = new Document();
      child.add(new StoredField("id", (int) b[0]));
      child.add(fieldFactory.apply(b[1]));
      Document parent = new Document();
      parent.add(new StoredField("id", (int) b[2]));
      parent.add(fieldFactory.apply(b[3]));
      iw.addDocuments(List.of(child, parent));
    }
    iw.forceMerge(1);
    IndexReader reader = iw.getReader();
    IndexSearcher searcher = newSearcher(reader, false);
    iw.close();

    long[] values = {2, 1, 0, 0};
    for (long lo = 0; lo <= 2; ++lo) {
      for (long hi = lo; hi <= 2; ++hi) {
        Set<Integer> expected = new HashSet<>();
        for (int id = 0; id < values.length; ++id) {
          if (values[id] >= lo && values[id] <= hi) {
            expected.add(id);
          }
        }
        Query query = queryFactory.create(lo, hi);
        Set<Integer> actual = new HashSet<>();
        for (ScoreDoc sd : searcher.search(query, 10).scoreDocs) {
          actual.add(
              searcher.storedFields().document(sd.doc).getField("id").numericValue().intValue());
        }
        String message = "[" + lo + "," + hi + "]";
        assertEquals(message, expected, actual);
        assertEquals(message, expected.size(), searcher.count(query));
      }
    }

    reader.close();
    dir.close();
  }
}
