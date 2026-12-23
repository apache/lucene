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
package org.apache.lucene.sandbox.search;

import com.carrotsearch.randomizedtesting.generators.RandomNumbers;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.sandbox.document.LongPointMultiRangeBuilder;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.SortedSetSortField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.search.QueryUtils;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;

public class TestSortedDvMultiRangeQuery extends LuceneTestCase {
  private Codec getCodec() {
    // small interval size to test with many intervals
    return TestUtil.alwaysDocValuesFormat(new Lucene90DocValuesFormat(random().nextInt(4, 16)));
  }

  public void testDuelWithStandardDisjunction() throws IOException {
    int iterations = LuceneTestCase.TEST_NIGHTLY ? atLeast(100) : 10;
    for (int iter = 0; iter < iterations; iter++) {
      Directory dir = newDirectory();
      final RandomIndexWriter w;

      int dims = 1;
      boolean singleton = random().nextBoolean();
      boolean sortedIndex = random().nextBoolean();
      // An index sort groups docs without a value, so also use the skip index without it.
      boolean skipIndex = sortedIndex || random().nextBoolean();
      if (!skipIndex) {
        w = new RandomIndexWriter(random(), dir);
      } else {
        IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec());
        if (sortedIndex) {
          boolean reverse = random().nextBoolean();
          SortField sortField;
          if (random().nextBoolean()) {
            sortField =
                singleton
                    ? new SortField("docVal", SortField.Type.STRING, reverse)
                    : new SortedSetSortField("docVal", reverse);
          } else {
            sortField =
                singleton
                    ? new SortField("numVal", SortField.Type.LONG, reverse)
                    : new SortedNumericSortField("numVal", SortField.Type.LONG, reverse);
          }
          config.setIndexSort(new Sort(sortField));
        }
        w = new RandomIndexWriter(random(), dir, config);
      }

      long[] scratch = new long[dims];
      int maxDocs = LuceneTestCase.TEST_NIGHTLY ? atLeast(1000) : 100;
      int missingPercent = random().nextInt(3) * 25; // 0, 25 or 50
      for (int i = 0; i < maxDocs; i++) {
        int numPoints;
        if (random().nextInt(100) < missingPercent) {
          numPoints = 0;
        } else {
          numPoints = singleton ? 1 : RandomNumbers.randomIntBetween(random(), 1, 10);
        }
        Document doc = new Document();
        for (int j = 0; j < numPoints; j++) {
          for (int v = 0; v < dims; v++) {
            scratch[v] = RandomNumbers.randomLongBetween(random(), 0, atLeast(100));
          }
          doc.add(new LongPoint("point", scratch));
          assert scratch.length == 1;
          if (singleton) {
            if (skipIndex) {
              doc.add(SortedDocValuesField.indexedField("docVal", LongPoint.pack(scratch)));
              doc.add(NumericDocValuesField.indexedField("numVal", scratch[0]));
            } else {
              doc.add(new SortedDocValuesField("docVal", LongPoint.pack(scratch)));
              doc.add(new NumericDocValuesField("numVal", scratch[0]));
            }
          } else {
            if (skipIndex) {
              doc.add(SortedSetDocValuesField.indexedField("docVal", LongPoint.pack(scratch)));
              doc.add(SortedNumericDocValuesField.indexedField("numVal", scratch[0]));
            } else {
              doc.add(new SortedSetDocValuesField("docVal", LongPoint.pack(scratch)));
              doc.add(new SortedNumericDocValuesField("numVal", scratch[0]));
            }
          }
        }
        w.addDocument(doc);
        if (rarely()) {
          w.commit(); // segmenting to check index sorter.
        }
      }

      IndexReader reader = w.getReader();
      IndexSearcher searcher = newSearcher(reader);

      int numRanges = RandomNumbers.randomIntBetween(random(), 1, 20);
      LongPointMultiRangeBuilder builder1 = new LongPointMultiRangeBuilder("point", dims);
      BooleanQuery.Builder builder2 = new BooleanQuery.Builder();
      DocValuesMultiRangeQuery.SortedSetStabbingBuilder builder3 =
          new DocValuesMultiRangeQuery.SortedSetStabbingBuilder("docVal");
      DocValuesMultiRangeQuery.SortedNumericStabbingBuilder builderNumeric =
          new DocValuesMultiRangeQuery.SortedNumericStabbingBuilder("numVal");

      for (int i = 0; i < numRanges; i++) {
        long[] lower = new long[dims];
        long[] upper = new long[dims];
        for (int j = 0; j < dims; j++) {
          lower[j] = RandomNumbers.randomLongBetween(random(), -100, 200);
          upper[j] = lower[j] + RandomNumbers.randomLongBetween(random(), 0, 100);
        }
        builder1.add(lower, upper);
        builder2.add(LongPoint.newRangeQuery("point", lower, upper), BooleanClause.Occur.SHOULD);
        if (Arrays.equals(lower, upper) && random().nextBoolean()) {
          builder3.add(LongPoint.pack(lower));
        } else {
          builder3.add(LongPoint.pack(lower), LongPoint.pack(upper));
        }
        builderNumeric.add(lower[0], upper[0]);
      }

      Query query1 = builder1.build();
      Query query2 = builder2.build();
      Query query3 = builder3.build();
      Query queryNumeric = builderNumeric.build();
      TopDocs result1 = searcher.search(query1, reader.maxDoc(), Sort.INDEXORDER);
      TopDocs result2 = searcher.search(query2, reader.maxDoc(), Sort.INDEXORDER);
      TopDocs result3 = searcher.search(query3, reader.maxDoc(), Sort.INDEXORDER);
      TopDocs resultNumeric = searcher.search(queryNumeric, reader.maxDoc(), Sort.INDEXORDER);
      assertSameResults(
          "LongPointMultiRange", result1, query1, "BooleanDisjunction", result2, query2, reader);
      assertSameResults(
          "SortedSetDV", result3, query3, "BooleanDisjunction", result2, query2, reader);
      assertSameResults(
          "SortedNumericDV", resultNumeric, queryNumeric, "SortedSetDV", result3, query3, reader);

      IOUtils.close(reader, w, dir);
    }
  }

  public void testEquals() {
    Query q1 = mrSsDvQ("foo", 3, 5, 7, 9);
    QueryUtils.checkEqual(q1, mrSsDvQ("foo", 3, 5, 7, 9));
    QueryUtils.checkEqual(q1, mrSsDvQ("foo", 7, 9, 3, 5));
    QueryUtils.checkUnequal(q1, mrSsDvQ("foo", 7, 9, 5, 3));
    QueryUtils.checkUnequal(q1, mrSsDvQ("foo", 3, 5 + 1, 7, 9));
    QueryUtils.checkUnequal(q1, mrSsDvQ("foo", 3, 5, 7 + 1, 9));
    QueryUtils.checkUnequal(q1, mrSsDvQ("bar", 3, 5, 7, 9));
  }

  public void testNumericEquals() {
    Query q1 = mrSNumDvQ("foo", 3, 5, 7, 9);
    QueryUtils.checkEqual(q1, mrSNumDvQ("foo", 3, 5, 7, 9));
    QueryUtils.checkEqual(q1, mrSNumDvQ("foo", 7, 9, 3, 5));
    QueryUtils.checkUnequal(q1, mrSNumDvQ("foo", 7, 9, 5, 3));
    QueryUtils.checkUnequal(q1, mrSNumDvQ("foo", 3, 5 + 1, 7, 9));
    QueryUtils.checkUnequal(q1, mrSNumDvQ("foo", 3, 5, 7 + 1, 9));
    QueryUtils.checkUnequal(q1, mrSNumDvQ("bar", 3, 5, 7, 9));
  }

  private Query mrSsDvQ(String field, int... ends) {
    DocValuesMultiRangeQuery.SortedSetStabbingBuilder b = mrSsDvBuilder(field, ends);
    return b.build();
  }

  private Query mrSNumDvQ(String field, int... ends) {
    DocValuesMultiRangeQuery.SortedNumericStabbingBuilder b = mrSNumDvBuilder(field, ends);
    return b.build();
  }

  private static DocValuesMultiRangeQuery.SortedSetStabbingBuilder mrSsDvBuilder(
      String field, int... ends) {
    DocValuesMultiRangeQuery.SortedSetStabbingBuilder b =
        new DocValuesMultiRangeQuery.SortedSetStabbingBuilder(field);
    List<Integer> posns =
        IntStream.range(0, ends.length / 2).map(i -> i * 2).boxed().collect(Collectors.toList());
    Collections.shuffle(posns, random());
    for (Integer pos : posns) {
      int lower = ends[pos];
      int upper = ends[pos + 1];
      if (lower == upper && random().nextBoolean()) {
        b.add(IntPoint.pack(lower));
      } else {
        b.add(IntPoint.pack(lower), IntPoint.pack(upper));
      }
    }
    return b;
  }

  private static DocValuesMultiRangeQuery.SortedNumericStabbingBuilder mrSNumDvBuilder(
      String field, int... ends) {
    DocValuesMultiRangeQuery.SortedNumericStabbingBuilder b =
        new DocValuesMultiRangeQuery.SortedNumericStabbingBuilder(field);
    List<Integer> posns =
        IntStream.range(0, ends.length / 2).map(i -> i * 2).boxed().collect(Collectors.toList());
    Collections.shuffle(posns, random());
    for (Integer pos : posns) {
      int lower = ends[pos];
      int upper = ends[pos + 1];
      b.add(lower, upper);
      for (int repeat = 0; repeat < random().nextInt(3); repeat++) {
        if (rarely()) {
          b.add(lower, upper); // plain repeat
        } else {
          if (random().nextBoolean()) {
            b.add(lower, lower); // lower point repeat
          } else {
            b.add(upper, upper); // upper point repeat
          }
        }
      }
    }
    return b;
  }

  public void testToString() {
    Query q1 = mrSsDvQ("foo", 3, 5, 7, 9);
    assertEquals("foo:[[80 0 0 3]..[80 0 0 5], [80 0 0 7]..[80 0 0 9]]", q1.toString());
    assertEquals("[[80 0 0 3]..[80 0 0 5], [80 0 0 7]..[80 0 0 9]]", q1.toString("foo"));
    assertEquals("foo:[[80 0 0 3]..[80 0 0 5], [80 0 0 7]..[80 0 0 9]]", q1.toString("bar"));
  }

  public void testNumericToString() {
    Query q1 = mrSNumDvQ("foo", 3, 5, 7, 9);
    assertEquals("foo:[3..5, 7..9]", q1.toString());
    assertEquals("[3..5, 7..9]", q1.toString("foo"));
    assertEquals("foo:[3..5, 7..9]", q1.toString("bar"));
  }

  public void testOverrideToString() {
    DocValuesMultiRangeQuery.SortedSetStabbingBuilder b =
        new DocValuesMultiRangeQuery.SortedSetStabbingBuilder("foo") {
          @Override
          protected Query createSortedSetDocValuesMultiRangeQuery() {
            return new SortedSetDocValuesMultiRangeQuery(fieldName, clauses) {
              @Override
              public String toString(String fld) {
                return fieldName + " " + rangeClauses.size();
              }
            };
          }
        };
    b.add(IntPoint.pack(1), IntPoint.pack(2));
    b.add(IntPoint.pack(3), IntPoint.pack(4));
    assertEquals("foo 2", b.build().toString());

    DocValuesMultiRangeQuery.ByteRange myrange =
        new DocValuesMultiRangeQuery.ByteRange(IntPoint.pack(1), IntPoint.pack(2)) {
          @Override
          public String toString() {
            return IntPoint.decodeDimension(lower.bytes, 0)
                + " "
                + IntPoint.decodeDimension(upper.bytes, 0);
          }
        };
    assertEquals("1 2", myrange.toString());
  }

  public void testOverrideNumericsToString() {
    DocValuesMultiRangeQuery.SortedNumericStabbingBuilder b =
        new DocValuesMultiRangeQuery.SortedNumericStabbingBuilder("foo") {
          @Override
          protected Query createSortedNumericDocValuesMultiRangeQuery() {
            return new SortedNumericDocValuesMultiRangeQuery(fieldName, clauses) {
              @Override
              public String toString(String fld) {
                return fieldName + " " + sortedClauses.size();
              }
            };
          }
        };
    b.add(1, 2);
    b.add(3, 4);
    assertEquals("foo 2", b.build().toString());

    DocValuesMultiRangeQuery.LongRange myrange =
        new DocValuesMultiRangeQuery.LongRange(1, 2) {
          @Override
          public String toString() {
            return lower + " " + upper;
          }
        };
    assertEquals("1 2", myrange.toString());
  }

  private static Set<Integer> docIds(TopDocs docs) {
    Set<Integer> ids = new TreeSet<>();
    for (var sd : docs.scoreDocs) {
      ids.add(sd.doc);
    }
    return ids;
  }

  private void assertSameResults(
      String nameA,
      TopDocs a,
      Query queryA,
      String nameB,
      TopDocs b,
      Query queryB,
      IndexReader reader)
      throws IOException {
    Set<Integer> idsA = docIds(a);
    Set<Integer> idsB = docIds(b);
    if (idsA.equals(idsB)) {
      return;
    }
    Set<Integer> onlyA = new TreeSet<>(idsA);
    onlyA.removeAll(idsB);
    Set<Integer> onlyB = new TreeSet<>(idsB);
    onlyB.removeAll(idsA);
    Set<Integer> allDiff = new TreeSet<>(onlyA);
    allDiff.addAll(onlyB);

    StringBuilder sb = new StringBuilder();
    sb.append(nameA)
        .append("(")
        .append(idsA.size())
        .append(") != ")
        .append(nameB)
        .append("(")
        .append(idsB.size())
        .append(")\n");
    sb.append("  only in ").append(nameA).append(": ").append(onlyA).append("\n");
    sb.append("  only in ").append(nameB).append(": ").append(onlyB).append("\n");
    sb.append("  ").append(nameA).append(" query: ").append(queryA).append("\n");
    sb.append("  ").append(nameB).append(" query: ").append(queryB).append("\n");

    List<LeafReaderContext> leaves = reader.leaves();
    for (int docId : allDiff) {
      LeafReaderContext ctx = leaves.get(ReaderUtil.subIndex(docId, leaves));
      int localDoc = docId - ctx.docBase;
      LeafReader leaf = ctx.reader();

      sb.append("  doc=")
          .append(docId)
          .append(" in ")
          .append(nameA)
          .append("=")
          .append(idsA.contains(docId))
          .append(", in ")
          .append(nameB)
          .append("=")
          .append(idsB.contains(docId))
          .append("\n");

      SortedSetDocValues docValDV = DocValues.getSortedSet(leaf, "docVal");
      if (docValDV.advanceExact(localDoc)) {
        sb.append("    docVal:");
        for (int i = 0; i < docValDV.docValueCount(); i++) {
          BytesRef term = docValDV.lookupOrd(docValDV.nextOrd());
          sb.append(" ").append(LongPoint.decodeDimension(term.bytes, term.offset));
        }
        sb.append("\n");
      }

      SortedNumericDocValues numValDV = DocValues.getSortedNumeric(leaf, "numVal");
      if (numValDV.advanceExact(localDoc)) {
        sb.append("    numVal:");
        for (int i = 0; i < numValDV.docValueCount(); i++) {
          sb.append(" ").append(numValDV.nextValue());
        }
        sb.append("\n");
      }
    }
    fail(sb.toString());
  }

  public void testMissingField() throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter iw = new RandomIndexWriter(random(), dir);
    iw.addDocument(new Document());
    IndexReader reader = iw.getReader();
    iw.close();
    IndexSearcher searcher = newSearcher(reader);
    for (Query query : List.of(mrSsDvQ("foo", 1, 2), mrSNumDvQ("foo", 1, 2))) {
      Weight w = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE, 1);
      assertNull(w.scorer(searcher.getIndexReader().leaves().getFirst()));
    }
    reader.close();
    dir.close();
  }

  public void testEdgeCases() throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter iw = new RandomIndexWriter(random(), dir);
    final Document doc1 = new Document();
    doc1.add(new SortedSetDocValuesField("foo", IntPoint.pack(1)));
    iw.addDocument(doc1);
    final Document doc2 = new Document();
    doc2.add(new SortedSetDocValuesField("foo", IntPoint.pack(10)));
    iw.addDocument(doc2);

    IndexReader reader = iw.getReader();
    iw.close();
    IndexSearcher searcher = newSearcher(reader);
    for (DocValuesMultiRangeQuery.SortedSetStabbingBuilder builder :
        List.of(
            mrSsDvBuilder("foo", 2, 3, 4, 5, -5, -2), mrSsDvBuilder("foo", 2, 3, 4, 5, 12, 15))) {
      assertEquals("no match", 0, searcher.search(builder.build(), 1).totalHits.value());
      BytesRef lower;
      BytesRef upper;
      builder.add(lower = IntPoint.pack(100), upper = IntPoint.pack(200));
      assertEquals("no match", 0, searcher.search(builder.build(), 1).totalHits.value());
      lower.bytes = IntPoint.pack(1).bytes;
      upper.bytes = IntPoint.pack(10).bytes;
      assertEquals(
          "updating bytes changes nothing",
          0,
          searcher.search(builder.build(), 1).totalHits.value());
      builder.add(lower, upper);
      assertEquals(
          "sanity check for potential match",
          2,
          searcher.search(builder.build(), 1).totalHits.value());
    }
    // hit by value as a range upper==lower
    TopDocs hit1 = searcher.search(mrSsDvQ("foo", 2, 3, 4, 5, -5, -2, 1, 1), 1);
    TopDocs hit10 = searcher.search(mrSsDvQ("foo", 2, 3, 4, 5, -5, -2, 10, 10), 1);
    assertEquals(1, hit1.totalHits.value());
    assertEquals(1, hit10.totalHits.value());
    assertNotEquals(hit1.scoreDocs[0].doc, hit10.scoreDocs[0].doc);
    reader.close();
    dir.close();
  }

  public void testNumericCases() throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter iw = new RandomIndexWriter(random(), dir);
    final Document doc1 = new Document();
    doc1.add(new SortedNumericDocValuesField("foo", 1L));
    iw.addDocument(doc1);
    final Document doc2 = new Document();
    doc2.add(new SortedNumericDocValuesField("foo", 10L));
    iw.addDocument(doc2);

    IndexReader reader = iw.getReader();
    iw.close();
    IndexSearcher searcher = newSearcher(reader);
    for (DocValuesMultiRangeQuery.SortedNumericStabbingBuilder builder :
        List.of(
            mrSNumDvBuilder("foo", 2, 3, 4, 5, -5, -2),
            mrSNumDvBuilder("foo", 2, 3, 4, 5, 12, 15))) {
      assertEquals("no match", 0, searcher.search(builder.build(), 1).totalHits.value());
      long lower;
      long upper;
      builder.add(lower = 100, 200);
      assertEquals("no match", 0, searcher.search(builder.build(), 1).totalHits.value());
      lower = 1;
      upper = 10;
      builder.add(lower, upper);
      Query query = builder.build();
      assertEquals(
          "sanity check for potential match " + query,
          2,
          searcher.search(query, 100).totalHits.value());
    }
    // hit by value as a range upper==lower
    TopDocs hit1 = searcher.search(mrSNumDvQ("foo", 2, 3, 4, 5, -5, -2, 1, 1), 1);
    TopDocs hit10 = searcher.search(mrSNumDvQ("foo", 2, 3, 4, 5, -5, -2, 10, 10), 1);
    assertEquals(1, hit1.totalHits.value());
    assertEquals(1, hit10.totalHits.value());
    assertNotEquals(hit1.scoreDocs[0].doc, hit10.scoreDocs[0].doc);
    reader.close();
    dir.close();
  }

  /** The skip-index approximation also returns docs without a value; they must not match. */
  public void testNumericSparseWithSkipIndex() throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter iw =
        new RandomIndexWriter(random(), dir, newIndexWriterConfig().setCodec(getCodec()));
    int numDocs = atLeast(500);
    int expected = 0;
    for (int i = 0; i < numDocs; i++) {
      Document doc = new Document();
      if (i % 3 == 0) {
        boolean match = false;
        for (int j = random().nextInt(1, 4); j > 0; j--) {
          long value = random().nextInt(100);
          match |= inNumericRanges(value);
          doc.add(SortedNumericDocValuesField.indexedField("foo", value));
        }
        if (match) {
          expected++;
        }
      }
      iw.addDocument(doc);
    }
    IndexReader reader = iw.getReader();
    iw.close();
    IndexSearcher searcher = newSearcher(reader);

    TopDocs hits = searcher.search(mrSNumDvQ("foo", 10, 20, 50, 60), numDocs);
    assertEquals(expected, hits.totalHits.value());
    List<LeafReaderContext> leaves = reader.leaves();
    for (var hit : hits.scoreDocs) {
      LeafReaderContext ctx = leaves.get(ReaderUtil.subIndex(hit.doc, leaves));
      SortedNumericDocValues values = DocValues.getSortedNumeric(ctx.reader(), "foo");
      assertTrue("hit without a value: " + hit.doc, values.advanceExact(hit.doc - ctx.docBase));
      boolean match = false;
      for (int i = 0; i < values.docValueCount(); i++) {
        match |= inNumericRanges(values.nextValue());
      }
      assertTrue("hit without a matching value: " + hit.doc, match);
    }
    reader.close();
    dir.close();
  }

  private static boolean inNumericRanges(long value) {
    return (value >= 10 && value <= 20) || (value >= 50 && value <= 60);
  }
}
