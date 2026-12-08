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
package org.apache.lucene.codecs.lucene90;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.function.LongFunction;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.SortedSetSortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.BaseDocValuesFormatTestCase;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;

/** Tests Lucene90DocValuesFormat with custom skipper interval size */
public class TestLucene90DocValuesFormatVariableSkipInterval extends BaseDocValuesFormatTestCase {

  @Override
  protected Codec getCodec() {
    // small interval size to test with many intervals
    return TestUtil.alwaysDocValuesFormat(new Lucene90DocValuesFormat(random().nextInt(4, 16)));
  }

  public void testSkipIndexIntervalSize() {
    IllegalArgumentException ex =
        expectThrows(
            IllegalArgumentException.class,
            () -> new Lucene90DocValuesFormat(random().nextInt(Integer.MIN_VALUE, 2)));
    assertTrue(ex.getMessage().contains("skipIndexIntervalSize must be > 1"));
  }

  public void testSkipperAllEqualValue() throws IOException {
    final IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec());
    try (Directory directory = newDirectory();
        RandomIndexWriter writer = new RandomIndexWriter(random(), directory, config)) {
      final int numDocs = atLeast(100);
      for (int i = 0; i < numDocs; i++) {
        final Document doc = new Document();
        doc.add(NumericDocValuesField.indexedField("dv", 0L));
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
      try (IndexReader reader = writer.getReader()) {
        assertEquals(1, reader.leaves().size());
        final DocValuesSkipper skipper = reader.leaves().get(0).reader().getDocValuesSkipper("dv");
        assertNotNull(skipper);
        skipper.advance(0);
        assertEquals(0L, skipper.minValue(0));
        assertEquals(0L, skipper.maxValue(0));
        assertEquals(numDocs, skipper.docCount(0));
        skipper.advance(skipper.maxDocID(0) + 1);
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, skipper.minDocID(0));
      }
    }
  }

  // break on different value
  public void testSkipperFewValuesSorted() throws IOException {
    final IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec());
    boolean reverse = random().nextBoolean();
    config.setIndexSort(new Sort(new SortField("dv", SortField.Type.LONG, reverse)));
    try (Directory directory = newDirectory();
        RandomIndexWriter writer = new RandomIndexWriter(random(), directory, config)) {
      final int intervals = random().nextInt(2, 10);
      final int[] numDocs = new int[intervals];
      for (int i = 0; i < intervals; i++) {
        numDocs[i] = random().nextInt(10) + 16;
        for (int j = 0; j < numDocs[i]; j++) {
          final Document doc = new Document();
          doc.add(NumericDocValuesField.indexedField("dv", i));
          writer.addDocument(doc);
        }
      }
      writer.forceMerge(1);
      try (IndexReader reader = writer.getReader()) {
        assertEquals(1, reader.leaves().size());
        final DocValuesSkipper skipper = reader.leaves().get(0).reader().getDocValuesSkipper("dv");
        assertNotNull(skipper);
        assertEquals(Arrays.stream(numDocs).sum(), skipper.docCount());
        skipper.advance(0);
        if (reverse) {
          for (int i = intervals - 1; i >= 0; i--) {
            assertEquals(i, skipper.minValue(0));
            assertEquals(i, skipper.maxValue(0));
            assertEquals(numDocs[i], skipper.docCount(0));
            skipper.advance(skipper.maxDocID(0) + 1);
          }
        } else {
          for (int i = 0; i < intervals; i++) {
            assertEquals(i, skipper.minValue(0));
            assertEquals(i, skipper.maxValue(0));
            assertEquals(numDocs[i], skipper.docCount(0));
            skipper.advance(skipper.maxDocID(0) + 1);
          }
        }
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, skipper.minDocID(0));
      }
    }
  }

  public void testNumericValuesFromSkipper() throws IOException {
    doTestValuesFromSkipper(
        new SortField("dv", SortField.Type.LONG),
        v -> NumericDocValuesField.indexedField("dv", v),
        leaf -> {
          NumericDocValues values = leaf.getNumericDocValues("dv");
          assertEquals("SkipperNumericDocValues", values.getClass().getSimpleName());
          return DocValues.singleton(values);
        });
  }

  public void testSortedNumericValuesFromSkipper() throws IOException {
    doTestValuesFromSkipper(
        new SortedNumericSortField("dv", SortField.Type.LONG),
        v -> SortedNumericDocValuesField.indexedField("dv", v),
        leaf -> leaf.getSortedNumericDocValues("dv"));
  }

  public void testSortedValuesFromSkipper() throws IOException {
    doTestValuesFromSkipper(
        new SortField("dv", SortField.Type.STRING),
        v -> SortedDocValuesField.indexedField("dv", toBytes(v)),
        leaf -> ordsAsValues(DocValues.singleton(leaf.getSortedDocValues("dv"))));
  }

  public void testSortedSetValuesFromSkipper() throws IOException {
    doTestValuesFromSkipper(
        new SortedSetSortField("dv", false),
        v -> SortedSetDocValuesField.indexedField("dv", toBytes(v)),
        leaf -> ordsAsValues(leaf.getSortedSetDocValues("dv")));
  }

  private static BytesRef toBytes(long v) {
    return new BytesRef(String.format(Locale.ROOT, "%05d", v));
  }

  /** Exposes ordinals as values, which match the indexed values since they are dense from 0. */
  private static SortedNumericDocValues ordsAsValues(SortedSetDocValues sortedSet)
      throws IOException {
    SortedDocValues sorted = DocValues.unwrapSingleton(sortedSet);
    assertNotNull(sorted);
    return DocValues.singleton(
        new NumericDocValues() {
          @Override
          public long longValue() throws IOException {
            return sorted.ordValue();
          }

          @Override
          public boolean advanceExact(int target) throws IOException {
            return sorted.advanceExact(target);
          }

          @Override
          public int docID() {
            return sorted.docID();
          }

          @Override
          public int nextDoc() throws IOException {
            return sorted.nextDoc();
          }

          @Override
          public int advance(int target) throws IOException {
            return sorted.advance(target);
          }

          @Override
          public long cost() {
            return sorted.cost();
          }

          @Override
          public void rangeIntoBitSet(
              int fromDoc, int toDoc, long minValue, long maxValue, FixedBitSet bitSet, int offset)
              throws IOException {
            sorted.ordinalRangeIntoBitSet(fromDoc, toDoc, minValue, maxValue, bitSet, offset);
          }
        });
  }

  private interface ValuesSupplier {
    SortedNumericDocValues get(LeafReader leaf) throws IOException;
  }

  /**
   * Indexes runs of equal values that are longer than the skip index interval, in index sort order
   * so that every skip index interval holds a single value.
   */
  private void doTestValuesFromSkipper(
      SortField sortField, LongFunction<Field> fieldFactory, ValuesSupplier valuesSupplier)
      throws IOException {
    final IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec());
    config.setIndexSort(new Sort(sortField));
    try (Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, config)) {
      final int numValues = random().nextInt(2, 20);
      final List<Long> docValues = new ArrayList<>();
      for (int i = 0; i < numValues; i++) {
        final int runLength = random().nextInt(16, 200);
        for (int j = 0; j < runLength; j++) {
          docValues.add((long) i);
        }
      }
      Collections.shuffle(docValues, random());
      for (long v : docValues) {
        final Document doc = new Document();
        doc.add(fieldFactory.apply(v));
        writer.addDocument(doc);
        if (random().nextInt(100) == 0) {
          writer.commit();
        }
      }
      writer.forceMerge(1);
      Collections.sort(docValues);
      final int maxDoc = docValues.size();
      try (IndexReader reader = DirectoryReader.open(writer)) {
        final LeafReader leaf = getOnlyLeafReader(reader);

        // sequential iteration
        SortedNumericDocValues values = valuesSupplier.get(leaf);
        for (int doc = 0; doc < maxDoc; doc++) {
          assertEquals(doc, values.nextDoc());
          assertEquals(1, values.docValueCount());
          assertEquals(docValues.get(doc).longValue(), values.nextValue());
        }
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, values.nextDoc());

        // random forward jumps
        values = valuesSupplier.get(leaf);
        for (int doc = random().nextInt(50); doc < maxDoc; doc += 1 + random().nextInt(100)) {
          assertTrue(values.advanceExact(doc));
          assertEquals(docValues.get(doc).longValue(), values.nextValue());
        }

        // bulk retrieval
        NumericDocValues singleton = DocValues.unwrapSingleton(valuesSupplier.get(leaf));
        assertNotNull(singleton);
        final int[] docs = new int[maxDoc];
        final boolean contiguous = random().nextBoolean();
        int size = 0;
        for (int doc = 0; doc < maxDoc; doc++) {
          if (contiguous || random().nextBoolean()) {
            docs[size++] = doc;
          }
        }
        final long[] bulk = new long[size];
        singleton.longValues(size, docs, bulk, -1);
        for (int i = 0; i < size; i++) {
          assertEquals(docValues.get(docs[i]).longValue(), bulk[i]);
        }

        // range evaluation
        singleton = DocValues.unwrapSingleton(valuesSupplier.get(leaf));
        final long min = random().nextInt(numValues);
        final long max = min + random().nextInt(numValues);
        final int from = random().nextInt(maxDoc);
        final int to = from + random().nextInt(maxDoc - from + 1);
        final FixedBitSet bitSet = new FixedBitSet(maxDoc);
        singleton.rangeIntoBitSet(from, to, min, max, bitSet, 0);
        for (int doc = 0; doc < maxDoc; doc++) {
          final long v = docValues.get(doc);
          assertEquals(
              "doc=" + doc, doc >= from && doc < to && v >= min && v <= max, bitSet.get(doc));
        }
      }
    }
  }

  public void testValuesNotFromSkipperWhenIntervalHoldsMultipleValues() throws IOException {
    final IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec());
    try (Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, config)) {
      final int numDocs = atLeast(100);
      for (int i = 0; i < numDocs; i++) {
        final Document doc = new Document();
        doc.add(NumericDocValuesField.indexedField("dv", i));
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
      try (IndexReader reader = DirectoryReader.open(writer)) {
        final NumericDocValues values = getOnlyLeafReader(reader).getNumericDocValues("dv");
        assertNotEquals("SkipperNumericDocValues", values.getClass().getSimpleName());
        for (int i = 0; i < numDocs; i++) {
          assertEquals(i, values.nextDoc());
          assertEquals(i, values.longValue());
        }
      }
    }
  }

  // break on empty doc values
  public void testSkipperAllEqualValueWithGaps() throws IOException {
    final IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec());
    config.setIndexSort(new Sort(new SortField("sort", SortField.Type.LONG, false)));
    try (Directory directory = newDirectory();
        RandomIndexWriter writer = new RandomIndexWriter(random(), directory, config)) {
      final int gaps = random().nextInt(2, 10);
      final int[] numDocs = new int[gaps];
      long totaldocs = 0;
      for (int i = 0; i < gaps; i++) {
        numDocs[i] = random().nextInt(10) + 16;
        for (int j = 0; j < numDocs[i]; j++) {
          final Document doc = new Document();
          doc.add(new NumericDocValuesField("sort", totaldocs++));
          doc.add(SortedNumericDocValuesField.indexedField("dv", 0L));
          writer.addDocument(doc);
        }
        // add doc with empty "dv"
        final Document doc = new Document();
        doc.add(new NumericDocValuesField("sort", totaldocs++));
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
      try (IndexReader reader = writer.getReader()) {
        assertEquals(1, reader.leaves().size());
        final DocValuesSkipper skipper = reader.leaves().get(0).reader().getDocValuesSkipper("dv");
        assertNotNull(skipper);
        assertEquals(Arrays.stream(numDocs).sum(), skipper.docCount());
        skipper.advance(0);
        for (int i = 0; i < gaps; i++) {
          assertEquals(0L, skipper.minValue(0));
          assertEquals(0L, skipper.maxValue(0));
          assertEquals(numDocs[i], skipper.docCount(0));
          skipper.advance(skipper.maxDocID(0) + 1);
        }
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, skipper.minDocID(0));
      }
    }
  }

  // break on multi-values
  public void testSkipperAllEqualValueWithMultiValues() throws IOException {
    final IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec());
    config.setIndexSort(new Sort(new SortField("sort", SortField.Type.LONG, false)));
    try (Directory directory = newDirectory();
        RandomIndexWriter writer = new RandomIndexWriter(random(), directory, config)) {
      final int gaps = random().nextInt(2, 10);
      final int[] numDocs = new int[gaps];
      long totaldocs = 0;
      for (int i = 0; i < gaps; i++) {
        int docs = random().nextInt(10) + 16;
        numDocs[i] += docs;
        for (int j = 0; j < docs; j++) {
          final Document doc = new Document();
          doc.add(new NumericDocValuesField("sort", totaldocs++));
          doc.add(SortedNumericDocValuesField.indexedField("dv", 0L));
          writer.addDocument(doc);
        }
        if (i != gaps - 1) {
          // add doc with mutivalues
          final Document doc = new Document();
          doc.add(new NumericDocValuesField("sort", totaldocs++));
          doc.add(SortedNumericDocValuesField.indexedField("dv", 0L));
          doc.add(SortedNumericDocValuesField.indexedField("dv", 0L));
          writer.addDocument(doc);
          numDocs[i + 1] = 1;
        }
      }
      writer.forceMerge(1);
      try (IndexReader reader = writer.getReader()) {
        assertEquals(1, reader.leaves().size());
        final DocValuesSkipper skipper = reader.leaves().get(0).reader().getDocValuesSkipper("dv");
        assertNotNull(skipper);
        assertEquals(Arrays.stream(numDocs).sum(), skipper.docCount());
        skipper.advance(0);
        for (int i = 0; i < gaps; i++) {
          assertEquals(0L, skipper.minValue(0));
          assertEquals(0L, skipper.maxValue(0));
          assertEquals(numDocs[i], skipper.docCount(0));
          skipper.advance(skipper.maxDocID(0) + 1);
        }
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, skipper.minDocID(0));
      }
    }
  }
}
