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
package org.apache.lucene.util;

import java.io.IOException;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSet;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;

public class TestDocIdSetBuilder extends LuceneTestCase {

  public void testEmpty() throws IOException {
    assertEquals(null, new DocIdSetBuilder(1 + random().nextInt(1000)).build());
  }

  private void assertEquals(DocIdSet d1, DocIdSet d2) throws IOException {
    if (d1 == null) {
      if (d2 != null) {
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, d2.iterator().nextDoc());
      }
    } else if (d2 == null) {
      assertEquals(DocIdSetIterator.NO_MORE_DOCS, d1.iterator().nextDoc());
    } else {
      DocIdSetIterator i1 = d1.iterator();
      DocIdSetIterator i2 = d2.iterator();
      for (int doc = i1.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = i1.nextDoc()) {
        assertEquals(doc, i2.nextDoc());
      }
      assertEquals(DocIdSetIterator.NO_MORE_DOCS, i2.nextDoc());
    }
  }

  public void testSparse() throws IOException {
    final int maxDoc = 1000000 + random().nextInt(1000000);
    DocIdSetBuilder builder = new DocIdSetBuilder(maxDoc);
    final int numIterators = 1 + random().nextInt(10);
    final FixedBitSet ref = new FixedBitSet(maxDoc);
    for (int i = 0; i < numIterators; ++i) {
      final int baseInc = 200000 + random().nextInt(10000);
      RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
      for (int doc = random().nextInt(100);
          doc < maxDoc;
          doc += baseInc + random().nextInt(10000)) {
        b.add(doc);
        ref.set(doc);
      }
      builder.add(b.build().iterator());
    }
    DocIdSet result = builder.build();
    assertTrue(result instanceof IntArrayDocIdSet);
    assertEquals(new BitDocIdSet(ref), result);
  }

  /** Doc IDs that are clustered in a small range of the doc ID space, in random order. */
  public void testSparseClustered() throws IOException {
    for (int iter = 0; iter < 10; ++iter) {
      final int maxDoc = TestUtil.nextInt(random(), 1 << 16, 1 << 26);
      // sometimes cross a boundary where a high byte of doc IDs changes
      final int rangeStart =
          random().nextBoolean()
              ? random().nextInt(maxDoc)
              : Math.max(0, (1 << TestUtil.nextInt(random(), 8, 25)) - random().nextInt(300));
      final int rangeLength =
          Math.min(
              maxDoc - rangeStart,
              1 << TestUtil.nextInt(random(), 0, random().nextBoolean() ? 9 : 20));
      if (rangeStart >= maxDoc) {
        continue;
      }
      final boolean multiValued = random().nextBoolean();
      // few enough doc IDs that the builder does not upgrade to a bit set, even with duplicates
      final int numDocs = Math.min((maxDoc >>> 7) / 4, TestUtil.nextInt(random(), 1, 3000));
      DocIdSetBuilder builder =
          multiValued ? new DocIdSetBuilder(maxDoc) : new DocIdSetBuilder(maxDoc, numDocs, numDocs);
      final FixedBitSet ref = new FixedBitSet(maxDoc);
      int numAdded = 0;
      while (numAdded < numDocs) {
        int batchSize = TestUtil.nextInt(random(), 1, numDocs - numAdded);
        DocIdSetBuilder.BulkAdder adder = builder.grow(batchSize);
        for (int i = 0; i < batchSize; ++i) {
          int doc = rangeStart + random().nextInt(rangeLength);
          if (multiValued == false && ref.get(doc)) {
            // no duplicates allowed, take the next free doc ID
            doc = ref.nextClearBit(rangeStart);
            if (doc >= rangeStart + rangeLength) {
              break;
            }
          }
          adder.add(doc);
          ref.set(doc);
        }
        numAdded += batchSize;
      }
      DocIdSet result = builder.build();
      assertTrue(result instanceof IntArrayDocIdSet);
      assertEquals(new BitDocIdSet(ref), result);
    }
  }

  public void testDense() throws IOException {
    final int maxDoc = 1000000 + random().nextInt(1000000);
    DocIdSetBuilder builder = new DocIdSetBuilder(maxDoc);
    final int numIterators = 1 + random().nextInt(10);
    final FixedBitSet ref = new FixedBitSet(maxDoc);
    for (int i = 0; i < numIterators; ++i) {
      RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
      for (int doc = random().nextInt(1000); doc < maxDoc; doc += 1 + random().nextInt(100)) {
        b.add(doc);
        ref.set(doc);
      }
      builder.add(b.build().iterator());
    }
    DocIdSet result = builder.build();
    assertTrue(result instanceof BitDocIdSet);
    assertEquals(new BitDocIdSet(ref), result);
  }

  public void testExpectMoreUpgradesToBitSet() throws IOException {
    final int maxDoc = 1 << 14;
    DocIdSetBuilder builder = new DocIdSetBuilder(maxDoc);
    builder.grow(1).add(7);

    builder.expectMore((maxDoc >>> 7) + 1L);
    builder.grow(1).add(11);

    DocIdSet result = builder.build();
    assertTrue(result instanceof BitDocIdSet);
    DocIdSetIterator iterator = result.iterator();
    assertEquals(7, iterator.nextDoc());
    assertEquals(11, iterator.nextDoc());
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, iterator.nextDoc());
    assertEquals(2, iterator.cost());
  }

  public void testRandom() throws IOException {
    final int maxDoc =
        TEST_NIGHTLY
            ? TestUtil.nextInt(random(), 1, 10000000)
            : TestUtil.nextInt(random(), 1, 100000);
    for (int i = 1; i < maxDoc / 2; i <<= 1) {
      final int numDocs = TestUtil.nextInt(random(), 1, i);
      final FixedBitSet docs = new FixedBitSet(maxDoc);
      int c = 0;
      while (c < numDocs) {
        final int d = random().nextInt(maxDoc);
        if (docs.get(d) == false) {
          docs.set(d);
          c += 1;
        }
      }

      final int[] array = new int[numDocs + random().nextInt(100)];
      DocIdSetIterator it = new BitSetIterator(docs, 0L);
      int j = 0;
      for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
        array[j++] = doc;
      }
      assertEquals(numDocs, j);

      // add some duplicates
      while (j < array.length) {
        array[j++] = array[random().nextInt(numDocs)];
      }

      // shuffle
      for (j = array.length - 1; j >= 1; --j) {
        final int k = random().nextInt(j);
        int tmp = array[j];
        array[j] = array[k];
        array[k] = tmp;
      }

      // add docs out of order
      DocIdSetBuilder builder = new DocIdSetBuilder(maxDoc);
      for (j = 0; j < array.length; ) {
        final int l = TestUtil.nextInt(random(), 1, array.length - j);
        DocIdSetBuilder.BulkAdder adder = null;
        if (usually()) {
          for (int k = 0, budget = 0; k < l; ++k) {
            if (budget == 0 || rarely()) {
              budget = TestUtil.nextInt(random(), 1, l - k + 5);
              adder = builder.grow(budget);
            }
            adder.add(array[j++]);
            budget--;
          }
        } else {
          IntsRef intsRef = new IntsRef(array, j, l);
          adder = builder.grow(l);
          adder.add(intsRef);
          j += l;
        }
      }

      final DocIdSet expected = new BitDocIdSet(docs);
      final DocIdSet actual = builder.build();
      assertEquals(expected, actual);
    }
  }

  public void testMisleadingDISICost() throws IOException {
    final int maxDoc = TestUtil.nextInt(random(), 1000, 10000);
    DocIdSetBuilder builder = new DocIdSetBuilder(maxDoc);
    FixedBitSet expected = new FixedBitSet(maxDoc);

    for (int i = 0; i < 10; ++i) {
      final FixedBitSet docs = new FixedBitSet(maxDoc);
      final int numDocs = random().nextInt(maxDoc / 1000);
      for (int j = 0; j < numDocs; ++j) {
        docs.set(random().nextInt(maxDoc));
      }
      expected.or(docs);
      // We provide a cost of 0 here to make sure the builder can deal with wrong costs
      builder.add(new BitSetIterator(docs, 0L));
    }

    assertEquals(new BitDocIdSet(expected), builder.build());
  }

  public void testEmptyPoints() throws IOException {
    PointValues values = new DummyPointValues(0, 0);
    DocIdSetBuilder builder = new DocIdSetBuilder(1, values);
    assertEquals(1d, builder.numValuesPerDoc, 0d);
  }

  public void testLeverageStats() throws IOException {
    // single-valued points
    PointValues values = new DummyPointValues(42, 42);
    DocIdSetBuilder builder = new DocIdSetBuilder(100, values);
    assertEquals(1d, builder.numValuesPerDoc, 0d);
    assertFalse(builder.multivalued);
    DocIdSetBuilder.BulkAdder adder = builder.grow(2);
    adder.add(5);
    adder.add(7);
    DocIdSet set = builder.build();
    assertTrue(set instanceof BitDocIdSet);
    assertEquals(2, set.iterator().cost());

    // multi-valued points
    values = new DummyPointValues(42, 63);
    builder = new DocIdSetBuilder(100, values);
    assertEquals(1.5, builder.numValuesPerDoc, 0d);
    assertTrue(builder.multivalued);
    adder = builder.grow(2);
    adder.add(5);
    adder.add(7);
    set = builder.build();
    assertTrue(set instanceof BitDocIdSet);
    assertEquals(1, set.iterator().cost()); // it thinks the same doc was added twice

    // incomplete stats
    values = new DummyPointValues(42, -1);
    builder = new DocIdSetBuilder(100, values);
    assertEquals(1d, builder.numValuesPerDoc, 0d);
    assertTrue(builder.multivalued);

    values = new DummyPointValues(-1, 84);
    builder = new DocIdSetBuilder(100, values);
    assertEquals(1d, builder.numValuesPerDoc, 0d);
    assertTrue(builder.multivalued);

    // single-valued terms
    Terms terms = new DummyTerms(42, 42);
    builder = new DocIdSetBuilder(100, terms);
    assertEquals(1d, builder.numValuesPerDoc, 0d);
    assertFalse(builder.multivalued);
    adder = builder.grow(2);
    adder.add(5);
    adder.add(7);
    set = builder.build();
    assertTrue(set instanceof BitDocIdSet);
    assertEquals(2, set.iterator().cost());

    // multi-valued terms
    terms = new DummyTerms(42, 63);
    builder = new DocIdSetBuilder(100, terms);
    assertEquals(1.5, builder.numValuesPerDoc, 0d);
    assertTrue(builder.multivalued);
    adder = builder.grow(2);
    adder.add(5);
    adder.add(7);
    set = builder.build();
    assertTrue(set instanceof BitDocIdSet);
    assertEquals(1, set.iterator().cost()); // it thinks the same doc was added twice

    // incomplete stats
    terms = new DummyTerms(42, -1);
    builder = new DocIdSetBuilder(100, terms);
    assertEquals(1d, builder.numValuesPerDoc, 0d);
    assertTrue(builder.multivalued);

    terms = new DummyTerms(-1, 84);
    builder = new DocIdSetBuilder(100, terms);
    assertEquals(1d, builder.numValuesPerDoc, 0d);
    assertTrue(builder.multivalued);
  }

  public void testCostIsCorrectAfterBitsetUpgrade() throws IOException {
    final int maxDoc = 1000000;
    DocIdSetBuilder builder = new DocIdSetBuilder(maxDoc);
    // 1000000 >> 6 is greater than DocIdSetBuilder.threshold which is 1000000 >> 7
    for (int i = 0; i < 1000000 >> 6; ++i) {
      builder.add(DocIdSetIterator.range(i, i + 1));
    }
    DocIdSet result = builder.build();
    assertTrue(result instanceof BitDocIdSet);
    assertEquals(1000000 >> 6, result.iterator().cost());
  }

  private static class DummyTerms extends Terms {

    private final int docCount;
    private final long numValues;

    DummyTerms(int docCount, long numValues) {
      this.docCount = docCount;
      this.numValues = numValues;
    }

    @Override
    public TermsEnum iterator() throws IOException {
      throw new UnsupportedOperationException();
    }

    @Override
    public long size() throws IOException {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getSumTotalTermFreq() {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getSumDocFreq() {
      return numValues;
    }

    @Override
    public int getDocCount() {
      return docCount;
    }

    @Override
    public boolean hasFreqs() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean hasOffsets() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean hasPositions() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean hasPayloads() {
      throw new UnsupportedOperationException();
    }
  }

  private static class DummyPointValues extends PointValues {

    private final int docCount;
    private final long numPoints;

    DummyPointValues(int docCount, long numPoints) {
      this.docCount = docCount;
      this.numPoints = numPoints;
    }

    @Override
    public PointTree getPointTree() {
      throw new UnsupportedOperationException();
    }

    @Override
    public byte[] getMinPackedValue() {
      throw new UnsupportedOperationException();
    }

    @Override
    public byte[] getMaxPackedValue() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getNumDimensions() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getNumIndexDimensions() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getBytesPerDimension() {
      throw new UnsupportedOperationException();
    }

    @Override
    public long size() {
      return numPoints;
    }

    @Override
    public int getDocCount() {
      return docCount;
    }
  }

  public void testAddFixedBitSetWindowsAndSingleDocs() throws IOException {
    int iters = atLeast(50);
    for (int iter = 0; iter < iters; ++iter) {
      int maxDoc = TestUtil.nextInt(random(), 1, 20_000);
      double sparseDensity = 0.001;
      double density = random().nextBoolean() ? sparseDensity : random().nextDouble();
      DocIdSetBuilder builder = new DocIdSetBuilder(maxDoc);
      FixedBitSet expected = new FixedBitSet(maxDoc);

      int doc = 0;
      while (doc < maxDoc) {
        boolean addSingleDoc = random().nextInt(4) == 0;
        if (addSingleDoc) {
          if (random().nextDouble() < density) {
            builder.grow(1).add(doc);
            expected.set(doc);
          }
          doc++;
        } else {
          int windowLength = TestUtil.nextInt(random(), 1, 5000);
          FixedBitSet window = new FixedBitSet(windowLength);
          for (int i = 0; i < windowLength && doc + i < maxDoc; ++i) {
            if (random().nextDouble() < density) {
              window.set(i);
              expected.set(doc + i);
            }
          }
          builder.grow(window.cardinality()).add(window, doc);
          doc += windowLength;
        }
      }

      FixedBitSet actual = new FixedBitSet(maxDoc);
      actual.or(builder.build().iterator());
      assertEquals(expected, actual);
    }
  }

  public void testAddEmptyFixedBitSet() throws IOException {
    DocIdSetBuilder builder = new DocIdSetBuilder(1000);
    builder.grow(0).add(new FixedBitSet(100), 10);

    DocIdSetIterator it = builder.build().iterator();

    assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.nextDoc());
  }

  public void testAddRangesFixedBitSetWindowsAndSingleDocs() throws IOException {
    int iters = atLeast(50);
    for (int iter = 0; iter < iters; ++iter) {
      int maxDoc = TestUtil.nextInt(random(), 1, 50_000);
      DocIdSetBuilder builder = new DocIdSetBuilder(maxDoc);
      FixedBitSet expected = new FixedBitSet(maxDoc);
      int shortRangeLength = 20;
      int maxRangeLength = random().nextBoolean() ? shortRangeLength : maxDoc;

      int doc = 0;
      while (doc < maxDoc) {
        int length = Math.min(maxDoc - doc, TestUtil.nextInt(random(), 1, maxRangeLength));
        switch (random().nextInt(3)) {
          case 0 -> {
            builder.grow(length).addRange(doc, doc + length);
            expected.set(doc, doc + length);
          }
          case 1 -> {
            FixedBitSet window = new FixedBitSet(length);
            for (int i = 0; i < length; ++i) {
              if (random().nextBoolean()) {
                window.set(i);
                expected.set(doc + i);
              }
            }
            builder.grow(window.cardinality()).add(window, doc);
          }
          default -> {
            builder.grow(1).add(doc);
            expected.set(doc);
          }
        }
        int gap = random().nextInt(3) == 0 ? random().nextInt(100) : 0;
        doc += length + gap;
      }

      FixedBitSet actual = new FixedBitSet(maxDoc);
      actual.or(builder.build().iterator());
      assertEquals(expected, actual);
    }
  }
}
