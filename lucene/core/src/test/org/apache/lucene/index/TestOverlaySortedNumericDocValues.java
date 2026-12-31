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
package org.apache.lucene.index;

import static org.apache.lucene.search.DocIdSetIterator.NO_MORE_DOCS;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSelector;
import org.apache.lucene.tests.index.AssertingLeafReader.AssertingSortedNumericDocValues;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;

public class TestOverlaySortedNumericDocValues extends LuceneTestCase {

  private static final int MAX_DOC = 10;

  /** Position of an array-backed layer over ascending docs. */
  private static final class DocCursor {
    private final int[] docs;
    int index; // index of the first doc >= docID
    int docID = -1;

    DocCursor(int[] docs) {
      this.docs = docs;
    }

    int advance(int target) {
      seek(target);
      docID = index < docs.length ? docs[index] : NO_MORE_DOCS;
      return docID;
    }

    boolean advanceExact(int target) {
      seek(target);
      docID = target;
      return index < docs.length && docs[index] == target;
    }

    private void seek(int target) {
      while (index < docs.length && docs[index] < target) {
        index++;
      }
    }
  }

  /**
   * Array-backed multi-valued layer. Like a codec's doc values, a doc's value cursor is restarted
   * only by positioning the iterator. Wrapped with asserts, which fail on a value read past the
   * doc's value count and on calls that break the iterator contract.
   */
  private static SortedNumericDocValues multiValued(int[] docs, long[][] values) {
    DocCursor cursor = new DocCursor(docs);
    SortedNumericDocValues layer =
        new SortedNumericDocValues() {
          int valueUpto;

          @Override
          public int docID() {
            return cursor.docID;
          }

          @Override
          public int nextDoc() {
            return advance(cursor.docID + 1);
          }

          @Override
          public int advance(int target) {
            valueUpto = 0;
            return cursor.advance(target);
          }

          @Override
          public boolean advanceExact(int target) {
            valueUpto = 0;
            return cursor.advanceExact(target);
          }

          @Override
          public int docValueCount() {
            return values[cursor.index].length;
          }

          @Override
          public long nextValue() {
            return values[cursor.index][valueUpto++];
          }

          @Override
          public long cost() {
            return docs.length;
          }
        };
    return AssertingSortedNumericDocValues.create(layer, MAX_DOC);
  }

  /**
   * Single-valued layer, the shape of an update delta: a numeric column wrapped with {@link
   * DocValues#singleton}, with asserts.
   */
  private static SortedNumericDocValues singleValued(int[] docs, long[] values) {
    DocCursor cursor = new DocCursor(docs);
    NumericDocValues numeric =
        new NumericDocValues() {
          @Override
          public long longValue() {
            return values[cursor.index];
          }

          @Override
          public int docID() {
            return cursor.docID;
          }

          @Override
          public int nextDoc() {
            return advance(cursor.docID + 1);
          }

          @Override
          public int advance(int target) {
            return cursor.advance(target);
          }

          @Override
          public boolean advanceExact(int target) {
            return cursor.advanceExact(target);
          }

          @Override
          public long cost() {
            return docs.length;
          }
        };
    return AssertingSortedNumericDocValues.create(DocValues.singleton(numeric), MAX_DOC);
  }

  /**
   * A multi-valued base on every doc with a single-valued update delta on docs 2 and 5. See {@link
   * #expected} for its values.
   */
  private static SortedNumericDocValues overlay() {
    int[] docs = new int[MAX_DOC];
    long[][] values = new long[MAX_DOC][];
    for (int d = 0; d < MAX_DOC; d++) {
      docs[d] = d;
      values[d] = new long[] {100 + d, 200 + d, 300 + d};
    }
    SortedNumericDocValues base = multiValued(docs, values);
    SortedNumericDocValues delta = singleValued(new int[] {2, 5}, new long[] {7, 9});
    return new OverlaySortedNumericDocValues(new SortedNumericDocValues[] {delta, base});
  }

  /** Values of {@link #overlay()} on the given doc. */
  private static long[] expected(int doc) {
    return switch (doc) {
      case 2 -> new long[] {7};
      case 5 -> new long[] {9};
      default -> new long[] {100 + doc, 200 + doc, 300 + doc};
    };
  }

  private static long[] readValues(SortedNumericDocValues dv, int count) throws IOException {
    long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      values[i] = dv.nextValue();
    }
    return values;
  }

  /** Checks that the current doc has exactly the expected values. */
  private static void assertValues(SortedNumericDocValues dv, long... expected) throws IOException {
    assertEquals("doc " + dv.docID(), expected.length, dv.docValueCount());
    assertArrayEquals("doc " + dv.docID(), expected, readValues(dv, expected.length));
  }

  /** Checks that advanceExact finds the doc and that the doc has exactly the expected values. */
  private static void assertAdvanceExact(SortedNumericDocValues dv, int doc, long... expected)
      throws IOException {
    assertTrue("doc " + doc, dv.advanceExact(doc));
    assertValues(dv, expected);
  }

  public void testNextDoc() throws IOException {
    SortedNumericDocValues overlay = overlay();
    List<Integer> seen = new ArrayList<>();
    for (int doc = overlay.nextDoc(); doc != NO_MORE_DOCS; doc = overlay.nextDoc()) {
      seen.add(doc);
      assertValues(overlay, expected(doc));
    }
    assertEquals(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9), seen);
  }

  /**
   * advanceExact on the current doc reads its values again, whether the base layer (multi-valued)
   * or the update delta (docs 2 and 5) supplies them.
   */
  public void testAdvanceExactSameDoc() throws IOException {
    SortedNumericDocValues overlay = overlay();
    for (int doc = 0; doc < MAX_DOC; doc++) {
      for (int pass = 0; pass < 3; pass++) {
        assertAdvanceExact(overlay, doc, expected(doc));
      }
    }
  }

  /** Restarting must work whether none, some or all of the values were read before. */
  public void testAdvanceExactSameDocAfterPartialRead() throws IOException {
    for (int doc : new int[] {4, 5}) { // the base's doc and the delta's doc
      for (int consumed = 0; consumed <= expected(doc).length; consumed++) {
        SortedNumericDocValues overlay = overlay();
        assertTrue(overlay.advanceExact(doc));
        assertArrayEquals(Arrays.copyOf(expected(doc), consumed), readValues(overlay, consumed));
        assertAdvanceExact(overlay, doc, expected(doc));
      }
    }
  }

  /** advanceExact on the doc that nextDoc or advance landed on reads its values again. */
  public void testAdvanceExactSameDocInterleavedWithIteration() throws IOException {
    SortedNumericDocValues overlay = overlay();
    assertEquals(0, overlay.nextDoc());
    assertValues(overlay, expected(0));
    assertAdvanceExact(overlay, 0, expected(0));

    // iteration continues normally after a layer was re-positioned on the current doc
    assertEquals(1, overlay.nextDoc());
    assertValues(overlay, expected(1));

    assertEquals(4, overlay.advance(4));
    readValues(overlay, 2);
    assertAdvanceExact(overlay, 4, expected(4));

    assertEquals(5, overlay.nextDoc()); // the delta's doc
    assertValues(overlay, expected(5));
    assertAdvanceExact(overlay, 5, expected(5));

    assertEquals(9, overlay.advance(9));
    assertValues(overlay, expected(9));
    assertAdvanceExact(overlay, 9, expected(9));
    assertEquals(NO_MORE_DOCS, overlay.nextDoc());
  }

  /** Sparse layers: repeated advanceExact on a doc without a value keeps returning false. */
  public void testAdvanceExactSameDocWithoutValue() throws IOException {
    SortedNumericDocValues base =
        multiValued(new int[] {0, 4, 8}, new long[][] {{1, 2}, {3, 4, 5}, {6}});
    SortedNumericDocValues delta = singleValued(new int[] {6}, new long[] {60});
    SortedNumericDocValues overlay =
        new OverlaySortedNumericDocValues(new SortedNumericDocValues[] {delta, base});

    for (int pass = 0; pass < 2; pass++) {
      assertFalse(overlay.advanceExact(1));
    }
    for (int pass = 0; pass < 2; pass++) {
      assertAdvanceExact(overlay, 4, 3, 4, 5);
    }
    for (int pass = 0; pass < 2; pass++) {
      assertFalse(overlay.advanceExact(5));
    }
    for (int pass = 0; pass < 2; pass++) {
      assertAdvanceExact(overlay, 6, 60);
    }
    assertEquals(8, overlay.nextDoc());
    assertValues(overlay, 6);
    assertEquals(NO_MORE_DOCS, overlay.nextDoc());
  }

  /**
   * Sorting reads a doc through a {@link SortedNumericSelector} twice: once to compare it with the
   * bottom of the queue and once more to copy it into the queue.
   */
  public void testSelectorReadsSameDocTwice() throws IOException {
    for (SortedNumericSelector.Type type : SortedNumericSelector.Type.values()) {
      NumericDocValues selected = SortedNumericSelector.wrap(overlay(), type, SortField.Type.LONG);
      for (int doc = 0; doc < MAX_DOC; doc++) {
        long[] values = expected(doc);
        long expected =
            switch (type) {
              case MIN -> values[0];
              case MAX -> values[values.length - 1];
            };
        for (int pass = 0; pass < 2; pass++) {
          assertTrue(selected.advanceExact(doc));
          assertEquals(type + " doc " + doc + " pass " + pass, expected, selected.longValue());
        }
      }
    }
  }

  /**
   * Random layers, random interleavings of nextDoc, advance and advanceExact (often on the current
   * doc), and random partial reads, all checked against a model of the merged column.
   */
  public void testRandom() throws IOException {
    int iters = atLeast(100);
    for (int iter = 0; iter < iters; iter++) {
      int numLayers = TestUtil.nextInt(random(), 1, 5);
      SortedNumericDocValues[] layers = new SortedNumericDocValues[numLayers]; // newest first
      long[][] model = new long[MAX_DOC][]; // merged values per doc, null if no value
      for (int l = numLayers - 1; l >= 0; l--) { // oldest first, so newer layers overwrite model
        // update deltas are single-valued; also cover multi-valued newer layers
        boolean single = l != numLayers - 1 && random().nextInt(4) != 0;
        List<Integer> docs = new ArrayList<>();
        List<long[]> values = new ArrayList<>();
        int density = random().nextInt(MAX_DOC + 1);
        for (int d = 0; d < MAX_DOC; d++) {
          if (random().nextInt(MAX_DOC) < density) {
            long[] v = new long[single ? 1 : TestUtil.nextInt(random(), 1, 4)];
            for (int j = 0; j < v.length; j++) {
              v[j] = random().nextInt(1000);
            }
            Arrays.sort(v);
            docs.add(d);
            values.add(v);
            model[d] = v;
          }
        }
        int[] docArray = docs.stream().mapToInt(Integer::intValue).toArray();
        layers[l] =
            single
                ? singleValued(docArray, values.stream().mapToLong(v -> v[0]).toArray())
                : multiValued(docArray, values.toArray(new long[0][]));
      }

      // assert that the test itself calls the overlay legally
      SortedNumericDocValues overlay =
          AssertingSortedNumericDocValues.create(
              new OverlaySortedNumericDocValues(layers), MAX_DOC);
      int doc = -1;
      boolean hasValue = false;
      for (int step = 0; step < 4 * MAX_DOC && doc != NO_MORE_DOCS; step++) {
        switch (random().nextInt(4)) {
          case 0 -> {
            int expected = nextDocWithValue(model, doc + 1);
            doc = overlay.nextDoc();
            assertEquals(expected, doc);
            hasValue = doc != NO_MORE_DOCS;
          }
          case 1 -> {
            int target = TestUtil.nextInt(random(), doc + 1, MAX_DOC);
            int expected = nextDocWithValue(model, target);
            doc = overlay.advance(target);
            assertEquals(expected, doc);
            hasValue = doc != NO_MORE_DOCS;
          }
          default -> {
            // advanceExact, half the time on the doc the iterator is already on
            int target =
                doc >= 0 && random().nextBoolean()
                    ? doc
                    : TestUtil.nextInt(random(), Math.max(doc, 0), MAX_DOC - 1);
            hasValue = overlay.advanceExact(target);
            doc = target;
            assertEquals("doc " + doc, model[doc] != null, hasValue);
          }
        }
        if (hasValue) {
          assertEquals(model[doc].length, overlay.docValueCount());
          int count = random().nextInt(model[doc].length + 1);
          assertArrayEquals(
              "doc " + doc, Arrays.copyOf(model[doc], count), readValues(overlay, count));
        }
      }
    }
  }

  /** The first doc >= target that has a value in the model, or NO_MORE_DOCS. */
  private static int nextDocWithValue(long[][] model, int target) {
    for (int d = Math.max(target, 0); d < MAX_DOC; d++) {
      if (model[d] != null) {
        return d;
      }
    }
    return NO_MORE_DOCS;
  }
}
