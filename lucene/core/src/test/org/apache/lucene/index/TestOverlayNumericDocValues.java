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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;

public class TestOverlayNumericDocValues extends LuceneTestCase {

  /**
   * Sparse array-backed {@link NumericDocValues} over ascending docs; used in one access mode per
   * instance.
   */
  private static NumericDocValues sparse(int[] docs, long[] values) {
    return new NumericDocValues() {
      int i = -1;
      int doc = -1;

      @Override
      public long longValue() {
        return values[i];
      }

      @Override
      public int docID() {
        return doc;
      }

      @Override
      public int advance(int target) {
        i++;
        while (i < docs.length && docs[i] < target) {
          i++;
        }
        doc = i < docs.length ? docs[i] : DocIdSetIterator.NO_MORE_DOCS;
        return doc;
      }

      @Override
      public int nextDoc() {
        return advance(doc + 1);
      }

      @Override
      public boolean advanceExact(int target) {
        int j = Math.max(i, 0);
        while (j < docs.length && docs[j] < target) {
          j++;
        }
        i = j;
        doc = target;
        return i < docs.length && docs[i] == target;
      }

      @Override
      public long cost() {
        return docs.length;
      }
    };
  }

  /** base dense 0..9, an older delta on {2,5}, a newest delta on {5,7}: newest wins on doc 5. */
  public void testAdvanceExactNewestWins() throws IOException {
    NumericDocValues base =
        sparse(
            new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
            new long[] {100, 101, 102, 103, 104, 105, 106, 107, 108, 109});
    NumericDocValues d1 = sparse(new int[] {2, 5}, new long[] {201, 205});
    NumericDocValues d2 = sparse(new int[] {5, 7}, new long[] {305, 307});
    long[] expected = {100, 101, 201, 103, 104, 305, 106, 307, 108, 109};

    OverlayNumericDocValues overlay =
        new OverlayNumericDocValues(new NumericDocValues[] {d2, d1, base});
    for (int doc = 0; doc < 10; doc++) {
      assertTrue("doc " + doc, overlay.advanceExact(doc));
      assertEquals("doc " + doc, expected[doc], overlay.longValue());
    }
  }

  public void testNextDocUnionMerge() throws IOException {
    NumericDocValues base =
        sparse(
            new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
            new long[] {100, 101, 102, 103, 104, 105, 106, 107, 108, 109});
    NumericDocValues d1 = sparse(new int[] {2, 5}, new long[] {201, 205});
    NumericDocValues d2 = sparse(new int[] {5, 7}, new long[] {305, 307});
    long[] expected = {100, 101, 201, 103, 104, 305, 106, 307, 108, 109};

    OverlayNumericDocValues overlay =
        new OverlayNumericDocValues(new NumericDocValues[] {d2, d1, base});
    List<Integer> seen = new ArrayList<>();
    for (int doc = overlay.nextDoc();
        doc != DocIdSetIterator.NO_MORE_DOCS;
        doc = overlay.nextDoc()) {
      seen.add(doc);
      assertEquals("doc " + doc, expected[doc], overlay.longValue());
    }
    assertEquals(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9), seen);
  }

  /** Sparse base: docs not covered by any layer have no value; the union still merges correctly. */
  public void testSparseBaseNextDocAndAdvanceExact() throws IOException {
    NumericDocValues base = sparse(new int[] {0, 4}, new long[] {100, 104});
    NumericDocValues d1 = sparse(new int[] {4, 6}, new long[] {204, 206}); // newest wins on doc 4
    OverlayNumericDocValues overlay =
        new OverlayNumericDocValues(new NumericDocValues[] {d1, base});

    List<Integer> seen = new ArrayList<>();
    for (int doc = overlay.nextDoc();
        doc != DocIdSetIterator.NO_MORE_DOCS;
        doc = overlay.nextDoc()) {
      seen.add(doc);
    }
    assertEquals(List.of(0, 4, 6), seen);

    OverlayNumericDocValues ra =
        new OverlayNumericDocValues(
            new NumericDocValues[] {
              sparse(new int[] {4, 6}, new long[] {204, 206}),
              sparse(new int[] {0, 4}, new long[] {100, 104})
            });
    assertTrue(ra.advanceExact(0));
    assertEquals(100, ra.longValue());
    assertFalse("doc 1 has no value", ra.advanceExact(1));
    assertTrue(ra.advanceExact(4));
    assertEquals(204, ra.longValue()); // newest layer wins
    assertFalse("doc 5 has no value", ra.advanceExact(5));
    assertTrue(ra.advanceExact(6));
    assertEquals(206, ra.longValue());
  }

  public void testAdvanceSkips() throws IOException {
    NumericDocValues base =
        sparse(
            new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
            new long[] {100, 101, 102, 103, 104, 105, 106, 107, 108, 109});
    NumericDocValues d1 = sparse(new int[] {5}, new long[] {205});
    OverlayNumericDocValues overlay =
        new OverlayNumericDocValues(new NumericDocValues[] {d1, base});
    assertEquals(5, overlay.advance(5));
    assertEquals(205, overlay.longValue());
    assertEquals(6, overlay.nextDoc());
    assertEquals(106, overlay.longValue());
    assertEquals(9, overlay.advance(9));
    assertEquals(109, overlay.longValue());
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, overlay.nextDoc());
  }

  /**
   * Array-backed {@link NumericDocValues} that, unlike {@link #sparse}, supports every access
   * pattern on one instance, and fails on a call the iterator contract does not allow.
   */
  private static NumericDocValues strict(int[] docs, long[] values) {
    return new NumericDocValues() {
      int doc = -1;
      int idx = -1; // index of the first doc >= doc
      boolean onValue;

      private int lowerBound(int target) {
        int i = Arrays.binarySearch(docs, target);
        return i >= 0 ? i : -i - 1;
      }

      @Override
      public long longValue() {
        if (onValue == false) {
          throw new AssertionError("longValue() without a value on doc " + doc);
        }
        return values[idx];
      }

      @Override
      public int docID() {
        return doc;
      }

      @Override
      public int nextDoc() {
        return advance(doc + 1);
      }

      @Override
      public int advance(int target) {
        if (target <= doc) {
          throw new AssertionError("advance(" + target + ") from doc " + doc);
        }
        idx = lowerBound(target);
        doc = idx < docs.length ? docs[idx] : DocIdSetIterator.NO_MORE_DOCS;
        onValue = idx < docs.length;
        return doc;
      }

      @Override
      public boolean advanceExact(int target) {
        if (target < doc) {
          throw new AssertionError("advanceExact(" + target + ") from doc " + doc);
        }
        idx = lowerBound(target);
        doc = target;
        onValue = idx < docs.length && docs[idx] == target;
        return onValue;
      }

      @Override
      public int docIDRunEnd() {
        if (onValue == false) {
          throw new AssertionError("docIDRunEnd() without a value on doc " + doc);
        }
        int i = idx;
        while (i + 1 < docs.length && docs[i + 1] == docs[i] + 1) {
          i++;
        }
        return docs[i] + 1;
      }

      @Override
      public long cost() {
        return docs.length;
      }
    };
  }

  /**
   * Random layers read through a random mix of advanceExact, advance, nextDoc, longValues and
   * docIDRunEnd on one instance, against the newest-wins model.
   */
  public void testRandomInterleavedAccess() throws IOException {
    for (int iter = 0; iter < atLeast(200); iter++) {
      final int maxDoc = TestUtil.nextInt(random(), 1, 500);
      final int numLayers = TestUtil.nextInt(random(), 1, 5);
      int[][] layerDocs = new int[numLayers][];
      long[][] layerValues = new long[numLayers][];
      Long[] expected = new Long[maxDoc];
      // oldest (the base) first, so newer layers overwrite the model
      for (int l = numLayers - 1; l >= 0; l--) {
        boolean isBase = l == numLayers - 1;
        double density =
            isBase && random().nextBoolean() ? 1.0 : random().nextDouble() * (isBase ? 1 : 0.2);
        List<Integer> docs = new ArrayList<>();
        for (int d = 0; d < maxDoc; d++) {
          if (random().nextDouble() < density) {
            docs.add(d);
          }
        }
        layerDocs[l] = docs.stream().mapToInt(Integer::intValue).toArray();
        layerValues[l] = new long[docs.size()];
        for (int i = 0; i < docs.size(); i++) {
          layerValues[l][i] = random().nextLong();
          expected[docs.get(i)] = layerValues[l][i];
        }
      }
      NumericDocValues[] layers = new NumericDocValues[numLayers];
      for (int l = 0; l < numLayers; l++) {
        layers[l] = strict(layerDocs[l], layerValues[l]);
      }
      OverlayNumericDocValues overlay = new OverlayNumericDocValues(layers);

      int doc = -1;
      while (true) {
        int op = random().nextInt(5);
        if (op == 0) { // advanceExact
          int target = TestUtil.nextInt(random(), Math.max(doc, 0), maxDoc - 1);
          boolean has = overlay.advanceExact(target);
          doc = target;
          assertEquals(target, overlay.docID());
          assertEquals("doc " + target, expected[target] != null, has);
          if (has) {
            assertEquals("doc " + target, (long) expected[target], overlay.longValue());
          }
        } else if (op == 1 || op == 2) { // advance or nextDoc
          int target = op == 2 ? doc + 1 : TestUtil.nextInt(random(), doc + 1, maxDoc + 2);
          int got = op == 2 ? overlay.nextDoc() : overlay.advance(target);
          int want = DocIdSetIterator.NO_MORE_DOCS;
          for (int d = target; d < maxDoc; d++) {
            if (expected[d] != null) {
              want = d;
              break;
            }
          }
          assertEquals("advance to " + target, want, got);
          if (got == DocIdSetIterator.NO_MORE_DOCS) {
            break;
          }
          doc = got;
          assertEquals("doc " + got, (long) expected[got], overlay.longValue());
        } else if (op == 3) { // longValues over a sorted random sample from the current doc on
          int from = Math.max(doc, 0);
          List<Integer> sample = new ArrayList<>();
          for (int d = from; d < maxDoc; d++) {
            if (random().nextInt(4) == 0) {
              sample.add(d);
            }
          }
          if (sample.isEmpty()) {
            continue;
          }
          int offset = random().nextInt(3);
          int[] docs = new int[offset + sample.size()];
          for (int i = 0; i < sample.size(); i++) {
            docs[offset + i] = sample.get(i);
          }
          long[] values = new long[offset + sample.size()];
          long missing = random().nextLong();
          overlay.longValues(sample.size(), docs, offset, values, offset, missing);
          for (int i = 0; i < sample.size(); i++) {
            Long want = expected[sample.get(i)];
            assertEquals("doc " + sample.get(i), want == null ? missing : want, values[offset + i]);
          }
          doc = sample.get(sample.size() - 1);
          assertEquals(doc, overlay.docID());
        } else if (doc >= 0 && expected[doc] != null && overlay.advanceExact(doc)) { // run end
          int runEnd = overlay.docIDRunEnd();
          assertTrue("run end " + runEnd + " on doc " + doc, runEnd > doc && runEnd <= maxDoc);
          for (int d = doc; d < runEnd; d++) {
            assertNotNull("doc " + d + " in the run of " + doc, expected[d]);
          }
          assertEquals((long) expected[doc], overlay.longValue());
        }
        if (doc >= maxDoc - 1 && random().nextInt(4) == 0) {
          break;
        }
      }
    }
  }
}
