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

import java.io.IOException;
import org.apache.lucene.tests.search.BaseDocIdStreamTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.FixedBitSet;

public class TestRangeDocIdStream extends BaseDocIdStreamTestCase {

  @Override
  protected int[] randomDocs() {
    int min = random().nextInt(1000);
    int[] docs = new int[TestUtil.nextInt(random(), 1, 300)];
    for (int i = 0; i < docs.length; ++i) {
      docs[i] = min + i;
    }
    return docs;
  }

  @Override
  protected DocIdStream newStream(int[] docs) {
    return new RangeDocIdStream(docs[0], docs[docs.length - 1] + 1);
  }

  public void testIntoBitSetWithNoMoreDocsSetsWholeRange() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(10, 20);
    FixedBitSet bitSet = new FixedBitSet(64);

    stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 0);

    assertEquals(10, bitSet.cardinality());
    assertEquals(10, bitSet.nextSetBit(0));
    assertEquals(19, bitSet.prevSetBit(63));
    assertFalse(stream.mayHaveRemaining());
  }

  public void testIntoBitSetWithNonZeroOffset() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(100, 110);
    FixedBitSet bitSet = new FixedBitSet(32);

    stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 95);

    assertEquals(10, bitSet.cardinality());
    assertEquals(5, bitSet.nextSetBit(0));
    assertEquals(14, bitSet.prevSetBit(31));
    assertFalse(stream.mayHaveRemaining());
  }

  public void testIntoBitSetWithOffsetEqualToMin() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(128, 192);
    FixedBitSet bitSet = new FixedBitSet(64);

    stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 128);

    assertEquals(64, bitSet.cardinality());
    assertFalse(stream.mayHaveRemaining());
  }

  public void testIntoBitSetWithUpToBelowMax() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(10, 50);
    FixedBitSet bitSet = new FixedBitSet(64);

    stream.intoBitSet(25, bitSet, 0);

    assertEquals(15, bitSet.cardinality());
    assertEquals(10, bitSet.nextSetBit(0));
    assertEquals(24, bitSet.prevSetBit(63));
    assertTrue(stream.mayHaveRemaining());
  }

  public void testIntoBitSetWithUpToBelowMaxAndNonZeroOffset() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(100, 200);
    FixedBitSet bitSet = new FixedBitSet(64);

    stream.intoBitSet(130, bitSet, 90);

    assertEquals(30, bitSet.cardinality());
    assertEquals(10, bitSet.nextSetBit(0));
    assertEquals(39, bitSet.prevSetBit(63));
  }

  public void testIntoBitSetResumesWhereItLeftOff() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(10, 50);
    FixedBitSet bitSet = new FixedBitSet(64);

    stream.intoBitSet(20, bitSet, 0);
    stream.intoBitSet(35, bitSet, 0);
    stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 0);

    assertEquals(40, bitSet.cardinality());
    assertEquals(10, bitSet.nextSetBit(0));
    assertEquals(49, bitSet.prevSetBit(63));
    assertFalse(stream.mayHaveRemaining());
  }

  public void testIntoBitSetInChunksMatchesSingleCall() throws IOException {
    FixedBitSet chunked = new FixedBitSet(128);
    RangeDocIdStream chunkedStream = new RangeDocIdStream(37, 101);
    for (int upTo = 40; upTo <= 120; upTo += 7) {
      chunkedStream.intoBitSet(upTo, chunked, 5);
    }

    FixedBitSet single = new FixedBitSet(128);
    new RangeDocIdStream(37, 101).intoBitSet(DocIdSetIterator.NO_MORE_DOCS, single, 5);

    assertEquals(single, chunked);
  }

  public void testIntoBitSetWithUpToAtCurrentPositionDoesNothing() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(10, 20);
    FixedBitSet bitSet = new FixedBitSet(64);

    stream.intoBitSet(10, bitSet, 0);

    assertTrue(bitSet.scanIsEmpty());
    assertTrue(stream.mayHaveRemaining());
    assertEquals(10, stream.count());
  }

  public void testIntoBitSetWithUpToBeforeCurrentPositionDoesNothing() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(10, 20);
    FixedBitSet bitSet = new FixedBitSet(64);
    stream.intoBitSet(15, bitSet, 0);

    stream.intoBitSet(12, bitSet, 0);

    assertEquals(5, bitSet.cardinality());
    assertEquals(10, bitSet.nextSetBit(0));
    assertEquals(14, bitSet.prevSetBit(63));
    assertEquals(5, stream.count());
  }

  public void testIntoBitSetOnExhaustedStreamDoesNothing() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(10, 20);
    stream.count();
    FixedBitSet bitSet = new FixedBitSet(64);

    stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 0);

    assertTrue(bitSet.scanIsEmpty());
  }

  public void testIntoBitSetOnlyAddsToExistingBits() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(10, 20);
    FixedBitSet bitSet = new FixedBitSet(64);
    bitSet.set(3);
    bitSet.set(15);
    bitSet.set(40);

    stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 0);

    assertEquals(12, bitSet.cardinality());
    assertTrue(bitSet.get(3));
    assertTrue(bitSet.get(40));
    assertFalse(bitSet.get(9));
    assertFalse(bitSet.get(20));
  }

  public void testIntoBitSetSingleDoc() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(7, 8);
    FixedBitSet bitSet = new FixedBitSet(16);

    stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 0);

    assertEquals(1, bitSet.cardinality());
    assertTrue(bitSet.get(7));
  }

  public void testIntoBitSetSpanningMultipleWords() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(60, 200);
    FixedBitSet bitSet = new FixedBitSet(256);

    stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 0);

    assertEquals(140, bitSet.cardinality());
    assertFalse(bitSet.get(59));
    assertTrue(bitSet.get(60));
    assertTrue(bitSet.get(199));
    assertFalse(bitSet.get(200));
  }

  public void testIntoBitSetOnForkDoesNotAdvanceOriginal() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(10, 20);
    FixedBitSet bitSet = new FixedBitSet(64);

    stream.fork().intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 0);

    assertEquals(10, bitSet.cardinality());
    assertEquals(10, stream.count());
  }

  public void testIntoArrayFillsArray() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(42, 100);
    int[] array = new int[16];
    int o = array.length;
    int count = array.length;

    for (int i = 42; i < 100; ++i) {
      if (o == count) {
        count = stream.intoArray(array);
        o = 0;
        // Unlike what the DocIdStream contract allows, ranges always fill the array
        if (100 - i >= array.length) {
          assertEquals(array.length, count);
        }
      }
      assertEquals(i, array[o++]);
    }
    assertEquals(count, o);
  }
}
