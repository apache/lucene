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

import static org.hamcrest.Matchers.greaterThan;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;
import java.io.IOException;
import java.util.BitSet;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.tests.util.BaseDocIdSetTestCase;

public class TestRoaringDocIdSet extends BaseDocIdSetTestCase<RoaringDocIdSet> {

  @Override
  public RoaringDocIdSet copyOf(BitSet bs, int length) throws IOException {
    final RoaringDocIdSet.Builder builder = randomBuilder(length);
    for (int i = bs.nextSetBit(0); i != -1; i = bs.nextSetBit(i + 1)) {
      builder.add(i);
    }
    return builder.build();
  }

  private static RoaringDocIdSet.Builder randomBuilder(int length) {
    final int maxArrayLength = RandomPicks.randomFrom(random(), new int[] {16, 1024, 4096});
    final int maxRuns = RandomPicks.randomFrom(random(), new int[] {0, 8, 512});
    return new RoaringDocIdSet.Builder(length, maxArrayLength, maxRuns);
  }

  private static class BitSetStream extends DocIdStream {
    private final BitSet bits;
    private int upTo;

    BitSetStream(BitSet bits, int from) {
      this.bits = bits;
      this.upTo = from;
    }

    @Override
    public void forEach(int upTo, IOIntConsumer consumer) throws IOException {
      for (int doc = bits.nextSetBit(this.upTo);
          doc >= 0 && doc < upTo;
          doc = bits.nextSetBit(doc + 1)) {
        consumer.accept(doc);
        this.upTo = doc + 1;
      }
    }

    @Override
    public int count(int upTo) throws IOException {
      int[] count = new int[1];
      forEach(upTo, doc -> count[0]++);
      return count[0];
    }

    @Override
    public int intoArray(int upTo, int[] array) {
      int count = 0;
      for (int doc = bits.nextSetBit(this.upTo);
          doc >= 0 && doc < upTo && count < array.length;
          doc = bits.nextSetBit(doc + 1)) {
        array[count++] = doc;
        this.upTo = doc + 1;
      }
      return count;
    }

    @Override
    public boolean mayHaveRemaining() {
      return bits.nextSetBit(upTo) >= 0;
    }
  }

  public void testAddDocIdStreams() throws IOException {
    final int maxDoc = random().nextInt(1, 300_000);
    final BitSet bs = new BitSet(maxDoc);
    final RoaringDocIdSet.Builder builder = randomBuilder(maxDoc);
    final double density = random().nextDouble();
    final boolean clustered = random().nextBoolean();
    int from = 0;
    while (from < maxDoc) {
      final int to = Math.min(maxDoc, from + random().nextInt(1, 10_000));
      final BitSet chunk = new BitSet(maxDoc);
      for (int doc = from; doc < to; doc++) {
        final boolean match =
            clustered ? ((doc >> 7) & 1) == 0 && density > 0.3 : random().nextDouble() < density;
        if (match) {
          chunk.set(doc);
          bs.set(doc);
        }
      }
      builder.add(new BitSetStream(chunk, from));
      from = to;
    }
    final RoaringDocIdSet set = builder.build();
    assertEquals(maxDoc, bs, set);
    if (bs.isEmpty() == false) {
      assertDocIDRunEndMatches(bs, maxDoc, set);
    }
  }

  public void testRunsAndRanges() throws IOException {
    final int maxDoc = random().nextInt(1, 300_000);
    final BitSet bs = new BitSet(maxDoc);
    final RoaringDocIdSet.Builder builder = randomBuilder(maxDoc);
    int doc = random().nextInt(100);
    while (doc < maxDoc) {
      final int end =
          Math.min(maxDoc, doc + random().nextInt(1, random().nextBoolean() ? 5 : 3000));
      if (random().nextBoolean()) {
        builder.add(doc, end);
      } else {
        for (int d = doc; d < end; d++) {
          builder.add(d);
        }
      }
      bs.set(doc, end);
      doc = end + random().nextInt(1, random().nextBoolean() ? 5 : 3000);
    }
    final RoaringDocIdSet set = builder.build();
    assertEquals(maxDoc, bs, set);
    assertDocIDRunEndMatches(bs, maxDoc, set);
  }

  @Override
  public void assertEquals(int numBits, BitSet ds1, RoaringDocIdSet ds2) throws IOException {
    super.assertEquals(numBits, ds1, ds2);
    assertEquals(ds1.cardinality(), ds2.cardinality());
  }

  public void testDocIDRunEndContiguousWithinBlock() throws IOException {
    final int maxDoc = random().nextInt(2, 50_000);
    BitSet bs = new BitSet();
    int start = random().nextInt(0, maxDoc - 1);
    int end = random().nextInt(start + 1, maxDoc);
    for (int d = start; d < end; d++) {
      bs.set(d);
    }
    RoaringDocIdSet set = copyOf(bs, maxDoc);
    assertDocIDRunEndMatches(bs, maxDoc, set);
  }

  public void testDocIDRunEndFinishInBoundary() throws IOException {
    final int boundary = 1 << 16;
    final int maxDoc = boundary + 100;
    BitSet bs = new BitSet();
    for (int d = boundary - 3; d < boundary; d++) {
      bs.set(d);
    }
    RoaringDocIdSet set = copyOf(bs, maxDoc);
    assertDocIDRunEndMatches(bs, maxDoc, set);
  }

  public void testDocIDRunEndAcross64KBoundary() throws IOException {
    final int boundary = 1 << 16;
    final int maxDoc = boundary + 100;
    BitSet bs = new BitSet();
    for (int d = boundary - 3; d < boundary + 7; d++) {
      bs.set(d);
    }
    RoaringDocIdSet set = copyOf(bs, maxDoc);
    assertDocIDRunEndMatches(bs, maxDoc, set);
  }

  private static BitSet randomBitSet(int numBits, float percentSet) {
    final int numBitsSet = Math.min(numBits, (int) (percentSet * numBits));
    final BitSet set = new BitSet(numBits);
    if (numBitsSet >= numBits) {
      set.set(0, numBits);
      return set;
    }
    for (int i = 0; i < numBitsSet; ++i) {
      while (true) {
        final int o = random().nextInt(numBits);
        if (!set.get(o)) {
          set.set(o);
          break;
        }
      }
    }
    return set;
  }

  public void testRandomDocIDRunEnd() throws IOException {
    final int iters = TEST_NIGHTLY ? 50 : 5;
    for (int iter = 0; iter < iters; iter++) {
      final int maxDoc = random().nextInt(50, 1 << 18);
      final BitSet bs = randomBitSet(maxDoc, random().nextFloat());
      if (bs.isEmpty()) {
        assertNull(copyOf(bs, maxDoc).iterator());
        continue;
      }
      assertDocIDRunEndMatches(bs, maxDoc, copyOf(bs, maxDoc));
    }
  }

  private static int expectedDocIDRunEnd(BitSet bs, int maxDoc, int doc) {
    int end = doc + 1;
    while (end < maxDoc && bs.get(end)) {
      end++;
    }
    return end;
  }

  private static void assertDocIDRunEndMatches(BitSet bs, int maxDoc, RoaringDocIdSet set)
      throws IOException {
    DocIdSetIterator it = set.iterator();
    assertNotNull(it);
    for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
      assertTrue(bs.get(doc));
      assertEquals(expectedDocIDRunEnd(bs, maxDoc, doc), it.docIDRunEnd());
    }
  }

  public void testAddRangeSmall() throws IOException {
    int maxDoc = 100;
    long bytesSparseValues;
    long bytesDenseRange;
    {
      BitSet expected = new BitSet(maxDoc);
      expected.set(10, 79);
      expected.set(80);
      RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
      b.add(10, 79);
      b.add(80);
      RoaringDocIdSet set = b.build();
      assertEquals(maxDoc, expected, set);
      bytesSparseValues = set.ramBytesUsed();
    }
    {
      BitSet expected = new BitSet(maxDoc);
      expected.set(10, 80);
      RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
      b.add(10, 80);
      RoaringDocIdSet set = b.build();
      assertEquals(maxDoc, expected, set);
      bytesDenseRange = set.ramBytesUsed();
    }
    assertThat(bytesSparseValues, greaterThan(bytesDenseRange));
  }

  public void testAddRangeDenseBig() throws IOException {
    int maxDoc = 50_000;
    long bytesSparseValues;
    long bytesDenseRange;
    {
      BitSet expected = new BitSet(maxDoc);
      expected.set(7, 42_999);
      expected.set(43_000);
      RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
      b.add(7, 42_999);
      b.add(43_000);
      RoaringDocIdSet set = b.build();
      assertEquals(maxDoc, expected, set);
      bytesSparseValues = set.ramBytesUsed();
    }
    {
      BitSet expected = new BitSet(maxDoc);
      expected.set(7, 43_000);
      RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
      b.add(7, 43_000);
      RoaringDocIdSet set = b.build();
      assertEquals(maxDoc, expected, set);
      bytesDenseRange = set.ramBytesUsed();
    }
    assertThat(bytesSparseValues, greaterThan(bytesDenseRange));
  }

  public void testAddRangeCrossesBlockBoundary() throws IOException {
    int maxDoc = 70_000;
    BitSet expected = new BitSet(maxDoc);
    expected.set(65_530, 65_545);
    RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
    b.add(65_530, 65_545);
    assertEquals(maxDoc, expected, b.build());
  }

  public void testAddRangeAfterSingletonAdd() throws IOException {
    int maxDoc = 1_000;
    BitSet expected = new BitSet(maxDoc);
    expected.set(5);
    expected.set(100, 200);
    RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
    b.add(5);
    b.add(100, 200);
    assertEquals(maxDoc, expected, b.build());
  }

  public void testAddRangeBlockCardinalityAtSparseBufferCapacity() throws IOException {
    int maxDoc = 5_000;
    // Cover the boundary at the sparse buffer capacity
    for (int blockCardinality : new int[] {4095, 4096, 4097}) {
      BitSet expected = new BitSet(maxDoc);
      expected.set(0);

      int docsInRange = blockCardinality - 1; // contiguous-range after the singleton at doc 0
      int rangeEnd = 2 + docsInRange; // added via the contiguous-range add(min, max)
      expected.set(2, rangeEnd);
      RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
      b.add(0);
      b.add(2, rangeEnd);
      assertEquals(maxDoc, expected, b.build());
    }
  }

  public void testAddRangeEmptyNoOp() throws IOException {
    int maxDoc = 100;
    RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
    b.add(10, 10);
    b.add(0, 100);
    BitSet expected = new BitSet(maxDoc);
    expected.set(0, 100);
    assertEquals(maxDoc, expected, b.build());
  }

  public void testAddRandomRange() throws IOException {
    int maxDoc = random().nextInt(10, 250_000);
    BitSet expected = new BitSet(maxDoc);
    RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(maxDoc);
    int index = 0;
    int iters = 0;
    while (index + 1 < maxDoc && iters++ < 10) {
      int end = random().nextInt(index + 1, maxDoc);
      expected.set(index, end);
      b.add(index, end);
      index = end;
    }
    assertEquals(maxDoc, expected, b.build());
  }

  public void testAddRangeOutOfOrderThrows() {
    RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(100);
    b.add(5);
    expectThrows(IllegalArgumentException.class, () -> b.add(3, 10));
  }

  public void testAddRangeExceedsMaxDocThrows() {
    RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(100);
    expectThrows(IllegalArgumentException.class, () -> b.add(0, 101));
  }

  public void testAddRangeMinGreaterThanMaxThrows() {
    RoaringDocIdSet.Builder b = new RoaringDocIdSet.Builder(100);
    expectThrows(IllegalArgumentException.class, () -> b.add(10, 5));
  }

  public void testIntoBitSetWhenExhausted() throws IOException {
    int maxDoc = 3 << 16; // 3 blocks; docs only in block 0
    RoaringDocIdSet set = new RoaringDocIdSet.Builder(maxDoc).add(5).add(10).add(20).build();

    DocIdSetIterator it = set.iterator();
    while (it.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {}
    FixedBitSet bitSet = new FixedBitSet(maxDoc);
    it.intoBitSet(maxDoc, bitSet, 0);
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.docID());
    assertTrue(bitSet.scanIsEmpty());

    it = set.iterator();
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.advance(maxDoc));
    bitSet = new FixedBitSet(maxDoc);
    it.intoBitSet(maxDoc, bitSet, 0);
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.docID());
    assertTrue(bitSet.scanIsEmpty());
  }

  public void testRamBytesUsedFullBlocks() throws IOException {
    final int blockSize = 1 << 16;
    final int maxDoc = blockSize * random().nextInt(1, 5) + random().nextInt(blockSize);
    BitSet bs = new BitSet(maxDoc);
    bs.set(0, maxDoc);
    assertRamBytesUsed(bs, maxDoc);
    // all blocks but the one holding the missing doc remain full
    bs.clear(random().nextInt(maxDoc));
    assertRamBytesUsed(bs, maxDoc);
  }
}
