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

import static java.math.BigInteger.ONE;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;

public class TestPointCells extends LuceneTestCase {

  private static final int ALL = Integer.MAX_VALUE;

  /**
   * Every value of a one or two byte domain is in the range iff exactly one of its terms is in the
   * split, and the split is only missing when maxLevels is restricted
   */
  public void testExactOnSmallDomains() {
    for (int iter = 0; iter < 100; iter++) {
      int numBytes = random().nextInt(5) == 0 ? 2 : 1;
      int precisionStep = TestUtil.nextInt(random(), 1, 4);
      int maxLevels = random().nextBoolean() ? ALL : TestUtil.nextInt(random(), 1, 8);
      int domain = 1 << (8 * numBytes);
      int a = random().nextInt(domain);
      int b = random().nextInt(domain);
      int lo = Math.min(a, b);
      int hi = Math.max(a, b);
      List<BytesRef> split =
          PointCells.splitRange(precisionStep, maxLevels, bytes(lo, numBytes), bytes(hi, numBytes));
      if (split == null) {
        assertTrue(maxLevels != ALL);
        continue;
      }
      Set<BytesRef> terms = new HashSet<>(split);
      assertEquals("no duplicates", split.size(), terms.size());
      for (int v = 0; v < domain; v++) {
        int expected = v >= lo && v <= hi ? 1 : 0;
        assertEquals(
            "value " + v, expected, matches(terms, bytes(v, numBytes), precisionStep, maxLevels));
      }
    }
  }

  /** Values of any width, probed at and around the range edges */
  public void testWideValues() {
    for (int iter = 0; iter < 200; iter++) {
      int numBytes = 1 + random().nextInt(16);
      int precisionStep = TestUtil.nextInt(random(), 1, 4);
      BigInteger max = BigInteger.ONE.shiftLeft(8 * numBytes).subtract(BigInteger.ONE);
      BigInteger a = randomValue(numBytes);
      BigInteger b = randomValue(numBytes);
      BigInteger lo = a.min(b);
      BigInteger hi = a.max(b);
      List<BytesRef> split =
          PointCells.splitRange(precisionStep, ALL, bytes(lo, numBytes), bytes(hi, numBytes));
      int precisions = (8 * numBytes + precisionStep - 1) / precisionStep;
      // terms only split along the two edges
      assertTrue(split.size() <= 2 * ((1 << precisionStep) - 1) * precisions);
      Set<BytesRef> terms = new HashSet<>(split);

      List<BigInteger> probes = new ArrayList<>(List.of(lo, hi, lo.subtract(BigInteger.ONE)));
      probes.add(hi.add(BigInteger.ONE));
      probes.add(lo.add(hi).shiftRight(1));
      probes.add(randomValue(numBytes));
      for (BigInteger v : probes) {
        if (v.signum() < 0 || v.compareTo(max) > 0) {
          continue;
        }
        int expected = v.compareTo(lo) >= 0 && v.compareTo(hi) <= 0 ? 1 : 0;
        assertEquals(
            "value " + v, expected, matches(terms, bytes(v, numBytes), precisionStep, ALL));
      }
    }
  }

  /** A smaller maxLevels indexes only ranges that close within it, like exact values for 1 */
  public void testLevels() {
    // with 2 bits per precision, 4..5 is within one term of the next precision, 4..7 is that term
    assertEquals(2, PointCells.splitRange(2, 1, bytes(4, 1), bytes(5, 1)).size());
    assertNull(PointCells.splitRange(2, 1, bytes(4, 1), bytes(7, 1)));
    assertEquals(1, PointCells.splitRange(2, 2, bytes(4, 1), bytes(7, 1)).size());
    assertNull(PointCells.splitRange(2, 2, bytes(3, 1), bytes(200, 1)));
    assertNotNull(PointCells.splitRange(2, ALL, bytes(3, 1), bytes(200, 1)));
    // the full range is the lowest precision, so needs every level
    byte[] min = new byte[4];
    byte[] max = {-1, -1, -1, -1};
    assertNull(PointCells.splitRange(4, 7, min, max));
    assertNotNull(PointCells.splitRange(4, 8, min, max));
    // a single value is its exact term, at any maxLevels
    assertEquals(1, PointCells.splitRange(2, 1, bytes(1234, 2), bytes(1234, 2)).size());

    List<BytesRef> valueTerms = new ArrayList<>();
    PointCells.valueToPrefixCoded(bytes(5, 2), 2, 3, valueTerms::add);
    assertEquals(3, valueTerms.size());
    valueTerms.clear();
    PointCells.valueToPrefixCoded(bytes(5, 2), 2, ALL, valueTerms::add);
    assertEquals(8, valueTerms.size());
  }

  /** Terms are valid UTF-8, which the presearcher's token streams need, whatever the shift */
  public void testTermsAreValidUtf8() {
    byte[] value = bytes(randomValue(16), 16);
    PointCells.valueToPrefixCoded(
        value, 1, ALL, term -> assertEquals(term, new BytesRef(term.utf8ToString())));
  }

  public void testValidation() {
    for (int precisionStep : new int[] {0, 5, 8}) {
      expectThrows(
          IllegalArgumentException.class,
          () -> PointCells.splitRange(precisionStep, ALL, new byte[2], new byte[2]));
      expectThrows(
          IllegalArgumentException.class,
          () -> PointCells.valueToPrefixCoded(new byte[2], precisionStep, ALL, _ -> {}));
    }
    expectThrows(
        IllegalArgumentException.class,
        () -> PointCells.splitRange(2, 0, new byte[2], new byte[2]));
    expectThrows(
        IllegalArgumentException.class,
        () -> PointCells.splitRange(2, ALL, new byte[1], new byte[2]));
  }

  // The splits below are from the trie field tests, TestLegacyNumericUtils, with the same expected
  // bounds: there, values were shown unsigned by flipping the sign bit, as points are encoded.

  public void testSplitLongRange() {
    // a hard-coded "standard" range
    assertLongSplit(
        -5000L,
        9500L,
        4,
        List.of(
            0x7fffffffffffec78L, 0x7fffffffffffec7fL,
            0x8000000000002510L, 0x800000000000251cL,
            0x7fffffffffffec8L, 0x7fffffffffffecfL,
            0x800000000000250L, 0x800000000000250L,
            0x7fffffffffffedL, 0x7fffffffffffefL,
            0x80000000000020L, 0x80000000000024L,
            0x7ffffffffffffL, 0x8000000000001L),
        List.of(0, 0, 4, 4, 8, 8, 12));
    // if an inner bound is also a bound of the next precision, that precision is used completely
    assertLongSplit(
        0L,
        1024L + 63L,
        4,
        List.of(
            0x800000000000040L, 0x800000000000043L,
            0x80000000000000L, 0x80000000000003L),
        List.of(4, 8));
    // the full range is the lowest precision
    assertLongSplit(Long.MIN_VALUE, Long.MAX_VALUE, 4, List.of(0x0L, 0xfL), List.of(60));
    assertLongSplit(Long.MIN_VALUE, Long.MAX_VALUE, 2, List.of(0x0L, 0x3L), List.of(62));
    assertLongSplit(Long.MIN_VALUE, Long.MAX_VALUE, 1, List.of(0x0L, 0x1L), List.of(63));
    // an inverse range has no terms, a single value is itself
    assertLongSplit(9500L, -5000L, 4, List.of(), List.of());
    assertLongSplit(9500L, 9500L, 4, List.of(0x800000000000251cL, 0x800000000000251cL), List.of(0));
  }

  public void testSplitIntRange() {
    assertIntSplit(
        -5000,
        9500,
        4,
        List.of(
            0x7fffec78L, 0x7fffec7fL,
            0x80002510L, 0x8000251cL,
            0x7fffec8L, 0x7fffecfL,
            0x8000250L, 0x8000250L,
            0x7fffedL, 0x7fffefL,
            0x800020L, 0x800024L,
            0x7ffffL, 0x80001L),
        List.of(0, 0, 4, 4, 8, 8, 12));
    assertIntSplit(
        0, 1024 + 63, 4, List.of(0x8000040L, 0x8000043L, 0x800000L, 0x800003L), List.of(4, 8));
    assertIntSplit(Integer.MIN_VALUE, Integer.MAX_VALUE, 4, List.of(0x0L, 0xfL), List.of(28));
    assertIntSplit(Integer.MIN_VALUE, Integer.MAX_VALUE, 2, List.of(0x0L, 0x3L), List.of(30));
    assertIntSplit(Integer.MIN_VALUE, Integer.MAX_VALUE, 1, List.of(0x0L, 0x1L), List.of(31));
    assertIntSplit(9500, -5000, 4, List.of(), List.of());
    assertIntSplit(9500, 9500, 4, List.of(0x8000251cL, 0x8000251cL), List.of(0));
  }

  /** LUCENE-2541: ranges with endpoints near the minimum and maximum long values */
  public void testLongExtremeValues() {
    for (int precisionStep = 1; precisionStep <= 4; precisionStep++) {
      assertLongSplit(
          Long.MAX_VALUE,
          Long.MAX_VALUE,
          precisionStep,
          List.of(0xffffffffffffffffL, 0xffffffffffffffffL),
          List.of(0));
      assertLongSplit(Long.MIN_VALUE, Long.MIN_VALUE, precisionStep, List.of(0L, 0L), List.of(0));
    }
    assertLongSplit(
        Long.MAX_VALUE - 0xfL,
        Long.MAX_VALUE,
        4,
        List.of(0xfffffffffffffffL, 0xfffffffffffffffL),
        List.of(4));
    assertLongSplit(
        Long.MAX_VALUE - 0x10L,
        Long.MAX_VALUE,
        4,
        List.of(
            0xffffffffffffffefL, 0xffffffffffffffefL,
            0xfffffffffffffffL, 0xfffffffffffffffL),
        List.of(0, 4));
    assertLongSplit(Long.MIN_VALUE, Long.MIN_VALUE + 0xfL, 4, List.of(0L, 0L), List.of(4));
    assertLongSplit(
        Long.MIN_VALUE, Long.MIN_VALUE + 0x10L, 4, List.of(0x10L, 0x10L, 0L, 0L), List.of(0, 4));
  }

  /** As the trie field tests, with their random values: the cells tile the range exactly */
  public void testRandomLongSplit() {
    for (int iter = atLeast(10); iter > 0; iter--) {
      long lower = randomLong();
      long len = random().nextInt(16384 * 1024);
      while (lower + len < lower) { // overflow
        lower >>= 1;
      }
      int precisionStep = TestUtil.nextInt(random(), 1, 4);
      assertTiles(
          PointCells.splitRange(precisionStep, ALL, longBytes(lower), longBytes(lower + len)),
          new BigInteger(1, longBytes(lower)),
          new BigInteger(1, longBytes(lower + len)),
          64);
    }
  }

  private static long randomLong() {
    long val =
        switch (random().nextInt(4)) {
          case 0 -> 1L << random().nextInt(63); // patterns like 0x000000100000
          case 1 -> -1L << random().nextInt(63); // patterns like 0xfffff00000
          default -> random().nextLong();
        };
    val += random().nextInt(5) - 2;
    if (random().nextBoolean()) {
      if (random().nextBoolean()) val += random().nextInt(100) - 50;
      if (random().nextBoolean()) val = ~val;
      if (random().nextBoolean()) val = val << 1;
      if (random().nextBoolean()) val = val >>> 1;
    }
    return val;
  }

  private static void assertLongSplit(
      long lower, long upper, int precisionStep, List<Long> bounds, List<Integer> shifts) {
    assertSplit(longBytes(lower), longBytes(upper), precisionStep, bounds, shifts);
  }

  private static void assertIntSplit(
      int lower, int upper, int precisionStep, List<Long> bounds, List<Integer> shifts) {
    assertSplit(intBytes(lower), intBytes(upper), precisionStep, bounds, shifts);
  }

  /**
   * Asserts the split is the cells of the expected ranges, given as the trie field tests did: for
   * each shift, unsigned bounds {@code min >>> shift} and {@code max >>> shift}
   */
  private static void assertSplit(
      byte[] lower, byte[] upper, int precisionStep, List<Long> bounds, List<Integer> shifts) {
    Set<String> expected = new HashSet<>();
    for (int i = 0; i < shifts.size(); i++) {
      BigInteger max = unsigned(bounds.get(2 * i + 1));
      for (BigInteger p = unsigned(bounds.get(2 * i)); p.compareTo(max) <= 0; p = p.add(ONE)) {
        expected.add(shifts.get(i) + ":" + p.toString(16));
      }
    }
    List<BytesRef> split = PointCells.splitRange(precisionStep, ALL, lower, upper);
    Set<String> actual = new HashSet<>();
    for (BytesRef term : split) {
      actual.add(shift(term) + ":" + prefix(term).toString(16));
    }
    assertEquals("no duplicates", split.size(), actual.size());
    assertEquals(expected, actual);
  }

  /** Asserts the cells of {@code split} cover {@code lower..upper} without gaps or overlaps */
  private static void assertTiles(
      List<BytesRef> split, BigInteger lower, BigInteger upper, int bits) {
    List<BigInteger[]> cells = new ArrayList<>();
    for (BytesRef term : split) {
      int shift = shift(term);
      assertTrue(shift < bits);
      BigInteger start = prefix(term).shiftLeft(shift);
      cells.add(new BigInteger[] {start, start.add(ONE.shiftLeft(shift)).subtract(ONE)});
    }
    cells.sort((a, b) -> a[0].compareTo(b[0]));
    BigInteger next = lower;
    for (BigInteger[] cell : cells) {
      assertEquals("cells must be contiguous and not overlap", next, cell[0]);
      next = cell[1].add(ONE);
    }
    assertEquals("cells must end at the upper bound", upper.add(ONE), next);
  }

  private static int shift(BytesRef term) {
    return term.bytes[term.offset] - PointCells.SHIFT_START;
  }

  /** The value a term holds, {@code value >>> shift}, from its 7-bit chunks */
  private static BigInteger prefix(BytesRef term) {
    BigInteger prefix = BigInteger.ZERO;
    for (int i = 1; i < term.length; i++) {
      prefix = prefix.shiftLeft(7).or(BigInteger.valueOf(term.bytes[term.offset + i]));
    }
    return prefix;
  }

  private static BigInteger unsigned(long value) {
    return new BigInteger(Long.toUnsignedString(value));
  }

  private static byte[] longBytes(long value) {
    byte[] bytes = new byte[Long.BYTES];
    NumericUtils.longToSortableBytes(value, bytes, 0);
    return bytes;
  }

  /** How many of the terms of {@code value} are in {@code terms} */
  private static int matches(Set<BytesRef> terms, byte[] value, int precisionStep, int maxLevels) {
    int[] count = new int[1];
    PointCells.valueToPrefixCoded(
        value,
        precisionStep,
        maxLevels,
        term -> {
          if (terms.contains(term)) {
            count[0]++;
          }
        });
    return count[0];
  }

  private static BigInteger randomValue(int numBytes) {
    return new BigInteger(8 * numBytes, random());
  }

  private static byte[] bytes(long value, int numBytes) {
    return bytes(BigInteger.valueOf(value), numBytes);
  }

  /** {@code value} as an unsigned big-endian byte string of {@code numBytes} bytes */
  private static byte[] bytes(BigInteger value, int numBytes) {
    byte[] signed = value.toByteArray(); // may have a leading sign byte, or fewer bytes
    byte[] bytes = new byte[numBytes];
    int n = Math.min(numBytes, signed.length);
    System.arraycopy(signed, signed.length - n, bytes, numBytes - n, n);
    return bytes;
  }

  private static byte[] intBytes(int value) {
    byte[] bytes = new byte[Integer.BYTES];
    NumericUtils.intToSortableBytes(value, bytes, 0);
    return bytes;
  }
}
