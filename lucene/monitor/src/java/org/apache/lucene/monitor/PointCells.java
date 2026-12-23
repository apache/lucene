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

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.apache.lucene.util.BytesRef;

/**
 * Turns point values and ranges into terms, as trie fields did: a value is indexed at several
 * precisions, and a range is split into the fewest terms of those precisions. A presearcher splits
 * the query side and indexes the document side, the reverse of a trie field.
 *
 * <p>A value is an unsigned big-endian byte string, as points are encoded. Its term at {@code
 * shift} holds its bits above {@code shift}, so it covers {@code 2^shift} values. Shifts are
 * multiples of {@code precisionStep}, from 0 (the exact value) up to {@code maxLevels} precisions,
 * so a single level only indexes exact values.
 *
 * <p>Trie fields query a range of terms at each precision; presearch needs the terms themselves, so
 * a range is split into at most {@code 2 * (2^precisionStep - 1)} terms per precision.
 */
final class PointCells {

  /** Terms start with {@code SHIFT_START + shift} */
  static final char SHIFT_START = 0x20;

  private PointCells() {}

  /** Passes the terms of {@code value}, one per precision from the exact value up */
  static void valueToPrefixCoded(
      byte[] value, int precisionStep, int maxLevels, Consumer<BytesRef> out) {
    checkArgs(precisionStep, maxLevels);
    int valSize = value.length * Byte.SIZE;
    BigInteger val = new BigInteger(1, value);
    for (int shift = 0, level = 0; shift < valSize && level < maxLevels; shift += precisionStep) {
      out.accept(prefixCoded(val, shift, valSize));
      level++;
    }
  }

  /**
   * The terms covering {@code [minBound, maxBound]}, or null if that needs more than {@code
   * maxLevels} precisions
   */
  static List<BytesRef> splitRange(
      int precisionStep, int maxLevels, byte[] minBound, byte[] maxBound) {
    checkArgs(precisionStep, maxLevels);
    if (minBound.length != maxBound.length) {
      throw new IllegalArgumentException("minBound and maxBound must have the same length");
    }
    int valSize = minBound.length * Byte.SIZE;
    BigInteger min = new BigInteger(1, minBound);
    BigInteger max = new BigInteger(1, maxBound);
    List<BytesRef> terms = new ArrayList<>();
    if (min.compareTo(max) > 0) {
      return terms;
    }
    for (int shift = 0, level = 1; ; shift += precisionStep, level++) {
      // calculate new bounds for inner precision
      BigInteger diff = BigInteger.ONE.shiftLeft(shift + precisionStep);
      BigInteger mask =
          BigInteger.ONE.shiftLeft(precisionStep).subtract(BigInteger.ONE).shiftLeft(shift);
      boolean hasLower = min.and(mask).signum() != 0;
      boolean hasUpper = max.and(mask).equals(mask) == false;
      BigInteger nextMin = (hasLower ? min.add(diff) : min).andNot(mask);
      BigInteger nextMax = (hasUpper ? max.subtract(diff) : max).andNot(mask);

      if (shift + precisionStep >= valSize || nextMin.compareTo(nextMax) > 0) {
        // We are in the lowest precision or the next precision is not available.
        addRange(terms, min, max, shift, valSize);
        return terms;
      }
      if (level == maxLevels) {
        // the next precision is not indexed
        return null;
      }

      if (hasLower) addRange(terms, min, min.or(mask), shift, valSize);
      if (hasUpper) addRange(terms, max.andNot(mask), max, shift, valSize);

      // recurse to next precision
      min = nextMin;
      max = nextMax;
    }
  }

  /** Adds the terms at {@code shift} from the one holding min to the one holding max */
  private static void addRange(
      List<BytesRef> terms, BigInteger min, BigInteger max, int shift, int valSize) {
    BigInteger step = BigInteger.ONE.shiftLeft(shift);
    for (BigInteger val = min; val.compareTo(max) <= 0; val = val.add(step)) {
      terms.add(prefixCoded(val, shift, valSize));
    }
  }

  /**
   * The term of {@code val} at {@code shift}: {@code SHIFT_START + shift}, then the bits above
   * shift in 7-bit chunks, so that the term is valid UTF-8
   */
  private static BytesRef prefixCoded(BigInteger val, int shift, int valSize) {
    int nChars = (valSize - shift + 6) / 7;
    char[] chars = new char[1 + nChars];
    chars[0] = (char) (SHIFT_START + shift);
    BigInteger sortableBits = val.shiftRight(shift);
    for (int i = nChars; i > 0; i--) {
      chars[i] = (char) (sortableBits.intValue() & 0x7f);
      sortableBits = sortableBits.shiftRight(7);
    }
    return new BytesRef(new String(chars));
  }

  static void checkArgs(int precisionStep, int maxLevels) {
    if (precisionStep < 1 || precisionStep > 4) {
      throw new IllegalArgumentException(
          "precisionStep must be in [1, 4], as a range needs up to 2^precisionStep terms per"
              + " precision; got "
              + precisionStep);
    }
    if (maxLevels < 1) {
      throw new IllegalArgumentException("maxLevels must be at least 1, got " + maxLevels);
    }
  }
}
