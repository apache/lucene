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
package org.apache.lucene.analysis.km;

import org.apache.lucene.util.ArrayUtil;

/**
 * Puts the characters of one Khmer orthographic cluster into a canonical order.
 *
 * <p>A cluster is a base letter followed by subscript letters, vowels and signs. Fonts usually
 * render these the same way whatever order they were typed in, so the same visible text can be
 * stored as different character sequences.
 *
 * <p>The order and the character replacements follow the <a
 * href="https://github.com/Trey314159/KhmerSyllableReordering">Khmer syllable reordering</a>
 * algorithm by Trey Jones, which Wikimedia uses for search.
 *
 * <p>Khmer writers also mix spellings, out of convenience or convention, and expect search to match
 * them anyway. So in addition to that algorithm:
 *
 * <ul>
 *   <li>a register shifter is moved before the subscripts, wherever it was typed
 *   <li>subscript TA and subscript DA, which look the same, are treated as the same letter
 *   <li>with a vowel above the base, both register shifters are drawn like the vowel U, so U and
 *       both shifters are treated as the same sign there
 *   <li>the vowels Y and I are treated as the same vowel
 * </ul>
 *
 * <p>The result is meant for matching, not for display.
 */
final class KhmerNormalizer {
  static final char COENG = '\u17D2';
  private static final char RO = '\u179A';

  // canonical position of each kind of unit after the base letter
  private static final int SHIFTER = 0;
  private static final int ROBAT = 1;
  private static final int SUBSCRIPT = 2;
  private static final int SUBSCRIPT_RO = 3;
  private static final int VOWEL = 4;
  private static final int NONSPACING = 5;
  private static final int SPACING = 6;
  private static final int NUM_KINDS = 7;

  private char[] scratch = new char[16];

  /** True for consonants and independent vowels: the letters that can start a cluster. */
  static boolean isBase(char c) {
    return c >= '\u1780' && c <= '\u17B3';
  }

  /** True for every character that can be part of a cluster, including the ignorable ones. */
  static boolean isClusterChar(char c) {
    return (c >= '\u1780' && c <= '\u17D3') || c == '\u17DD' || isIgnorable(c);
  }

  /**
   * Characters that StandardTokenizer keeps inside a run of Khmer but that do not affect matching:
   * the repetition sign LEK TOO, AVAKRAHASANYA, the inherent vowels, and invisible format
   * characters such as ZERO WIDTH NON-JOINER.
   */
  static boolean isIgnorable(char c) {
    return switch (c) {
      case '\u17B4', '\u17B5', '\u17D7', '\u17DC' -> true;
      default -> c >= '\u0080' && Character.getType(c) == Character.FORMAT;
    };
  }

  /** Replaces deprecated and variant characters that map to a single character. */
  static char fold(char c) {
    return switch (c) {
      case '\u17A3' -> '\u17A2'; // deprecated independent vowel QAQ
      case '\u17B9' -> '\u17B7'; // vowel Y, often mixed up with I
      case '\u17B2' -> '\u17B1'; // variant of QOO TYPE ONE
      case '\u17D3' -> '\u17C6'; // BATHAMASAT, used by mistake for NIKAHIT
      case '\u17DD' -> '\u17D1'; // obsolete ATTHACAN
      default -> c;
    };
  }

  /**
   * Reorders one cluster in place.
   *
   * @param s buffer holding the cluster, already passed through {@link #fold}
   * @param len length of the cluster
   * @return the new length, never larger than {@code len}
   */
  int reorder(char[] s, int len) {
    if (len < 2 || isBase(s[0]) == false) {
      return len;
    }
    unifyLookalikes(s, len);
    if (isCanonical(s, len)) {
      return len;
    }
    scratch = ArrayUtil.grow(scratch, len);
    scratch[0] = s[0];
    int out = 1;
    int lastStart = 0;
    int lastLen = 0;
    for (int kind = 0; kind < NUM_KINDS; kind++) {
      for (int i = 1, unit; i < len; i += unit) {
        unit = unitLength(s, i, len);
        if (kind(s, i, unit) != kind) {
          continue;
        }
        // drop a unit that repeats the previous one
        if (unit == lastLen && matches(scratch, lastStart, s, i, unit)) {
          continue;
        }
        System.arraycopy(s, i, scratch, out, unit);
        lastStart = out;
        lastLen = unit;
        out += unit;
      }
    }
    return composeVowels(s, out);
  }

  /** Most text is already in order, so check that first. May return false for ordered clusters. */
  private static boolean isCanonical(char[] s, int len) {
    int previous = -1;
    for (int i = 1, unit; i < len; i += unit) {
      unit = unitLength(s, i, len);
      int kind = kind(s, i, unit);
      if (kind <= previous) {
        return false;
      }
      previous = kind;
    }
    return true;
  }

  /** Replaces characters that cannot be told apart in this cluster once it is rendered. */
  private static void unifyLookalikes(char[] s, int len) {
    boolean vowelAbove = false;
    for (int i = 1; i < len; i++) {
      if (s[i] == '\u178F' && s[i - 1] == COENG) {
        s[i] = '\u178A'; // subscript TA = subscript DA
      }
      vowelAbove |= isVowelAbove(s[i]);
    }
    if (vowelAbove) {
      for (int i = 1; i < len; i++) {
        if (s[i] == '\u17BB' || s[i] == '\u17C9') {
          s[i] = '\u17CA'; // U = MUUSIKATOAN = TRIISAP
        }
      }
    }
  }

  private static boolean isVowelAbove(char c) {
    return (c >= '\u17B7' && c <= '\u17BA') || c == '\u17BE';
  }

  /** A subscript is COENG + letter. Everything else is a single character. */
  private static int unitLength(char[] s, int i, int len) {
    return s[i] == COENG && i + 1 < len ? 2 : 1;
  }

  private static int kind(char[] s, int i, int unit) {
    char c = s[i];
    if (c == COENG) {
      return unit > 1 && s[i + 1] == RO ? SUBSCRIPT_RO : SUBSCRIPT;
    } else if (c >= '\u17B6' && c <= '\u17C5') {
      return VOWEL;
    } else if (isShifter(c)) {
      return SHIFTER;
    } else if (c == '\u17CC') {
      return ROBAT;
    } else if (c == '\u17C7' || c == '\u17C8') {
      return SPACING;
    }
    return NONSPACING;
  }

  private static boolean isShifter(char c) {
    return c == '\u17C9' || c == '\u17CA';
  }

  private static boolean matches(char[] a, int aFrom, char[] b, int bFrom, int len) {
    for (int i = 0; i < len; i++) {
      if (a[aFrom + i] != b[bFrom + i]) {
        return false;
      }
    }
    return true;
  }

  /** Copies scratch back, joining vowels that were typed as two visible halves. */
  private int composeVowels(char[] s, int len) {
    int out = 0;
    for (int i = 0; i < len; i++) {
      char c = scratch[i];
      if (i + 1 < len) {
        char next = scratch[i + 1];
        if ((c == '\u17C1' && next == '\u17B8') || (c == '\u17B8' && next == '\u17C1')) {
          c = '\u17BE'; // E + II = OE
          i++;
        } else if (c == '\u17C1' && next == '\u17B6') {
          c = '\u17C4'; // E + AA = OO
          i++;
        }
      }
      if (out > 1 && s[out - 1] == c) {
        continue; // the same vowel was typed twice, once in halves
      }
      s[out++] = c;
    }
    return out;
  }
}
