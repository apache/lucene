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

import org.apache.lucene.tests.util.LuceneTestCase;

/** Test the canonical ordering of single clusters. */
public class TestKhmerNormalizer extends LuceneTestCase {

  private static String reorder(String s) {
    char[] buffer = s.toCharArray();
    for (int i = 0; i < buffer.length; i++) {
      buffer[i] = KhmerNormalizer.fold(buffer[i]);
    }
    return new String(buffer, 0, new KhmerNormalizer().reorder(buffer, buffer.length));
  }

  public void testCanonicalOrderIsKept() {
    for (String s : new String[] {"ក", "ង្ឃិ", "ញុំ", "ច្ច", "ប៊ុ", "ប៉ុ", "ប៊្រូ"}) {
      assertEquals(s, reorder(s));
    }
  }

  public void testVowelBeforeSubscript() {
    assertEquals("\u1784\u17D2\u1783\u17B8", reorder("\u1784\u17B8\u17D2\u1783"));
  }

  public void testSubscriptRoIsLast() {
    assertEquals(
        "\u179F\u17D2\u178A\u17D2\u179A\u17B8", reorder("\u179F\u17D2\u179A\u17D2\u178A\u17B8"));
  }

  public void testSignBeforeVowel() {
    assertEquals("\u1789\u17BB\u17C6", reorder("\u1789\u17C6\u17BB"));
    assertEquals("\u1794\u17CA\u17BB", reorder("\u1794\u17BB\u17CA"));
  }

  public void testSplitVowels() {
    assertEquals("\u1780\u17BE", reorder("\u1780\u17C1\u17B8"));
    assertEquals("\u1780\u17BE", reorder("\u1780\u17B8\u17C1"));
    assertEquals("\u1780\u17C4", reorder("\u1780\u17C1\u17B6"));
  }

  public void testRepeatedSign() {
    assertEquals("\u1780\u17B7", reorder("\u1780\u17B7\u17B7"));
    // the same vowel twice, typed in halves or once whole
    assertEquals("\u1780\u17C4", reorder("\u1780\u17C1\u17B6\u17C1\u17B6"));
    assertEquals("\u1780\u17C4", reorder("\u1780\u17C4\u17C1\u17B6"));
    assertEquals("\u1780\u17BE", reorder("\u1780\u17C1\u17B8\u17C1\u17B8"));
  }

  /** The shifter belongs before the subscript, but people also type it after. */
  public void testShifterAfterSubscript() {
    assertEquals("\u1794\u17CA\u17D2\u179A\u17BC", reorder("\u1794\u17D2\u179A\u17CA\u17BC"));
    assertEquals("\u179F\u17C9\u17D2\u1794", reorder("\u179F\u17D2\u1794\u17C9"));
  }

  public void testSubscriptTaAndDa() {
    assertEquals(reorder("\u178E\u17D2\u178A\u17BC"), reorder("\u178E\u17D2\u178F\u17BC"));
    // only the subscripts look the same
    assertNotEquals(reorder("\u178A\u17B6"), reorder("\u178F\u17B6"));
  }

  public void testShifterWithVowelAbove() {
    String expected = "\u179F\u17CA\u17B8";
    assertEquals(expected, reorder("\u179F\u17CA\u17B8"));
    assertEquals(expected, reorder("\u179F\u17C9\u17B8"));
    assertEquals(expected, reorder("\u179F\u17BB\u17B8"));
    assertEquals(expected, reorder("\u179F\u17B8\u17BB"));
    // without a vowel above, the signs look different and stay different
    assertNotEquals(reorder("\u1794\u17CA\u17B6"), reorder("\u1794\u17C9\u17B6"));
    assertNotEquals(reorder("\u1794\u17BB"), reorder("\u1794\u17CA"));
  }

  public void testVowelYAndI() {
    assertEquals(reorder("\u1793\u17B7"), reorder("\u1793\u17B9"));
    // the long vowels II and YY are not mixed up in practice
    assertNotEquals(reorder("\u1793\u17B8"), reorder("\u1793\u17BA"));
  }

  public void testReplacedCharacters() {
    assertEquals("\u17A2", reorder("\u17A3"));
    assertEquals("\u17B1", reorder("\u17B2"));
    assertEquals("\u1780\u17C6", reorder("\u1780\u17D3"));
    assertEquals("\u1780\u17D1", reorder("\u1780\u17DD"));
  }

  /** Reordering twice gives the same result as reordering once, and never grows the cluster. */
  public void testIdempotentOnRandomClusters() {
    for (int iter = 0; iter < 10_000 * RANDOM_MULTIPLIER; iter++) {
      StringBuilder sb = new StringBuilder().append((char) random().nextInt(0x1780, 0x17A3));
      int units = random().nextInt(6);
      for (int i = 0; i < units; i++) {
        if (random().nextBoolean()) {
          sb.append(KhmerNormalizer.COENG).append((char) random().nextInt(0x1780, 0x17A3));
        } else {
          sb.append((char) random().nextInt(0x17B6, 0x17D2));
        }
      }
      String once = reorder(sb.toString());
      assertTrue(once.length() <= sb.length());
      assertEquals(once, reorder(once));
    }
  }
}
