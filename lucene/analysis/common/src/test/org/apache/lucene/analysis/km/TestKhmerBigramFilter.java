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

import java.io.IOException;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.core.KeywordTokenizer;
import org.apache.lucene.analysis.standard.StandardTokenizer;
import org.apache.lucene.tests.analysis.BaseTokenStreamTestCase;
import org.apache.lucene.tests.util.TestUtil;

/** Test the KhmerBigramFilter */
public class TestKhmerBigramFilter extends BaseTokenStreamTestCase {
  private Analyzer bigrams;
  private Analyzer unibi;

  private static Analyzer analyzer(boolean outputUnigrams) {
    return analyzer(outputUnigrams, true);
  }

  private static Analyzer analyzer(boolean outputUnigrams, boolean outputBigrams) {
    return new Analyzer() {
      @Override
      protected TokenStreamComponents createComponents(String fieldName) {
        Tokenizer t = new StandardTokenizer();
        return new TokenStreamComponents(
            t, new KhmerBigramFilter(t, outputUnigrams, outputBigrams));
      }
    };
  }

  @Override
  public void setUp() throws Exception {
    super.setUp();
    bigrams = analyzer(false);
    unibi = analyzer(true);
  }

  @Override
  public void tearDown() throws Exception {
    bigrams.close();
    unibi.close();
    super.tearDown();
  }

  public void testBigrams() throws IOException {
    assertAnalyzesTo(
        bigrams,
        "ជានិច្ច",
        new String[] {"ជានិ", "និច្ច"},
        new int[] {0, 2},
        new int[] {4, 7},
        new String[] {"<SOUTHEAST_ASIAN>", "<SOUTHEAST_ASIAN>"},
        new int[] {1, 1});
  }

  public void testUnigramsAndBigrams() throws IOException {
    assertAnalyzesTo(
        unibi,
        "ជានិច្ច",
        new String[] {"ជា", "ជានិ", "និ", "និច្ច", "ច្ច"},
        new int[] {0, 0, 2, 2, 4},
        new int[] {2, 4, 4, 7, 7},
        new String[] {
          "<SOUTHEAST_ASIAN>",
          "<SOUTHEAST_ASIAN>",
          "<SOUTHEAST_ASIAN>",
          "<SOUTHEAST_ASIAN>",
          "<SOUTHEAST_ASIAN>"
        },
        new int[] {1, 0, 1, 0, 1},
        new int[] {1, 2, 1, 2, 1});
  }

  public void testOnlyUnigrams() throws IOException {
    try (Analyzer unigrams = analyzer(true, false)) {
      assertAnalyzesTo(
          unigrams,
          "abc ជានិច្ច ស្រី",
          new String[] {"abc", "ជា", "និ", "ច្ច", "ស្រី"},
          new int[] {0, 4, 6, 8, 12},
          new int[] {3, 6, 8, 11, 16},
          new int[] {1, 1, 1, 1, 1});
      // one wrong letter in a short word breaks both bigrams, but not the other two clusters
      assertAnalyzesTo(unigrams, "ជាមិច្ច", new String[] {"ជា", "មិ", "ច្ច"});
      checkRandomData(random(), unigrams, 100 * RANDOM_MULTIPLIER);
    }
  }

  public void testNoOutput() {
    expectThrows(
        IllegalArgumentException.class,
        () -> new KhmerBigramFilter(new KeywordTokenizer(), false, false));
  }

  public void testSingleCluster() throws IOException {
    assertAnalyzesTo(bigrams, "ស្រី", new String[] {"ស្រី"}, new int[] {0}, new int[] {4});
    assertAnalyzesTo(unibi, "ស្រី", new String[] {"ស្រី"}, new int[] {0}, new int[] {4});
  }

  public void testMixedText() throws IOException {
    assertAnalyzesTo(
        bigrams,
        "abc ស្រី ជានិច្ច 2024 ដី",
        new String[] {"abc", "ស្រី", "ជានិ", "និច្ច", "2024", "ដី"},
        new int[] {0, 4, 9, 11, 17, 22},
        new int[] {3, 8, 13, 16, 21, 24},
        new int[] {1, 1, 1, 1, 1, 1});
    assertAnalyzesTo(
        unibi,
        "ស្រី ដី abc",
        new String[] {"ស្រី", "ដី", "abc"},
        new int[] {0, 5, 8},
        new int[] {4, 7, 11},
        new int[] {1, 1, 1});
  }

  public void testOtherScriptsAreUnchanged() throws IOException {
    assertAnalyzesTo(bigrams, "สวัสดี", new String[] {"สวัสดี"});
    assertAnalyzesTo(bigrams, "မြန်မာ", new String[] {"မြန်မာ"});
    assertAnalyzesTo(bigrams, "ລາວ", new String[] {"ລາວ"});
    assertAnalyzesTo(bigrams, "हिन्दी", new String[] {"हिन्दी"});
  }

  /** The same word typed in two orders. Offsets still refer to the original text. */
  public void testTypingOrder() throws IOException {
    String[] expected = {"សង្ឃិ", "ង្ឃិម"};
    int[] starts = {0, 1};
    int[] ends = {5, 6};
    assertAnalyzesTo(bigrams, "\u179F\u1784\u17D2\u1783\u17B9\u1798", expected, starts, ends);
    assertAnalyzesTo(bigrams, "\u179F\u1784\u17B9\u17D2\u1783\u1798", expected, starts, ends);
  }

  public void testInvisibleCharacters() throws IOException {
    // ZERO WIDTH NON-JOINER and an inherent vowel inside a cluster
    assertAnalyzesTo(
        bigrams,
        "\u1787\u200C\u17B6\u1793\u17B4\u17B7",
        new String[] {"ជានិ"},
        new int[] {0},
        new int[] {6});
  }

  /** The repetition sign is common, and must not keep the run around it from being split. */
  public void testRepetitionSign() throws IOException {
    assertAnalyzesTo(
        bigrams,
        "ផ្សេងៗទៀត",
        new String[] {"ផ្សេង", "ងទៀ", "ទៀត"},
        new int[] {0, 4, 6},
        new int[] {5, 8, 9});
  }

  public void testFormatCharacters() throws IOException {
    for (String c : new String[] {"\u200C", "\u200D", "\u2060", "\u200E", "\uFEFF"}) {
      assertAnalyzesTo(bigrams, "ជា" + c + "និ", new String[] {"ជានិ"});
    }
  }

  /** An unfinished subscript, as when the user is still typing. */
  public void testTrailingCoeng() throws IOException {
    assertAnalyzesTo(bigrams, "ជានិច\u17D2", new String[] {"ជានិ", "និច"});
  }

  /** StandardTokenizer cuts runs at 255 chars. Clusters and bigrams must not notice. */
  public void testLongRun() throws IOException {
    String word = "ជានិច្ច"; // 7 chars, so the cut falls inside a cluster
    String text = word.repeat(100);
    int n = 300;
    String[] clusters = {"ជា", "និ", "ច្ច"};
    int[] offsets = {0, 2, 4, 7};
    String[] terms = new String[n - 1];
    int[] starts = new int[n - 1];
    int[] ends = new int[n - 1];
    for (int i = 0; i < n - 1; i++) {
      int j = i + 1;
      terms[i] = clusters[i % 3] + clusters[j % 3];
      starts[i] = i / 3 * 7 + offsets[i % 3];
      ends[i] = j / 3 * 7 + offsets[j % 3 + 1];
    }
    assertAnalyzesTo(bigrams, text, terms, starts, ends);
  }

  public void testMalformedCluster() throws IOException {
    // far more vowels than any real cluster has: must terminate and keep valid offsets
    checkAnalysisConsistency(random(), bigrams, true, "ក" + "\u17B6\u17B7".repeat(500));
    checkAnalysisConsistency(random(), unibi, true, "\u17D2".repeat(500) + "ក");
  }

  public void testRandomStrings() throws Exception {
    checkRandomData(random(), bigrams, 200 * RANDOM_MULTIPLIER);
    checkRandomData(random(), unibi, 200 * RANDOM_MULTIPLIER);
  }

  public void testRandomKhmer() throws Exception {
    for (int i = 0; i < 1000 * RANDOM_MULTIPLIER; i++) {
      StringBuilder sb = new StringBuilder();
      int length = TestUtil.nextInt(random(), 1, 600);
      for (int j = 0; j < length; j++) {
        int kind = random().nextInt(40);
        sb.append(
            kind == 0
                ? ' '
                : kind == 1 ? '\u200B' : (char) TestUtil.nextInt(random(), 0x1780, 0x17DD));
      }
      checkAnalysisConsistency(random(), bigrams, random().nextBoolean(), sb.toString());
      checkAnalysisConsistency(random(), unibi, random().nextBoolean(), sb.toString());
    }
  }

  public void testEmptyTerm() throws IOException {
    try (Analyzer a =
        new Analyzer() {
          @Override
          protected TokenStreamComponents createComponents(String fieldName) {
            Tokenizer t = new KeywordTokenizer();
            return new TokenStreamComponents(t, new KhmerBigramFilter(t));
          }
        }) {
      checkOneTerm(a, "", "");
    }
  }
}
