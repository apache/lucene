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
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.standard.StandardTokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.BaseTokenStreamTestCase;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.QueryBuilder;

/** Test the Khmer analyzer, including the searches that motivated it. */
public class TestKhmerAnalyzer extends BaseTokenStreamTestCase {

  /** Song title: "Always thinking of you" */
  private static final String TITLE = "នឹកអូនជានិច្ច";

  private static int count(Analyzer analyzer, String text, String query) throws IOException {
    return count(analyzer, text, new QueryBuilder(analyzer).createBooleanQuery("title", query));
  }

  private static int count(Analyzer analyzer, String text, Query query) throws IOException {
    try (Directory dir = newDirectory()) {
      try (RandomIndexWriter w =
          new RandomIndexWriter(random(), dir, newIndexWriterConfig(analyzer))) {
        Document doc = new Document();
        doc.add(new TextField("title", text, Field.Store.NO));
        w.addDocument(doc);
      }
      try (IndexReader reader = DirectoryReader.open(dir)) {
        return new IndexSearcher(reader).count(query);
      }
    }
  }

  public void testFindsPartOfTitle() throws IOException {
    try (Analyzer khmer = new KhmerAnalyzer();
        Analyzer standard = new StandardAnalyzer()) {
      for (String query :
          new String[] {
            "ជានិច្ច", // the last word
            "ជានិច", // the last word without its final subscript
            "អូនជានិច្ច", // the end of the title
            "និកអូនជានិច្ច" // one wrong vowel
          }) {
        assertEquals(query, 1, count(khmer, TITLE, query));
        // documents the behaviour this analyzer exists to fix
        assertEquals(query, 0, count(standard, TITLE, query));
      }
      assertEquals(0, count(khmer, TITLE, "ភ្នំពេញ"));
    }
  }

  /** Many common words are one cluster: index unigrams and bigrams, search with bigrams. */
  public void testFindsWordOfOneCluster() throws IOException {
    String title = "ចម្រៀងអ្នកលក់ផ្កា"; // "Song of the flower seller"
    Analyzer unigramsAndBigrams =
        new Analyzer() {
          @Override
          protected TokenStreamComponents createComponents(String fieldName) {
            Tokenizer source = new StandardTokenizer();
            return new TokenStreamComponents(source, new KhmerBigramFilter(source, true));
          }
        };
    try (Analyzer index = unigramsAndBigrams;
        Analyzer search = new KhmerAnalyzer()) {
      QueryBuilder builder = new QueryBuilder(search);
      for (String query : new String[] {"ផ្កា", "លក់ផ្កា", "ចម្រៀង", title}) {
        assertEquals(query, 1, count(index, title, builder.createBooleanQuery("title", query)));
        assertEquals(query, 1, count(index, title, builder.createPhraseQuery("title", query)));
      }
      assertEquals(0, count(index, title, builder.createBooleanQuery("title", "ស្រី")));
      // without unigrams in the index it is not found
      assertEquals(0, count(search, title, "ផ្កា"));
    }
  }

  /** The last cluster is incomplete, so its bigram is only a prefix of the one in the title. */
  public void testFindsUnfinishedWord() throws IOException {
    try (Analyzer khmer = new KhmerAnalyzer()) {
      for (String[] c : new String[][] {{TITLE, "និច"}, {TITLE, "អូនជ"}, {"លួចស្រឡាញ់", "ស្រឡ"}}) {
        List<String> terms = terms(khmer, c[1]);
        Term last = new Term("title", terms.get(terms.size() - 1));
        assertEquals(c[1], 0, count(khmer, c[0], new TermQuery(last)));
        assertEquals(c[1], 1, count(khmer, c[0], new PrefixQuery(last)));
      }
    }
  }

  public void testFindsOtherTypingOrder() throws IOException {
    try (Analyzer khmer = new KhmerAnalyzer()) {
      assertEquals(
          1,
          count(
              khmer,
              "\u179F\u1784\u17D2\u1783\u17B9\u1798",
              "\u179F\u1784\u17B9\u17D2\u1783\u1798"));
    }
  }

  /** Pairs of spellings found as redirects or duplicate titles on Khmer Wikipedia. */
  public void testSpellingsOfTheSameWord() throws IOException {
    String[][] pairs = {
      {"អណ្តូង", "អណ្ដូង"},
      {"នរោត្តម", "នរោត្ដម"},
      {"ប៊្រូការ", "ប្រ៊ូការ"},
      {"ភាសាអេស៉្បាញ", "ភាសាអេស្ប៉ាញ"},
      {"អាសុីអាគ្នេយ៍", "អាស៊ីអាគ្នេយ៍"},
      {"អ៉ីហ្វួងទី", "អ៊ីហ្វួងទី"},
      {"ប្រាសាទសិង្ហ", "ប្រាសាទសឹង្ហ"},
    };
    try (Analyzer a = new KhmerAnalyzer()) {
      for (String[] pair : pairs) {
        assertNotEquals(pair[0], pair[1]);
        assertEquals(pair[0], terms(a, pair[0]), terms(a, pair[1]));
      }
      // vowels typed in two halves: E + AA for OO, E + II for OE
      assertEquals(terms(a, "\u1791\u17C4\u179F"), terms(a, "\u1791\u17C1\u17B6\u179F"));
      assertEquals(terms(a, "\u1794\u17BE\u1780"), terms(a, "\u1794\u17C1\u17B8\u1780"));
      // different words stay different
      assertNotEquals(terms(a, "មាស"), terms(a, "ម៉ាស"));
    }
  }

  private static List<String> terms(Analyzer analyzer, String text) throws IOException {
    List<String> terms = new ArrayList<>();
    try (TokenStream stream = analyzer.tokenStream("dummy", text)) {
      CharTermAttribute term = stream.addAttribute(CharTermAttribute.class);
      stream.reset();
      while (stream.incrementToken()) {
        terms.add(term.toString());
      }
      stream.end();
    }
    return terms;
  }

  public void testDigitsAndLatin() throws IOException {
    try (Analyzer a = new KhmerAnalyzer()) {
      assertAnalyzesTo(a, "ឆ្នាំ២០២៤ ABC", new String[] {"ឆ្នាំ", "2024", "abc"});
    }
  }

  public void testRandomStrings() throws Exception {
    try (Analyzer a = new KhmerAnalyzer()) {
      checkRandomData(random(), a, 200 * RANDOM_MULTIPLIER);
    }
  }
}
