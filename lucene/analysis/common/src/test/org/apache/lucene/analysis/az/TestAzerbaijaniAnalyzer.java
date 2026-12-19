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
package org.apache.lucene.analysis.az;

import java.io.IOException;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.CharArraySet;
import org.apache.lucene.tests.analysis.BaseTokenStreamTestCase;
import org.apache.lucene.util.BytesRef;

public class TestAzerbaijaniAnalyzer extends BaseTokenStreamTestCase {
  /** This test fails with NPE when the stopwords file is missing in classpath */
  public void testResourcesAvailable() {
    new AzerbaijaniAnalyzer().close();
  }

  /** test stopwords and stemming */
  public void testBasics() throws IOException {
    Analyzer a = new AzerbaijaniAnalyzer();
    // stemming
    checkOneTerm(a, "kitablarda", "kitab");
    checkOneTerm(a, "şəhərlərində", "şəhər");
    // a final k or q that became y or ğ before a vowel is written back
    checkOneTerm(a, "dəstəyi", "dəstək");
    checkOneTerm(a, "avadanlığı", "avadanlıq");
    // stopword
    assertAnalyzesTo(a, "və", new String[] {});
    a.close();
  }

  /** test lower-casing of dotted and dotless i */
  public void testLowerCase() throws IOException {
    Analyzer a = new AzerbaijaniAnalyzer();
    // I is the capital of ı: lower-cased as i, qizlar would not be stemmed
    checkOneTerm(a, "QIZLAR", "qız");
    checkOneTerm(a, "İnsanlar", "insan");
    checkOneTerm(a, "İSTİQAMƏTİNDƏ", "istiqamət");
    assertEquals(new BytesRef("qızlar"), a.normalize("dummy", "QIZLAR"));
    a.close();
  }

  /** test that an apostrophe inside a word is kept */
  public void testApostrophe() throws IOException {
    Analyzer a = new AzerbaijaniAnalyzer();
    checkOneTerm(a, "mə'lum", "mə'lum");
    a.close();
  }

  /** test use of exclusion set */
  public void testExclude() throws IOException {
    CharArraySet exclusionSet = new CharArraySet(asSet("kitablarda"), false);
    Analyzer a = new AzerbaijaniAnalyzer(AzerbaijaniAnalyzer.getDefaultStopSet(), exclusionSet);
    checkOneTerm(a, "kitablarda", "kitablarda");
    checkOneTerm(a, "kitablar", "kitab");
    a.close();
  }

  /** blast some random strings through the analyzer */
  public void testRandomStrings() throws Exception {
    Analyzer analyzer = new AzerbaijaniAnalyzer();
    checkRandomData(random(), analyzer, 200 * RANDOM_MULTIPLIER);
    analyzer.close();
  }
}
