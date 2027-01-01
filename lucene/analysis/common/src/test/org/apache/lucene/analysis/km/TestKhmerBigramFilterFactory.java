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

import java.io.Reader;
import java.io.StringReader;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.tests.analysis.BaseTokenStreamFactoryTestCase;

/** Simple tests to ensure the Khmer bigram factory is working. */
public class TestKhmerBigramFilterFactory extends BaseTokenStreamFactoryTestCase {
  public void testDefaults() throws Exception {
    Reader reader = new StringReader("ជានិច្ច");
    TokenStream stream = whitespaceMockTokenizer(reader);
    stream = tokenFilterFactory("khmerBigram").create(stream);
    assertTokenStreamContents(stream, new String[] {"ជានិ", "និច្ច"});
  }

  public void testUnigrams() throws Exception {
    Reader reader = new StringReader("ជានិច្ច");
    TokenStream stream = whitespaceMockTokenizer(reader);
    stream = tokenFilterFactory("khmerBigram", "outputUnigrams", "true").create(stream);
    assertTokenStreamContents(stream, new String[] {"ជា", "ជានិ", "និ", "និច្ច", "ច្ច"});
  }

  public void testOnlyUnigrams() throws Exception {
    Reader reader = new StringReader("ជានិច្ច");
    TokenStream stream = whitespaceMockTokenizer(reader);
    stream = tokenFilterFactory("khmerBigram", "outputBigrams", "false").create(stream);
    assertTokenStreamContents(stream, new String[] {"ជា", "និ", "ច្ច"});
  }

  public void testBogusArguments() throws Exception {
    IllegalArgumentException expected =
        expectThrows(
            IllegalArgumentException.class,
            () -> tokenFilterFactory("khmerBigram", "bogusArg", "bogusValue"));
    assertTrue(expected.getMessage().contains("Unknown parameters"));
  }
}
