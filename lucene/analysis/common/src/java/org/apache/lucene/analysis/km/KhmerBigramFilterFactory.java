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

import java.util.Map;
import org.apache.lucene.analysis.TokenFilterFactory;
import org.apache.lucene.analysis.TokenStream;

/**
 * Factory for {@link KhmerBigramFilter}.
 *
 * <pre><code class="language-xml">
 * &lt;fieldType name="text_km" class="solr.TextField"&gt;
 *   &lt;analyzer type="index"&gt;
 *     &lt;tokenizer class="solr.StandardTokenizerFactory"/&gt;
 *     &lt;filter class="solr.LowerCaseFilterFactory"/&gt;
 *     &lt;filter class="solr.KhmerBigramFilterFactory" outputUnigrams="true"/&gt;
 *   &lt;/analyzer&gt;
 *   &lt;analyzer type="query"&gt;
 *     &lt;tokenizer class="solr.StandardTokenizerFactory"/&gt;
 *     &lt;filter class="solr.LowerCaseFilterFactory"/&gt;
 *     &lt;filter class="solr.KhmerBigramFilterFactory" outputUnigrams="false"/&gt;
 *   &lt;/analyzer&gt;
 * &lt;/fieldType&gt;</code></pre>
 *
 * @since 11.0.0
 * @lucene.spi {@value #NAME}
 */
public class KhmerBigramFilterFactory extends TokenFilterFactory {

  /** SPI name */
  public static final String NAME = "khmerBigram";

  private final boolean outputUnigrams;
  private final boolean outputBigrams;

  /** Creates a new KhmerBigramFilterFactory */
  public KhmerBigramFilterFactory(Map<String, String> args) {
    super(args);
    outputBigrams = getBoolean(args, "outputBigrams", true);
    outputUnigrams = getBoolean(args, "outputUnigrams", outputBigrams == false);
    if (outputUnigrams == false && outputBigrams == false) {
      throw new IllegalArgumentException("outputUnigrams and outputBigrams cannot both be false");
    }
    if (!args.isEmpty()) {
      throw new IllegalArgumentException("Unknown parameters: " + args);
    }
  }

  /** Default ctor for compatibility with SPI */
  public KhmerBigramFilterFactory() {
    throw defaultCtorException();
  }

  @Override
  public TokenStream create(TokenStream input) {
    return new KhmerBigramFilter(input, outputUnigrams, outputBigrams);
  }
}
