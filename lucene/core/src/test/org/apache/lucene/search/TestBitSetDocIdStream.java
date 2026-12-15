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
package org.apache.lucene.search;

import org.apache.lucene.tests.search.BaseDocIdStreamTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.FixedBitSet;

public class TestBitSetDocIdStream extends BaseDocIdStreamTestCase {

  @Override
  protected int[] randomDocs() {
    int min = random().nextInt(1000);
    int length = random().nextInt(300);
    // From fully dense to ~10% dense
    int inverseDensity = TestUtil.nextInt(random(), 1, 10);
    int[] docs = new int[length];
    int numDocs = 0;
    for (int i = 0; i < length; ++i) {
      if (random().nextInt(inverseDensity) == 0) {
        docs[numDocs++] = min + i;
      }
    }
    return ArrayUtil.copyOfSubArray(docs, 0, numDocs);
  }

  @Override
  protected DocIdStream newStream(int[] docs) {
    // The bit set may start before the first doc and end after the last doc
    int first = docs.length == 0 ? random().nextInt(1000) : docs[0];
    int end = docs.length == 0 ? first : docs[docs.length - 1] + 1;
    int offset = first - random().nextInt(Math.min(first, 100) + 1);
    FixedBitSet bitSet = new FixedBitSet(end - offset + random().nextInt(100));
    for (int doc : docs) {
      bitSet.set(doc - offset);
    }
    return new BitSetDocIdStream(bitSet, offset);
  }
}
