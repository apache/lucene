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

import java.io.IOException;
import org.apache.lucene.tests.search.BaseDocIdStreamTestCase;
import org.apache.lucene.tests.util.TestUtil;

public class TestRangeDocIdStream extends BaseDocIdStreamTestCase {

  @Override
  protected int[] randomDocs() {
    int min = random().nextInt(1000);
    int[] docs = new int[TestUtil.nextInt(random(), 1, 300)];
    for (int i = 0; i < docs.length; ++i) {
      docs[i] = min + i;
    }
    return docs;
  }

  @Override
  protected DocIdStream newStream(int[] docs) {
    return new RangeDocIdStream(docs[0], docs[docs.length - 1] + 1);
  }

  public void testIntoArrayFillsArray() throws IOException {
    RangeDocIdStream stream = new RangeDocIdStream(42, 100);
    int[] array = new int[16];
    int o = array.length;
    int count = array.length;

    for (int i = 42; i < 100; ++i) {
      if (o == count) {
        count = stream.intoArray(array);
        o = 0;
        // Unlike what the DocIdStream contract allows, ranges always fill the array
        if (100 - i >= array.length) {
          assertEquals(array.length, count);
        }
      }
      assertEquals(i, array[o++]);
    }
    assertEquals(count, o);
  }
}
