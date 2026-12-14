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
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.FixedBitSet;

/**
 * Tests {@link LeafCollector#collect(FixedBitSet, int)} when the window {@code [base, base +
 * length)} extends past the last valid doc ID, and even overflows {@code int}.
 */
public class TestLeafCollectorBitSet extends LuceneTestCase {

  private static final int BASE = Integer.MAX_VALUE - 100;
  private static final int[] DOCS = {BASE, BASE + 7, BASE + 64, Integer.MAX_VALUE - 1};

  private static FixedBitSet window() {
    // length() is much larger than what fits in [BASE, Integer.MAX_VALUE]
    FixedBitSet bits = new FixedBitSet(1024);
    for (int doc : DOCS) {
      bits.set(doc - BASE);
    }
    return bits;
  }

  private static LeafCollector recording(List<Integer> out) {
    return new LeafCollector() {
      @Override
      public void setScorer(Scorable scorer) {}

      @Override
      public void collect(int doc) {
        out.add(doc);
      }
    };
  }

  private static void assertDocs(List<Integer> collected) {
    assertEquals(DOCS.length, collected.size());
    for (int i = 0; i < DOCS.length; ++i) {
      assertEquals(DOCS[i], collected.get(i).intValue());
    }
  }

  public void testDefaultImplementation() throws IOException {
    List<Integer> collected = new ArrayList<>();
    recording(collected).collect(window(), BASE);
    assertDocs(collected);
  }

  public void testMultiCollectorAndTotalHitCount() throws IOException {
    List<Integer> recorded = new ArrayList<>();
    TotalHitCountCollector counter = new TotalHitCountCollector();
    Collector recorder =
        new SimpleCollector() {
          @Override
          public void collect(int doc) {
            recorded.add(doc);
          }

          @Override
          public ScoreMode scoreMode() {
            return ScoreMode.COMPLETE_NO_SCORES;
          }
        };
    // Context is unused by these collectors
    LeafCollector multi = MultiCollector.wrap(counter, recorder).getLeafCollector(null);
    multi.collect(window(), BASE);
    assertDocs(recorded);
    assertEquals(DOCS.length, counter.getTotalHits());
  }
}
