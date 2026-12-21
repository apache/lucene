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
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.FixedBitSet;

public class TestCachingCollector extends LuceneTestCase {

  private static final double ONE_BYTE = 1.0 / (1024 * 1024); // 1 byte out of MB

  private static class MockScorable extends Scorable {

    @Override
    public float score() {
      return 0;
    }
  }

  private static class NoOpCollector extends SimpleCollector {

    @Override
    public void collect(int doc) throws IOException {}

    @Override
    public ScoreMode scoreMode() {
      return ScoreMode.COMPLETE_NO_SCORES;
    }
  }

  public void testBasic() throws Exception {
    for (boolean cacheScores : new boolean[] {false, true}) {
      CachingCollector cc = CachingCollector.create(new NoOpCollector(), cacheScores, 1.0);
      LeafCollector acc = cc.getLeafCollector(null);
      acc.setScorer(new MockScorable());

      // collect 1000 docs
      for (int i = 0; i < 1000; i++) {
        acc.collect(i);
      }
      acc.finish();

      // now replay them
      cc.replay(
          new SimpleCollector() {
            int prevDocID = -1;

            @Override
            public void collect(int doc) {
              assertEquals(prevDocID + 1, doc);
              prevDocID = doc;
            }

            @Override
            public ScoreMode scoreMode() {
              return ScoreMode.COMPLETE_NO_SCORES;
            }
          });
    }
  }

  public void testIllegalStateOnReplay() throws Exception {
    CachingCollector cc = CachingCollector.create(new NoOpCollector(), true, 50 * ONE_BYTE);
    LeafCollector acc = cc.getLeafCollector(null);
    acc.setScorer(new MockScorable());

    // collect 130 docs, this should be enough for triggering cache abort.
    for (int i = 0; i < 130; i++) {
      acc.collect(i);
    }

    assertFalse("CachingCollector should not be cached due to low memory limit", cc.isCached());

    expectThrows(
        IllegalStateException.class,
        () -> {
          cc.replay(new NoOpCollector());
        });
  }

  public void testCachedArraysAllocation() throws Exception {
    // tests the cached arrays allocation -- if the 'nextLength' was too high,
    // caching would terminate even if a smaller length would suffice.

    // set RAM limit enough for 150 docs + random(10000)
    int numDocs = random().nextInt(10000) + 150;
    for (boolean cacheScores : new boolean[] {false, true}) {
      int bytesPerDoc = cacheScores ? 8 : 4;
      CachingCollector cc =
          CachingCollector.create(
              new NoOpCollector(), cacheScores, bytesPerDoc * ONE_BYTE * numDocs);
      LeafCollector acc = cc.getLeafCollector(null);
      acc.setScorer(new MockScorable());
      for (int i = 0; i < numDocs; i++) acc.collect(i);
      assertTrue(cc.isCached());

      // The 151's document should terminate caching
      acc.collect(numDocs);
      assertFalse(cc.isCached());
    }
  }

  public void testNoWrappedCollector() throws Exception {
    for (boolean cacheScores : new boolean[] {false, true}) {
      // create w/ null wrapped collector, and test that the methods work
      CachingCollector cc = CachingCollector.create(cacheScores, 50 * ONE_BYTE);
      LeafCollector acc = cc.getLeafCollector(null);
      acc.setScorer(new MockScorable());
      acc.collect(0);

      assertTrue(cc.isCached());
      acc.finish();
      cc.replay(new NoOpCollector());
    }
  }

  private static class RecordingCollector extends SimpleCollector {
    final List<Integer> docs = new ArrayList<>();

    @Override
    public void collect(int doc) {
      docs.add(doc);
    }

    @Override
    public ScoreMode scoreMode() {
      return ScoreMode.COMPLETE_NO_SCORES;
    }
  }

  public void testBitSetBatchesAndRangesAreCachedAndReplayed() throws Exception {
    for (boolean cacheScores : new boolean[] {false, true}) {
      RecordingCollector wrapped = new RecordingCollector();
      CachingCollector cc = CachingCollector.create(wrapped, cacheScores, 1.0);
      LeafCollector acc = cc.getLeafCollector(null);
      acc.setScorer(new MockScorable());
      List<Integer> expected = new ArrayList<>();
      int doc = 0;
      for (int iter = 0; iter < 200; ++iter) {
        switch (random().nextInt(3)) {
          case 0 -> {
            acc.collect(doc);
            expected.add(doc);
            doc += 1 + random().nextInt(3);
          }
          case 1 -> {
            int length = 1 + random().nextInt(300);
            FixedBitSet window = new FixedBitSet(length + random().nextInt(100));
            for (int i = 0; i < length; ++i) {
              if (random().nextInt(4) == 0) {
                window.set(i);
                expected.add(doc + i);
              }
            }
            acc.collect(window, doc);
            doc += length;
          }
          default -> {
            int length = 1 + random().nextInt(50);
            acc.collectRange(doc, doc + length);
            for (int i = 0; i < length; ++i) {
              expected.add(doc + i);
            }
            doc += length;
          }
        }
      }
      acc.finish();
      assertTrue(cc.isCached());
      RecordingCollector replayed = new RecordingCollector();

      cc.replay(replayed);

      assertEquals(expected, wrapped.docs);
      assertEquals(expected, replayed.docs);
    }
  }

  public void testBitSetBatchIsForwardedToWrappedCollectorAsBatch() throws Exception {
    List<Integer> receivedDocs = new ArrayList<>();
    Collector wrapped =
        new Collector() {
          @Override
          public LeafCollector getLeafCollector(LeafReaderContext context) {
            return new LeafCollector() {
              @Override
              public void setScorer(Scorable scorer) {}

              @Override
              public void collect(int doc) {
                fail("batches must not be split into single docs");
              }

              @Override
              public void collect(FixedBitSet bitSet, int docIdBase) throws IOException {
                bitSet.forEach(0, bitSet.length(), docIdBase, receivedDocs::add);
              }

              @Override
              public void collectRange(int min, int max) {
                for (int doc = min; doc < max; ++doc) {
                  receivedDocs.add(doc);
                }
              }
            };
          }

          @Override
          public ScoreMode scoreMode() {
            return ScoreMode.COMPLETE_NO_SCORES;
          }
        };
    CachingCollector cc = CachingCollector.create(wrapped, false, 1.0);
    LeafCollector acc = cc.getLeafCollector(null);
    acc.setScorer(new MockScorable());
    FixedBitSet batch = new FixedBitSet(128);
    batch.set(1);
    batch.set(100);

    acc.collect(batch, 64);
    acc.collectRange(500, 503);

    assertEquals(List.of(65, 164, 500, 501, 502), receivedDocs);
  }

  public void testBitSetBatchExceedingCacheLimitInvalidatesCache() throws Exception {
    int numDocs = random().nextInt(10000) + 150;
    for (boolean cacheScores : new boolean[] {false, true}) {
      int bytesPerDoc = cacheScores ? 8 : 4;
      RecordingCollector wrapped = new RecordingCollector();
      CachingCollector cc =
          CachingCollector.create(wrapped, cacheScores, bytesPerDoc * ONE_BYTE * numDocs);
      LeafCollector acc = cc.getLeafCollector(null);
      acc.setScorer(new MockScorable());
      FixedBitSet fitsInCache = new FixedBitSet(numDocs);
      fitsInCache.set(0, numDocs);
      FixedBitSet oneMoreDoc = new FixedBitSet(1);
      oneMoreDoc.set(0);

      acc.collect(fitsInCache, 0);
      assertTrue(cc.isCached());
      acc.collect(oneMoreDoc, numDocs);

      assertFalse(cc.isCached());
      assertEquals(numDocs + 1, wrapped.docs.size());
    }
  }
}
