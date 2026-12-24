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
package org.apache.lucene.codecs.fuse;

import java.io.IOException;
import java.util.Random;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.ByteArrayDataOutput;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;

/** Tests for {@link BinaryFuse8}, {@link BinaryFuse16} and {@link FuseHash}. */
public class TestBinaryFuseFilter extends LuceneTestCase {

  public void testZeroFalseNegativesRoundTrip() throws IOException {
    int[] sizes = {100, 1000, 10000, 50000};
    Random rnd = random();

    for (int size : sizes) {
      long[] keys = new long[size];
      for (int i = 0; i < size; i++) {
        keys[i] = rnd.nextLong();
      }
      BinaryFuse8 filter8 = BinaryFuse8.construct(keys);

      for (long key : keys) {
        assertTrue("FN before serialization in BinaryFuse8", filter8.mayContain(key));
      }

      byte[] bytes = new byte[size * 2 + 1024];
      ByteArrayDataOutput out = new ByteArrayDataOutput(bytes);
      filter8.serialize(out);

      ByteArrayDataInput in = new ByteArrayDataInput(bytes, 0, out.getPosition());
      BinaryFuse8 restored8 = BinaryFuse8.deserialize(in);

      for (long key : keys) {
        assertTrue("FN after serialization in BinaryFuse8", restored8.mayContain(key));
      }
    }
  }

  public void testFalsePositiveRate() {
    Random rnd = random();
    for (int size : new int[] {1, 10, 100, 1_000, 10_000}) {
      // Average over many filters: the rate of a single small filter varies a lot.
      int numFilters = Math.max(10, 2_000 / size);
      int queriesPerFilter = 2_000_000 / numFilters;
      int falsePositives8 = 0;
      int falsePositives16 = 0;
      for (int i = 0; i < numFilters; i++) {
        long[] keys = new long[size];
        for (int j = 0; j < size; j++) {
          keys[j] = rnd.nextLong();
        }
        BinaryFuse8 filter8 = BinaryFuse8.construct(keys.clone());
        BinaryFuse16 filter16 = BinaryFuse16.construct(keys.clone());
        for (int j = 0; j < queriesPerFilter; j++) {
          long absent = rnd.nextLong(); // collides with a key with negligible probability
          if (filter8.mayContain(absent)) {
            falsePositives8++;
          }
          if (filter16.mayContain(absent)) {
            falsePositives16++;
          }
        }
      }
      double queries = (double) numFilters * queriesPerFilter;
      double fpr8 = falsePositives8 / queries;
      double fpr16 = falsePositives16 / queries;
      if (VERBOSE) {
        System.out.println("size=" + size + " fpr8=" + fpr8 + " fpr16=" + fpr16);
      }
      // The expected rates are 1/256 (0.39%) and 1/65536 (0.0015%), whatever the size.
      assertEquals("BinaryFuse8 size=" + size, 1.0 / 256, fpr8, 0.0004);
      assertTrue("BinaryFuse16 size=" + size + " fpr=" + fpr16, fpr16 < 4.0 / 65536);
    }
  }

  public void testSmallSizes() {
    Random rnd = random();
    for (int size = 1; size <= 2000; size++) {
      long[] keys = new long[size];
      for (int i = 0; i < size; i++) {
        keys[i] = rnd.nextLong();
      }
      BinaryFuse8 filter8 = BinaryFuse8.construct(keys.clone());
      BinaryFuse16 filter16 = BinaryFuse16.construct(keys.clone());
      for (long key : keys) {
        assertTrue(filter8.mayContain(key));
        assertTrue(filter16.mayContain(key));
      }
    }
  }

  public void testDuplicates() {
    Random rnd = random();
    int distinct = 1 + rnd.nextInt(10_000);
    long[] keys = new long[distinct + rnd.nextInt(2 * distinct)];
    for (int i = 0; i < keys.length; i++) {
      keys[i] = i < distinct ? rnd.nextLong() : keys[rnd.nextInt(distinct)];
    }
    long[] original = keys.clone();
    BinaryFuse8 filter8 = BinaryFuse8.construct(keys.clone());
    BinaryFuse16 filter16 = BinaryFuse16.construct(keys.clone());
    for (long key : original) {
      assertTrue(filter8.mayContain(key));
      assertTrue(filter16.mayContain(key));
    }
  }

  public void testHashMatchesMurmur3() {
    Random rnd = random();
    for (int i = 0; i < 10_000; i++) {
      byte[] bytes = new byte[100];
      rnd.nextBytes(bytes);
      int offset = rnd.nextInt(10);
      BytesRef term = new BytesRef(bytes, offset, rnd.nextInt(90));
      long[] h = StringHelper.murmurhash3_x64_128(term);
      assertEquals(h[0] ^ Long.rotateLeft(h[1], 32), FuseHash.hash(term));
    }
  }

  public void testLayout() {
    assertEquals(new FuseLayout(4, 4, 12), FuseLayout.forSize(1));
    for (int size = 1; size <= 1_000_000; size += 1 + size / 10) {
      FuseLayout layout = FuseLayout.forSize(size);
      assertTrue(layout.arrayLength() >= size);
      assertEquals(layout.arrayLength(), layout.segmentCountLength() + 2 * layout.segmentLength());
    }
    // Close to the maximum array length
    assertTrue(FuseLayout.forSize(1_900_000_000).arrayLength() > 1_900_000_000);
    expectThrows(IllegalArgumentException.class, () -> FuseLayout.forSize(Integer.MAX_VALUE - 8));
  }

  public void testCorruptHeader() throws IOException {
    // segmentLength, segmentCountLength, number of fingerprints
    int[][] invalid = {
      {0, 4, 12}, // no segment
      {-4, 4, 12},
      {3, 3, 9}, // not a power of two
      {1 << 19, 1 << 19, 3 << 19}, // segments too long
      {4, 0, 8},
      {4, 6, 14}, // partial segment
      {4, 4, 11}, // fingerprints do not match the segments
      {4, 4, -1},
      {4, 4, Integer.MAX_VALUE}
    };
    for (int[] header : invalid) {
      byte[] bytes = new byte[64];
      ByteArrayDataOutput out = new ByteArrayDataOutput(bytes);
      out.writeInt(header[0]);
      out.writeInt(header[1]);
      out.writeLong(0L);
      out.writeInt(header[2]);
      expectThrows(
          CorruptIndexException.class,
          () -> BinaryFuse8.deserialize(new ByteArrayDataInput(bytes)));
      expectThrows(
          CorruptIndexException.class,
          () -> BinaryFuse16.deserialize(new ByteArrayDataInput(bytes)));
    }
  }

  public void testInvalidFingerprintBits() {
    expectThrows(
        IllegalArgumentException.class,
        () -> new BinaryFuseFilteringPostingsFormat(TestUtil.getDefaultPostingsFormat(), 12));
  }
}
