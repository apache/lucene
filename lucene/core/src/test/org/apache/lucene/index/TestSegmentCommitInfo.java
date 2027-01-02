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
package org.apache.lucene.index;

import java.io.IOException;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.Version;

public class TestSegmentCommitInfo extends LuceneTestCase {

  private static SegmentCommitInfo newTestSegmentCommitInfo(
      Directory dir, String fileName, int byteLength) throws IOException {
    try (IndexOutput out = dir.createOutput(fileName, IOContext.DEFAULT)) {
      out.writeBytes(new byte[byteLength], 0, byteLength);
    }
    SegmentInfo info =
        new SegmentInfo(
            dir,
            Version.LATEST,
            Version.LATEST,
            "_0",
            1,
            false,
            false,
            Codec.getDefault(),
            Collections.emptyMap(),
            StringHelper.randomId(),
            Collections.emptyMap(),
            null);
    info.setFiles(Set.of(fileName));
    return new SegmentCommitInfo(info, 0, 0, -1, -1, -1, StringHelper.randomId());
  }

  public void testSizeInBytesCachesAndRecomputesAfterInvalidation() throws IOException {
    AtomicInteger fileLengthCalls = new AtomicInteger();
    try (Directory rawDir = newDirectory();
        Directory dir =
            new FilterDirectory(rawDir) {
              @Override
              public long fileLength(String name) throws IOException {
                fileLengthCalls.incrementAndGet();
                return super.fileLength(name);
              }
            }) {
      SegmentCommitInfo sci = newTestSegmentCommitInfo(dir, "_0.dat", 42);

      assertEquals(42L, sci.sizeInBytes());
      assertEquals(1, fileLengthCalls.get());

      // Cached value should be returned without re-reading file length.
      assertEquals(42L, sci.sizeInBytes());
      assertEquals(1, fileLengthCalls.get());

      // Advancing generation invalidates the cache so the next call recomputes.
      sci.advanceDocValuesGen();
      assertEquals(42L, sci.sizeInBytes());
      assertEquals(2, fileLengthCalls.get());
    }
  }

  public void testSizeInBytesNeverReturnsSentinelOnConcurrentInvalidation() throws Exception {
    final long expectedSize = 42L;
    try (Directory dir = newDirectory()) {
      SegmentCommitInfo sci = newTestSegmentCommitInfo(dir, "_0.dat", (int) expectedSize);
      assertEquals(expectedSize, sci.sizeInBytes());

      CountDownLatch startLatch = new CountDownLatch(1);
      AtomicBoolean stop = new AtomicBoolean(false);
      Thread invalidator =
          new Thread(
              () -> {
                try {
                  startLatch.await();
                } catch (InterruptedException _) {
                  Thread.currentThread().interrupt();
                  return;
                }
                while (stop.get() == false) {
                  sci.advanceDocValuesGen();
                }
              },
              "sci-invalidator");
      invalidator.start();

      try {
        startLatch.countDown();
        for (int i = 0; i < 50_000; i++) {
          long size = sci.sizeInBytes();
          assertEquals("sizeInBytes() must never return the -1 cache sentinel", expectedSize, size);
        }
      } finally {
        stop.set(true);
        invalidator.join();
      }
    }
  }
}
