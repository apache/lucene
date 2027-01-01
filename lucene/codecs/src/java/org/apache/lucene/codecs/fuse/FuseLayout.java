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
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.DataInput;

/**
 * Array layout of a binary fuse filter: the part that does not depend on the fingerprint width, and
 * is thus shared by {@link BinaryFuse8} and {@link BinaryFuse16}.
 *
 * <p>The fingerprint array is made of {@code segmentCount + 2} segments of {@code segmentLength}
 * slots. The first slot of a key is in one of the first {@code segmentCount} segments, and its two
 * other slots are in the next two segments.
 */
record FuseLayout(int segmentLength, int segmentCountLength, int arrayLength) {

  private static final int MAX_SEGMENT_LENGTH = 1 << 18;

  /** Returns the layout of a filter over {@code size >= 1} keys. */
  static FuseLayout forSize(int size) {
    int segmentLength = segmentLength(size);
    // The size factor is infinite for a single key since log(1) == 0: use the smallest layout.
    long capacity = size <= 1 ? 0 : (long) (size * sizeFactor(size));
    long segmentCount = Math.max(1, (capacity + segmentLength - 1) / segmentLength - 2);
    long arrayLength = (segmentCount + 2) * segmentLength;
    if (arrayLength > Integer.MAX_VALUE - 8) { // some JVMs cannot allocate larger arrays
      throw new IllegalArgumentException("too many keys for a binary fuse filter: " + size);
    }
    return new FuseLayout(segmentLength, (int) (segmentCount * segmentLength), (int) arrayLength);
  }

  /**
   * Checks values read from the index: with a valid layout, the slots of any key are within the
   * fingerprint array.
   */
  static void check(int segmentLength, int segmentCountLength, int arrayLength, DataInput in)
      throws IOException {
    if (segmentLength < 1
        || segmentLength > MAX_SEGMENT_LENGTH
        || Integer.bitCount(segmentLength) != 1
        || segmentCountLength < segmentLength
        || segmentCountLength % segmentLength != 0
        || arrayLength != segmentCountLength + 2L * segmentLength) {
      throw new CorruptIndexException(
          "Invalid binary fuse filter: segmentLength="
              + segmentLength
              + " segmentCountLength="
              + segmentCountLength
              + " arrayLength="
              + arrayLength,
          in);
    }
  }

  private static int segmentLength(int size) {
    int segmentLength = 1 << (int) Math.floor(Math.log(size) / Math.log(3.33) + 2.11);
    return Math.min(segmentLength, MAX_SEGMENT_LENGTH);
  }

  private static double sizeFactor(int size) {
    return Math.max(1.125, 0.875 + 0.25 * Math.log(1_000_000) / Math.log(size));
  }
}
