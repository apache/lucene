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
import java.lang.foreign.MemorySegment;

/**
 * Optional interface of {@link BinaryDocValues} that exposes the current value as a {@link
 * MemorySegment}. When the values are backed by a memory-mapped file (e.g. by {@link
 * org.apache.lucene.store.MMapDirectory}) the returned segment is a view of the mapped file, so the
 * value is not copied onto the heap. {@link BinaryDocValues#binaryValue()} remains available and
 * unchanged.
 *
 * <p>Expert API: use {@code if (dv instanceof MemorySegmentBinaryDocValues msdv)}.
 *
 * @lucene.experimental
 */
public interface MemorySegmentBinaryDocValues {

  /**
   * Returns the binary value for the current document as a read-only segment. The segment is only
   * valid until the iterator is repositioned or the underlying index input is closed. It is illegal
   * to call this method after {@link BinaryDocValues#advanceExact(int)} returned {@code false}. If
   * the value cannot be exposed as a view of mapped memory (e.g. it spans several mapped chunks, or
   * the directory is not memory-mapped), the segment is backed by a heap copy.
   */
  MemorySegment binaryValueSegment() throws IOException;
}
