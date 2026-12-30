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
package org.apache.lucene.store;

import java.io.IOException;

/**
 * An {@link IndexInput} that can report whether prefetching requested I/O.
 *
 * <p>This interface is specific to Lucene 10.x. When migrating to Lucene 11 or later, remove this
 * interface and override {@link IndexInput#prefetch(long, long)}, which returns a boolean there.
 *
 * <p>A wrapper can implement {@link #prefetchWithStatus(long, long)} by passing its delegate {@code
 * in} to the static helper.
 *
 * <pre>{@code
 * return PrefetchableIndexInput.prefetchWithStatus(in, offset, length);
 * }</pre>
 *
 * @lucene.internal
 */
public interface PrefetchableIndexInput {
  /**
   * Like {@link IndexInput#prefetch}, but returns true if a prefetch was issued or its status is
   * unknown. A false result does not guarantee that the requested bytes are resident in memory.
   */
  boolean prefetchWithStatus(long offset, long length) throws IOException;

  /**
   * Prefetches the requested bytes and returns true if a prefetch was issued or its status is
   * unknown.
   */
  static boolean prefetchWithStatus(IndexInput in, long offset, long length) throws IOException {
    if (in instanceof PrefetchableIndexInput input) {
      return input.prefetchWithStatus(offset, length);
    }
    in.prefetch(offset, length);
    return true;
  }
}
