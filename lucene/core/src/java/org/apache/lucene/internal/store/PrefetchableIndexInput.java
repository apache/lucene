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
package org.apache.lucene.internal.store;

import java.io.IOException;
import org.apache.lucene.store.IndexInput;

/** An {@link IndexInput} that can report whether prefetching requested I/O. */
public interface PrefetchableIndexInput {
  /** Like {@link IndexInput#prefetch}, but returns true if a prefetch request was issued. */
  boolean prefetchWithStatus(long offset, long length) throws IOException;
}
