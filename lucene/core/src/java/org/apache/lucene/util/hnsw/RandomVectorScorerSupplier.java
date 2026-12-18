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

package org.apache.lucene.util.hnsw;

import java.io.IOException;

/** A supplier that creates {@link RandomVectorScorer} from an ordinal. */
public interface RandomVectorScorerSupplier {
  /**
   * This creates a {@link UpdateableRandomVectorScorer} for scoring random nodes in batches against
   * an ordinal.
   *
   * @return a new {@link UpdateableRandomVectorScorer}
   */
  UpdateableRandomVectorScorer scorer() throws IOException;

  /**
   * A scorer for the diversity checks of graph construction, or {@code null} to use {@link
   * #scorer()} for them. A supplier whose {@link #scorer()} needs data for each query node (for
   * example a separate query-side quantization) can return a scorer here that compares two stored
   * vectors directly. Graph builders then use it for both sides of every diversity comparison, so
   * that the compared scores come from one estimator.
   *
   * @lucene.experimental
   */
  default UpdateableRandomVectorScorer diversityScorer() throws IOException {
    return null;
  }

  /**
   * Make a copy of the supplier, which will copy the underlying vectorValues so the copy is safe to
   * be used in other threads.
   */
  RandomVectorScorerSupplier copy() throws IOException;
}
