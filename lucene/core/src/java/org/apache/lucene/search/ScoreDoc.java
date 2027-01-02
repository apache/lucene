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

import java.util.Comparator;
import org.apache.lucene.index.StoredFields;

/** Holds one hit in {@link TopDocs}. */
public class ScoreDoc {

  /** The score of this document for the query. */
  public float score;

  /**
   * A hit document's number.
   *
   * @see StoredFields#document(int)
   */
  public int doc;

  /** Only set by {@link TopDocs#merge} */
  public int shardIndex;

  /**
   * Allows original sort indices to be recorded and used in the comparator ahead of the tie-breaker
   * doc id sort. See {@link QueryRescorer#rescore} and {@link DoubleValuesSourceRescorer#rescore}.
   */
  public int originalIndex;

  /** Constructs a ScoreDoc. */
  public ScoreDoc(int doc, float score) {
    this(doc, score, -1);
  }

  /** Constructs a ScoreDoc. */
  public ScoreDoc(int doc, float score, int shardIndex) {
    this.doc = doc;
    this.score = score;
    this.shardIndex = shardIndex;
  }

  // A convenience method for debugging.
  @Override
  public String toString() {
    return "doc="
        + doc
        + " score="
        + score
        + " shardIndex="
        + shardIndex
        + " originalIndex="
        + originalIndex;
  }

  /**
   * Utility comparator that sorts by score descending, then by originalIndex ascending if set, then
   * by docId ascending
   */
  public static final Comparator<ScoreDoc> COMPARATOR =
      (a, b) -> {
        if (a.score > b.score) {
          return -1;
        } else if (a.score < b.score) {
          return 1;
        } else if (a.originalIndex > b.originalIndex) {
          return 1;
        } else if (a.originalIndex < b.originalIndex) {
          return -1;
        } else {
          return a.doc - b.doc;
        }
      };
}
