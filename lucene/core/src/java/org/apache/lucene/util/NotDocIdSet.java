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
package org.apache.lucene.util;

import java.io.IOException;
import org.apache.lucene.search.AbstractDocIdSetIterator;
import org.apache.lucene.search.DocIdSet;
import org.apache.lucene.search.DocIdSetIterator;

/**
 * This {@link DocIdSet} encodes the negation of another {@link DocIdSet}. It is cacheable and
 * supports random-access if the underlying set is cacheable and supports random-access.
 *
 * @lucene.internal
 */
public final class NotDocIdSet extends DocIdSet {

  private static final long BASE_RAM_BYTES_USED =
      RamUsageEstimator.shallowSizeOfInstance(NotDocIdSet.class);

  private final int maxDoc;
  private final DocIdSet in;

  /** Sole constructor. */
  public NotDocIdSet(int maxDoc, DocIdSet in) {
    this.maxDoc = maxDoc;
    this.in = in;
  }

  @Override
  public long ramBytesUsed() {
    return BASE_RAM_BYTES_USED + in.ramBytesUsed();
  }

  @Override
  public DocIdSetIterator iterator() {
    final DocIdSetIterator inIterator = in.iterator();
    return new AbstractDocIdSetIterator() {

      int nextSkippedDoc = -1;

      @Override
      public int nextDoc() throws IOException {
        return advance(doc + 1);
      }

      @Override
      public int advance(int target) throws IOException {
        doc = target;
        if (doc > nextSkippedDoc) {
          nextSkippedDoc = inIterator.advance(doc);
        }
        while (true) {
          if (doc >= maxDoc) {
            return doc = NO_MORE_DOCS;
          }
          assert doc <= nextSkippedDoc;
          if (doc != nextSkippedDoc) {
            return doc;
          }
          doc += 1;
          nextSkippedDoc = inIterator.nextDoc();
        }
      }

      @Override
      public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
        assert offset <= doc : "offset=" + offset + " docID()=" + doc + " upTo=" + upTo;
        final int to = Math.min(upTo, maxDoc);
        if (doc >= to) {
          return;
        }
        // Build the matches one 64-bit word at a time: all bits, minus the skipped docs of the
        // word.
        // Words are only OR-ed into the bit set since it may have bits set by other iterators.
        final long[] bits = bitSet.getBits();
        final int numBits = bitSet.length();
        final int start = doc - offset;
        final int end = to - offset;
        final int lastWord = (end - 1) >> 6;
        int word = start >> 6;
        long mask = -1L << start;
        int skipped = nextSkippedDoc;
        while (skipped < to) {
          final int skippedIndex = skipped - offset;
          final int skippedWord = skippedIndex >> 6;
          if (skippedWord != word) {
            orWord(bits, word, mask, numBits);
            for (word++; word < skippedWord; word++) {
              orWord(bits, word, -1L, numBits);
            }
            mask = -1L;
          }
          mask &= ~(1L << skippedIndex);
          skipped = inIterator.nextDoc();
        }
        nextSkippedDoc = skipped;
        if (word < lastWord) {
          orWord(bits, word, mask, numBits);
          for (word++; word < lastWord; word++) {
            orWord(bits, word, -1L, numBits);
          }
          mask = -1L;
        }
        orWord(bits, lastWord, mask & (-1L >>> -end), numBits);
        advance(to);
      }

      private static void orWord(long[] bits, int word, long mask, int numBits) {
        if (mask != 0) {
          assert ((long) word << 6) + 64 - Long.numberOfLeadingZeros(mask) <= numBits
              : "doc beyond the end of the bit set, word=" + word + " numBits=" + numBits;
          bits[word] |= mask;
        }
      }

      @Override
      public int docIDRunEnd() {
        assert doc != NO_MORE_DOCS;
        assert nextSkippedDoc > doc;
        return Math.min(nextSkippedDoc, maxDoc);
      }

      @Override
      public long cost() {
        // even if there are few docs in this set, iterating over all documents
        // costs O(maxDoc) in all cases
        return maxDoc;
      }
    };
  }
}
