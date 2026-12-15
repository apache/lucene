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
package org.apache.lucene.tests.search;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;

/**
 * Base test class for {@link DocIdStream} implementations.
 *
 * <p>It checks that streams return the expected doc IDs in order however they are consumed: via
 * {@link DocIdStream#forEach}, {@link DocIdStream#count}, {@link DocIdStream#intoArray} or {@link
 * DocIdStream#intoBitSet}, with or without an {@code upTo} bound, and in any mix of these. If the
 * stream supports {@link DocIdStream#fork() forking}, it also checks that forks can be consumed
 * independently of each other and of the stream they were forked from.
 */
public abstract class BaseDocIdStreamTestCase extends LuceneTestCase {

  /**
   * Exclusive upper bound for doc IDs, and for the range of doc IDs covered by streams under test.
   * {@link DocIdStream#intoBitSet} is tested with an offset of {@code 0} and a bit set of this
   * size.
   */
  protected static final int MAX_DOC = 1 << 16;

  /**
   * Return random doc IDs that the stream under test can hold, in strictly increasing order and
   * between {@code 0} inclusive and {@link #MAX_DOC} exclusive.
   */
  protected abstract int[] randomDocs();

  /**
   * Return a new stream over the given doc IDs, which were returned by {@link #randomDocs()}. Doc
   * IDs that the stream covers must be less than {@link #MAX_DOC}.
   */
  protected abstract DocIdStream newStream(int[] docs) throws IOException;

  public void testForEach() throws IOException {
    for (int iter = 0; iter < 10; ++iter) {
      int[] docs = randomDocs();
      DocIdStream stream = newStream(docs);
      List<Integer> actual = new ArrayList<>();
      stream.forEach(actual::add);
      assertEquals(toList(docs, 0, docs.length), actual);
      assertFalse(stream.mayHaveRemaining());
    }
  }

  public void testCount() throws IOException {
    for (int iter = 0; iter < 10; ++iter) {
      int[] docs = randomDocs();
      DocIdStream stream = newStream(docs);
      assertEquals(docs.length, stream.count());
      assertFalse(stream.mayHaveRemaining());
    }
  }

  public void testIntoArray() throws IOException {
    for (int iter = 0; iter < 10; ++iter) {
      int[] docs = randomDocs();
      DocIdStream stream = newStream(docs);
      int[] buffer = new int[TestUtil.nextInt(random(), 1, 20)];
      List<Integer> actual = new ArrayList<>();
      for (int count = stream.intoArray(buffer); count != 0; count = stream.intoArray(buffer)) {
        for (int i = 0; i < count; ++i) {
          actual.add(buffer[i]);
        }
      }
      assertEquals(toList(docs, 0, docs.length), actual);
      assertFalse(stream.mayHaveRemaining());
    }
  }

  public void testIntoBitSet() throws IOException {
    for (int iter = 0; iter < 10; ++iter) {
      int[] docs = randomDocs();
      DocIdStream stream = newStream(docs);
      FixedBitSet bitSet = new FixedBitSet(MAX_DOC);
      stream.intoBitSet(DocIdSetIterator.NO_MORE_DOCS, bitSet, 0);
      assertEquals(toList(docs, 0, docs.length), toList(bitSet));
      assertFalse(stream.mayHaveRemaining());
    }
  }

  /** Consume streams up to random bounds with random methods. */
  public void testRandomConsumption() throws IOException {
    for (int iter = 0; iter < 20; ++iter) {
      int[] docs = randomDocs();
      StreamChecker checker = new StreamChecker(newStream(docs), docs, 0, -1);
      while (checker.exhausted() == false) {
        checker.consumeRandomly();
      }
    }
  }

  /** Fork streams at random points, and consume the original stream and forks in a random order. */
  public void testFork() throws IOException {
    for (int iter = 0; iter < 20; ++iter) {
      int[] docs = randomDocs();
      DocIdStream stream = newStream(docs);
      StreamChecker original = new StreamChecker(stream, docs, 0, -1);
      // Optionally consume some doc IDs before forking
      for (int i = random().nextInt(3); i > 0 && original.exhausted() == false; --i) {
        original.consumeRandomly();
      }

      StreamChecker firstFork = original.fork();
      assumeTrue("This stream doesn't support forking", firstFork != null);

      List<StreamChecker> checkers = new ArrayList<>();
      checkers.add(original);
      checkers.add(firstFork);
      while (true) {
        List<StreamChecker> remaining = new ArrayList<>();
        for (StreamChecker checker : checkers) {
          if (checker.exhausted() == false) {
            remaining.add(checker);
          }
        }
        if (remaining.isEmpty()) {
          break;
        }
        StreamChecker checker = remaining.get(random().nextInt(remaining.size()));
        if (checkers.size() < 6 && random().nextInt(5) == 0) {
          // Forks of forks, or forks of a partially consumed stream
          StreamChecker fork = checker.fork();
          assertNotNull(fork);
          checkers.add(fork);
        }
        checker.consumeRandomly();
      }

      // Exhausted streams can be forked too
      StreamChecker exhaustedFork = original.fork();
      assertNotNull(exhaustedFork);
      assertFalse(exhaustedFork.stream.mayHaveRemaining());
      assertEquals(0, exhaustedFork.stream.count());
    }
  }

  /** Consumes a stream and checks the doc IDs that it returns. */
  private static final class StreamChecker {

    private final DocIdStream stream;
    private final int[] docs;
    // Index of the next doc ID that the stream should return
    private int next;
    private int lastUpTo;

    StreamChecker(DocIdStream stream, int[] docs, int next, int lastUpTo) {
      this.stream = stream;
      this.docs = docs;
      this.next = next;
      this.lastUpTo = lastUpTo;
    }

    boolean exhausted() {
      return lastUpTo == DocIdSetIterator.NO_MORE_DOCS;
    }

    StreamChecker fork() {
      DocIdStream fork = stream.fork();
      return fork == null ? null : new StreamChecker(fork, docs, next, lastUpTo);
    }

    /** Consume doc IDs below a random bound using a random method, and check them. */
    void consumeRandomly() throws IOException {
      if (next < docs.length) {
        assertTrue(stream.mayHaveRemaining());
      }

      final int upTo = nextUpTo();
      int end = next;
      while (end < docs.length && docs[end] < upTo) {
        ++end;
      }
      final List<Integer> expected = toList(docs, next, end);
      // Methods that don't take an upTo bound consume all remaining doc IDs
      final boolean noUpTo = upTo == DocIdSetIterator.NO_MORE_DOCS && random().nextBoolean();

      switch (random().nextInt(4)) {
        case 0 -> {
          List<Integer> actual = new ArrayList<>();
          if (noUpTo) {
            stream.forEach(actual::add);
          } else {
            stream.forEach(upTo, actual::add);
          }
          assertEquals(expected, actual);
        }
        case 1 -> assertEquals(expected.size(), noUpTo ? stream.count() : stream.count(upTo));
        case 2 -> {
          int[] buffer = new int[TestUtil.nextInt(random(), 1, 20)];
          List<Integer> actual = new ArrayList<>();
          while (true) {
            int count = noUpTo ? stream.intoArray(buffer) : stream.intoArray(upTo, buffer);
            if (count == 0) {
              break;
            }
            for (int i = 0; i < count; ++i) {
              actual.add(buffer[i]);
            }
          }
          assertEquals(expected, actual);
        }
        case 3 -> {
          FixedBitSet bitSet = new FixedBitSet(MAX_DOC);
          stream.intoBitSet(upTo, bitSet, 0);
          assertEquals(expected, toList(bitSet));
        }
        default -> throw new AssertionError();
      }

      next = end;
      lastUpTo = upTo;
      if (upTo == DocIdSetIterator.NO_MORE_DOCS) {
        assertFalse(stream.mayHaveRemaining());
      }
    }

    /** Return a random bound that is greater than the previous one. */
    private int nextUpTo() {
      int bound = Math.min(MAX_DOC, (docs.length == 0 ? 0 : docs[docs.length - 1]) + 10);
      if (lastUpTo >= bound || random().nextInt(5) == 0) {
        return DocIdSetIterator.NO_MORE_DOCS;
      }
      return TestUtil.nextInt(random(), lastUpTo + 1, bound);
    }
  }

  private static List<Integer> toList(int[] docs, int from, int to) {
    List<Integer> list = new ArrayList<>();
    for (int i = from; i < to; ++i) {
      list.add(docs[i]);
    }
    return list;
  }

  private static List<Integer> toList(FixedBitSet bitSet) throws IOException {
    List<Integer> list = new ArrayList<>();
    BitSetIterator iterator = new BitSetIterator(bitSet, 0L);
    for (int doc = iterator.nextDoc();
        doc != DocIdSetIterator.NO_MORE_DOCS;
        doc = iterator.nextDoc()) {
      list.add(doc);
    }
    return list;
  }
}
