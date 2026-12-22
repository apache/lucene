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
package org.apache.lucene.analysis.km;

import java.io.IOException;
import java.util.ArrayDeque;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.standard.StandardTokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.analysis.tokenattributes.OffsetAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionLengthAttribute;
import org.apache.lucene.util.IgnoreRandomChains;

/**
 * Forms bigrams of Khmer orthographic clusters.
 *
 * <p>Khmer is written without spaces between words, and {@link StandardTokenizer} keeps a whole run
 * of Khmer as one token. This filter splits such tokens into clusters (a base letter with its
 * subscripts, vowels and signs), puts the characters of each cluster into a canonical order, and
 * joins neighbouring clusters into bigrams. It does not use a dictionary, so names, loanwords and
 * misspelled words are handled like any other text.
 *
 * <p>A cluster without neighbours is output as a unigram. Many common words are a single cluster.
 * To find those inside longer text, set <code>outputUnigrams</code> in the analyzer that is used
 * for indexing, and leave it off in the one that is used for searching. At query time the
 * overlapping unigrams and bigrams form a token graph whose number of paths grows exponentially
 * with the length of the text.
 *
 * <p>Any part of a sentence shares its bigrams with the whole sentence. To also match a word that
 * is not typed to the end, search for the last bigram of the query as a prefix.
 *
 * <p>A typo in a short query can break all of its bigrams. To still find those, index the text in a
 * second field with only unigrams (<code>outputBigrams=false</code>), and search both fields.
 * Single clusters are common, so require most of them to match, close to each other.
 *
 * <p>Tokens that contain anything other than Khmer letters and signs are passed through unmodified.
 */
@IgnoreRandomChains(reason = "doesn't handle graph inputs")
public final class KhmerBigramFilter extends TokenFilter {
  /** Longer clusters do not occur in real text. This bounds the work done on malformed input. */
  private static final int MAX_CLUSTER_LENGTH = 32;

  private final CharTermAttribute termAtt = addAttribute(CharTermAttribute.class);
  private final OffsetAttribute offsetAtt = addAttribute(OffsetAttribute.class);
  private final PositionIncrementAttribute posIncAtt =
      addAttribute(PositionIncrementAttribute.class);
  private final PositionLengthAttribute posLengthAtt = addAttribute(PositionLengthAttribute.class);

  private final boolean outputUnigrams;
  private final boolean outputBigrams;
  private final KhmerNormalizer normalizer = new KhmerNormalizer();

  /** Clusters of the current run. The last one can still grow until {@link #runClosed}. */
  private final ArrayDeque<Cluster> clusters = new ArrayDeque<>();

  /** Clusters that were already output, kept for reuse. */
  private final ArrayDeque<Cluster> free = new ArrayDeque<>();

  private boolean runClosed;
  private int lastEndOffset;
  private boolean bigramNext; // the unigram of the first cluster was already output
  private boolean firstOfRun;
  private State pending; // a token read ahead that is not part of the current run
  private boolean exhausted;

  private static final class Cluster {
    final char[] chars = new char[MAX_CLUSTER_LENGTH];
    int length;
    int startOffset;
    int endOffset;
    int posInc;
    State state;
    boolean normalized;
  }

  /** Calls {@link #KhmerBigramFilter(TokenStream, boolean) KhmerBigramFilter(in, false)} */
  public KhmerBigramFilter(TokenStream in) {
    this(in, false);
  }

  /**
   * Creates a new KhmerBigramFilter.
   *
   * @param outputUnigrams true if single clusters should always be output in addition to bigrams.
   *     Use this for indexing only.
   */
  public KhmerBigramFilter(TokenStream in, boolean outputUnigrams) {
    this(in, outputUnigrams, true);
  }

  /**
   * Creates a new KhmerBigramFilter.
   *
   * @param outputUnigrams true if single clusters should always be output
   * @param outputBigrams true if pairs of neighbouring clusters should be output. At least one of
   *     the two must be true.
   */
  public KhmerBigramFilter(TokenStream in, boolean outputUnigrams, boolean outputBigrams) {
    super(in);
    if (outputUnigrams == false && outputBigrams == false) {
      throw new IllegalArgumentException("outputUnigrams and outputBigrams cannot both be false");
    }
    this.outputUnigrams = outputUnigrams;
    this.outputBigrams = outputBigrams;
  }

  @Override
  public boolean incrementToken() throws IOException {
    while (true) {
      // the last cluster is only complete once the run is closed
      int complete = runClosed ? clusters.size() : clusters.size() - 1;
      if (outputBigrams == false && complete >= 1) {
        Cluster cluster = clusters.pollFirst();
        outputUnigram(cluster);
        release(cluster);
        return true;
      }
      if (complete >= 2) {
        if (outputUnigrams && bigramNext == false) {
          outputUnigram(clusters.peekFirst());
          bigramNext = true;
        } else {
          Cluster first = clusters.pollFirst();
          outputBigram(first, clusters.peekFirst());
          release(first);
          bigramNext = false;
          firstOfRun = false;
        }
        return true;
      }
      if (runClosed && clusters.isEmpty() == false) {
        Cluster last = clusters.pollFirst();
        if (outputUnigrams || firstOfRun) {
          outputUnigram(last);
          release(last);
          return true;
        }
        release(last);
      }
      if (runClosed) {
        runClosed = false;
        firstOfRun = true;
      }

      if (nextInput() == false) {
        if (clusters.isEmpty()) {
          return false;
        }
        runClosed = true;
      } else if (isKhmer()) {
        if (clusters.isEmpty() == false
            && (offsetAtt.startOffset() != lastEndOffset
                || posIncAtt.getPositionIncrement() != 1)) {
          pending = captureState();
          runClosed = true;
        } else {
          addClusters();
        }
      } else if (clusters.isEmpty()) {
        return true;
      } else {
        pending = captureState();
        runClosed = true;
      }
    }
  }

  private boolean nextInput() throws IOException {
    if (pending != null) {
      restoreState(pending);
      pending = null;
      return true;
    }
    if (exhausted || input.incrementToken() == false) {
      exhausted = true;
      return false;
    }
    return true;
  }

  /** True if the current token is made of Khmer cluster characters and has at least one letter. */
  private boolean isKhmer() {
    char[] buffer = termAtt.buffer();
    boolean hasBase = false;
    for (int i = 0; i < termAtt.length(); i++) {
      if (KhmerNormalizer.isClusterChar(buffer[i]) == false) {
        return false;
      }
      hasBase |= KhmerNormalizer.isBase(buffer[i]);
    }
    // a token can start in the middle of a cluster if the tokenizer cut a very long run
    return hasBase || (clusters.isEmpty() == false && termAtt.length() > 0);
  }

  private void addClusters() {
    char[] buffer = termAtt.buffer();
    int length = termAtt.length();
    int start = offsetAtt.startOffset();
    int end = offsetAtt.endOffset();
    // if a char filter changed the length, only the offsets of the whole token are known
    boolean exact = end - start == length;
    int posInc = posIncAtt.getPositionIncrement();
    // the clusters replace the term, so do not copy it into every token
    termAtt.setEmpty();
    State state = captureState();

    for (int i = 0; i < length; i++) {
      char c = buffer[i];
      int from = exact ? start + i : start;
      int to = exact ? from + 1 : end;
      if (KhmerNormalizer.isIgnorable(c)) {
        continue;
      }
      Cluster current = clusters.peekLast();
      boolean subscript =
          current != null && current.chars[current.length - 1] == KhmerNormalizer.COENG;
      if (current == null
          || current.length == MAX_CLUSTER_LENGTH
          || (KhmerNormalizer.isBase(c) && subscript == false)) {
        current = newCluster();
        current.startOffset = from;
        current.posInc = posInc;
        current.state = state;
        clusters.addLast(current);
        posInc = 1;
      }
      current.endOffset = to;
      if (c == KhmerNormalizer.COENG && subscript) {
        continue; // repeated COENG
      }
      current.chars[current.length++] = KhmerNormalizer.fold(c);
    }
    lastEndOffset = end;
  }

  private Cluster newCluster() {
    Cluster cluster = free.pollLast();
    if (cluster == null) {
      return new Cluster();
    }
    cluster.length = 0;
    cluster.normalized = false;
    return cluster;
  }

  private void release(Cluster cluster) {
    cluster.state = null;
    free.addLast(cluster);
  }

  private static void appendTo(CharTermAttribute termAtt, Cluster cluster) {
    int length = termAtt.length();
    char[] buffer = termAtt.resizeBuffer(length + cluster.length);
    System.arraycopy(cluster.chars, 0, buffer, length, cluster.length);
    termAtt.setLength(length + cluster.length);
  }

  private void normalize(Cluster cluster) {
    if (cluster.normalized == false) {
      // a COENG at the very end is an unfinished subscript, for example while typing
      if (cluster.length > 1 && cluster.chars[cluster.length - 1] == KhmerNormalizer.COENG) {
        cluster.length--;
      }
      cluster.length = normalizer.reorder(cluster.chars, cluster.length);
      cluster.normalized = true;
    }
  }

  private void outputUnigram(Cluster cluster) {
    normalize(cluster);
    restoreState(cluster.state);
    termAtt.setEmpty();
    appendTo(termAtt, cluster);
    offsetAtt.setOffset(cluster.startOffset, cluster.endOffset);
    posIncAtt.setPositionIncrement(cluster.posInc);
    posLengthAtt.setPositionLength(1);
  }

  private void outputBigram(Cluster first, Cluster second) {
    normalize(first);
    normalize(second);
    restoreState(first.state);
    termAtt.setEmpty();
    appendTo(termAtt, first);
    appendTo(termAtt, second);
    offsetAtt.setOffset(first.startOffset, second.endOffset);
    posIncAtt.setPositionIncrement(outputUnigrams ? 0 : first.posInc);
    posLengthAtt.setPositionLength(outputUnigrams ? 2 : 1);
  }

  @Override
  public void reset() throws IOException {
    super.reset();
    while (clusters.isEmpty() == false) {
      release(clusters.pollFirst());
    }
    runClosed = false;
    lastEndOffset = 0;
    bigramNext = false;
    firstOfRun = true;
    pending = null;
    exhausted = false;
  }
}
