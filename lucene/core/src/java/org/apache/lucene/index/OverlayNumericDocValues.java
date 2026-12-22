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
import org.apache.lucene.search.DocIdSetIterator;

/**
 * Merges several {@link NumericDocValues} layers (newest first, base last) into one view: a doc's
 * value comes from the newest layer that has it, else the base. The delta layers are set-only
 * (removals go through the dense rewrite), so a doc has a value iff some layer has it and the
 * newest wins, which makes iteration a plain union-merge.
 *
 * <p>The deltas are sparse and the base usually dense, so the two are kept apart: the deltas are
 * union-merged by a {@link DocValuesOverlayMerger} whose position is cached here, and the base is
 * read directly. A doc that no delta holds then costs one int comparison on top of the base's own
 * {@code advanceExact}, instead of a heap step over every layer. Random access positions the base
 * with {@code advanceExact} and iteration with {@code advance}; {@code baseDoc} and {@code
 * baseHasValue} record where it stands, so the two access patterns can still be interleaved.
 */
final class OverlayNumericDocValues extends NumericDocValues {

  private final NumericDocValues base; // the oldest layer
  private final NumericDocValues[] deltas; // newest first; may be empty
  // the deltas' union: one delta is read directly, several through a merger
  private final NumericDocValues singleDelta; // non-null iff there is exactly one delta
  private final DocValuesOverlayMerger deltaMerger; // non-null iff there are several

  private int doc = -1;
  // the deltas' union position, cached to save a call per doc
  private int deltaDoc;
  // base.docID(), cached; after advance() it is the base's next doc with a value
  private int baseDoc = -1;
  // whether the base has a value on baseDoc
  private boolean baseHasValue;
  // whether the current doc's value comes from a delta
  private boolean fromDelta;

  OverlayNumericDocValues(NumericDocValues[] layers) {
    assert layers != null && layers.length > 0;
    this.base = layers[layers.length - 1];
    this.deltas = new NumericDocValues[layers.length - 1];
    System.arraycopy(layers, 0, deltas, 0, deltas.length);
    if (deltas.length == 0) {
      this.deltaMerger = null;
      this.singleDelta = null;
      this.deltaDoc = DocIdSetIterator.NO_MORE_DOCS;
    } else {
      this.singleDelta = deltas.length == 1 ? deltas[0] : null;
      this.deltaMerger = deltas.length > 1 ? new DocValuesOverlayMerger(deltas) : null;
      this.deltaDoc = -1;
    }
  }

  @Override
  public long longValue() throws IOException {
    if (fromDelta) {
      return deltaValue();
    }
    return base.longValue();
  }

  @Override
  public boolean advanceExact(int target) throws IOException {
    doc = target;
    if (deltaDoc < target) {
      deltaDoc = advanceDeltas(target);
    }
    if (deltaDoc == target) {
      fromDelta = true;
      return true;
    }
    fromDelta = false;
    if (baseDoc < target) {
      baseHasValue = base.advanceExact(target);
      baseDoc = target;
      return baseHasValue;
    }
    // baseDoc > target only when advance() moved the base past target: it has no value there
    return baseDoc == target && baseHasValue;
  }

  @Override
  public int docID() {
    return doc;
  }

  @Override
  public int nextDoc() throws IOException {
    return advance(doc + 1);
  }

  @Override
  public int advance(int target) throws IOException {
    if (deltaDoc < target) {
      deltaDoc = advanceDeltas(target);
    }
    // The base can be at target without a value only after advanceExact(target), which leaves doc
    // at target, and target is past doc here: so baseDoc >= target is the base's next value.
    if (baseDoc < target) {
      baseDoc = base.advance(target);
      baseHasValue = baseDoc != DocIdSetIterator.NO_MORE_DOCS;
    }
    doc = Math.min(deltaDoc, baseDoc);
    fromDelta = deltaDoc == doc;
    return doc;
  }

  @Override
  public void longValues(
      int size, int[] docs, int docsOffset, long[] values, int valuesOffset, long defaultValue)
      throws IOException {
    if (size == 0) {
      return;
    }
    final int first = docs[docsOffset];
    final int last = docs[docsOffset + size - 1];
    if (baseDoc >= first) {
      // iteration already moved the base to or past first: take the per-doc path
      super.longValues(size, docs, docsOffset, values, valuesOffset, defaultValue);
      return;
    }
    // the base's bulk read, then the docs a delta holds are patched in
    base.longValues(size, docs, docsOffset, values, valuesOffset, defaultValue);
    baseHasValue = base.advanceExact(last);
    baseDoc = last;
    if (deltaDoc < first) {
      deltaDoc = advanceDeltas(first);
    }
    for (int i = 0; i < size && deltaDoc <= last; i++) {
      int d = docs[docsOffset + i];
      if (deltaDoc < d) {
        deltaDoc = advanceDeltas(d);
      }
      if (deltaDoc == d) {
        values[valuesOffset + i] = deltaValue();
      }
    }
    doc = last;
    fromDelta = deltaDoc == last;
  }

  /** Moves the deltas' union to its first doc at or after target, which is past deltaDoc. */
  private int advanceDeltas(int target) throws IOException {
    if (singleDelta != null) {
      return singleDelta.advance(target); // one delta: no heap to keep
    }
    return deltaMerger.advance(target);
  }

  private long deltaValue() throws IOException {
    if (singleDelta != null) {
      return singleDelta.longValue();
    }
    return deltas[deltaMerger.valueLayer()].longValue();
  }

  @Override
  public int docIDRunEnd() throws IOException {
    if (baseDoc == doc && baseHasValue) {
      // every doc in the base's run has a value in the union too
      return Math.max(doc + 1, base.docIDRunEnd());
    }
    return super.docIDRunEnd();
  }

  @Override
  public long cost() {
    long cost = base.cost();
    for (NumericDocValues delta : deltas) {
      cost += delta.cost();
    }
    return cost;
  }
}
