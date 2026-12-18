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
package org.apache.lucene.search.join;

import java.io.IOException;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.join.BlockJoinSelector.Type;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;

class ToParentDocValues extends DocIdSetIterator {

  interface Accumulator {
    /** Positions the underlying values on {@code childDoc} and returns whether it has a value. */
    boolean childHasValue(int childDoc) throws IOException;

    /** Starts a new parent with the value of the current child. */
    void reset() throws IOException;

    /** Accumulates the value of the current child. */
    void increment() throws IOException;
  }

  private static final class SortedDVs extends SortedDocValues implements Accumulator {
    private final SortedDocValues values;
    private final BlockJoinSelector.Type selection;
    // Whether a child without a value is selected over any child with a value. There is no ord for
    // a missing value, so in that case the parent is reported as having no value and the parent
    // level missing value decides where it sorts.
    private final boolean missingWins;
    private int ord = -1;
    private final ToParentDocValues iter;

    private SortedDVs(
        SortedDocValues values,
        BlockJoinSelector.Type selection,
        BitSet parents,
        DocIdSetIterator children,
        boolean sortMissingLast) {
      this.values = values;
      this.selection = selection;
      this.missingWins = selection == Type.MAX ? sortMissingLast : sortMissingLast == false;
      this.iter = new ToParentDocValues(parents, children, this);
    }

    @Override
    public int docID() {
      return iter.docID();
    }

    @Override
    public boolean childHasValue(int childDoc) throws IOException {
      return values.advanceExact(childDoc);
    }

    @Override
    public void reset() throws IOException {
      ord = values.ordValue();
    }

    @Override
    public void increment() throws IOException {
      assert selection != null;
      switch (selection) {
        case MIN -> ord = Math.min(ord, values.ordValue());
        case MAX -> ord = Math.max(ord, values.ordValue());
      }
    }

    private boolean selectedMissingValue() {
      return missingWins && iter.hasChildWithMissingValue();
    }

    @Override
    public int nextDoc() throws IOException {
      int doc = iter.nextDoc();
      while (doc != NO_MORE_DOCS && selectedMissingValue()) {
        doc = iter.nextDoc();
      }
      return doc;
    }

    @Override
    public int advance(int target) throws IOException {
      int doc = iter.advance(target);
      return doc != NO_MORE_DOCS && selectedMissingValue() ? nextDoc() : doc;
    }

    @Override
    public boolean advanceExact(int targetParentDocID) throws IOException {
      return iter.advanceExact(targetParentDocID) && selectedMissingValue() == false;
    }

    @Override
    public int ordValue() {
      assert selectedMissingValue() == false;
      return ord;
    }

    @Override
    public BytesRef lookupOrd(int ord) throws IOException {
      return values.lookupOrd(ord);
    }

    @Override
    public int getValueCount() {
      return values.getValueCount();
    }

    @Override
    public long cost() {
      return values.cost();
    }
  }

  private static final class NumDV extends NumericDocValues implements Accumulator {
    private final NumericDocValues values;
    private long value;
    private final BlockJoinSelector.Type selection;
    private final Long missingValue;

    private final ToParentDocValues iter;

    private NumDV(
        NumericDocValues values,
        BlockJoinSelector.Type selection,
        BitSet parents,
        DocIdSetIterator children) {
      this(values, selection, parents, children, null);
    }

    private NumDV(
        NumericDocValues values,
        BlockJoinSelector.Type selection,
        BitSet parents,
        DocIdSetIterator children,
        Long missingValue) {
      this.values = values;
      this.selection = selection;
      this.missingValue = missingValue;
      iter = new ToParentDocValues(parents, children, this);
    }

    @Override
    public boolean childHasValue(int childDoc) throws IOException {
      return values.advanceExact(childDoc);
    }

    @Override
    public void reset() throws IOException {
      value = values.longValue();
    }

    @Override
    public void increment() throws IOException {
      switch (selection) {
        case MIN -> value = Math.min(value, values.longValue());
        case MAX -> value = Math.max(value, values.longValue());
      }
    }

    @Override
    public int nextDoc() throws IOException {
      return iter.nextDoc();
    }

    @Override
    public int advance(int targetParentDocID) throws IOException {
      return iter.advance(targetParentDocID);
    }

    @Override
    public boolean advanceExact(int targetParentDocID) throws IOException {
      return iter.advanceExact(targetParentDocID);
    }

    @Override
    public long longValue() {
      if (missingValue != null && iter.hasChildWithMissingValue()) {
        return switch (selection) {
          case MIN -> Math.min(value, missingValue);
          case MAX -> Math.max(value, missingValue);
        };
      }
      return value;
    }

    @Override
    public int docID() {
      return iter.docID();
    }

    @Override
    public long cost() {
      return values.cost();
    }
  }

  private ToParentDocValues(BitSet parents, DocIdSetIterator children, Accumulator collector) {
    this.parents = parents;
    this.children = children;
    this.collector = collector;
  }

  private final BitSet parents;
  private final DocIdSetIterator children;
  private final Accumulator collector;
  private int docID = -1;
  // whether the current parent has at least one child with a value
  private boolean seen = false;
  // whether the current parent has at least one child (matching the child filter) without a value
  private boolean hasChildWithMissingValue = false;

  @Override
  public int docID() {
    return docID;
  }

  boolean hasChildWithMissingValue() {
    return hasChildWithMissingValue;
  }

  @Override
  public int nextDoc() throws IOException {
    assert docID != NO_MORE_DOCS;
    return advance(docID + 1);
  }

  @Override
  public int advance(int target) throws IOException {
    if (target >= parents.length()) {
      return docID = NO_MORE_DOCS;
    }
    int firstChild = target == 0 ? 0 : parents.prevSetBit(target - 1) + 1;
    int child = children.docID();
    if (child < firstChild) {
      child = children.advance(firstChild);
    }
    while (child != NO_MORE_DOCS) {
      assert parents.get(child) == false;
      docID = parents.nextSetBit(child);
      collectChildren();
      if (seen) {
        return docID;
      }
      child = children.docID();
    }
    return docID = NO_MORE_DOCS;
  }

  public boolean advanceExact(int targetParentDocID) throws IOException {
    if (targetParentDocID < docID) {
      throw new IllegalArgumentException(
          "target must be after the current document: current="
              + docID
              + " target="
              + targetParentDocID);
    }
    if (targetParentDocID == docID) {
      return seen;
    }
    docID = targetParentDocID;
    seen = false;
    hasChildWithMissingValue = false;
    if (parents.get(targetParentDocID) == false) {
      return false;
    }
    int firstChild = targetParentDocID == 0 ? 0 : parents.prevSetBit(targetParentDocID - 1) + 1;
    if (children.docID() < firstChild) {
      children.advance(firstChild);
    }
    collectChildren();
    return seen;
  }

  /**
   * Collects the children of the current parent, leaving {@link #children} positioned after it.
   * Only children matching the child filter are considered, so siblings excluded by the filter
   * never count as children with a missing value.
   */
  private void collectChildren() throws IOException {
    seen = false;
    hasChildWithMissingValue = false;
    for (int child = children.docID(); child < docID; child = children.nextDoc()) {
      if (collector.childHasValue(child)) {
        if (seen) {
          collector.increment();
        } else {
          collector.reset();
          seen = true;
        }
      } else {
        hasChildWithMissingValue = true;
      }
    }
  }

  @Override
  public long cost() {
    return 0;
  }

  static NumericDocValues wrap(
      NumericDocValues values, Type selection, BitSet parents2, DocIdSetIterator children) {
    return new ToParentDocValues.NumDV(values, selection, parents2, children);
  }

  static NumericDocValues wrap(
      NumericDocValues values,
      Type selection,
      BitSet parents,
      DocIdSetIterator children,
      Long missingValue) {
    return new ToParentDocValues.NumDV(values, selection, parents, children, missingValue);
  }

  static SortedDocValues wrap(
      SortedDocValues values,
      Type selection,
      BitSet parents,
      DocIdSetIterator children,
      boolean sortMissingLast) {
    return new ToParentDocValues.SortedDVs(values, selection, parents, children, sortMissingLast);
  }
}
