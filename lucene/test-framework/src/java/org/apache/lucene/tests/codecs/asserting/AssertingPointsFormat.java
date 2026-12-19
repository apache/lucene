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
package org.apache.lucene.tests.codecs.asserting;

import java.io.IOException;
import org.apache.lucene.codecs.PointsFormat;
import org.apache.lucene.codecs.PointsReader;
import org.apache.lucene.codecs.PointsWriter;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeState;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.tests.index.AssertingLeafReader;
import org.apache.lucene.tests.util.TestUtil;

/** Just like the default point format but with additional asserts. */
public class AssertingPointsFormat extends PointsFormat {
  private final PointsFormat delegate;

  /** Create a new AssertingPointsFormat */
  public AssertingPointsFormat() {
    this(TestUtil.getDefaultCodec().pointsFormat());
  }

  /** Create an AssertingPointsFormat wrapping the specified format */
  public AssertingPointsFormat(PointsFormat delegate) {
    this.delegate = delegate;
  }

  @Override
  public PointsWriter fieldsWriter(SegmentWriteState state) throws IOException {
    return new AssertingPointsWriter(state, delegate.fieldsWriter(state));
  }

  @Override
  public PointsReader fieldsReader(SegmentReadState state) throws IOException {
    return new AssertingPointsReader(
        state.segmentInfo.maxDoc(), delegate.fieldsReader(state), state.fieldInfos, false);
  }

  @Override
  public String toString() {
    return "AssertingPointsFormat{" + "delegate=" + delegate + "}";
  }

  static class AssertingPointsReader extends PointsReader {
    private final PointsReader in;
    private final int maxDoc;
    private final FieldInfos fis;
    private final boolean merging;
    private final Thread creationThread;

    AssertingPointsReader(int maxDoc, PointsReader in, FieldInfos fis, boolean merging) {
      this.in = in;
      this.maxDoc = maxDoc;
      this.fis = fis;
      this.merging = merging;
      this.creationThread = Thread.currentThread();
      // do a few simple checks on init
      assert toString() != null;
    }

    @Override
    public void close() throws IOException {
      in.close();
      in.close(); // close again
    }

    @Override
    public PointValues getValues(String field) {
      FieldInfo fi = fis.fieldInfo(field);
      assert fi != null && fi.getPointDimensionCount() > 0;
      if (merging) {
        AssertingCodec.assertThread("PointsReader", creationThread);
      }
      PointValues values = this.in.getValues(field);
      if (values == null) {
        return null;
      }
      return new AssertingLeafReader.AssertingPointValues(values, maxDoc, merging);
    }

    @Override
    public void checkIntegrity(MergePolicy.OneMerge merge) throws IOException {
      in.checkIntegrity(merge);
    }

    @Override
    public PointsReader getMergeInstance() {
      return new AssertingPointsReader(maxDoc, in.getMergeInstance(), fis, true);
    }

    @Override
    public String toString() {
      return getClass().getSimpleName() + "(" + in.toString() + ")";
    }
  }

  static class AssertingPointsWriter extends PointsWriter {
    private final PointsWriter in;

    AssertingPointsWriter(SegmentWriteState writeState, PointsWriter in) {
      this.in = in;
    }

    @Override
    public void writeField(FieldInfo fieldInfo, PointsReader values) throws IOException {
      if (fieldInfo.getPointDimensionCount() == 0) {
        throw new IllegalArgumentException(
            "writing field=\"" + fieldInfo.name + "\" but pointDimensionalCount is 0");
      }
      in.writeField(fieldInfo, values);
    }

    @Override
    public void merge(MergeState mergeState) throws IOException {
      PointsReader[] readers = mergeState.pointsReaders;
      for (int i = 0; i < readers.length; i++) {
        if (readers[i] != null && readers[i] instanceof AssertingPointsReader == false) {
          readers[i] =
              new AssertingPointsReader(
                  mergeState.maxDocs[i], readers[i], mergeState.fieldInfos[i], true);
        }
      }
      in.merge(mergeState);
    }

    @Override
    public void finish() throws IOException {
      in.finish();
    }

    @Override
    public void close() throws IOException {
      in.close();
      in.close(); // close again
    }
  }
}
