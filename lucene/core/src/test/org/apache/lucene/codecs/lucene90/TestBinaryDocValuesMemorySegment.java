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
package org.apache.lucene.codecs.lucene90;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MemorySegmentBinaryDocValues;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.BytesRef;

public class TestBinaryDocValuesMemorySegment extends LuceneTestCase {

  public void testMemorySegmentValues() throws Exception {
    for (boolean fixed : new boolean[] {true, false}) {
      for (boolean sparse : new boolean[] {true, false}) {
        doTest(fixed, sparse);
      }
    }
  }

  private void doTest(boolean fixed, boolean sparse) throws Exception {
    try (Directory dir = new MMapDirectory(createTempDir())) {
      IndexWriterConfig iwc = new IndexWriterConfig().setCodec(new Lucene104Codec());
      int numDocs = 100;
      try (IndexWriter w = new IndexWriter(dir, iwc)) {
        for (int i = 0; i < numDocs; i++) {
          Document doc = new Document();
          if (sparse == false || i % 3 == 0) {
            byte[] b = new byte[fixed ? 8 : 1 + i % 17];
            for (int j = 0; j < b.length; j++) {
              b[j] = (byte) (i + j);
            }
            doc.add(new BinaryDocValuesField("bin", new BytesRef(b)));
          }
          w.addDocument(doc);
        }
        w.forceMerge(1);
      }
      try (DirectoryReader r = DirectoryReader.open(dir)) {
        LeafReaderContext ctx = r.leaves().get(0);
        BinaryDocValues dv = ctx.reader().getBinaryDocValues("bin");
        assertTrue(dv instanceof MemorySegmentBinaryDocValues);
        MemorySegmentBinaryDocValues msdv = (MemorySegmentBinaryDocValues) dv;
        int count = 0;
        while (dv.nextDoc() != BinaryDocValues.NO_MORE_DOCS) {
          BytesRef expected = dv.binaryValue();
          MemorySegment seg = msdv.binaryValueSegment();
          assertEquals(expected.length, seg.byteSize());
          byte[] actual = seg.toArray(ValueLayout.JAVA_BYTE);
          assertEquals(expected, new BytesRef(actual));
          count++;
        }
        assertEquals(sparse ? (numDocs + 2) / 3 : numDocs, count);
      }
    }
  }
}
