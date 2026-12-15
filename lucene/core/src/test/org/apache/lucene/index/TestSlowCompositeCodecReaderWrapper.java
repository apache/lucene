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

import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.LuceneTestCase;

public class TestSlowCompositeCodecReaderWrapper extends LuceneTestCase {

  /** Copying merged vector values must work when some of the segments have no vectors. */
  public void testCopyVectorValuesWithSegmentsMissingTheField() throws Exception {
    try (Directory dir = newDirectory()) {
      IndexWriterConfig iwc = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
      try (IndexWriter w = new IndexWriter(dir, iwc)) {
        w.addDocument(vectorDoc(1));
        w.commit();
        // a segment that has neither of the vector fields
        Document doc = new Document();
        doc.add(new StringField("id", "no-vectors", Field.Store.NO));
        w.addDocument(doc);
        w.commit();
        w.addDocument(vectorDoc(2));
        w.commit();
      }
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        assertEquals(3, reader.leaves().size());
        List<CodecReader> codecReaders = new ArrayList<>();
        for (LeafReaderContext ctx : reader.leaves()) {
          codecReaders.add((CodecReader) ctx.reader());
        }
        CodecReader composite = SlowCompositeCodecReaderWrapper.wrap(codecReaders);

        FloatVectorValues floats = composite.getFloatVectorValues("float").copy();
        assertEquals(2, floats.size());
        KnnVectorValues.DocIndexIterator it = floats.iterator();
        assertEquals(0, it.nextDoc());
        assertArrayEquals(new float[] {1, 0, 0, 0}, floats.vectorValue(it.index()), 0f);
        assertEquals(2, it.nextDoc());
        assertArrayEquals(new float[] {2, 0, 0, 0}, floats.vectorValue(it.index()), 0f);
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.nextDoc());

        ByteVectorValues bytes = composite.getByteVectorValues("byte").copy();
        assertEquals(2, bytes.size());
        it = bytes.iterator();
        assertEquals(0, it.nextDoc());
        assertArrayEquals(new byte[] {1, 0, 0, 0}, bytes.vectorValue(it.index()));
        assertEquals(2, it.nextDoc());
        assertArrayEquals(new byte[] {2, 0, 0, 0}, bytes.vectorValue(it.index()));
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.nextDoc());
      }
    }
  }

  private static Document vectorDoc(int value) {
    Document doc = new Document();
    doc.add(
        new KnnFloatVectorField(
            "float", new float[] {value, 0, 0, 0}, VectorSimilarityFunction.EUCLIDEAN));
    doc.add(
        new KnnByteVectorField(
            "byte", new byte[] {(byte) value, 0, 0, 0}, VectorSimilarityFunction.EUCLIDEAN));
    return doc;
  }
}
