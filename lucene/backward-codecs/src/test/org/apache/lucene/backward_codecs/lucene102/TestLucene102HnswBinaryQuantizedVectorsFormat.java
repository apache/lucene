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
package org.apache.lucene.backward_codecs.lucene102;

import static java.lang.String.format;
import static org.apache.lucene.index.VectorSimilarityFunction.DOT_PRODUCT;
import static org.apache.lucene.search.DocIdSetIterator.NO_MORE_DOCS;
import static org.apache.lucene.util.quantization.OptimizedScalarQuantizer.discretize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.oneOf;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsReader;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.tests.index.BaseKnnVectorsFormatTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.SameThreadExecutorService;

public class TestLucene102HnswBinaryQuantizedVectorsFormat extends BaseKnnVectorsFormatTestCase {

  private static final KnnVectorsFormat FORMAT = new Lucene102RWHnswBinaryQuantizedVectorsFormat();

  @Override
  protected Codec getCodec() {
    return TestUtil.alwaysKnnVectorsFormat(FORMAT);
  }

  public void testToString() {
    FilterCodec customCodec =
        new FilterCodec("foo", Codec.getDefault()) {
          @Override
          public KnnVectorsFormat knnVectorsFormat() {
            return new Lucene102RWHnswBinaryQuantizedVectorsFormat(10, 20, 1, null);
          }
        };
    String expectedPattern =
        "Lucene102HnswBinaryQuantizedVectorsFormat(name=Lucene102HnswBinaryQuantizedVectorsFormat, maxConn=10, beamWidth=20,"
            + " flatVectorFormat=Lucene102BinaryQuantizedVectorsFormat(name=Lucene102BinaryQuantizedVectorsFormat,"
            + " flatVectorScorer=Lucene102BinaryFlatVectorsScorer(nonQuantizedDelegate=%s()),"
            + " rawVectorFormat=Lucene99FlatVectorsFormat(vectorsScorer=%s())))";

    var defaultScorer =
        format(Locale.ROOT, expectedPattern, "DefaultFlatVectorScorer", "DefaultFlatVectorScorer");
    var memSegScorer =
        format(
            Locale.ROOT,
            expectedPattern,
            "Lucene99MemorySegmentFlatVectorsScorer",
            "Lucene99MemorySegmentFlatVectorsScorer");
    assertThat(customCodec.knnVectorsFormat().toString(), is(oneOf(defaultScorer, memSegScorer)));
  }

  public void testSingleVectorCase() throws Exception {
    float[] vector = randomVector(random().nextInt(12, 500));
    for (VectorSimilarityFunction similarityFunction : VectorSimilarityFunction.values()) {
      try (Directory dir = newDirectory();
          IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", vector, similarityFunction));
        w.addDocument(doc);
        w.commit();
        try (IndexReader reader = DirectoryReader.open(w)) {
          LeafReader r = getOnlyLeafReader(reader);
          FloatVectorValues vectorValues = r.getFloatVectorValues("f");
          KnnVectorValues.DocIndexIterator docIndexIterator = vectorValues.iterator();
          assert (vectorValues.size() == 1);
          while (docIndexIterator.nextDoc() != NO_MORE_DOCS) {
            assertArrayEquals(vector, vectorValues.vectorValue(docIndexIterator.index()), 0.00001f);
          }
          float[] randomVector = randomVector(vector.length);
          float trueScore = similarityFunction.compare(vector, randomVector);
          TopDocs td =
              r.searchNearestVectors(
                  "f",
                  randomVector,
                  1,
                  AcceptDocs.fromLiveDocs(null, r.maxDoc()),
                  Integer.MAX_VALUE);
          assertEquals(1, td.totalHits.value());
          assertTrue(td.scoreDocs[0].score >= 0);
          // When it's the only vector in a segment, the score should be very close to the true
          // score
          assertEquals(trueScore, td.scoreDocs[0].score, 0.01f);
        }
      }
    }
  }

  public void testLimits() {
    expectThrows(
        IllegalArgumentException.class,
        () -> new Lucene102RWHnswBinaryQuantizedVectorsFormat(-1, 20));
    expectThrows(
        IllegalArgumentException.class,
        () -> new Lucene102RWHnswBinaryQuantizedVectorsFormat(0, 20));
    expectThrows(
        IllegalArgumentException.class,
        () -> new Lucene102RWHnswBinaryQuantizedVectorsFormat(20, 0));
    expectThrows(
        IllegalArgumentException.class,
        () -> new Lucene102RWHnswBinaryQuantizedVectorsFormat(20, -1));
    expectThrows(
        IllegalArgumentException.class,
        () -> new Lucene102RWHnswBinaryQuantizedVectorsFormat(512 + 1, 20));
    expectThrows(
        IllegalArgumentException.class,
        () -> new Lucene102RWHnswBinaryQuantizedVectorsFormat(20, 3201));
    expectThrows(
        IllegalArgumentException.class,
        () ->
            new Lucene102RWHnswBinaryQuantizedVectorsFormat(
                20, 100, 1, new SameThreadExecutorService()));
  }

  // Ensures that all expected vector similarity functions are translatable in the format.
  public void testVectorSimilarityFuncs() {
    // This does not necessarily have to be all similarity functions, but
    // differences should be considered carefully.
    var expectedValues = Arrays.stream(VectorSimilarityFunction.values()).toList();
    assertEquals(Lucene99HnswVectorsReader.SIMILARITY_FUNCTIONS, expectedValues);
  }

  public void testSimpleOffHeapSize() throws IOException {
    float[] vector = randomVector(random().nextInt(12, 500));
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField("f", vector, DOT_PRODUCT));
      w.addDocument(doc);
      w.commit();
      try (IndexReader reader = DirectoryReader.open(w)) {
        LeafReader r = getOnlyLeafReader(reader);
        if (r instanceof CodecReader codecReader) {
          KnnVectorsReader knnVectorsReader = codecReader.getVectorReader();
          knnVectorsReader = knnVectorsReader.unwrapReaderForField("f");
          var fieldInfo = r.getFieldInfos().fieldInfo("f");
          var offHeap = knnVectorsReader.getOffHeapByteSize(fieldInfo);
          assertEquals(vector.length * Float.BYTES, (long) offHeap.get("vec"));
          assertEquals(1L, (long) offHeap.get("vex"));
          long corrections = Float.BYTES + Float.BYTES + Float.BYTES + Short.BYTES;
          long expected = discretize(fieldInfo.getVectorDimension(), 64) / Byte.SIZE + corrections;
          assertEquals(expected, (long) offHeap.get("veb"));
          assertEquals(3, offHeap.size());
        }
      }
    }
  }

  @Override
  protected VectorEncoding randomVectorEncoding() {
    return random().nextBoolean() ? VectorEncoding.BYTE : VectorEncoding.FLOAT32;
  }

  @Override
  protected boolean supportsFloatVectorFallback() {
    return false;
  }

  /**
   * Merges and sequential values open both raw and quantized vectors again for sequential reads and
   * close them with the reader.
   */
  public void testMergeInstanceOpensTheRawVectors() throws IOException {
    List<AtomicBoolean> mergeOpens = new CopyOnWriteArrayList<>();
    List<AtomicBoolean> quantizedMergeOpens = new CopyOnWriteArrayList<>();
    AtomicInteger mergeSlices = new AtomicInteger();
    AtomicInteger quantizedMergeReads = new AtomicInteger();
    try (Directory dir =
        new FilterDirectory(newDirectory()) {
          @Override
          public IndexInput openInput(String name, IOContext context) throws IOException {
            IndexInput in = super.openInput(name, context);
            boolean isVec = name.endsWith(".vec");
            boolean isVeb = name.endsWith(".veb");
            if (isVec == false && isVeb == false) {
              return in;
            }
            boolean sequential = context.hints().contains(DataAccessHint.SEQUENTIAL);
            AtomicBoolean closed = new AtomicBoolean();
            if (sequential) {
              if (isVec) {
                mergeOpens.add(closed);
              } else {
                quantizedMergeOpens.add(closed);
              }
            }
            return wrapInput(
                in,
                name,
                context,
                isVec,
                isVeb,
                sequential,
                closed,
                mergeSlices,
                quantizedMergeReads);
          }

          private IndexInput wrapInput(
              IndexInput input,
              String name,
              IOContext context,
              boolean isVec,
              boolean isVeb,
              boolean sequential,
              AtomicBoolean closed,
              AtomicInteger mergeSlices,
              AtomicInteger quantizedMergeReads) {
            return new FilterIndexInput(name, input) {
              // reads like a memory-mapped input using ADVISE_BY_CONTEXT
              @Override
              public boolean isEfficientFor(IOContext other) {
                return MMapDirectory.ADVISE_BY_CONTEXT
                    .apply(name, context)
                    .equals(MMapDirectory.ADVISE_BY_CONTEXT.apply(name, other));
              }

              @Override
              public IndexInput clone() {
                return wrapInput(
                    in.clone(),
                    name,
                    context,
                    isVec,
                    isVeb,
                    sequential,
                    closed,
                    mergeSlices,
                    quantizedMergeReads);
              }

              @Override
              public byte readByte() throws IOException {
                if (sequential && isVeb) {
                  quantizedMergeReads.incrementAndGet();
                }
                return super.readByte();
              }

              @Override
              public void readBytes(byte[] b, int offset, int len) throws IOException {
                if (sequential && isVeb) {
                  quantizedMergeReads.incrementAndGet();
                }
                super.readBytes(b, offset, len);
              }

              @Override
              public IndexInput slice(String sliceDescription, long offset, long length)
                  throws IOException {
                if (sequential) {
                  if (isVec) {
                    mergeSlices.incrementAndGet(); // the vectors are read through slices
                  } else {
                    quantizedMergeReads.incrementAndGet();
                  }
                }
                return wrapInput(
                    super.slice(sliceDescription, offset, length),
                    name,
                    context,
                    isVec,
                    isVeb,
                    sequential,
                    closed,
                    mergeSlices,
                    quantizedMergeReads);
              }

              @Override
              public void close() throws IOException {
                closed.set(true);
                super.close();
              }
            };
          }
        }) {
      int dims = random().nextInt(4, 65);
      try (IndexWriter w =
          new IndexWriter(
              dir, new IndexWriterConfig().setCodec(getCodec()).setUseCompoundFile(false))) {
        for (int i = 0; i < 16; i++) {
          Document doc = new Document();
          doc.add(
              new KnnFloatVectorField("f", randomVector(dims), VectorSimilarityFunction.EUCLIDEAN));
          w.addDocument(doc);
        }
        w.commit();
      }
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        KnnVectorsReader vectors =
            ((CodecReader) getOnlyLeafReader(reader)).getVectorReader().unwrapReaderForField("f");
        assertEquals(List.of(), mergeOpens);
        assertEquals(List.of(), quantizedMergeOpens);
        KnnVectorsReader merging = vectors.getMergeInstance();
        assertEquals("the raw vectors were not opened for the merge", 1, mergeOpens.size());
        assertEquals(
            "the quantized vectors were not opened for the merge", 1, quantizedMergeOpens.size());

        merging.checkIntegrity(null);
        assertTrue(
            "checkIntegrity did not read the sequential quantized input",
            quantizedMergeReads.get() > 0);

        FloatVectorValues actual = merging.getFloatVectorValues("f");
        assertTrue("the merge instance did not read what was opened for it", mergeSlices.get() > 0);
        FloatVectorValues expected = vectors.getFloatVectorValues("f");
        assertEquals(expected.size(), actual.size());
        for (int ord = 0; ord < expected.size(); ord++) {
          assertArrayEquals(expected.vectorValue(ord), actual.vectorValue(ord), 0f);
        }

        int slices = mergeSlices.get();
        int qReads = quantizedMergeReads.get();
        vectors.getFloatVectorValues("f", DataAccessHint.SEQUENTIAL);
        assertTrue("sequential values read the same input", mergeSlices.get() > slices);
        assertTrue(
            "sequential values read the same quantized input", quantizedMergeReads.get() > qReads);
        assertEquals(1, mergeOpens.size());
        assertEquals(1, quantizedMergeOpens.size());

        merging.finishMerge();
        assertFalse("kept while the reader is open", mergeOpens.get(0).get());
        assertFalse("kept while the reader is open", quantizedMergeOpens.get(0).get());
      }
      assertTrue("closed with the reader", mergeOpens.get(0).get());
      assertTrue("closed with the reader", quantizedMergeOpens.get(0).get());
    }
  }
}
