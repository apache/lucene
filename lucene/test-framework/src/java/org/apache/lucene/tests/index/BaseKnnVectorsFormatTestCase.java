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
package org.apache.lucene.tests.index;

import static com.carrotsearch.randomizedtesting.RandomizedTest.randomIntBetween;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.lucene.index.VectorSimilarityFunction.DOT_PRODUCT;
import static org.apache.lucene.search.DocIdSetIterator.NO_MORE_DOCS;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.KnnFieldVectorsWriter;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.KnnVectorsWriter;
import org.apache.lucene.codecs.hnsw.HnswGraphProvider;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsReader;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.codecs.simpletext.SimpleTextKnnVectorsReader;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloat16VectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.CheckIndex;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.Float16VectorValues;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeScheduler;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.SerialMergeScheduler;
import org.apache.lucene.index.SlowCodecReaderWrapper;
import org.apache.lucene.index.SortingCodecReader;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.VectorScorer;
import org.apache.lucene.search.knn.KnnCollectorManager;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.tests.codecs.asserting.AssertingKnnVectorsFormat;
import org.apache.lucene.tests.store.BaseDirectoryWrapper;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.InfoStream;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.VectorUtil;
import org.apache.lucene.util.Version;
import org.apache.lucene.util.quantization.QuantizedVectorsReader;
import org.junit.Before;

/**
 * Base class aiming at testing {@link KnnVectorsFormat vectors formats}. To test a new format, all
 * you need is to register a new {@link Codec} which uses it and extend this class and override
 * {@link #getCodec()}.
 *
 * @lucene.experimental
 */
public abstract class BaseKnnVectorsFormatTestCase extends BaseIndexFileFormatTestCase {

  private VectorEncoding vectorEncoding;
  private VectorSimilarityFunction similarityFunction;

  @Before
  public void init() {
    vectorEncoding = randomVectorEncoding();
    similarityFunction = randomSimilarity();
  }

  protected abstract boolean supportsFloatVectorFallback();

  /**
   * Returns the number of bits used for quantization to compute epsilon tolerance of float
   * quantization errors in test cases. Default is 8 bits, override in subclasses if needed
   */
  protected int getQuantizationBits() {
    return 8;
  }

  protected Codec getCodecForFloatVectorFallbackTest() {
    return getCodec(); // Default implementation
  }

  @Override
  protected void addRandomFields(Document doc) {
    switch (vectorEncoding) {
      case BYTE -> doc.add(new KnnByteVectorField("v2", randomVector8(30), similarityFunction));
      case FLOAT16 ->
          doc.add(
              new KnnFloat16VectorField(
                  "v2", randomNormalizedFloat16Vector(30), similarityFunction));
      case FLOAT32 ->
          doc.add(new KnnFloatVectorField("v2", randomNormalizedVector(30), similarityFunction));
    }
  }

  private int getVectorsMaxDimensions(String fieldName) {
    return Codec.getDefault().knnVectorsFormat().getMaxDimensions(fieldName);
  }

  public void testFieldConstructor() {
    float[] v = new float[1];
    KnnFloatVectorField field = new KnnFloatVectorField("f", v);
    assertEquals(1, field.fieldType().vectorDimension());
    assertEquals(VectorSimilarityFunction.EUCLIDEAN, field.fieldType().vectorSimilarityFunction());
    assertSame(v, field.vectorValue());
  }

  public void testFieldConstructorExceptions() {
    expectThrows(IllegalArgumentException.class, () -> new KnnFloatVectorField(null, new float[1]));
    expectThrows(IllegalArgumentException.class, () -> new KnnFloatVectorField("f", null));
    expectThrows(
        IllegalArgumentException.class,
        () -> new KnnFloatVectorField("f", new float[1], (VectorSimilarityFunction) null));
    expectThrows(IllegalArgumentException.class, () -> new KnnFloatVectorField("f", new float[0]));
  }

  public void testFieldSetValue() {
    KnnFloatVectorField field = new KnnFloatVectorField("f", new float[1]);
    float[] v1 = new float[1];
    field.setVectorValue(v1);
    assertSame(v1, field.vectorValue());
    expectThrows(IllegalArgumentException.class, () -> field.setVectorValue(new float[2]));
    expectThrows(IllegalArgumentException.class, () -> field.setVectorValue(null));
  }

  // Illegal schema change tests:
  public void testIllegalDimChangeTwoDocs() throws Exception {
    // illegal change in the same segment
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
      w.addDocument(doc);

      Document doc2 = new Document();
      doc2.add(new KnnFloatVectorField("f", new float[6], VectorSimilarityFunction.DOT_PRODUCT));
      IllegalArgumentException expected =
          expectThrows(IllegalArgumentException.class, () -> w.addDocument(doc2));
      String errMsg =
          "Inconsistency of field data structures across documents for field [f] of doc [1]."
              + " vector dimension: expected '4', but it has '6'.";
      assertEquals(errMsg, expected.getMessage());
    }

    // illegal change in a different segment
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
      w.addDocument(doc);
      w.commit();

      Document doc2 = new Document();
      doc2.add(new KnnFloatVectorField("f", new float[6], VectorSimilarityFunction.DOT_PRODUCT));
      IllegalArgumentException expected =
          expectThrows(IllegalArgumentException.class, () -> w.addDocument(doc2));
      String errMsg =
          "cannot change field \"f\" from vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT "
              + "to inconsistent vector dimension=6, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT";
      assertEquals(errMsg, expected.getMessage());
    }
  }

  public void testIllegalSimilarityFunctionChange() throws Exception {
    // illegal change in the same segment
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
      w.addDocument(doc);

      Document doc2 = new Document();
      doc2.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.EUCLIDEAN));
      IllegalArgumentException expected =
          expectThrows(IllegalArgumentException.class, () -> w.addDocument(doc2));
      String errMsg =
          "Inconsistency of field data structures across documents for field [f] of doc [1]."
              + " vector similarity function: expected 'DOT_PRODUCT', but it has 'EUCLIDEAN'.";
      assertEquals(errMsg, expected.getMessage());
    }

    // illegal change a different segment
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
      w.addDocument(doc);
      w.commit();

      Document doc2 = new Document();
      doc2.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.EUCLIDEAN));
      IllegalArgumentException expected =
          expectThrows(IllegalArgumentException.class, () -> w.addDocument(doc2));
      String errMsg =
          "cannot change field \"f\" from vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT "
              + "to inconsistent vector dimension=4, vector encoding=FLOAT32, vector similarity function=EUCLIDEAN";
      assertEquals(errMsg, expected.getMessage());
    }
  }

  public void testIllegalDimChangeTwoWriters() throws Exception {
    try (Directory dir = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }

      try (IndexWriter w2 = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc2 = new Document();
        doc2.add(new KnnFloatVectorField("f", new float[2], VectorSimilarityFunction.DOT_PRODUCT));
        IllegalArgumentException expected =
            expectThrows(IllegalArgumentException.class, () -> w2.addDocument(doc2));
        assertEquals(
            "cannot change field \"f\" from vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT "
                + "to inconsistent vector dimension=2, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT",
            expected.getMessage());
      }
    }
  }

  public void testMergingWithDifferentKnnFields() throws Exception {
    try (var dir = newDirectory()) {
      IndexWriterConfig iwc = new IndexWriterConfig();
      Codec codec = getCodec();
      if (codec.knnVectorsFormat() instanceof PerFieldKnnVectorsFormat perFieldKnnVectorsFormat) {
        final KnnVectorsFormat format =
            perFieldKnnVectorsFormat.getKnnVectorsFormatForField("field");
        iwc.setCodec(
            new FilterCodec(codec.getName(), codec) {
              @Override
              public KnnVectorsFormat knnVectorsFormat() {
                return format;
              }
            });
      }
      TestMergeScheduler mergeScheduler = new TestMergeScheduler();
      iwc.setMergeScheduler(mergeScheduler);
      iwc.setMergePolicy(new ForceMergePolicy(iwc.getMergePolicy()));
      try (var writer = new IndexWriter(dir, iwc)) {
        for (int i = 0; i < 10; i++) {
          var doc = new Document();
          doc.add(new KnnFloatVectorField("field", new float[] {i, i + 1, i + 2, i + 3}));
          writer.addDocument(doc);
        }
        writer.commit();
        for (int i = 0; i < 10; i++) {
          var doc = new Document();
          doc.add(new KnnFloatVectorField("otherVector", new float[] {i, i, i, i}));
          writer.addDocument(doc);
        }
        writer.commit();
        writer.forceMerge(1);
        assertNull(mergeScheduler.ex.get());
      }
    }
  }

  public void testMergingWithDifferentByteKnnFields() throws Exception {
    try (var dir = newDirectory()) {
      IndexWriterConfig iwc = new IndexWriterConfig();
      Codec codec = getCodec();
      if (codec.knnVectorsFormat() instanceof PerFieldKnnVectorsFormat perFieldKnnVectorsFormat) {
        final KnnVectorsFormat format =
            perFieldKnnVectorsFormat.getKnnVectorsFormatForField("field");
        iwc.setCodec(
            new FilterCodec(codec.getName(), codec) {
              @Override
              public KnnVectorsFormat knnVectorsFormat() {
                return format;
              }
            });
      }
      TestMergeScheduler mergeScheduler = new TestMergeScheduler();
      iwc.setMergeScheduler(mergeScheduler);
      iwc.setMergePolicy(new ForceMergePolicy(iwc.getMergePolicy()));
      try (var writer = new IndexWriter(dir, iwc)) {
        for (int i = 0; i < 10; i++) {
          var doc = new Document();
          doc.add(
              new KnnByteVectorField("field", new byte[] {(byte) i, (byte) i, (byte) i, (byte) i}));
          writer.addDocument(doc);
        }
        writer.commit();
        for (int i = 0; i < 10; i++) {
          var doc = new Document();
          doc.add(
              new KnnByteVectorField(
                  "otherVector", new byte[] {(byte) i, (byte) i, (byte) i, (byte) i}));
          writer.addDocument(doc);
        }
        writer.commit();
        writer.forceMerge(1);
        assertNull(mergeScheduler.ex.get());
      }
    }
  }

  private static final class TestMergeScheduler extends MergeScheduler {
    AtomicReference<Exception> ex = new AtomicReference<>();

    @Override
    public void merge(MergeSource mergeSource, MergeTrigger trigger) throws IOException {
      while (true) {
        MergePolicy.OneMerge merge = mergeSource.getNextMerge();
        if (merge == null) {
          break;
        }
        try {
          mergeSource.merge(merge);
        } catch (IllegalStateException | IllegalArgumentException e) {
          ex.set(e);
          break;
        }
      }
    }

    @Override
    public void close() {}
  }

  @SuppressWarnings("unchecked")
  public void testWriterRamEstimate() throws Exception {
    final FieldInfos fieldInfos = new FieldInfos(new FieldInfo[0]);
    final Directory dir = newDirectory();
    Codec codec = Codec.getDefault();
    final SegmentInfo si =
        new SegmentInfo(
            dir,
            Version.LATEST,
            Version.LATEST,
            "0",
            10000,
            false,
            false,
            codec,
            Collections.emptyMap(),
            StringHelper.randomId(),
            new HashMap<>(),
            null);
    final SegmentWriteState state =
        new SegmentWriteState(
            InfoStream.getDefault(), dir, si, fieldInfos, null, newIOContext(random()));
    final KnnVectorsFormat format = codec.knnVectorsFormat();
    try (KnnVectorsWriter writer = format.fieldsWriter(state)) {
      final long ramBytesUsed = writer.ramBytesUsed();
      int dim = random().nextInt(64) + 1;
      if (dim % 2 == 1) {
        ++dim;
      }
      int numDocs = atLeast(100);
      KnnFieldVectorsWriter<float[]> fieldWriter =
          (KnnFieldVectorsWriter<float[]>)
              writer.addField(
                  new FieldInfo(
                      "fieldA",
                      0,
                      false,
                      false,
                      false,
                      IndexOptions.NONE,
                      DocValuesType.NONE,
                      DocValuesSkipIndexType.NONE,
                      -1,
                      Map.of(),
                      0,
                      0,
                      0,
                      dim,
                      VectorEncoding.FLOAT32,
                      VectorSimilarityFunction.DOT_PRODUCT,
                      false,
                      false));
      for (int i = 0; i < numDocs; i++) {
        fieldWriter.addValue(i, randomVector(dim));
      }
      final long ramBytesUsed2 = writer.ramBytesUsed();
      assertTrue(ramBytesUsed2 > ramBytesUsed);
      assertTrue(ramBytesUsed2 > (long) dim * numDocs * Float.BYTES);
    }
    dir.close();
  }

  @SuppressWarnings("unchecked")
  public void testWriterByteVectorRamEstimate() throws Exception {
    final FieldInfos fieldInfos = new FieldInfos(new FieldInfo[0]);
    final Directory dir = newDirectory();
    Codec codec = Codec.getDefault();
    final SegmentInfo si =
        new SegmentInfo(
            dir,
            Version.LATEST,
            Version.LATEST,
            "0",
            10000,
            false,
            false,
            codec,
            Collections.emptyMap(),
            StringHelper.randomId(),
            new HashMap<>(),
            null);
    final SegmentWriteState state =
        new SegmentWriteState(
            InfoStream.getDefault(), dir, si, fieldInfos, null, newIOContext(random()));
    final KnnVectorsFormat format = codec.knnVectorsFormat();
    try (KnnVectorsWriter writer = format.fieldsWriter(state)) {
      int dim = random().nextInt(64) + 1;
      if (dim % 2 == 1) {
        ++dim;
      }
      int numDocs = atLeast(100);
      KnnFieldVectorsWriter<byte[]> fieldWriter =
          (KnnFieldVectorsWriter<byte[]>)
              writer.addField(
                  new FieldInfo(
                      "fieldA",
                      0,
                      false,
                      false,
                      false,
                      IndexOptions.NONE,
                      DocValuesType.NONE,
                      DocValuesSkipIndexType.NONE,
                      -1,
                      Map.of(),
                      0,
                      0,
                      0,
                      dim,
                      VectorEncoding.BYTE,
                      VectorSimilarityFunction.DOT_PRODUCT,
                      false,
                      false));
      for (int i = 0; i < numDocs; i++) {
        fieldWriter.addValue(i, randomVector8(dim));
      }
      // Validate the field-level RAM accounting uses correct byte sizes.
      // The reported RAM must be at least the raw byte vector data.
      final long fieldRamBytesUsed = fieldWriter.ramBytesUsed();
      final long rawByteVectorData = (long) dim * numDocs * Byte.BYTES;
      assertTrue(
          "Expected field ramBytesUsed ("
              + fieldRamBytesUsed
              + ") >= raw byte vector data size ("
              + rawByteVectorData
              + ")",
          fieldRamBytesUsed >= rawByteVectorData);
    }
    dir.close();
  }

  public void testIllegalSimilarityFunctionChangeTwoWriters() throws Exception {
    try (Directory dir = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }

      try (IndexWriter w2 = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc2 = new Document();
        doc2.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.EUCLIDEAN));
        IllegalArgumentException expected =
            expectThrows(IllegalArgumentException.class, () -> w2.addDocument(doc2));
        assertEquals(
            "cannot change field \"f\" from vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT "
                + "to inconsistent vector dimension=4, vector encoding=FLOAT32, vector similarity function=EUCLIDEAN",
            expected.getMessage());
      }
    }
  }

  public void testAddIndexesDirectory0() throws Exception {
    String fieldName = "field";
    Document doc = new Document();
    doc.add(new KnnFloatVectorField(fieldName, new float[4], VectorSimilarityFunction.DOT_PRODUCT));
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        w.addDocument(doc);
      }
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        w2.addIndexes(dir);
        w2.forceMerge(1);
        try (IndexReader reader = DirectoryReader.open(w2)) {
          LeafReader r = getOnlyLeafReader(reader);
          FloatVectorValues vectorValues = r.getFloatVectorValues(fieldName);
          KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
          assertEquals(0, iterator.nextDoc());
          assertEquals(0, vectorValues.vectorValue(0)[0], 0);
          assertEquals(NO_MORE_DOCS, iterator.nextDoc());
          assertOffHeapByteSize(r, fieldName);
        }
      }
    }
  }

  public void testAddIndexesDirectory1() throws Exception {
    String fieldName = "field";
    Document doc = new Document();
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        w.addDocument(doc);
      }
      doc.add(
          new KnnFloatVectorField(fieldName, new float[4], VectorSimilarityFunction.DOT_PRODUCT));
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        w2.addDocument(doc);
        w2.addIndexes(dir);
        w2.forceMerge(1);
        try (IndexReader reader = DirectoryReader.open(w2)) {
          LeafReader r = getOnlyLeafReader(reader);
          FloatVectorValues vectorValues = r.getFloatVectorValues(fieldName);
          KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
          assertNotEquals(NO_MORE_DOCS, iterator.nextDoc());
          assertEquals(0, vectorValues.vectorValue(iterator.index())[0], 0);
          assertEquals(NO_MORE_DOCS, iterator.nextDoc());
        }
      }
    }
  }

  public void testAddIndexesDirectory01() throws Exception {
    String fieldName = "field";
    float[] vector = new float[2];
    Document doc = new Document();
    doc.add(new KnnFloatVectorField(fieldName, vector, VectorSimilarityFunction.DOT_PRODUCT));
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        w.addDocument(doc);
      }
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        vector[0] = 1;
        vector[1] = 1;
        w2.addDocument(doc);
        w2.addIndexes(dir);
        w2.forceMerge(1);
        try (IndexReader reader = DirectoryReader.open(w2)) {
          LeafReader r = getOnlyLeafReader(reader);
          FloatVectorValues vectorValues = r.getFloatVectorValues(fieldName);
          KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
          assertEquals(0, iterator.nextDoc());
          // The merge order is randomized, we might get 0 first, or 1
          float value = vectorValues.vectorValue(0)[0];
          assertTrue(value == 0 || value == 1);
          assertEquals(1, iterator.nextDoc());
          value += vectorValues.vectorValue(1)[0];
          assertEquals(1, value, 0);
        }
      }
    }
  }

  public void testIllegalDimChangeViaAddIndexesDirectory() throws Exception {
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[6], VectorSimilarityFunction.DOT_PRODUCT));
        w2.addDocument(doc);
        IllegalArgumentException expected =
            expectThrows(
                IllegalArgumentException.class, () -> w2.addIndexes(new Directory[] {dir}));
        assertEquals(
            "cannot change field \"f\" from vector dimension=6, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT "
                + "to inconsistent vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT",
            expected.getMessage());
      }
    }
  }

  public void testIllegalSimilarityFunctionChangeViaAddIndexesDirectory() throws Exception {
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.EUCLIDEAN));
        w2.addDocument(doc);
        IllegalArgumentException expected =
            expectThrows(IllegalArgumentException.class, () -> w2.addIndexes(dir));
        assertEquals(
            "cannot change field \"f\" from vector dimension=4, vector encoding=FLOAT32, vector similarity function=EUCLIDEAN "
                + "to inconsistent vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT",
            expected.getMessage());
      }
    }
  }

  public void testIllegalDimChangeViaAddIndexesCodecReader() throws Exception {
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[6], VectorSimilarityFunction.DOT_PRODUCT));
        w2.addDocument(doc);
        try (DirectoryReader r = DirectoryReader.open(dir)) {
          IllegalArgumentException expected =
              expectThrows(
                  IllegalArgumentException.class,
                  () -> w2.addIndexes(new CodecReader[] {(CodecReader) getOnlyLeafReader(r)}));
          assertEquals(
              "cannot change field \"f\" from vector dimension=6, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT "
                  + "to inconsistent vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT",
              expected.getMessage());
        }
      }
    }
  }

  public void testIllegalSimilarityFunctionChangeViaAddIndexesCodecReader() throws Exception {
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.EUCLIDEAN));
        w2.addDocument(doc);
        try (DirectoryReader r = DirectoryReader.open(dir)) {
          IllegalArgumentException expected =
              expectThrows(
                  IllegalArgumentException.class,
                  () -> w2.addIndexes(new CodecReader[] {(CodecReader) getOnlyLeafReader(r)}));
          assertEquals(
              "cannot change field \"f\" from vector dimension=4, vector encoding=FLOAT32, vector similarity function=EUCLIDEAN "
                  + "to inconsistent vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT",
              expected.getMessage());
        }
      }
    }
  }

  public void testIllegalDimChangeViaAddIndexesSlowCodecReader() throws Exception {
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[6], VectorSimilarityFunction.DOT_PRODUCT));
        w2.addDocument(doc);
        try (DirectoryReader r = DirectoryReader.open(dir)) {
          IllegalArgumentException expected =
              expectThrows(IllegalArgumentException.class, () -> TestUtil.addIndexesSlowly(w2, r));
          assertEquals(
              "cannot change field \"f\" from vector dimension=6, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT "
                  + "to inconsistent vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT",
              expected.getMessage());
        }
      }
    }
  }

  public void testIllegalSimilarityFunctionChangeViaAddIndexesSlowCodecReader() throws Exception {
    try (Directory dir = newDirectory();
        Directory dir2 = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }
      try (IndexWriter w2 = new IndexWriter(dir2, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.EUCLIDEAN));
        w2.addDocument(doc);
        try (DirectoryReader r = DirectoryReader.open(dir)) {
          IllegalArgumentException expected =
              expectThrows(IllegalArgumentException.class, () -> TestUtil.addIndexesSlowly(w2, r));
          assertEquals(
              "cannot change field \"f\" from vector dimension=4, vector encoding=FLOAT32, vector similarity function=EUCLIDEAN "
                  + "to inconsistent vector dimension=4, vector encoding=FLOAT32, vector similarity function=DOT_PRODUCT",
              expected.getMessage());
        }
      }
    }
  }

  public void testIllegalMultipleValues() throws Exception {
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
      doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
      IllegalArgumentException expected =
          expectThrows(IllegalArgumentException.class, () -> w.addDocument(doc));
      assertEquals(
          "VectorValuesField \"f\" appears more than once in this document (only one value is allowed per field)",
          expected.getMessage());
    }
  }

  public void testIllegalDimensionTooLarge() throws Exception {
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(
          new KnnFloatVectorField(
              "f",
              new float[getVectorsMaxDimensions("f") + 1],
              VectorSimilarityFunction.DOT_PRODUCT));
      Exception exc = expectThrows(IllegalArgumentException.class, () -> w.addDocument(doc));
      assertTrue(
          exc.getMessage()
              .contains("vector's dimensions must be <= [" + getVectorsMaxDimensions("f") + "]"));

      Document doc2 = new Document();
      doc2.add(new KnnFloatVectorField("f", new float[2], VectorSimilarityFunction.DOT_PRODUCT));
      w.addDocument(doc2);

      Document doc3 = new Document();
      doc3.add(
          new KnnFloatVectorField(
              "f",
              new float[getVectorsMaxDimensions("f") + 1],
              VectorSimilarityFunction.DOT_PRODUCT));
      exc = expectThrows(IllegalArgumentException.class, () -> w.addDocument(doc3));
      assertTrue(
          exc.getMessage()
                  .contains("Inconsistency of field data structures across documents for field [f]")
              || exc.getMessage()
                  .contains(
                      "vector's dimensions must be <= [" + getVectorsMaxDimensions("f") + "]"));
      w.flush();

      Document doc4 = new Document();
      doc4.add(
          new KnnFloatVectorField(
              "f",
              new float[getVectorsMaxDimensions("f") + 1],
              VectorSimilarityFunction.DOT_PRODUCT));
      exc = expectThrows(IllegalArgumentException.class, () -> w.addDocument(doc4));
      assertTrue(
          exc.getMessage()
              .contains("vector's dimensions must be <= [" + getVectorsMaxDimensions("f") + "]"));
    }
  }

  public void testIllegalEmptyVector() throws Exception {
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      Exception e =
          expectThrows(
              IllegalArgumentException.class,
              () ->
                  doc.add(
                      new KnnFloatVectorField(
                          "f", new float[0], VectorSimilarityFunction.EUCLIDEAN)));
      assertEquals("cannot index an empty vector", e.getMessage());

      Document doc2 = new Document();
      doc2.add(new KnnFloatVectorField("f", new float[2], VectorSimilarityFunction.EUCLIDEAN));
      w.addDocument(doc2);
    }
  }

  // Write vectors, one segment with default codec, another with SimpleText, then forceMerge
  public void testDifferentCodecs1() throws Exception {
    try (Directory dir = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }
      IndexWriterConfig iwc = newIndexWriterConfig();
      iwc.setCodec(Codec.forName("SimpleText"));
      try (IndexWriter w = new IndexWriter(dir, iwc)) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
        w.forceMerge(1);
      }
    }
  }

  // Write vectors, one segment with SimpleText, another with default codec, then forceMerge
  public void testDifferentCodecs2() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    iwc.setCodec(Codec.forName("SimpleText"));
    try (Directory dir = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, iwc)) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
      }
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", new float[4], VectorSimilarityFunction.DOT_PRODUCT));
        w.addDocument(doc);
        w.forceMerge(1);
      }
    }
  }

  public void testInvalidKnnVectorFieldUsage() {
    KnnFloatVectorField field =
        new KnnFloatVectorField("field", new float[2], VectorSimilarityFunction.EUCLIDEAN);

    expectThrows(IllegalArgumentException.class, () -> field.setIntValue(14));

    expectThrows(IllegalArgumentException.class, () -> field.setVectorValue(new float[1]));

    assertNull(field.numericValue());
  }

  public void testDeleteAllVectorDocs() throws Exception {
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new StringField("id", "0", Field.Store.NO));
      doc.add(
          new KnnFloatVectorField(
              "v", new float[] {2, 3, 5, 6}, VectorSimilarityFunction.DOT_PRODUCT));
      w.addDocument(doc);
      w.addDocument(new Document());
      w.commit();

      try (DirectoryReader r = DirectoryReader.open(w)) {
        FloatVectorValues values = getOnlyLeafReader(r).getFloatVectorValues("v");
        assertNotNull(values);
        assertEquals(1, values.size());
      }
      w.deleteDocuments(new Term("id", "0"));
      w.forceMerge(1);
      try (DirectoryReader r = DirectoryReader.open(w)) {
        LeafReader leafReader = getOnlyLeafReader(r);
        FloatVectorValues values = leafReader.getFloatVectorValues("v");
        assertNotNull(values);
        assertEquals(0, values.size());

        // assert that knn search doesn't fail on a field with all deleted docs
        TopDocs results =
            leafReader.searchNearestVectors(
                "v",
                randomNormalizedVector(4),
                1,
                AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
                Integer.MAX_VALUE);
        assertEquals(0, results.scoreDocs.length);
      }
    }
  }

  public void testKnnVectorFieldMissingFromOneSegment() throws Exception {
    try (Directory dir = FSDirectory.open(createTempDir());
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new StringField("id", "0", Field.Store.NO));
      doc.add(
          new KnnFloatVectorField(
              "v0", new float[] {2, 3, 5, 6}, VectorSimilarityFunction.DOT_PRODUCT));
      w.addDocument(doc);
      w.commit();

      doc = new Document();
      doc.add(
          new KnnFloatVectorField(
              "v1", new float[] {2, 3, 5, 6}, VectorSimilarityFunction.DOT_PRODUCT));
      w.addDocument(doc);
      w.forceMerge(1);
    }
  }

  public void testSparseVectors() throws Exception {
    int numDocs = atLeast(1000);
    int numFields = TestUtil.nextInt(random(), 1, 10);
    int[] fieldDocCounts = new int[numFields];
    double[] fieldTotals = new double[numFields];
    int[] fieldDims = new int[numFields];
    VectorSimilarityFunction[] fieldSimilarityFunctions = new VectorSimilarityFunction[numFields];
    VectorEncoding[] fieldVectorEncodings = new VectorEncoding[numFields];
    for (int i = 0; i < numFields; i++) {
      fieldDims[i] = random().nextInt(20) + 1;
      if (fieldDims[i] % 2 != 0) {
        fieldDims[i]++;
      }
      fieldSimilarityFunctions[i] = randomSimilarity();
      fieldVectorEncodings[i] = randomVectorEncoding();
    }
    try (Directory dir = newDirectory();
        RandomIndexWriter w = new RandomIndexWriter(random(), dir, newIndexWriterConfig())) {
      for (int i = 0; i < numDocs; i++) {
        Document doc = new Document();
        for (int field = 0; field < numFields; field++) {
          String fieldName = "int" + field;
          if (random().nextInt(100) == 17) {
            switch (fieldVectorEncodings[field]) {
              case BYTE -> {
                byte[] b = randomVector8(fieldDims[field]);
                doc.add(new KnnByteVectorField(fieldName, b, fieldSimilarityFunctions[field]));
                fieldTotals[field] += b[0];
              }
              case FLOAT16 -> {
                short[] v = randomNormalizedFloat16Vector(fieldDims[field]);
                doc.add(new KnnFloat16VectorField(fieldName, v, fieldSimilarityFunctions[field]));
                fieldTotals[field] += v[0];
              }
              case FLOAT32 -> {
                float[] v = randomNormalizedVector(fieldDims[field]);
                doc.add(new KnnFloatVectorField(fieldName, v, fieldSimilarityFunctions[field]));
                fieldTotals[field] += v[0];
              }
            }
            fieldDocCounts[field]++;
          }
        }
        w.addDocument(doc);
      }
      try (IndexReader r = w.getReader()) {
        for (int field = 0; field < numFields; field++) {
          int docCount = 0;
          double checksum = 0;
          String fieldName = "int" + field;
          switch (fieldVectorEncodings[field]) {
            case BYTE -> {
              for (LeafReaderContext ctx : r.leaves()) {
                ByteVectorValues byteVectorValues = ctx.reader().getByteVectorValues(fieldName);
                if (byteVectorValues != null) {
                  docCount += byteVectorValues.size();
                  KnnVectorValues.DocIndexIterator iterator = byteVectorValues.iterator();
                  while (true) {
                    if (!(iterator.nextDoc() != NO_MORE_DOCS)) break;
                    checksum += byteVectorValues.vectorValue(iterator.index())[0];
                  }
                }
              }
            }
            case FLOAT16 -> {
              for (LeafReaderContext ctx : r.leaves()) {
                Float16VectorValues vectorValues = ctx.reader().getFloat16VectorValues(fieldName);
                if (vectorValues != null) {
                  docCount += vectorValues.size();
                  KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
                  while (true) {
                    if (!(iterator.nextDoc() != NO_MORE_DOCS)) break;
                    checksum += vectorValues.vectorValue(iterator.index())[0];
                  }
                }
              }
            }
            case FLOAT32 -> {
              for (LeafReaderContext ctx : r.leaves()) {
                FloatVectorValues vectorValues = ctx.reader().getFloatVectorValues(fieldName);
                if (vectorValues != null) {
                  docCount += vectorValues.size();
                  KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
                  while (true) {
                    if (!(iterator.nextDoc() != NO_MORE_DOCS)) break;
                    checksum += vectorValues.vectorValue(iterator.index())[0];
                  }
                }
              }
            }
          }
          assertEquals(fieldDocCounts[field], docCount);
          // Account for quantization done when indexing fields w/BYTE encoding
          double delta = fieldVectorEncodings[field] == VectorEncoding.BYTE ? numDocs * 0.01 : 1e-5;
          assertEquals(fieldTotals[field], checksum, delta);
        }
      }
    }
  }

  /**
   * Verify {@link KnnVectorsReader#getVectorCount} matches opening vector values, without relying
   * on the metadata-only path alone. Indexes both dense fields (vector on every doc) and sparse
   * fields (vector on a small fraction of docs) in the same segment.
   */
  public void testVectorCount() throws Exception {
    int numDocs = atLeast(200);
    int numDenseFields = TestUtil.nextInt(random(), 1, 3);
    int numSparseFields = TestUtil.nextInt(random(), 1, 3);
    VectorSimilarityFunction[] denseSimilarityFunctions =
        new VectorSimilarityFunction[numDenseFields];
    VectorEncoding[] denseVectorEncodings = new VectorEncoding[numDenseFields];
    int[] denseDims = new int[numDenseFields];
    for (int i = 0; i < numDenseFields; i++) {
      denseDims[i] = random().nextInt(20) + 1;
      if (denseDims[i] % 2 != 0) {
        denseDims[i]++;
      }
      denseSimilarityFunctions[i] = randomSimilarity();
      denseVectorEncodings[i] = randomVectorEncoding();
    }
    VectorSimilarityFunction[] sparseSimilarityFunctions =
        new VectorSimilarityFunction[numSparseFields];
    VectorEncoding[] sparseVectorEncodings = new VectorEncoding[numSparseFields];
    int[] sparseDims = new int[numSparseFields];
    for (int i = 0; i < numSparseFields; i++) {
      sparseDims[i] = random().nextInt(20) + 1;
      if (sparseDims[i] % 2 != 0) {
        sparseDims[i]++;
      }
      sparseSimilarityFunctions[i] = randomSimilarity();
      sparseVectorEncodings[i] = randomVectorEncoding();
    }
    try (Directory dir = newDirectory();
        RandomIndexWriter w = new RandomIndexWriter(random(), dir, newIndexWriterConfig())) {
      for (int i = 0; i < numDocs; i++) {
        Document doc = new Document();
        doc.add(new NumericDocValuesField("sortkey", i));
        for (int field = 0; field < numDenseFields; field++) {
          addRandomVectorField(
              doc,
              "dense" + field,
              denseVectorEncodings[field],
              denseDims[field],
              denseSimilarityFunctions[field]);
        }
        for (int field = 0; field < numSparseFields; field++) {
          // ~1% of docs carry a vector, exercising the IndexedDISI sparse path
          if (random().nextInt(100) == 17) {
            addRandomVectorField(
                doc,
                "sparse" + field,
                sparseVectorEncodings[field],
                sparseDims[field],
                sparseSimilarityFunctions[field]);
          }
        }
        w.addDocument(doc);
      }
      if (random().nextBoolean()) {
        w.forceMerge(1);
      }
      try (IndexReader reader = w.getReader()) {
        Sort sort = new Sort(new SortField("sortkey", SortField.Type.INT));
        for (LeafReaderContext ctx : reader.leaves()) {
          CodecReader codecReader = (CodecReader) ctx.reader();
          assertVectorCountMatchesVectorValuesSize(codecReader);
          assertVectorCountMatchesVectorValuesSize(SlowCodecReaderWrapper.wrap(codecReader));
          assertVectorCountMatchesVectorValuesSize(SortingCodecReader.wrap(codecReader, sort));
        }
      }
    }
  }

  /** Non-vector fields must not be passed to {@link KnnVectorsReader#getVectorCount}. */
  public void testGetVectorCountInvalidField() throws Exception {
    try (Directory dir = newDirectory();
        RandomIndexWriter w = new RandomIndexWriter(random(), dir, newIndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new StringField("text", "value", Field.Store.NO));
      int dimension = atLeast(2);
      if (dimension % 2 != 0) {
        dimension++;
      }
      addRandomVectorField(doc, "vector", randomVectorEncoding(), dimension, randomSimilarity());
      w.addDocument(doc);
      try (IndexReader reader = w.getReader()) {
        LeafReader leafReader = reader.leaves().get(0).reader();
        FieldInfo textField = leafReader.getFieldInfos().fieldInfo("text");
        KnnVectorsReader vectorsReader = ((CodecReader) leafReader).getVectorReader();
        expectThrows(IllegalArgumentException.class, () -> vectorsReader.getVectorCount(textField));
      }
    }
  }

  private void addRandomVectorField(
      Document doc,
      String fieldName,
      VectorEncoding encoding,
      int dimension,
      VectorSimilarityFunction similarityFunction) {
    switch (encoding) {
      case BYTE ->
          doc.add(new KnnByteVectorField(fieldName, randomVector8(dimension), similarityFunction));
      case FLOAT16 ->
          doc.add(
              new KnnFloat16VectorField(
                  fieldName, randomNormalizedFloat16Vector(dimension), similarityFunction));
      case FLOAT32 ->
          doc.add(
              new KnnFloatVectorField(
                  fieldName, randomNormalizedVector(dimension), similarityFunction));
    }
  }

  /**
   * Every call to {@link KnnVectorValues#iterator()} must return an independent iterator that
   * starts on -1 and visits every document with a vector, on dense and sparse fields.
   */
  public void testIteratorsAreIndependent() throws Exception {
    doTestIteratorsAreIndependent(false);
    doTestIteratorsAreIndependent(true);
  }

  private void doTestIteratorsAreIndependent(boolean sparse) throws Exception {
    VectorEncoding encoding = randomVectorEncoding();
    int dimension = 2 * TestUtil.nextInt(random(), 1, 10);
    VectorSimilarityFunction similarity = randomSimilarity();
    int numDocs = atLeast(20);
    List<Integer> docsWithVector = new ArrayList<>();
    // the test relies on docids following indexing order
    try (Directory dir = newDirectory();
        IndexWriter w =
            new IndexWriter(dir, newIndexWriterConfig().setMergePolicy(newLogMergePolicy()))) {
      for (int i = 0; i < numDocs; i++) {
        Document doc = new Document();
        if (sparse == false || i % 2 == 0) {
          addRandomVectorField(doc, "v", encoding, dimension, similarity);
          docsWithVector.add(i);
        }
        w.addDocument(doc);
      }
      w.forceMerge(1);
      try (IndexReader r = DirectoryReader.open(w)) {
        LeafReader leaf = getOnlyLeafReader(r);
        KnnVectorValues values =
            switch (encoding) {
              case BYTE -> leaf.getByteVectorValues("v");
              case FLOAT16 -> leaf.getFloat16VectorValues("v");
              case FLOAT32 -> leaf.getFloatVectorValues("v");
            };
        KnnVectorValues.DocIndexIterator first = values.iterator();
        assertEquals(docsWithVector.get(0).intValue(), first.nextDoc());
        assertEquals(docsWithVector.get(1).intValue(), first.nextDoc());

        KnnVectorValues.DocIndexIterator second = values.iterator();
        assertEquals(-1, second.docID());
        for (int expected : docsWithVector) {
          assertEquals(expected, second.nextDoc());
        }
        assertEquals(NO_MORE_DOCS, second.nextDoc());
        // advancing the second iterator did not move the first one
        assertEquals(docsWithVector.get(1).intValue(), first.docID());
      }
    }
  }

  public void testFloatVectorScorerIteration() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    if (random().nextBoolean()) {
      iwc.setIndexSort(new Sort(new SortField("sortkey", SortField.Type.INT)));
    }
    String fieldName = "field";
    try (Directory dir = newDirectory();
        IndexWriter iw = new IndexWriter(dir, iwc)) {
      int numDoc = atLeast(100);
      int dimension = atLeast(10);
      if (dimension % 2 != 0) {
        dimension++;
      }
      float[][] values = new float[numDoc][];
      for (int i = 0; i < numDoc; i++) {
        if (random().nextInt(7) != 3) {
          // usually index a vector value for a doc
          values[i] = randomNormalizedVector(dimension);
        }
        add(iw, fieldName, i, values[i], similarityFunction);
        if (random().nextInt(10) == 2) {
          iw.deleteDocuments(new Term("id", Integer.toString(random().nextInt(i + 1))));
        }
        if (random().nextInt(23) == 1) {
          iw.commit();
        }
      }
      float[] vectorToScore = randomNormalizedVector(dimension);
      try (IndexReader reader = DirectoryReader.open(iw)) {
        for (LeafReaderContext ctx : reader.leaves()) {
          FloatVectorValues vectorValues = ctx.reader().getFloatVectorValues(fieldName);
          if (vectorValues == null) {
            continue;
          }
          if (vectorValues.size() == 0) {
            assertNull(vectorValues.scorer(vectorToScore));
            continue;
          }
          VectorScorer scorer = vectorValues.scorer(vectorToScore);
          assertNotNull(scorer);
          DocIdSetIterator iterator = scorer.iterator();
          assertSame(iterator, scorer.iterator());
          assertNotSame(iterator, scorer);
          // verify scorer iteration scores are valid & iteration with vectorValues is consistent
          KnnVectorValues.DocIndexIterator valuesIterator = vectorValues.iterator();
          while (iterator.nextDoc() != NO_MORE_DOCS) {
            if (!(valuesIterator.nextDoc() != NO_MORE_DOCS)) break;
            float score = scorer.score();
            assertTrue(score >= 0f);
            assertEquals(iterator.docID(), valuesIterator.docID());
          }
          // verify that a new scorer can be obtained after iteration
          VectorScorer newScorer = vectorValues.scorer(vectorToScore);
          assertNotNull(newScorer);
          assertNotSame(scorer, newScorer);
          assertNotSame(iterator, newScorer.iterator());
        }
      }
    }
  }

  public void testByteVectorScorerIteration() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    if (random().nextBoolean()) {
      iwc.setIndexSort(new Sort(new SortField("sortkey", SortField.Type.INT)));
    }
    String fieldName = "field";
    try (Directory dir = newDirectory();
        IndexWriter iw = new IndexWriter(dir, iwc)) {
      int numDoc = atLeast(100);
      int dimension = atLeast(10);
      if (dimension % 2 != 0) {
        dimension++;
      }
      byte[][] values = new byte[numDoc][];
      for (int i = 0; i < numDoc; i++) {
        if (random().nextInt(7) != 3) {
          // usually index a vector value for a doc
          values[i] = randomVector8(dimension);
        }
        add(iw, fieldName, i, values[i], similarityFunction);
        if (random().nextInt(10) == 2) {
          iw.deleteDocuments(new Term("id", Integer.toString(random().nextInt(i + 1))));
        }
        if (random().nextInt(23) == 1) {
          iw.commit();
        }
      }
      byte[] vectorToScore = randomVector8(dimension);
      try (IndexReader reader = DirectoryReader.open(iw)) {
        for (LeafReaderContext ctx : reader.leaves()) {
          ByteVectorValues vectorValues = ctx.reader().getByteVectorValues(fieldName);
          if (vectorValues == null) {
            continue;
          }
          if (vectorValues.size() == 0) {
            assertNull(vectorValues.scorer(vectorToScore));
            continue;
          }
          VectorScorer scorer = vectorValues.scorer(vectorToScore);
          assertNotNull(scorer);
          DocIdSetIterator iterator = scorer.iterator();
          assertSame(iterator, scorer.iterator());
          assertNotSame(iterator, scorer);
          // verify scorer iteration scores are valid & iteration with vectorValues is consistent
          KnnVectorValues.DocIndexIterator valuesIterator = vectorValues.iterator();
          while (iterator.nextDoc() != NO_MORE_DOCS) {
            if (!(valuesIterator.nextDoc() != NO_MORE_DOCS)) break;
            float score = scorer.score();
            assertTrue(score >= 0f);
            assertEquals(iterator.docID(), valuesIterator.docID());
          }
          // verify that a new scorer can be obtained after iteration
          VectorScorer newScorer = vectorValues.scorer(vectorToScore);
          assertNotNull(newScorer);
          assertNotSame(scorer, newScorer);
          assertNotSame(iterator, newScorer.iterator());
        }
      }
    }
  }

  public void testEmptyFloatVectorData() throws Exception {
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      var doc1 = new Document();
      doc1.add(new StringField("id", "0", Field.Store.NO));
      doc1.add(new KnnFloatVectorField("v", new float[] {2, 3, 5, 6}, DOT_PRODUCT));
      w.addDocument(doc1);

      var doc2 = new Document();
      doc2.add(new StringField("id", "1", Field.Store.NO));
      w.addDocument(doc2);

      w.deleteDocuments(new Term("id", Integer.toString(0)));
      w.commit();
      w.forceMerge(1);

      try (DirectoryReader reader = DirectoryReader.open(w)) {
        LeafReader r = getOnlyLeafReader(reader);
        FloatVectorValues values = r.getFloatVectorValues("v");
        assertNotNull(values);
        assertEquals(0, values.size());
        assertNull(values.scorer(new float[] {2, 3, 5, 6}));
        assertOffHeapByteSize(r, "v");
      }
    }
  }

  public void testEmptyByteVectorData() throws Exception {
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
      var doc1 = new Document();
      doc1.add(new StringField("id", "0", Field.Store.NO));
      doc1.add(new KnnByteVectorField("v", new byte[] {2, 3, 5, 6}, DOT_PRODUCT));
      w.addDocument(doc1);

      var doc2 = new Document();
      doc2.add(new StringField("id", "1", Field.Store.NO));
      w.addDocument(doc2);

      w.deleteDocuments(new Term("id", Integer.toString(0)));
      w.commit();
      w.forceMerge(1);

      try (DirectoryReader reader = DirectoryReader.open(w)) {
        LeafReader r = getOnlyLeafReader(reader);
        ByteVectorValues values = r.getByteVectorValues("v");
        assertNotNull(values);
        assertEquals(0, values.size());
        assertNull(values.scorer(new byte[] {2, 3, 5, 6}));
        assertOffHeapByteSize(r, "v");
      }
    }
  }

  protected VectorSimilarityFunction randomSimilarity() {
    return VectorSimilarityFunction.values()[
        random().nextInt(VectorSimilarityFunction.values().length)];
  }

  /**
   * This method is overridable since old codec versions only support {@link
   * VectorEncoding#FLOAT32}.
   */
  protected VectorEncoding randomVectorEncoding() {
    return VectorEncoding.values()[random().nextInt(VectorEncoding.values().length)];
  }

  public void testIndexedValueNotAliased() throws Exception {
    // We copy indexed values (as for BinaryDocValues) so the input float[] can be reused across
    // calls to IndexWriter.addDocument.
    String fieldName = "field";
    float[] v = {0, 0};
    try (Directory dir = newDirectory();
        IndexWriter iw =
            new IndexWriter(
                dir,
                newIndexWriterConfig(NoMergePolicy.INSTANCE)
                    .setMaxBufferedDocs(3)
                    .setRAMBufferSizeMB(-1))) {
      Document doc1 = new Document();
      doc1.add(new KnnFloatVectorField(fieldName, v, VectorSimilarityFunction.EUCLIDEAN));
      v[0] = 1;
      Document doc2 = new Document();
      doc2.add(new KnnFloatVectorField(fieldName, v, VectorSimilarityFunction.EUCLIDEAN));
      iw.addDocument(doc1);
      iw.addDocument(doc2);
      v[0] = 2;
      Document doc3 = new Document();
      doc3.add(new KnnFloatVectorField(fieldName, v, VectorSimilarityFunction.EUCLIDEAN));
      iw.addDocument(doc3);
      iw.forceMerge(1);
      try (IndexReader reader = DirectoryReader.open(iw)) {
        LeafReader r = getOnlyLeafReader(reader);
        FloatVectorValues vectorValues = r.getFloatVectorValues(fieldName);
        assertEquals(3, vectorValues.size());
        KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
        iterator.nextDoc();
        assertEquals(0, iterator.index());
        assertEquals(1, vectorValues.vectorValue(0)[0], 0);
        iterator.nextDoc();
        assertEquals(1, iterator.index());
        assertEquals(1, vectorValues.vectorValue(1)[0], 0);
        iterator.nextDoc();
        assertEquals(2, iterator.index());
        assertEquals(2, vectorValues.vectorValue(2)[0], 0);
      }
    }
  }

  public void testSortedIndex() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    iwc.setIndexSort(new Sort(new SortField("sortkey", SortField.Type.INT)));
    String fieldName = "field";
    try (Directory dir = newDirectory();
        IndexWriter iw = new IndexWriter(dir, iwc)) {
      add(iw, fieldName, 1, 1, new float[] {-1, 0});
      add(iw, fieldName, 4, 4, new float[] {0, 1});
      add(iw, fieldName, 3, 3, (float[]) null);
      add(iw, fieldName, 2, 2, new float[] {1, 0});
      iw.forceMerge(1);
      try (IndexReader reader = DirectoryReader.open(iw)) {
        LeafReader leaf = getOnlyLeafReader(reader);

        StoredFields storedFields = leaf.storedFields();
        FloatVectorValues vectorValues = leaf.getFloatVectorValues(fieldName);
        assertEquals(2, vectorValues.dimension());
        assertEquals(3, vectorValues.size());
        KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
        assertEquals("1", storedFields.document(iterator.nextDoc()).get("id"));
        assertEquals(-1f, vectorValues.vectorValue(0)[0], 0);
        assertEquals("2", storedFields.document(iterator.nextDoc()).get("id"));
        assertEquals(1, vectorValues.vectorValue(1)[0], 0);
        assertEquals("4", storedFields.document(iterator.nextDoc()).get("id"));
        assertEquals(0, vectorValues.vectorValue(2)[0], 0);
        assertEquals(NO_MORE_DOCS, iterator.nextDoc());
      }
    }
  }

  public void testSortedIndexBytes() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    iwc.setIndexSort(new Sort(new SortField("sortkey", SortField.Type.INT)));
    String fieldName = "field";
    try (Directory dir = newDirectory();
        IndexWriter iw = new IndexWriter(dir, iwc)) {
      add(iw, fieldName, 1, 1, new byte[] {-1, 0});
      add(iw, fieldName, 4, 4, new byte[] {0, 1});
      add(iw, fieldName, 3, 3, (byte[]) null);
      add(iw, fieldName, 2, 2, new byte[] {1, 0});
      iw.forceMerge(1);
      try (IndexReader reader = DirectoryReader.open(iw)) {
        LeafReader leaf = getOnlyLeafReader(reader);

        StoredFields storedFields = leaf.storedFields();
        ByteVectorValues vectorValues = leaf.getByteVectorValues(fieldName);
        assertEquals(2, vectorValues.dimension());
        assertEquals(3, vectorValues.size());
        KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
        assertEquals("1", storedFields.document(iterator.nextDoc()).get("id"));
        assertEquals(-1, vectorValues.vectorValue(0)[0], 0);
        assertEquals("2", storedFields.document(iterator.nextDoc()).get("id"));
        assertEquals(1, vectorValues.vectorValue(1)[0], 0);
        assertEquals("4", storedFields.document(iterator.nextDoc()).get("id"));
        assertEquals(0, vectorValues.vectorValue(2)[0], 0);
        assertEquals(NO_MORE_DOCS, iterator.nextDoc());
      }
    }
  }

  public void testIndexMultipleKnnVectorFields() throws Exception {
    try (Directory dir = newDirectory();
        IndexWriter iw =
            new IndexWriter(dir, newIndexWriterConfig().setMergePolicy(newLogMergePolicy()))) {
      Document doc = new Document();
      float[] v = new float[] {1, 2};
      doc.add(new KnnFloatVectorField("field1", v, VectorSimilarityFunction.EUCLIDEAN));
      doc.add(
          new KnnFloatVectorField(
              "field2", new float[] {1, 2, 3, 4}, VectorSimilarityFunction.EUCLIDEAN));
      iw.addDocument(doc);
      v[0] = 2;
      iw.addDocument(doc);
      doc = new Document();
      doc.add(
          new KnnFloatVectorField(
              "field3", new float[] {1, 2, 3, 4}, VectorSimilarityFunction.DOT_PRODUCT));
      iw.addDocument(doc);
      iw.forceMerge(1);
      try (IndexReader reader = DirectoryReader.open(iw)) {
        LeafReader leaf = reader.leaves().get(0).reader();

        FloatVectorValues vectorValues = leaf.getFloatVectorValues("field1");
        assertEquals(2, vectorValues.dimension());
        assertEquals(2, vectorValues.size());
        KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
        iterator.nextDoc();
        assertEquals(1f, vectorValues.vectorValue(0)[0], 0);
        iterator.nextDoc();
        assertEquals(2f, vectorValues.vectorValue(1)[0], 0);
        assertEquals(NO_MORE_DOCS, iterator.nextDoc());

        FloatVectorValues vectorValues2 = leaf.getFloatVectorValues("field2");
        KnnVectorValues.DocIndexIterator it2 = vectorValues2.iterator();
        assertEquals(4, vectorValues2.dimension());
        assertEquals(2, vectorValues2.size());
        it2.nextDoc();
        assertEquals(2f, vectorValues2.vectorValue(0)[1], 0);
        it2.nextDoc();
        assertEquals(2f, vectorValues2.vectorValue(1)[1], 0);
        assertEquals(NO_MORE_DOCS, it2.nextDoc());

        FloatVectorValues vectorValues3 = leaf.getFloatVectorValues("field3");
        assertEquals(4, vectorValues3.dimension());
        assertEquals(1, vectorValues3.size());
        KnnVectorValues.DocIndexIterator it3 = vectorValues3.iterator();
        it3.nextDoc();
        assertEquals(1f, vectorValues3.vectorValue(0)[0], 0.1);
        assertEquals(NO_MORE_DOCS, it3.nextDoc());
      }
    }
  }

  /**
   * Index random float32 or float16 vectors, sometimes skipping documents, sometimes deleting a
   * document, sometimes merging, sometimes sorting the index, and verify that the expected values
   * can be read back consistently.
   */
  public void testRandom() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    if (random().nextBoolean()) {
      iwc.setIndexSort(new Sort(new SortField("sortkey", SortField.Type.INT)));
    }
    // float32, or float16 when the format supports it
    boolean float16 = randomVectorEncoding() == VectorEncoding.FLOAT16;
    String fieldName = "field";
    try (Directory dir = newDirectory();
        IndexWriter iw = new IndexWriter(dir, iwc)) {
      int numDoc = atLeast(100);
      int dimension = atLeast(10);
      if (dimension % 2 != 0) {
        dimension++;
      }
      float[] scratch = new float[dimension];
      short[] scratch16 = new short[dimension];
      int numValues = 0;
      // a float[] or a short[] per doc, depending on float16
      Object[] values = new Object[numDoc];
      for (int i = 0; i < numDoc; i++) {
        if (random().nextInt(7) != 3) {
          // usually index a vector value for a doc
          values[i] =
              float16
                  ? randomNormalizedFloat16Vector(dimension)
                  : randomNormalizedVector(dimension);
          ++numValues;
        }
        // sometimes use a shared scratch array
        boolean useScratch = random().nextBoolean() && values[i] != null;
        if (float16) {
          short[] value = (short[]) values[i];
          if (useScratch) {
            System.arraycopy(value, 0, scratch16, 0, scratch16.length);
            value = scratch16;
          }
          add(iw, fieldName, i, value, similarityFunction);
        } else {
          float[] value = (float[]) values[i];
          if (useScratch) {
            System.arraycopy(value, 0, scratch, 0, scratch.length);
            value = scratch;
          }
          add(iw, fieldName, i, value, similarityFunction);
        }
        if (random().nextInt(10) == 2) {
          // sometimes delete a random document
          int idToDelete = random().nextInt(i + 1);
          iw.deleteDocuments(new Term("id", Integer.toString(idToDelete)));
          // and remember that it was deleted
          if (values[idToDelete] != null) {
            values[idToDelete] = null;
            --numValues;
          }
        }
        if (random().nextInt(10) == 3) {
          iw.commit();
        }
      }
      int numDeletes = 0;
      try (IndexReader reader = DirectoryReader.open(iw)) {
        int valueCount = 0, totalSize = 0;
        for (LeafReaderContext ctx : reader.leaves()) {
          KnnVectorValues vectorValues =
              float16
                  ? ctx.reader().getFloat16VectorValues(fieldName)
                  : ctx.reader().getFloatVectorValues(fieldName);
          if (vectorValues == null) {
            continue;
          }
          totalSize += vectorValues.size();
          StoredFields storedFields = ctx.reader().storedFields();
          int docId;
          KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
          while (true) {
            if (!((docId = iterator.nextDoc()) != NO_MORE_DOCS)) break;
            String idString = storedFields.document(docId).getField("id").stringValue();
            int id = Integer.parseInt(idString);
            String message = idString + " " + docId;
            boolean live =
                ctx.reader().getLiveDocs() == null || ctx.reader().getLiveDocs().get(docId);
            if (float16) {
              short[] v = ((Float16VectorValues) vectorValues).vectorValue(iterator.index());
              assertEquals(dimension, v.length);
              if (live) {
                assertArrayEquals(message, (short[]) values[id], v);
              }
            } else {
              float[] v = ((FloatVectorValues) vectorValues).vectorValue(iterator.index());
              assertEquals(dimension, v.length);
              if (live) {
                assertArrayEquals(message, (float[]) values[id], v, 0);
              }
            }
            if (live) {
              ++valueCount;
            } else {
              ++numDeletes;
              assertNull(values[id]);
            }
          }
        }
        assertEquals(numValues, valueCount);
        assertEquals(numValues, totalSize - numDeletes);
      }
    }
  }

  /**
   * Index random vectors as bytes, sometimes skipping documents, sometimes deleting a document,
   * sometimes merging, sometimes sorting the index, and verify that the expected values can be read
   * back consistently.
   */
  public void testRandomBytes() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    if (random().nextBoolean()) {
      iwc.setIndexSort(new Sort(new SortField("sortkey", SortField.Type.INT)));
    }
    String fieldName = "field";
    try (Directory dir = newDirectory();
        IndexWriter iw = new IndexWriter(dir, iwc)) {
      int numDoc = atLeast(100);
      int dimension = atLeast(10);
      if (dimension % 2 != 0) {
        dimension++;
      }
      byte[] scratch = new byte[dimension];
      int numValues = 0;
      BytesRef[] values = new BytesRef[numDoc];
      for (int i = 0; i < numDoc; i++) {
        if (random().nextInt(7) != 3) {
          // usually index a vector value for a doc
          values[i] = new BytesRef(randomVector8(dimension));
          ++numValues;
        }
        if (random().nextBoolean() && values[i] != null) {
          // sometimes use a shared scratch array
          System.arraycopy(values[i].bytes, 0, scratch, 0, dimension);
          add(iw, fieldName, i, scratch, similarityFunction);
        } else {
          BytesRef value = values[i];
          add(iw, fieldName, i, value == null ? null : value.bytes, similarityFunction);
        }
        if (random().nextInt(10) == 2) {
          // sometimes delete a random document
          int idToDelete = random().nextInt(i + 1);
          iw.deleteDocuments(new Term("id", Integer.toString(idToDelete)));
          // and remember that it was deleted
          if (values[idToDelete] != null) {
            values[idToDelete] = null;
            --numValues;
          }
        }
        if (random().nextInt(10) == 3) {
          iw.commit();
        }
      }
      int numDeletes = 0;
      try (IndexReader reader = DirectoryReader.open(iw)) {
        int valueCount = 0, totalSize = 0;
        for (LeafReaderContext ctx : reader.leaves()) {
          ByteVectorValues vectorValues = ctx.reader().getByteVectorValues(fieldName);
          if (vectorValues == null) {
            continue;
          }
          totalSize += vectorValues.size();
          StoredFields storedFields = ctx.reader().storedFields();
          int docId;
          KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
          while (true) {
            if (!((docId = iterator.nextDoc()) != NO_MORE_DOCS)) break;
            byte[] v = vectorValues.vectorValue(iterator.index());
            assertEquals(dimension, v.length);
            String idString = storedFields.document(docId).getField("id").stringValue();
            int id = Integer.parseInt(idString);
            if (ctx.reader().getLiveDocs() == null || ctx.reader().getLiveDocs().get(docId)) {
              assertEquals(idString, 0, values[id].compareTo(new BytesRef(v)));
              ++valueCount;
            } else {
              ++numDeletes;
              assertNull(values[id]);
            }
          }
        }
        assertEquals(numValues, valueCount);
        assertEquals(numValues, totalSize - numDeletes);
      }
    }
  }

  /**
   * Tests whether {@link KnnVectorsReader#search} implementations obey the limit on the number of
   * visited vectors. This test is a best-effort attempt to capture the right behavior, and isn't
   * meant to define a strict requirement on behavior.
   */
  public void testSearchWithVisitedLimit() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    String fieldName = "field";
    try (Directory dir = newDirectory();
        IndexWriter iw = new IndexWriter(dir, iwc)) {
      int numDoc = 300;
      int dimension = 10;
      for (int i = 0; i < numDoc; i++) {
        float[] value;
        if (random().nextInt(7) != 3) {
          // usually index a vector value for a doc
          value = randomNormalizedVector(dimension);
        } else {
          value = null;
        }
        add(iw, fieldName, i, value, VectorSimilarityFunction.EUCLIDEAN);
      }
      iw.forceMerge(1);

      // randomly delete some documents
      for (int i = 0; i < 30; i++) {
        int idToDelete = random().nextInt(numDoc);
        iw.deleteDocuments(new Term("id", Integer.toString(idToDelete)));
      }

      try (IndexReader reader = DirectoryReader.open(iw)) {
        for (LeafReaderContext ctx : reader.leaves()) {
          Bits liveDocs = ctx.reader().getLiveDocs();
          FloatVectorValues vectorValues = ctx.reader().getFloatVectorValues(fieldName);
          if (vectorValues == null) {
            continue;
          }

          // check the limit is hit when it's very small
          int k = 5 + random().nextInt(45);
          int visitedLimit = k + random().nextInt(5);
          TopDocs results =
              ctx.reader()
                  .searchNearestVectors(
                      fieldName,
                      randomNormalizedVector(dimension),
                      k,
                      AcceptDocs.fromLiveDocs(liveDocs, ctx.reader().maxDoc()),
                      visitedLimit);
          assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, results.totalHits.relation());
          int size = Lucene99HnswVectorsReader.EXHAUSTIVE_BULK_SCORE_ORDS;
          // visit limit is a "best effort" limit given our bulk scoring logic; assert that we are
          // within
          // reasonable bounds
          assertTrue(
              results.totalHits.value() == visitedLimit
                  || results.totalHits.value()
                      <= ((visitedLimit + size - 1) / size) * ((long) size));

          // check the limit is not hit when it clearly exceeds the number of vectors
          k = vectorValues.size();
          visitedLimit = k + 30;
          results =
              ctx.reader()
                  .searchNearestVectors(
                      fieldName,
                      randomNormalizedVector(dimension),
                      k,
                      AcceptDocs.fromLiveDocs(liveDocs, ctx.reader().maxDoc()),
                      visitedLimit);
          assertEquals(TotalHits.Relation.EQUAL_TO, results.totalHits.relation());
          assertTrue(results.totalHits.value() <= visitedLimit);
          assertOffHeapByteSize(ctx.reader(), fieldName);
        }
      }
    }
  }

  /**
   * Index random vectors, sometimes skipping documents, sometimes updating a document, sometimes
   * merging, sometimes sorting the index, using an HNSW similarity function to also produce a
   * graph, and verify that the expected values can be read back consistently.
   */
  public void testRandomWithUpdatesAndGraph() throws Exception {
    IndexWriterConfig iwc = newIndexWriterConfig();
    String fieldName = "field";
    try (Directory dir = newDirectory();
        IndexWriter iw = new IndexWriter(dir, iwc)) {
      int numDoc = atLeast(100);
      int dimension = atLeast(10);
      if (dimension % 2 != 0) {
        dimension++;
      }
      float[][] id2value = new float[numDoc][];
      for (int i = 0; i < numDoc; i++) {
        int id = random().nextInt(numDoc);
        float[] value;
        if (random().nextInt(7) != 3) {
          // usually index a vector value for a doc
          value = randomNormalizedVector(dimension);
        } else {
          value = null;
        }
        id2value[id] = value;
        add(iw, fieldName, id, value, VectorSimilarityFunction.EUCLIDEAN);
      }
      try (IndexReader reader = DirectoryReader.open(iw)) {
        for (LeafReaderContext ctx : reader.leaves()) {
          Bits liveDocs = ctx.reader().getLiveDocs();
          FloatVectorValues vectorValues = ctx.reader().getFloatVectorValues(fieldName);
          if (vectorValues == null) {
            continue;
          }
          StoredFields storedFields = ctx.reader().storedFields();
          int docId;
          int numLiveDocsWithVectors = 0;
          KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
          while (true) {
            if (!((docId = iterator.nextDoc()) != NO_MORE_DOCS)) break;
            float[] v = vectorValues.vectorValue(iterator.index());
            assertEquals(dimension, v.length);
            String idString = storedFields.document(docId).getField("id").stringValue();
            int id = Integer.parseInt(idString);
            if (liveDocs == null || liveDocs.get(docId)) {
              assertArrayEquals(
                  "values differ for id=" + idString + ", docid=" + docId + " leaf=" + ctx.ord,
                  id2value[id],
                  v,
                  0);
              numLiveDocsWithVectors++;
            } else {
              if (id2value[id] != null) {
                assertFalse(Arrays.equals(id2value[id], v));
              }
            }
          }

          if (numLiveDocsWithVectors == 0) {
            continue;
          }

          // assert that searchNearestVectors returns the expected number of documents,
          // in descending score order
          int size = ctx.reader().getFloatVectorValues(fieldName).size();
          int k = random().nextInt(size / 50 + 1) + 1;
          if (k > numLiveDocsWithVectors) {
            k = numLiveDocsWithVectors;
          }
          TopDocs results =
              ctx.reader()
                  .searchNearestVectors(
                      fieldName,
                      randomNormalizedVector(dimension),
                      k,
                      AcceptDocs.fromLiveDocs(liveDocs, ctx.reader().maxDoc()),
                      Integer.MAX_VALUE);
          assertEquals(Math.min(k, size), results.scoreDocs.length);
          for (int i = 0; i < k - 1; i++) {
            assertTrue(results.scoreDocs[i].score >= results.scoreDocs[i + 1].score);
          }
          assertOffHeapByteSize(ctx.reader(), fieldName);
        }
      }
    }
  }

  private void add(
      IndexWriter iw,
      String field,
      int id,
      float[] vector,
      VectorSimilarityFunction similarityFunction)
      throws IOException {
    add(iw, field, id, random().nextInt(100), vector, similarityFunction);
  }

  private void add(
      IndexWriter iw, String field, int id, byte[] vector, VectorSimilarityFunction similarity)
      throws IOException {
    add(iw, field, id, random().nextInt(100), vector, similarity);
  }

  private void add(
      IndexWriter iw, String field, int id, short[] vector, VectorSimilarityFunction similarity)
      throws IOException {
    Document doc = new Document();
    if (vector != null) {
      doc.add(new KnnFloat16VectorField(field, vector, similarity));
    }
    doc.add(new NumericDocValuesField("sortkey", random().nextInt(100)));
    String idString = Integer.toString(id);
    doc.add(new StringField("id", idString, Field.Store.YES));
    iw.updateDocument(new Term("id", idString), doc);
  }

  private void add(IndexWriter iw, String field, int id, int sortKey, byte[] vector)
      throws IOException {
    add(iw, field, id, sortKey, vector, VectorSimilarityFunction.EUCLIDEAN);
  }

  private void add(
      IndexWriter iw,
      String field,
      int id,
      int sortKey,
      byte[] vector,
      VectorSimilarityFunction similarityFunction)
      throws IOException {
    Document doc = new Document();
    if (vector != null) {
      doc.add(new KnnByteVectorField(field, vector, similarityFunction));
    }
    doc.add(new NumericDocValuesField("sortkey", sortKey));
    String idString = Integer.toString(id);
    doc.add(new StringField("id", idString, Field.Store.YES));
    Term idTerm = new Term("id", idString);
    iw.updateDocument(idTerm, doc);
  }

  private void add(IndexWriter iw, String field, int id, int sortkey, float[] vector)
      throws IOException {
    add(iw, field, id, sortkey, vector, VectorSimilarityFunction.EUCLIDEAN);
  }

  private void add(
      IndexWriter iw,
      String field,
      int id,
      int sortkey,
      float[] vector,
      VectorSimilarityFunction similarityFunction)
      throws IOException {
    Document doc = new Document();
    if (vector != null) {
      doc.add(new KnnFloatVectorField(field, vector, similarityFunction));
    }
    doc.add(new NumericDocValuesField("sortkey", sortkey));
    String idString = Integer.toString(id);
    doc.add(new StringField("id", idString, Field.Store.YES));
    Term idTerm = new Term("id", idString);
    iw.updateDocument(idTerm, doc);
  }

  public static float[] randomVector(int dim) {
    assert dim > 0;
    float[] v = new float[dim];
    double squareSum = 0.0;
    // keep generating until we don't get a zero-length vector
    while (squareSum == 0.0) {
      squareSum = 0.0;
      for (int i = 0; i < dim; i++) {
        v[i] = random().nextFloat();
        squareSum += v[i] * v[i];
      }
    }
    return v;
  }

  public static short[] randomNormalizedFloat16Vector(int dim) {
    float[] v = randomVector(dim);
    VectorUtil.l2normalize(v);
    for (int i = 0; i < v.length; i++) {
      v[i] = Float.float16ToFloat(Float.floatToFloat16(v[i]));
    }
    short[] s = new short[v.length];
    for (int i = 0; i < v.length; i++) {
      s[i] = Float.floatToFloat16(v[i]);
    }
    return s;
  }

  public static float[] randomNormalizedVector(int dim) {
    float[] v = randomVector(dim);
    VectorUtil.l2normalize(v);
    return v;
  }

  public static byte[] randomVector8(int dim) {
    assert dim > 0;
    float[] v = randomNormalizedVector(dim);
    byte[] b = new byte[dim];
    for (int i = 0; i < dim; i++) {
      b[i] = (byte) (v[i] * 127);
    }
    return b;
  }

  public void testCheckIndexIncludesVectors() throws Exception {
    try (Directory dir = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        Document doc = new Document();
        doc.add(
            new KnnFloatVectorField(
                "v1", randomNormalizedVector(4), VectorSimilarityFunction.EUCLIDEAN));
        w.addDocument(doc);

        doc.add(
            new KnnFloatVectorField(
                "v2", randomNormalizedVector(4), VectorSimilarityFunction.EUCLIDEAN));
        w.addDocument(doc);
      }

      ByteArrayOutputStream output = new ByteArrayOutputStream();
      CheckIndex.Status status =
          TestUtil.checkIndex(
              dir, CheckIndex.Level.MIN_LEVEL_FOR_INTEGRITY_CHECKS, true, true, output);
      assertEquals(1, status.segmentInfos.size());
      CheckIndex.Status.SegmentInfoStatus segStatus = status.segmentInfos.get(0);
      // total 3 vector values were indexed:
      assertEquals(3, segStatus.vectorValuesStatus.totalVectorValues);
      // ... across 2 fields:
      assertEquals(2, segStatus.vectorValuesStatus.totalKnnVectorFields);

      // Make sure CheckIndex in fact declares that it is testing vectors!
      assertTrue(output.toString(UTF_8).contains("test: vectors..."));
    }
  }

  public void testSimilarityFunctionIdentifiers() {
    // make sure we don't accidentally mess up similarity function identifiers by re-ordering their
    // enumerators
    assertEquals(0, VectorSimilarityFunction.EUCLIDEAN.ordinal());
    assertEquals(1, VectorSimilarityFunction.DOT_PRODUCT.ordinal());
    assertEquals(2, VectorSimilarityFunction.COSINE.ordinal());
    assertEquals(3, VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT.ordinal());
    assertEquals(4, VectorSimilarityFunction.values().length);
  }

  public void testVectorEncodingOrdinals() {
    // make sure we don't accidentally mess up vector encoding identifiers by re-ordering their
    // enumerators
    assertEquals(0, VectorEncoding.BYTE.ordinal());
    assertEquals(1, VectorEncoding.FLOAT32.ordinal());
    assertEquals(2, VectorEncoding.FLOAT16.ordinal());
    assertEquals(3, VectorEncoding.values().length);
  }

  public void testAdvance() throws Exception {
    try (Directory dir = newDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {
        int numdocs = atLeast(1500);
        String fieldName = "field";
        for (int i = 0; i < numdocs; i++) {
          Document doc = new Document();
          // randomly add a vector field
          if (random().nextInt(4) == 3) {
            doc.add(
                new KnnFloatVectorField(
                    fieldName, new float[4], VectorSimilarityFunction.EUCLIDEAN));
          }
          w.addDocument(doc);
        }
        w.forceMerge(1);
        try (IndexReader reader = DirectoryReader.open(w)) {
          LeafReader r = getOnlyLeafReader(reader);
          FloatVectorValues vectorValues = r.getFloatVectorValues(fieldName);
          int[] vectorDocs = new int[vectorValues.size() + 1];
          int cur = -1;
          KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
          while (++cur < vectorValues.size() + 1) {
            vectorDocs[cur] = iterator.nextDoc();
            if (cur != 0) {
              assertTrue(vectorDocs[cur] > vectorDocs[cur - 1]);
            }
          }
          vectorValues = r.getFloatVectorValues(fieldName);
          DocIdSetIterator iter = vectorValues.iterator();
          cur = -1;
          for (int i = 0; i < numdocs; i++) {
            // randomly advance to i
            if (random().nextInt(4) == 3) {
              while (vectorDocs[++cur] < i) {}
              assertEquals(vectorDocs[cur], iter.advance(i));
              assertEquals(vectorDocs[cur], iter.docID());
              if (iter.docID() == NO_MORE_DOCS) {
                break;
              }
              // make i equal to docid so that it is greater than docId in the next loop iteration
              i = iter.docID();
            }
          }
          assertOffHeapByteSize(r, fieldName);
        }
      }
    }
  }

  public void testVectorValuesReportCorrectDocs() throws Exception {
    final int numDocs = atLeast(1000);
    int dim = random().nextInt(20) + 1;
    if (dim % 2 != 0) {
      dim++;
    }
    double fieldValuesCheckSum = 0;
    int fieldDocCount = 0;
    long fieldSumDocIDs = 0;

    try (Directory dir = newDirectory();
        RandomIndexWriter w = new RandomIndexWriter(random(), dir, newIndexWriterConfig())) {
      for (int i = 0; i < numDocs; i++) {
        Document doc = new Document();
        int docID = random().nextInt(numDocs);
        doc.add(new StoredField("id", docID));
        if (random().nextInt(4) == 3) {
          switch (vectorEncoding) {
            case BYTE -> {
              byte[] b = randomVector8(dim);
              fieldValuesCheckSum += b[0];
              doc.add(new KnnByteVectorField("knn_vector", b, similarityFunction));
            }
            case FLOAT16 -> {
              short[] v = randomNormalizedFloat16Vector(dim);
              fieldValuesCheckSum += v[0];
              doc.add(new KnnFloat16VectorField("knn_vector", v, similarityFunction));
            }
            case FLOAT32 -> {
              float[] v = randomNormalizedVector(dim);
              fieldValuesCheckSum += v[0];
              doc.add(new KnnFloatVectorField("knn_vector", v, similarityFunction));
            }
          }
          fieldDocCount++;
          fieldSumDocIDs += docID;
        }
        w.addDocument(doc);
      }

      if (random().nextBoolean()) {
        w.forceMerge(1);
      }

      try (IndexReader r = w.getReader()) {
        double checksum = 0;
        int docCount = 0;
        long sumDocIds = 0;
        long sumOrdToDocIds = 0;
        switch (vectorEncoding) {
          case BYTE -> {
            for (LeafReaderContext ctx : r.leaves()) {
              ByteVectorValues byteVectorValues = ctx.reader().getByteVectorValues("knn_vector");
              if (byteVectorValues != null) {
                docCount += byteVectorValues.size();
                StoredFields storedFields = ctx.reader().storedFields();
                KnnVectorValues.DocIndexIterator iter = byteVectorValues.iterator();
                for (iter.nextDoc(); iter.docID() != NO_MORE_DOCS; iter.nextDoc()) {
                  int ord = iter.index();
                  checksum += byteVectorValues.vectorValue(ord)[0];
                  Document doc = storedFields.document(iter.docID(), Set.of("id"));
                  sumDocIds += Integer.parseInt(doc.get("id"));
                }
                for (int ord = 0; ord < byteVectorValues.size(); ord++) {
                  Document doc =
                      storedFields.document(byteVectorValues.ordToDoc(ord), Set.of("id"));
                  sumOrdToDocIds += Integer.parseInt(doc.get("id"));
                }
                assertOffHeapByteSize(ctx.reader(), "knn_vector");
              }
            }
          }
          case FLOAT16 -> {
            for (LeafReaderContext ctx : r.leaves()) {
              Float16VectorValues vectorValues = ctx.reader().getFloat16VectorValues("knn_vector");
              if (vectorValues != null) {
                docCount += vectorValues.size();
                StoredFields storedFields = ctx.reader().storedFields();
                KnnVectorValues.DocIndexIterator iter = vectorValues.iterator();
                for (iter.nextDoc(); iter.docID() != NO_MORE_DOCS; iter.nextDoc()) {
                  int ord = iter.index();
                  checksum += vectorValues.vectorValue(ord)[0];
                  Document doc = storedFields.document(iter.docID(), Set.of("id"));
                  sumDocIds += Integer.parseInt(doc.get("id"));
                }
                for (int ord = 0; ord < vectorValues.size(); ord++) {
                  Document doc = storedFields.document(vectorValues.ordToDoc(ord), Set.of("id"));
                  sumOrdToDocIds += Integer.parseInt(doc.get("id"));
                }
                assertOffHeapByteSize(ctx.reader(), "knn_vector");
              }
            }
          }
          case FLOAT32 -> {
            for (LeafReaderContext ctx : r.leaves()) {
              FloatVectorValues vectorValues = ctx.reader().getFloatVectorValues("knn_vector");
              if (vectorValues != null) {
                docCount += vectorValues.size();
                StoredFields storedFields = ctx.reader().storedFields();
                KnnVectorValues.DocIndexIterator iter = vectorValues.iterator();
                for (iter.nextDoc(); iter.docID() != NO_MORE_DOCS; iter.nextDoc()) {
                  int ord = iter.index();
                  checksum += vectorValues.vectorValue(ord)[0];
                  Document doc = storedFields.document(iter.docID(), Set.of("id"));
                  sumDocIds += Integer.parseInt(doc.get("id"));
                }
                for (int ord = 0; ord < vectorValues.size(); ord++) {
                  Document doc = storedFields.document(vectorValues.ordToDoc(ord), Set.of("id"));
                  sumOrdToDocIds += Integer.parseInt(doc.get("id"));
                }
                assertOffHeapByteSize(ctx.reader(), "knn_vector");
              }
            }
          }
        }
        assertEquals(
            "encoding=" + vectorEncoding,
            fieldValuesCheckSum,
            checksum,
            vectorEncoding == VectorEncoding.BYTE ? numDocs * 0.2 : 1e-5);
        assertEquals(fieldDocCount, docCount);
        assertEquals(fieldSumDocIDs, sumDocIds);
        assertEquals(fieldSumDocIDs, sumOrdToDocIds);
      }
    }
  }

  private List<float[]> getRandomFloatVector(int numVectors, int dim, boolean normalize) {
    List<float[]> vectors = new ArrayList<>(numVectors);
    for (int i = 0; i < numVectors; i++) {
      float[] vec = randomVector(dim);
      if (normalize) {
        VectorUtil.l2normalize(vec);
      }
      vectors.add(vec);
    }
    return vectors;
  }

  /**
   * Tests reading quantized vectors when raw vector data is empty. Verifies that scalar quantized
   * formats can properly dequantize vectors and maintain accuracy within expected error bounds even
   * when the original raw vector file is empty or corrupted.
   */
  public void testReadQuantizedVectorWithEmptyRawVectors() throws Exception {
    assumeTrue("Test only applies to scalar quantized formats", supportsFloatVectorFallback());

    String vectorFieldName = "vec1";
    int numVectors = 1 + random().nextInt(50);
    int dim = random().nextInt(64) + 1;
    if (dim % 2 == 1) {
      dim++;
    }
    float eps = (1f / (float) (1 << getQuantizationBits()));
    VectorSimilarityFunction similarityFunction = randomSimilarity();
    List<float[]> vectors =
        getRandomFloatVector(
            numVectors, dim, similarityFunction == VectorSimilarityFunction.COSINE);

    try (BaseDirectoryWrapper dir = newDirectory()) {
      dir.setCheckIndexOnClose(false);

      try (IndexWriter w =
          new IndexWriter(
              dir,
              new IndexWriterConfig()
                  .setMaxBufferedDocs(numVectors + 1)
                  .setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH)
                  .setMergePolicy(NoMergePolicy.INSTANCE)
                  .setUseCompoundFile(false)
                  .setCodec(getCodecForFloatVectorFallbackTest()))) {
        for (int i = 0; i < numVectors; i++) {
          Document doc = new Document();
          doc.add(new KnnFloatVectorField(vectorFieldName, vectors.get(i), similarityFunction));
          w.addDocument(doc);
        }
      }
      simulateEmptyRawVectors(dir);

      try (IndexReader reader = DirectoryReader.open(dir)) {
        LeafReader r = getOnlyLeafReader(reader);
        if (r instanceof CodecReader codecReader) {
          KnnVectorsReader knnVectorsReader = codecReader.getVectorReader();
          knnVectorsReader = knnVectorsReader.unwrapReaderForField(vectorFieldName);
          FloatVectorValues floatVectorValues =
              knnVectorsReader.getFloatVectorValues(vectorFieldName);
          if (floatVectorValues.size() > 0) {
            KnnVectorValues.DocIndexIterator iter = floatVectorValues.iterator();
            for (int docId = iter.nextDoc(); docId != NO_MORE_DOCS; docId = iter.nextDoc()) {
              float[] dequantizedVector = floatVectorValues.vectorValue(iter.index());
              float mae = 0;
              for (int i = 0; i < dim; i++) {
                mae += Math.abs(dequantizedVector[i] - vectors.get(docId)[i]);
              }
              mae /= dim;
              assertTrue(
                  "bits: " + getQuantizationBits() + " mae: " + mae + " > eps: " + eps, mae <= eps);
            }
          } else {
            fail("floatVectorValues size should be non zero");
          }
        } else {
          fail("reader is not CodecReader");
        }
      }
    }
  }

  /**
   * Tests that dropping the raw full-precision vectors does not change scoring. {@link
   * FloatVectorValues#scorer(float[])} is documented to score against the quantized vectors when
   * the underlying format quantizes, so a quantized index must produce identical scores before and
   * after its raw vector file is emptied.
   */
  public void testScoresUnchangedWithEmptyRawVectors() throws Exception {
    assumeTrue("Test only applies to scalar quantized formats", supportsFloatVectorFallback());

    String vectorFieldName = "vec1";
    int numVectors = 1 + random().nextInt(50);
    int dim = random().nextInt(64) + 1;
    if (dim % 2 == 1) {
      dim++;
    }
    VectorSimilarityFunction similarityFunction = randomSimilarity();
    List<float[]> vectors = getRandomFloatVector(numVectors, dim, false);
    float[] query = getRandomFloatVector(1, dim, false).get(0);

    try (BaseDirectoryWrapper dir = newDirectory()) {
      // The raw vector file is emptied below, which CheckIndex rightly rejects.
      dir.setCheckIndexOnClose(false);

      try (IndexWriter w =
          new IndexWriter(
              dir,
              new IndexWriterConfig()
                  .setMaxBufferedDocs(numVectors + 1)
                  .setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH)
                  .setMergePolicy(NoMergePolicy.INSTANCE)
                  .setUseCompoundFile(false)
                  .setCodec(getCodecForFloatVectorFallbackTest()))) {
        for (int i = 0; i < numVectors; i++) {
          Document doc = new Document();
          doc.add(new KnnFloatVectorField(vectorFieldName, vectors.get(i), similarityFunction));
          w.addDocument(doc);
        }
      }

      // Scores while the raw full-precision vectors are still present.
      Map<Integer, Float> expectedScores = scoreAllDocs(dir, vectorFieldName, query);
      assertEquals("expected every document to be scored", numVectors, expectedScores.size());

      simulateEmptyRawVectors(dir);

      // Both reads are expected to score against the same quantized vectors, so the scores must
      // match exactly rather than merely within a quantization-error tolerance.
      Map<Integer, Float> actualScores = scoreAllDocs(dir, vectorFieldName, query);
      assertEquals(expectedScores.keySet(), actualScores.keySet());
      for (Map.Entry<Integer, Float> entry : expectedScores.entrySet()) {
        assertEquals(
            "score changed for doc " + entry.getKey() + " after dropping raw vectors",
            entry.getValue(),
            actualScores.get(entry.getKey()),
            0f);
      }
    }
  }

  /**
   * Scores every document holding a vector for {@code field} against {@code query}, keyed by doc
   * id. Keying by doc id rather than ordinal keeps the comparison meaningful even when a different
   * {@link FloatVectorValues} implementation backs the iterator.
   */
  private Map<Integer, Float> scoreAllDocs(Directory dir, String field, float[] query)
      throws IOException {
    Map<Integer, Float> scores = new HashMap<>();
    try (IndexReader reader = DirectoryReader.open(dir)) {
      LeafReader leafReader = getOnlyLeafReader(reader);
      if (leafReader instanceof CodecReader codecReader) {
        KnnVectorsReader knnVectorsReader =
            codecReader.getVectorReader().unwrapReaderForField(field);
        FloatVectorValues floatVectorValues = knnVectorsReader.getFloatVectorValues(field);
        assertNotNull(floatVectorValues);
        VectorScorer scorer = floatVectorValues.scorer(query);
        assertNotNull(scorer);
        DocIdSetIterator iterator = scorer.iterator();
        for (int doc = iterator.nextDoc(); doc != NO_MORE_DOCS; doc = iterator.nextDoc()) {
          scores.put(doc, scorer.score());
        }
      } else {
        fail("reader is not CodecReader");
      }
    }
    return scores;
  }

  /**
   * Simulates empty raw vectors by modifying index files. Override in codecs that support
   * FloatVector fallback.
   */
  protected void simulateEmptyRawVectors(Directory dir) throws Exception {
    throw new Exception(
        "simulateEmptyRawVectors must be implemented by codecs that support FloatVector fallback");
  }

  public void testMismatchedFields() throws Exception {
    Directory dir1 = newDirectory();
    IndexWriter w1 = new IndexWriter(dir1, newIndexWriterConfig());
    Document doc = new Document();
    doc.add(new KnnFloatVectorField("float", new float[] {1f, 2f}));
    doc.add(new KnnByteVectorField("byte", new byte[] {42}));
    w1.addDocument(doc);

    Directory dir2 = newDirectory();
    IndexWriter w2 =
        new IndexWriter(dir2, newIndexWriterConfig().setMergeScheduler(new SerialMergeScheduler()));
    w2.addDocument(doc);
    w2.commit();

    DirectoryReader reader = DirectoryReader.open(w1);
    w1.close();
    w2.addIndexes(new MismatchedCodecReader((CodecReader) getOnlyLeafReader(reader), random()));
    reader.close();
    w2.forceMerge(1);
    reader = DirectoryReader.open(w2);
    w2.close();

    LeafReader leafReader = getOnlyLeafReader(reader);

    ByteVectorValues byteVectors = leafReader.getByteVectorValues("byte");
    assertNotNull(byteVectors);
    KnnVectorValues.DocIndexIterator iter = byteVectors.iterator();
    assertEquals(0, iter.nextDoc());
    assertArrayEquals(new byte[] {42}, byteVectors.vectorValue(0));
    assertEquals(1, iter.nextDoc());
    assertArrayEquals(new byte[] {42}, byteVectors.vectorValue(1));
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, iter.nextDoc());

    FloatVectorValues floatVectors = leafReader.getFloatVectorValues("float");
    assertNotNull(floatVectors);
    iter = floatVectors.iterator();
    assertEquals(0, iter.nextDoc());
    float[] vector = floatVectors.vectorValue(0);
    assertEquals(2, vector.length);
    assertEquals(1f, vector[0], 0f);
    assertEquals(2f, vector[1], 0f);
    assertEquals(1, iter.nextDoc());
    vector = floatVectors.vectorValue(1);
    assertEquals(2, vector.length);
    assertEquals(1f, vector[0], 0f);
    assertEquals(2f, vector[1], 0f);
    assertEquals(DocIdSetIterator.NO_MORE_DOCS, iter.nextDoc());

    IOUtils.close(reader, w2, dir1, dir2);
  }

  /**
   * Test that the query is a viable approximation to exact search. This test is designed to uncover
   * gross failures only, not to represent the true expected recall.
   *
   * <p>TODO: this test is incredibly slow
   */
  @Nightly
  public void testRecall() throws IOException {
    VectorSimilarityFunction[] functions = {
      VectorSimilarityFunction.EUCLIDEAN,
      VectorSimilarityFunction.COSINE,
      VectorSimilarityFunction.DOT_PRODUCT,
      VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT
    };
    for (VectorSimilarityFunction similarity : functions) {
      assertRecall(similarity, 0.5, 1.0);
    }
  }

  protected void assertRecall(VectorSimilarityFunction similarity, double min, double max)
      throws IOException {
    int dim = 16;
    int recalled = 0;
    try (Directory indexStore = getKnownIndexStore("field", dim, similarity);
        IndexReader reader = DirectoryReader.open(indexStore)) {
      IndexSearcher searcher = newSearcher(reader);
      float[] queryEmbedding = new float[dim];
      // indexed 379 lines from LICENSE.txt
      // indexed 157 lines from NOTICE.txt
      int topK = 10;
      int efSearch = 25;
      int numQueries = 526;
      String[] testQueries = {
        "Apache Lucene",
        "Apache License",
        "TERMS AND CONDITIONS",
        "Copyright 2001",
        "Permission is hereby",
        "Copyright © 2003",
        "The dictionary comes from Morfologik project",
        "The levenshtein automata tables"
      };
      for (String queryString : testQueries) {
        computeLineEmbedding(queryString, queryEmbedding);

        // gather exact results first
        Query exactQuery = buildExactKnnQuery("field", queryEmbedding, 10000);
        assertEquals(numQueries, searcher.count(exactQuery)); // Same for exact search

        KnnFloatVectorQuery query = new KnnFloatVectorQuery("field", queryEmbedding, efSearch);
        assertEquals(efSearch, searcher.count(query)); // Expect some results without timeout
        TopDocs results = searcher.search(query, topK);
        Set<Integer> resultDocs = new HashSet<>();
        int i = 0;
        for (ScoreDoc scoreDoc : results.scoreDocs) {
          if (VERBOSE) {
            System.out.println(
                "result "
                    + i++
                    + ": "
                    + reader.storedFields().document(scoreDoc.doc)
                    + " "
                    + scoreDoc);
          }
          resultDocs.add(scoreDoc.doc);
        }
        TopDocs expected = searcher.search(exactQuery, topK);
        i = 0;
        for (ScoreDoc scoreDoc : expected.scoreDocs) {
          if (VERBOSE) {
            System.out.println(
                "expected "
                    + i++
                    + ": "
                    + reader.storedFields().document(scoreDoc.doc)
                    + " "
                    + scoreDoc);
          }
          if (resultDocs.contains(scoreDoc.doc)) {
            ++recalled;
          }
        }
      }
      int totalResults = testQueries.length * topK;
      assertTrue(
          "codec: "
              + getCodec()
              + "Average recall for "
              + similarity
              + " should be at least "
              + (totalResults * min)
              + " / "
              + totalResults
              + ", got "
              + recalled,
          recalled >= (int) (totalResults * min));
      assertTrue(
          "Average recall for "
              + similarity
              + " should be no more than "
              + (totalResults * max)
              + " / "
              + totalResults
              + ", got "
              + recalled,
          recalled <= (int) (totalResults * max));
    }
  }

  /** Creates a new directory and adds documents with the given vectors as kNN vector fields */
  Directory getKnownIndexStore(
      String field, int dimension, VectorSimilarityFunction vectorSimilarityFunction)
      throws IOException {
    Directory indexStore = newDirectory(random());
    IndexWriter writer = new IndexWriter(indexStore, newIndexWriterConfig());
    float[] scratch = new float[dimension];
    Set<String> seen = new HashSet<>(578);
    for (String file : List.of("LICENSE.txt", "NOTICE.txt")) {
      try (InputStream in = BaseKnnVectorsFormatTestCase.class.getResourceAsStream(file);
          BufferedReader reader = new BufferedReader(new InputStreamReader(in, UTF_8))) {
        String line;
        int lineNo = -1;
        while ((line = reader.readLine()) != null) {
          line = line.strip();
          if (line.isEmpty()) {
            continue;
          }
          if (seen.add(line) == false) {
            continue;
          }
          ++lineNo;
          Document doc = new Document();
          doc.add(
              new KnnFloatVectorField(
                  field, computeLineEmbedding(line, scratch), vectorSimilarityFunction));
          doc.add(new StoredField("text", line));
          doc.add(new StringField("id", file + "." + lineNo, Field.Store.YES));
          writer.addDocument(doc);
          if (random().nextBoolean()) {
            // Add some documents without a vector
            addDocuments(writer, "id" + lineNo + ".", randomIntBetween(1, 5));
          }
        }
        // System.out.println("indexed " + (lineNo + 1) + " lines from " + file);
      }
    }
    // Add some documents without a vector nor an id
    addDocuments(writer, null, 5);
    writer.close();
    return indexStore;
  }

  private float[] computeLineEmbedding(String line, float[] vector) {
    Arrays.fill(vector, 0);
    int i = 0;
    for (; i < line.length(); i++) {
      char c = line.charAt(i);
      vector[i % vector.length] += c / ((float) (i + 1) / vector.length);
    }
    // keep encoding the line to repeatably fill the vector if the line is very short
    for (; i < vector.length; i++) {
      char c = line.charAt(i % line.length());
      vector[i % vector.length] += c / ((float) (i + 1) / vector.length);
    }
    VectorUtil.l2normalize(vector, false);
    return vector;
  }

  private void addDocuments(IndexWriter writer, String idBase, int count) throws IOException {
    for (int i = 0; i < count; i++) {
      Document doc = new Document();
      doc.add(new StringField("other", "value", Field.Store.NO));
      if (idBase != null) {
        doc.add(new StringField("id", idBase + i, Field.Store.YES));
      }
      writer.addDocument(doc);
    }
  }

  protected void assertOffHeapByteSize(LeafReader r, String fieldName) throws IOException {
    var fieldInfo = r.getFieldInfos().fieldInfo(fieldName);

    if (r instanceof CodecReader codecReader) {
      KnnVectorsReader knnVectorsReader = codecReader.getVectorReader();
      knnVectorsReader = knnVectorsReader.unwrapReaderForField(fieldName);
      var offHeap = knnVectorsReader.getOffHeapByteSize(fieldInfo);
      long totalByteSize = offHeap.values().stream().mapToLong(Long::longValue).sum();
      if (knnVectorsReader instanceof SimpleTextKnnVectorsReader) {
        assertEquals(0L, offHeap.size()); // all vectors are in memory
        assertEquals(0L, totalByteSize);
      } else {
        if (getNumVectors(knnVectorsReader, fieldInfo) == 0) {
          assertEquals(0L, totalByteSize);
        } else {
          assertTrue(totalByteSize > 0);
          assertTrue(offHeap.get("vec") > 0L);

          if (hasHNSW(knnVectorsReader, fieldInfo)) {
            assertTrue(offHeap.get("vex") > 0L);
            var quant = offHeap.getOrDefault("veq", offHeap.get("veb"));
            assertTrue(quant == null || quant > 0L);
          } else {
            assertTrue(offHeap.get("vex") == null || offHeap.get("vex") == 0);
          }

          if (hasQuantized(knnVectorsReader, fieldInfo)) {
            assertTrue(offHeap.getOrDefault("veq", offHeap.get("veb")) > 0L);
          }
        }
      }
    } else {
      throw new AssertionError("unexpected:" + r.getClass());
    }
  }

  protected static int getNumVectors(KnnVectorsReader reader, FieldInfo fieldInfo)
      throws IOException {
    return reader.getVectorCount(fieldInfo);
  }

  protected void assertVectorCountMatchesVectorValuesSize(LeafReader leafReader)
      throws IOException {
    if (leafReader instanceof CodecReader codecReader) {
      assertVectorCountMatchesVectorValuesSize(codecReader);
    }
  }

  protected void assertVectorCountMatchesVectorValuesSize(CodecReader codecReader)
      throws IOException {
    KnnVectorsReader vectorsReader = codecReader.getVectorReader();
    for (FieldInfo fieldInfo : codecReader.getFieldInfos()) {
      if (fieldInfo.getVectorDimension() <= 0) {
        continue;
      }
      int expected = countVectorsFromValues(codecReader, fieldInfo);
      assertEquals(
          "wrapper vector count for field=" + fieldInfo.name,
          expected,
          vectorsReader.getVectorCount(fieldInfo));
      assertEquals(
          "format vector count for field=" + fieldInfo.name,
          expected,
          vectorsReader.unwrapReaderForField(fieldInfo.name).getVectorCount(fieldInfo));
    }
  }

  private static int countVectorsFromValues(LeafReader leafReader, FieldInfo fieldInfo)
      throws IOException {
    return switch (fieldInfo.getVectorEncoding()) {
      case BYTE -> {
        ByteVectorValues values = leafReader.getByteVectorValues(fieldInfo.name);
        yield values != null ? values.size() : 0;
      }
      case FLOAT16 -> {
        Float16VectorValues values = leafReader.getFloat16VectorValues(fieldInfo.name);
        yield values != null ? values.size() : 0;
      }
      case FLOAT32 -> {
        FloatVectorValues values = leafReader.getFloatVectorValues(fieldInfo.name);
        yield values != null ? values.size() : 0;
      }
    };
  }

  static boolean hasQuantized(KnnVectorsReader knnVectorsReader, FieldInfo fieldInfo)
      throws IOException {
    if (fieldInfo.getVectorEncoding() == VectorEncoding.BYTE) {
      return false; // byte vectors are never auto-quantized
    }
    if (knnVectorsReader
        instanceof AssertingKnnVectorsFormat.AssertingKnnVectorsReader assertingReader) {
      knnVectorsReader = assertingReader.delegate;
    }

    if (knnVectorsReader instanceof QuantizedVectorsReader quantReader) {
      return quantReader.getQuantizedVectorValues(fieldInfo.name) != null;
    }

    String name = knnVectorsReader.getClass().getSimpleName().toLowerCase(Locale.ROOT);
    return name.contains("quantized");
  }

  protected static boolean hasHNSW(KnnVectorsReader knnVectorsReader, FieldInfo fieldInfo)
      throws IOException {
    if (knnVectorsReader
        instanceof AssertingKnnVectorsFormat.AssertingKnnVectorsReader assertingReader) {
      knnVectorsReader = assertingReader.delegate;
    }
    if (knnVectorsReader instanceof HnswGraphProvider graphProvider) {
      return graphProvider.getGraph(fieldInfo.name) != null
          && graphProvider.getGraph(fieldInfo.name).size() > 0;
    }
    String name = knnVectorsReader.getClass().getSimpleName().toLowerCase(Locale.ROOT);
    return name.contains("hnsw");
  }

  public void testMergeOffHeapByteSizeMaps() {
    Map<String, Long> map1 = Map.of("a", 0L, "b", 1L, "c", 100L);
    Map<String, Long> map2 = Map.of("b", 2L, "c", 5L, "d", 101L, "e", 6L);
    var r = KnnVectorsReader.mergeOffHeapByteSizeMaps(map1, map2);
    assertEquals(r.size(), 5);
    assertEquals(0L, (long) r.get("a"));
    assertEquals(3L, (long) r.get("b"));
    assertEquals(105L, (long) r.get("c"));
    assertEquals(101L, (long) r.get("d"));
    assertEquals(6L, (long) r.get("e"));
  }

  private static Query buildExactKnnQuery(String fieldName, float[] queryVector, int totalDocs) {
    return new KnnFloatVectorQuery(fieldName, queryVector, totalDocs) {
      @Override
      protected TopDocs approximateSearch(
          LeafReaderContext context,
          AcceptDocs acceptDocs,
          int visitedLimit,
          KnnCollectorManager knnCollectorManager)
          throws IOException {
        return exactSearch(context, DocIdSetIterator.all(totalDocs), null);
      }
    };
  }
}
