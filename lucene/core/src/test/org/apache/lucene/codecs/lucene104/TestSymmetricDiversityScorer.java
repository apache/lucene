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
package org.apache.lucene.codecs.lucene104;

import static org.apache.lucene.tests.index.BaseKnnVectorsFormatTestCase.randomVector;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;
import java.io.IOException;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.InfoStream;
import org.apache.lucene.util.VectorUtil;
import org.apache.lucene.util.hnsw.CloseableRandomVectorScorerSupplier;
import org.apache.lucene.util.hnsw.UpdateableRandomVectorScorer;
import org.apache.lucene.util.quantization.OptimizedScalarQuantizer;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues.ScalarEncoding;
import org.apache.lucene.util.quantization.QuantizedVectorsReader;

/** The code-to-code diversity scorer of merges with 1-bit codes. */
public class TestSymmetricDiversityScorer extends LuceneTestCase {

  public void testAndBitCount() {
    for (int iter = 0; iter < 200; iter++) {
      int length = random().nextInt(600);
      byte[] a = new byte[length];
      byte[] b = new byte[length];
      random().nextBytes(a);
      random().nextBytes(b);
      int expected = 0;
      for (int i = 0; i < length; i++) {
        expected += Integer.bitCount((a[i] & b[i]) & 0xFF);
      }
      assertEquals(expected, Lucene104ScalarQuantizedVectorScorer.andBitCount(a, b));
    }
  }

  /**
   * The merge scorer supplier of a 1-bit field provides a diversity scorer, and its score of two
   * nodes is the score of their dequantized codes.
   */
  public void testMergeDiversityScorerScoresDequantizedCodes() throws IOException {
    VectorSimilarityFunction similarity =
        RandomPicks.randomFrom(random(), VectorSimilarityFunction.values());
    KnnVectorsFormat format =
        new Lucene104HnswScalarQuantizedVectorsFormat(
            ScalarEncoding.SINGLE_BIT_QUERY_NIBBLE,
            Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN,
            Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH,
            1,
            null,
            0);
    IndexWriterConfig config =
        newIndexWriterConfig().setCodec(TestUtil.alwaysKnnVectorsFormat(format));
    int dim = random().nextInt(8, 130);
    int numDocs = atLeast(30);
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, config)) {
      for (int i = 0; i < numDocs; i++) {
        float[] vector = randomVector(dim);
        if (similarity == VectorSimilarityFunction.DOT_PRODUCT) {
          VectorUtil.l2normalize(vector);
        }
        Document doc = new Document();
        doc.add(new KnnFloatVectorField("f", vector, similarity));
        w.addDocument(doc);
      }
      w.forceMerge(1);
      try (IndexReader reader = DirectoryReader.open(w)) {
        LeafReader r = getOnlyLeafReader(reader);
        SegmentReader segmentReader = (SegmentReader) FilterLeafReader.unwrap(r);
        FieldInfo fieldInfo = r.getFieldInfos().fieldInfo("f");
        QuantizedVectorsReader quantizedReader =
            (QuantizedVectorsReader) segmentReader.getVectorReader().unwrapReaderForField("f");
        SegmentWriteState writeState =
            new SegmentWriteState(
                InfoStream.getDefault(),
                dir,
                segmentReader.getSegmentInfo().info,
                r.getFieldInfos(),
                null,
                IOContext.DEFAULT);
        QuantizedByteVectorValues codes =
            (QuantizedByteVectorValues) quantizedReader.getQuantizedVectorValues("f");
        try (CloseableRandomVectorScorerSupplier mergeScorers =
            quantizedReader.getRandomVectorScorerSupplierForMerge(fieldInfo, writeState)) {
          UpdateableRandomVectorScorer diversityScorer = mergeScorers.diversityScorer();
          assertNotNull("1-bit merges must score diversity checks code to code", diversityScorer);
          for (int iter = 0; iter < 20; iter++) {
            int a = random().nextInt(numDocs);
            int b = random().nextInt(numDocs);
            diversityScorer.setScoringOrdinal(a);
            float score = diversityScorer.score(b);
            assertEquals(dequantizedScore(codes, a, b, similarity), score, 1e-4f);
            diversityScorer.setScoringOrdinal(b);
            assertEquals("the score must be symmetric", score, diversityScorer.score(a), 1e-6f);
          }
        }
      }
    }
  }

  /** Scores the dequantized 1-bit codes of two nodes with their corrective terms. */
  private static float dequantizedScore(
      QuantizedByteVectorValues codes, int a, int b, VectorSimilarityFunction similarity)
      throws IOException {
    DequantizedCode x = dequantize(codes, a);
    DequantizedCode y = dequantize(codes, b);
    float dot = 0;
    for (int i = 0; i < x.vector.length; i++) {
      dot += x.vector[i] * y.vector[i];
    }
    float extra = x.corrections.additionalCorrection() + y.corrections.additionalCorrection();
    if (similarity == VectorSimilarityFunction.EUCLIDEAN) {
      return 1 / (1f + Math.max(extra - 2 * dot, 0f));
    }
    float score = dot + extra - codes.getCentroidDP();
    if (similarity == VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT) {
      return VectorUtil.scaleMaxInnerProductScore(score);
    }
    return (1f + Math.clamp(score, -1, 1)) / 2f;
  }

  /** The centered vector that a 1-bit code stands for, and the code's corrective terms. */
  private record DequantizedCode(
      float[] vector, OptimizedScalarQuantizer.QuantizationResult corrections) {}

  /** Each bit of a 1-bit code picks one end of the code's interval. */
  private static DequantizedCode dequantize(QuantizedByteVectorValues codes, int ord)
      throws IOException {
    byte[] bits = new byte[codes.dimension()];
    OptimizedScalarQuantizer.unpackBinary(codes.vectorValue(ord), bits);
    OptimizedScalarQuantizer.QuantizationResult corrections = codes.getCorrectiveTerms(ord);
    float[] vector = new float[bits.length];
    for (int i = 0; i < bits.length; i++) {
      vector[i] = bits[i] == 0 ? corrections.lowerInterval() : corrections.upperInterval();
    }
    return new DequantizedCode(vector, corrections);
  }
}
