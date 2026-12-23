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

import static org.apache.lucene.index.VectorSimilarityFunction.COSINE;
import static org.apache.lucene.index.VectorSimilarityFunction.EUCLIDEAN;
import static org.apache.lucene.index.VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT;

import java.io.IOException;
import org.apache.lucene.codecs.hnsw.FlatVectorsScorer;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BitUtil;
import org.apache.lucene.util.VectorUtil;
import org.apache.lucene.util.hnsw.RandomVectorScorer;
import org.apache.lucene.util.hnsw.RandomVectorScorerSupplier;
import org.apache.lucene.util.hnsw.UpdateableRandomVectorScorer;
import org.apache.lucene.util.quantization.OptimizedScalarQuantizer;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues.ScalarEncoding;

/**
 * Vector scorer over OptimizedScalarQuantized vectors
 *
 * @lucene.experimental
 */
public class Lucene104ScalarQuantizedVectorScorer implements FlatVectorsScorer {
  private final FlatVectorsScorer nonQuantizedDelegate;

  public Lucene104ScalarQuantizedVectorScorer(FlatVectorsScorer nonQuantizedDelegate) {
    this.nonQuantizedDelegate = nonQuantizedDelegate;
  }

  @Override
  public RandomVectorScorerSupplier getRandomVectorScorerSupplier(
      VectorSimilarityFunction similarityFunction, KnnVectorValues vectorValues)
      throws IOException {
    if (vectorValues instanceof QuantizedByteVectorValues qv) {
      return new ScalarQuantizedVectorScorerSupplier(qv, similarityFunction);
    }
    // It is possible to get to this branch during initial indexing and flush
    return nonQuantizedDelegate.getRandomVectorScorerSupplier(similarityFunction, vectorValues);
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(
      VectorSimilarityFunction similarityFunction, KnnVectorValues vectorValues, float[] target)
      throws IOException {
    if (vectorValues instanceof QuantizedByteVectorValues qv) {
      FlatVectorsScorer.checkDimensions(target.length, qv.dimension());
      // We make a copy as the quantization process mutates the input
      return getRandomQuantizedVectorScorer(similarityFunction, qv, ArrayUtil.copyArray(target));
    }
    // It is possible to get to this branch during initial indexing and flush
    return nonQuantizedDelegate.getRandomVectorScorer(similarityFunction, vectorValues, target);
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(
      VectorSimilarityFunction similarityFunction, KnnVectorValues vectorValues, byte[] target)
      throws IOException {
    FlatVectorsScorer.checkDimensions(target.length, vectorValues.dimension());
    return nonQuantizedDelegate.getRandomVectorScorer(similarityFunction, vectorValues, target);
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(
      VectorSimilarityFunction similarityFunction, KnnVectorValues vectorValues, short[] target)
      throws IOException {
    if (vectorValues instanceof QuantizedByteVectorValues qv) {
      FlatVectorsScorer.checkDimensions(target.length, qv.dimension());
      // Quantization operates on fp32, so inflate the fp16 query first
      // TODO: quantize fp16 directly, see https://github.com/apache/lucene/issues/16533
      float[] inflated = new float[target.length];
      for (int i = 0; i < target.length; i++) {
        inflated[i] = Float.float16ToFloat(target[i]);
      }
      return getRandomQuantizedVectorScorer(similarityFunction, qv, inflated);
    }
    // It is possible to get to this branch during initial indexing and flush
    return nonQuantizedDelegate.getRandomVectorScorer(similarityFunction, vectorValues, target);
  }

  /**
   * Quantizes {@code query} against the centroid of {@code qv} and returns a scorer over the
   * quantized vectors. {@code query} is modified in place.
   */
  private RandomVectorScorer getRandomQuantizedVectorScorer(
      VectorSimilarityFunction similarityFunction, QuantizedByteVectorValues qv, float[] query)
      throws IOException {
    OptimizedScalarQuantizer quantizer = qv.getQuantizer();
    ScalarEncoding scalarEncoding = qv.getScalarEncoding();
    byte[] scratch = new byte[scalarEncoding.getDiscreteDimensions(qv.dimension())];
    final byte[] targetQuantized;
    if (scalarEncoding.isAsymmetric() == false) {
      targetQuantized = scratch;
    } else {
      // This is asymmetric quantization, we will pack the vector
      targetQuantized = new byte[scalarEncoding.getQueryPackedLength(scratch.length)];
    }
    if (similarityFunction == COSINE) {
      VectorUtil.l2normalize(query);
    }
    var targetCorrectiveTerms =
        quantizer.scalarQuantize(query, scratch, scalarEncoding.getQueryBits(), qv.getCentroid());
    // for asymmetric encodings with 4-bit query, we need to transpose the nibbles for fast
    // scoring comparisons
    if (scalarEncoding == ScalarEncoding.SINGLE_BIT_QUERY_NIBBLE
        || scalarEncoding == ScalarEncoding.DIBIT_QUERY_NIBBLE) {
      OptimizedScalarQuantizer.transposeHalfByte(scratch, targetQuantized);
    }
    return new RandomVectorScorer.AbstractRandomVectorScorer(qv) {
      @Override
      public float score(int node) throws IOException {
        return quantizedScore(targetQuantized, targetCorrectiveTerms, qv, node, similarityFunction);
      }
    };
  }

  public RandomVectorScorerSupplier getRandomVectorScorerSupplier(
      VectorSimilarityFunction similarityFunction,
      QuantizedByteVectorValues scoringVectors,
      QuantizedByteVectorValues targetVectors) {
    return new AsymmetricQuantizedRandomVectorScorerSupplier(
        scoringVectors, targetVectors, similarityFunction);
  }

  @Override
  public String toString() {
    return "Lucene104ScalarQuantizedVectorScorer(nonQuantizedDelegate="
        + nonQuantizedDelegate
        + ")";
  }

  static class AsymmetricQuantizedRandomVectorScorerSupplier implements RandomVectorScorerSupplier {
    private final QuantizedByteVectorValues queryVectors;
    private final QuantizedByteVectorValues targetVectors;
    private final VectorSimilarityFunction similarityFunction;

    AsymmetricQuantizedRandomVectorScorerSupplier(
        QuantizedByteVectorValues queryVectors,
        QuantizedByteVectorValues targetVectors,
        VectorSimilarityFunction similarityFunction) {
      assert targetVectors.getScalarEncoding().isAsymmetric();
      this.queryVectors = queryVectors;
      this.targetVectors = targetVectors;
      this.similarityFunction = similarityFunction;
    }

    @Override
    public UpdateableRandomVectorScorer scorer() throws IOException {
      final QuantizedByteVectorValues targetVectors = this.targetVectors.copy();
      final QuantizedByteVectorValues queryVectors = this.queryVectors.copy();
      return new UpdateableRandomVectorScorer.AbstractUpdateableRandomVectorScorer(targetVectors) {
        private OptimizedScalarQuantizer.QuantizationResult queryCorrections = null;
        private byte[] vector = null;

        @Override
        public void setScoringOrdinal(int node) throws IOException {
          vector = queryVectors.vectorValue(node);
          queryCorrections = queryVectors.getCorrectiveTerms(node);
        }

        @Override
        public float score(int node) throws IOException {
          if (vector == null || queryCorrections == null) {
            throw new IllegalStateException("setScoringOrdinal was not called");
          }

          return quantizedScore(vector, queryCorrections, targetVectors, node, similarityFunction);
        }
      };
    }

    /**
     * For 1-bit codes, scores the diversity checks of graph construction code to code (1-bit x
     * 1-bit), so they need no query-side record of the candidate and neighbor nodes. The query-side
     * records are then read only for the nodes being inserted, in order, and the random-access
     * working set of the merge is the codes alone.
     */
    @Override
    public UpdateableRandomVectorScorer diversityScorer() throws IOException {
      if (targetVectors.getScalarEncoding() != ScalarEncoding.SINGLE_BIT_QUERY_NIBBLE) {
        return null;
      }
      final QuantizedByteVectorValues targetVectors = this.targetVectors.copy();
      final QuantizedByteVectorValues nodeVectors = this.targetVectors.copy();
      return new UpdateableRandomVectorScorer.AbstractUpdateableRandomVectorScorer(targetVectors) {
        private byte[] code = null;
        private OptimizedScalarQuantizer.QuantizationResult corrections = null;

        @Override
        public void setScoringOrdinal(int node) throws IOException {
          code = nodeVectors.vectorValue(node);
          corrections = nodeVectors.getCorrectiveTerms(node);
        }

        @Override
        public float score(int node) throws IOException {
          if (code == null || corrections == null) {
            throw new IllegalStateException("setScoringOrdinal was not called");
          }
          return symmetricBitScore(code, corrections, targetVectors, node, similarityFunction);
        }
      };
    }

    @Override
    public RandomVectorScorerSupplier copy() throws IOException {
      return new AsymmetricQuantizedRandomVectorScorerSupplier(
          queryVectors.copy(), targetVectors.copy(), similarityFunction);
    }
  }

  /**
   * The estimate of {@link #quantizedScore} for two 1-bit codes: both sides are index-side records,
   * so both use 1-bit scaling, and the dot product of the codes is the number of common set bits.
   */
  static float symmetricBitScore(
      byte[] code,
      OptimizedScalarQuantizer.QuantizationResult codeCorrections,
      QuantizedByteVectorValues targetVectors,
      int targetOrd,
      VectorSimilarityFunction similarityFunction)
      throws IOException {
    float qcDist = andBitCount(code, targetVectors.vectorValue(targetOrd));
    return correctedScore(
        qcDist,
        codeCorrections,
        SCALE_LUT[0],
        targetVectors.getCorrectiveTerms(targetOrd),
        SCALE_LUT[0],
        targetVectors,
        similarityFunction);
  }

  /** The number of bits set in both arrays, which must have the same length. */
  static int andBitCount(byte[] a, byte[] b) {
    assert a.length == b.length;
    int count = 0;
    int i = 0;
    for (final int bound = a.length & -Long.BYTES; i < bound; i += Long.BYTES) {
      count +=
          Long.bitCount((long) BitUtil.VH_LE_LONG.get(a, i) & (long) BitUtil.VH_LE_LONG.get(b, i));
    }
    for (; i < a.length; i++) {
      count += Integer.bitCount((a[i] & b[i]) & 0xFF);
    }
    return count;
  }

  private static final class ScalarQuantizedVectorScorerSupplier
      implements RandomVectorScorerSupplier {
    private final QuantizedByteVectorValues targetValues;
    private final QuantizedByteVectorValues values;
    private final VectorSimilarityFunction similarity;

    public ScalarQuantizedVectorScorerSupplier(
        QuantizedByteVectorValues values, VectorSimilarityFunction similarity) throws IOException {
      assert values.getScalarEncoding().isAsymmetric() == false;
      this.targetValues = values.copy();
      this.values = values;
      this.similarity = similarity;
    }

    @Override
    public UpdateableRandomVectorScorer scorer() throws IOException {
      return new UpdateableRandomVectorScorer.AbstractUpdateableRandomVectorScorer(values) {
        private byte[] targetVector;
        private OptimizedScalarQuantizer.QuantizationResult targetCorrectiveTerms;

        @Override
        public float score(int node) throws IOException {
          return quantizedScore(targetVector, targetCorrectiveTerms, values, node, similarity);
        }

        @Override
        public void setScoringOrdinal(int node) throws IOException {
          var rawTargetVector = targetValues.vectorValue(node);
          switch (values.getScalarEncoding()) {
            case UNSIGNED_BYTE, SEVEN_BIT -> targetVector = rawTargetVector;
            case PACKED_NIBBLE -> {
              if (targetVector == null) {
                targetVector = new byte[OptimizedScalarQuantizer.discretize(values.dimension(), 2)];
              }
              OffHeapScalarQuantizedVectorValues.unpackNibbles(rawTargetVector, targetVector);
            }
            case SINGLE_BIT_QUERY_NIBBLE, DIBIT_QUERY_NIBBLE -> {
              throw new IllegalStateException(
                  values.getScalarEncoding().name()
                      + " encoding is not supported for symmetric quantization");
            }
          }
          targetCorrectiveTerms = targetValues.getCorrectiveTerms(node);
        }
      };
    }

    @Override
    public RandomVectorScorerSupplier copy() throws IOException {
      return new ScalarQuantizedVectorScorerSupplier(values.copy(), similarity);
    }
  }

  private static final float[] SCALE_LUT =
      new float[] {
        1f,
        1f / ((1 << 2) - 1),
        1f / ((1 << 3) - 1),
        1f / ((1 << 4) - 1),
        1f / ((1 << 5) - 1),
        1f / ((1 << 6) - 1),
        1f / ((1 << 7) - 1),
        1f / ((1 << 8) - 1),
      };

  private static float quantizedScore(
      byte[] quantizedQuery,
      OptimizedScalarQuantizer.QuantizationResult queryCorrections,
      QuantizedByteVectorValues targetVectors,
      int targetOrd,
      VectorSimilarityFunction similarityFunction)
      throws IOException {
    var scalarEncoding = targetVectors.getScalarEncoding();
    byte[] quantizedDoc = targetVectors.vectorValue(targetOrd);
    float qcDist =
        switch (scalarEncoding) {
          case UNSIGNED_BYTE -> VectorUtil.uint8DotProduct(quantizedQuery, quantizedDoc);
          case SEVEN_BIT -> VectorUtil.dotProduct(quantizedQuery, quantizedDoc);
          case PACKED_NIBBLE -> VectorUtil.int4DotProductSinglePacked(quantizedQuery, quantizedDoc);
          case SINGLE_BIT_QUERY_NIBBLE ->
              VectorUtil.int4BitDotProduct(quantizedQuery, quantizedDoc);
          case DIBIT_QUERY_NIBBLE -> VectorUtil.int4DibitDotProduct(quantizedQuery, quantizedDoc);
        };
    return correctedScore(
        qcDist,
        queryCorrections,
        SCALE_LUT[scalarEncoding.getQueryBits() - 1],
        targetVectors.getCorrectiveTerms(targetOrd),
        SCALE_LUT[scalarEncoding.getBits() - 1],
        targetVectors,
        similarityFunction);
  }

  /**
   * Turns the dot product {@code qcDist} of two quantized vectors into a similarity score, using
   * the corrective terms and the level scale of each side.
   */
  private static float correctedScore(
      float qcDist,
      OptimizedScalarQuantizer.QuantizationResult queryCorrections,
      float queryScale,
      OptimizedScalarQuantizer.QuantizationResult indexCorrections,
      float scale,
      QuantizedByteVectorValues targetVectors,
      VectorSimilarityFunction similarityFunction)
      throws IOException {
    float x1 = indexCorrections.quantizedComponentSum();
    float ax = indexCorrections.lowerInterval();
    // Here we must scale according to the bits
    float lx = (indexCorrections.upperInterval() - ax) * scale;
    float ay = queryCorrections.lowerInterval();
    float ly = (queryCorrections.upperInterval() - ay) * queryScale;
    float y1 = queryCorrections.quantizedComponentSum();
    float score =
        ax * ay * targetVectors.dimension() + ay * lx * x1 + ax * ly * y1 + lx * ly * qcDist;
    // For euclidean, we need to invert the score and apply the additional correction, which is
    // assumed to be the squared l2norm of the centroid centered vectors.
    if (similarityFunction == EUCLIDEAN) {
      score =
          queryCorrections.additionalCorrection()
              + indexCorrections.additionalCorrection()
              - 2 * score;
      // Ensure that 'score' (the squared euclidean distance) is non-negative. The computed value
      // may be negative as a result of quantization loss.
      return 1 / (1f + Math.max(score, 0f));
    } else {
      // For cosine and max inner product, we need to apply the additional correction, which is
      // assumed to be the non-centered dot-product between the vector and the centroid
      score +=
          queryCorrections.additionalCorrection()
              + indexCorrections.additionalCorrection()
              - targetVectors.getCentroidDP();
      if (similarityFunction == MAXIMUM_INNER_PRODUCT) {
        return VectorUtil.scaleMaxInnerProductScore(score);
      }
      // Ensure that 'score' (a normalized dot product) is in [-1,1]. The computed value may be out
      // of bounds as a result of quantization loss.
      score = Math.clamp(score, -1, 1);
      return (1f + score) / 2f;
    }
  }
}
