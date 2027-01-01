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
package org.apache.lucene.search;

import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.knn.KnnCollectorManager;
import org.apache.lucene.search.knn.KnnSearchStrategy;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.TestVectorUtil;
import org.junit.Before;

public class TestFloatVectorSimilarityQuery
    extends BaseVectorSimilarityQueryTestCase<
        float[], KnnFloatVectorField, FloatVectorSimilarityQuery> {

  @Before
  public void setup() {
    vectorField = getClass().getSimpleName() + ":VectorField";
    idField = getClass().getSimpleName() + ":IdField";
    function = VectorSimilarityFunction.EUCLIDEAN;
    numDocs = atLeast(100);
    dim = atLeast(5);
  }

  @Override
  float[] getRandomVector(int dim) {
    return TestVectorUtil.randomVector(dim);
  }

  @Override
  float compare(float[] vector1, float[] vector2) {
    return function.compare(vector1, vector2);
  }

  @Override
  boolean checkEquals(float[] vector1, float[] vector2) {
    return Arrays.equals(vector1, vector2);
  }

  @Override
  KnnFloatVectorField getVectorField(
      String name, float[] vector, VectorSimilarityFunction function) {
    return new KnnFloatVectorField(name, vector, function);
  }

  @Override
  FloatVectorSimilarityQuery getVectorQuery(
      String field, float[] vector, float resultSimilarity, float decay, Query filter) {
    return new FloatVectorSimilarityQuery.Adaptive(field, vector, resultSimilarity, decay, filter);
  }

  @Override
  FloatVectorSimilarityQuery getVectorQuery(
      String field,
      float[] vector,
      float resultSimilarity,
      float decay,
      Query filter,
      KnnSearchStrategy searchStrategy) {
    return new FloatVectorSimilarityQuery.Adaptive(
        field, vector, resultSimilarity, decay, filter, searchStrategy);
  }

  @Override
  FloatVectorSimilarityQuery getThrowingVectorQuery(
      String field, float[] vector, float resultSimilarity, float decay, Query filter) {
    return new FloatVectorSimilarityQuery.Adaptive(field, vector, resultSimilarity, decay, filter) {
      @Override
      VectorScorer createVectorScorer(LeafReaderContext context) {
        throw new UnsupportedOperationException();
      }
    };
  }

  public void testScansWhenThresholdMatchesMostOfTheSegment() throws IOException {
    float[][] vectors = new float[numDocs][];
    for (int i = 0; i < numDocs; i++) {
      vectors[i] = getRandomVector(dim);
    }
    float[] queryVector = getRandomVector(dim);
    try (Directory indexStore = getIndexStore(vectors);
        IndexReader reader = DirectoryReader.open(indexStore)) {
      // Not newSearcher: it may set a timeout, which keeps the query on the graph
      IndexSearcher searcher = new IndexSearcher(reader);
      searcher.setQueryCache(null);

      // Every vector matches: the sample sees that, and the graph is never searched
      AtomicBoolean searchedGraph = new AtomicBoolean();
      assertEquals(
          numDocs,
          searcher.count(
              graphSearchRecordingQuery(queryVector, Float.NEGATIVE_INFINITY, searchedGraph)));
      assertFalse(searchedGraph.get());

      // No vector matches: the graph is searched as before
      assertEquals(
          0,
          searcher.count(
              graphSearchRecordingQuery(queryVector, Float.POSITIVE_INFINITY, searchedGraph)));
      assertTrue(searchedGraph.get());
    }
  }

  private FloatVectorSimilarityQuery graphSearchRecordingQuery(
      float[] queryVector, float resultSimilarity, AtomicBoolean searchedGraph) {
    return new FloatVectorSimilarityQuery.Adaptive(vectorField, queryVector, resultSimilarity) {
      @Override
      protected TopDocs approximateSearch(
          LeafReaderContext context,
          AcceptDocs acceptDocs,
          int visitLimit,
          KnnCollectorManager knnCollectorManager)
          throws IOException {
        searchedGraph.set(true);
        return super.approximateSearch(context, acceptDocs, visitLimit, knnCollectorManager);
      }
    };
  }
}
