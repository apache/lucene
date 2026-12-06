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
package org.apache.lucene.facet;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;

public class TestFacetsCollectorManager extends LuceneTestCase {

  public void testReduceMergesSegmentPartitions() throws IOException {
    try (Directory dir = newDirectory();
        IndexWriter w =
            new IndexWriter(dir, newIndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      int numSegments = TestUtil.nextInt(random(), 1, 3);
      for (int s = 0; s < numSegments; s++) {
        int numDocs = TestUtil.nextInt(random(), 1, 500);
        for (int i = 0; i < numDocs; i++) {
          Document doc = new Document();
          if (random().nextInt(4) != 0) {
            String body = "foo ".repeat(TestUtil.nextInt(random(), 1, 4));
            doc.add(new TextField("body", body, Field.Store.NO));
          }
          w.addDocument(doc);
        }
        w.flush();
      }

      try (DirectoryReader reader = DirectoryReader.open(w)) {
        Query query = new TermQuery(new Term("body", "foo"));
        int maxDocsPerSlice = TestUtil.nextInt(random(), 1, reader.maxDoc());
        IndexSearcher partitioningSearcher =
            new IndexSearcher(reader, Runnable::run) {
              @Override
              protected LeafSlice[] slices(List<LeafReaderContext> leaves) {
                return slices(leaves, maxDocsPerSlice, 1, true);
              }
            };
        for (boolean keepScores : new boolean[] {false, true}) {
          FacetsCollector expected =
              new IndexSearcher(reader).search(query, new FacetsCollectorManager(keepScores));
          FacetsCollector actual =
              partitioningSearcher.search(query, new FacetsCollectorManager(keepScores));
          assertEquals(keepScores, actual.getKeepScores());
          assertSameMatchingDocs(expected, actual, keepScores);
        }
      }
    }
  }

  private static void assertSameMatchingDocs(
      FacetsCollector expected, FacetsCollector actual, boolean keepScores) throws IOException {
    Map<LeafReaderContext, FacetsCollector.MatchingDocs> expectedByLeaf = new HashMap<>();
    for (FacetsCollector.MatchingDocs matchingDocs : expected.getMatchingDocs()) {
      assertNull(expectedByLeaf.put(matchingDocs.context(), matchingDocs));
    }
    assertEquals(expectedByLeaf.size(), actual.getMatchingDocs().size());
    for (FacetsCollector.MatchingDocs actualDocs : actual.getMatchingDocs()) {
      FacetsCollector.MatchingDocs expectedDocs = expectedByLeaf.remove(actualDocs.context());
      assertNotNull(expectedDocs);
      assertEquals(expectedDocs.totalHits(), actualDocs.totalHits());
      DocIdSetIterator expectedIt = expectedDocs.bits().iterator();
      DocIdSetIterator actualIt = actualDocs.bits().iterator();
      for (int doc = expectedIt.nextDoc();
          doc != DocIdSetIterator.NO_MORE_DOCS;
          doc = expectedIt.nextDoc()) {
        assertEquals(doc, actualIt.nextDoc());
        if (keepScores) {
          assertEquals(expectedDocs.scores()[doc], actualDocs.scores()[doc], 0f);
        }
      }
      assertEquals(DocIdSetIterator.NO_MORE_DOCS, actualIt.nextDoc());
    }
  }
}
