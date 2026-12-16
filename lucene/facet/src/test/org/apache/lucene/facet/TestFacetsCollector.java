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
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field.Store;
import org.apache.lucene.document.StringField;
import org.apache.lucene.facet.FacetsCollector.MatchingDocs;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.FixedBitSet;

public class TestFacetsCollector extends FacetTestCase {

  public void testConstantScoreConjunctionSearchCollectsAllMatches() throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter w = new RandomIndexWriter(random(), dir);
    int numDocs = TestUtil.nextInt(random(), 3000, 10_000);
    int expectedMatches = 0;
    for (int i = 0; i < numDocs; ++i) {
      Document doc = new Document();
      boolean hasA = random().nextInt(4) != 0;
      boolean hasB = random().nextInt(4) != 0;
      if (hasA) {
        doc.add(new StringField("f", "a", Store.NO));
      }
      if (hasB) {
        doc.add(new StringField("f", "b", Store.NO));
      }
      if (hasA && hasB) {
        expectedMatches++;
      }
      w.addDocument(doc);
    }
    IndexReader reader = w.getReader();
    w.close();
    IndexSearcher searcher = newSearcher(reader, true, true, false);
    Query query =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(new TermQuery(new Term("f", "a")), BooleanClause.Occur.MUST)
                .add(new TermQuery(new Term("f", "b")), BooleanClause.Occur.MUST)
                .build());

    FacetsCollector facetsCollector = searcher.search(query, new FacetsCollectorManager());

    int actualMatches = 0;
    for (MatchingDocs matchingDocs : facetsCollector.getMatchingDocs()) {
      FixedBitSet docs = new FixedBitSet(matchingDocs.context().reader().maxDoc());
      docs.or(matchingDocs.bits().iterator());
      assertEquals(matchingDocs.totalHits(), docs.cardinality());
      actualMatches += docs.cardinality();
    }
    assertEquals(expectedMatches, actualMatches);
    reader.close();
    dir.close();
  }
}
