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
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.FixedBitSet;

public class TestFacetsCollector extends FacetTestCase {

  public void testCollectBitSetAndRangeMatchesPerDocCollection() throws IOException {
    Directory dir = newDirectory();
    RandomIndexWriter w = new RandomIndexWriter(random(), dir);
    int maxDoc = TestUtil.nextInt(random(), 1, 20_000);
    for (int i = 0; i < maxDoc; ++i) {
      w.addDocument(new Document());
    }
    w.forceMerge(1);
    IndexReader reader = w.getReader();
    w.close();
    LeafReaderContext ctx = reader.leaves().get(0);

    for (boolean keepScores : new boolean[] {false, true}) {
      double density = random().nextBoolean() ? 0.001 : random().nextDouble();
      FacetsCollector perDocCollector = new FacetsCollector(keepScores);
      FacetsCollector bulkCollector = new FacetsCollector(keepScores);
      LeafCollector perDocLeafCollector = perDocCollector.getLeafCollector(ctx);
      LeafCollector bulkLeafCollector = bulkCollector.getLeafCollector(ctx);
      perDocLeafCollector.setScorer(new ConstantScorable(2f));
      bulkLeafCollector.setScorer(new ConstantScorable(2f));

      int doc = 0;
      while (doc < maxDoc) {
        switch (random().nextInt(3)) {
          case 0 -> {
            if (random().nextDouble() < density) {
              perDocLeafCollector.collect(doc);
              bulkLeafCollector.collect(doc);
            }
            doc++;
          }
          case 1 -> {
            int maxRangeLength = random().nextBoolean() ? 20 : maxDoc;
            int rangeEnd = Math.min(maxDoc, doc + TestUtil.nextInt(random(), 1, maxRangeLength));
            for (int d = doc; d < rangeEnd; ++d) {
              perDocLeafCollector.collect(d);
            }
            bulkLeafCollector.collectRange(doc, rangeEnd);
            doc = rangeEnd;
          }
          default -> {
            int windowLength = TestUtil.nextInt(random(), 1, 5000);
            FixedBitSet window = new FixedBitSet(windowLength);
            for (int i = 0; i < windowLength && doc + i < maxDoc; ++i) {
              if (random().nextDouble() < density) {
                window.set(i);
                perDocLeafCollector.collect(doc + i);
              }
            }
            bulkLeafCollector.collect(window, doc);
            doc += windowLength;
          }
        }
      }
      perDocLeafCollector.finish();
      bulkLeafCollector.finish();

      MatchingDocs expected = perDocCollector.getMatchingDocs().get(0);
      MatchingDocs actual = bulkCollector.getMatchingDocs().get(0);
      assertEquals(expected.totalHits(), actual.totalHits());
      FixedBitSet expectedDocs = new FixedBitSet(maxDoc);
      expectedDocs.or(expected.bits().iterator());
      FixedBitSet actualDocs = new FixedBitSet(maxDoc);
      actualDocs.or(actual.bits().iterator());
      assertEquals(expectedDocs, actualDocs);
      if (keepScores) {
        DocIdSetIterator it = actual.bits().iterator();
        for (int d = it.nextDoc(); d != DocIdSetIterator.NO_MORE_DOCS; d = it.nextDoc()) {
          assertEquals(2f, actual.scores()[d], 0f);
        }
      } else {
        assertNull(actual.scores());
      }
    }
    reader.close();
    dir.close();
  }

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

    FacetsCollector facetsCollector = new FacetsCollector();
    searcher.search(query, facetsCollector);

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

  private static class ConstantScorable extends Scorable {
    private final float score;

    ConstantScorable(float score) {
      this.score = score;
    }

    @Override
    public float score() {
      return score;
    }
  }
}
