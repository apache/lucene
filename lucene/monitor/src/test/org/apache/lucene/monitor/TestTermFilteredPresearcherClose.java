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
package org.apache.lucene.monitor;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.core.WhitespaceAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.LuceneTestCase;

public class TestTermFilteredPresearcherClose extends LuceneTestCase {

  private static final String FIELD = "field";

  public void testAddTermsClosesTokenStreamOnError() throws Exception {
    try (Directory dir = new ByteBuffersDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, new IndexWriterConfig(new WhitespaceAnalyzer()))) {
        Document doc = new Document();
        doc.add(newTextField(FIELD, "hello world", Field.Store.NO));
        w.addDocument(doc);
      }
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        TrackingHandler handler = new TrackingHandler(null);
        TermFilteredPresearcher presearcher =
            new TermFilteredPresearcher(
                TermWeightor.DEFAULT, List.of(handler), Collections.emptySet());
        expectThrows(
            RuntimeException.class,
            () ->
                presearcher.buildQuery(
                    getOnlyLeafReader(reader),
                    (field, term) -> {
                      throw new RuntimeException("injected failure");
                    }));
        assertTrue("wrapped token stream should be closed on error", handler.closed);
      }
    }
  }

  public void testAddTermsSuppressesCloseFailure() throws Exception {
    try (Directory dir = new ByteBuffersDirectory()) {
      try (IndexWriter w = new IndexWriter(dir, new IndexWriterConfig(new WhitespaceAnalyzer()))) {
        Document doc = new Document();
        doc.add(newTextField(FIELD, "hello world", Field.Store.NO));
        w.addDocument(doc);
      }
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        IOException closeFailure = new IOException("injected close failure");
        TrackingHandler handler = new TrackingHandler(closeFailure);
        TermFilteredPresearcher presearcher =
            new TermFilteredPresearcher(
                TermWeightor.DEFAULT, List.of(handler), Collections.emptySet());
        RuntimeException expected =
            expectThrows(
                RuntimeException.class,
                () ->
                    presearcher.buildQuery(
                        getOnlyLeafReader(reader),
                        (field, term) -> {
                          throw new RuntimeException("injected failure");
                        }));
        assertEquals("injected failure", expected.getMessage());
        assertTrue("wrapped token stream should be closed on error", handler.closed);
        assertEquals(1, expected.getSuppressed().length);
        assertSame(closeFailure, expected.getSuppressed()[0]);
      }
    }
  }

  private static final class TrackingHandler implements CustomQueryHandler {
    private final IOException closeFailure;
    boolean closed;

    TrackingHandler(IOException closeFailure) {
      this.closeFailure = closeFailure;
    }

    @Override
    public QueryTree handleQuery(Query query, TermWeightor termWeightor) {
      throw new UnsupportedOperationException();
    }

    @Override
    public TokenStream wrapTermStream(String field, TokenStream in) {
      return new TokenFilter(in) {
        @Override
        public boolean incrementToken() throws IOException {
          return input.incrementToken();
        }

        @Override
        public void close() throws IOException {
          closed = true;
          if (closeFailure != null) {
            throw closeFailure;
          }
          super.close();
        }
      };
    }
  }
}
