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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.document.column.BinaryColumn;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.ColumnBatch;
import org.apache.lucene.document.column.DictionaryColumn;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.document.column.OrdinalsTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.analysis.MockTokenizer;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefHash;

/**
 * Column-oriented term inversion in {@link IndexWriter#addBatch}: DOCS-only fields without norms
 * given as a {@link DictionaryColumn} (untokenized or analyzed) or an untokenized {@link
 * BinaryColumn} are inverted column by column. The index must equal the one {@link
 * IndexWriter#addDocument} builds from the same values.
 */
public class TestColumnTermInversion extends LuceneTestCase {

  private static final FieldType KEYWORD = docsOnly(false);
  private static final FieldType TEXT = docsOnly(true);

  private static FieldType docsOnly(boolean tokenized) {
    FieldType t = new FieldType();
    t.setTokenized(tokenized);
    t.setIndexOptions(IndexOptions.DOCS);
    t.setOmitNorms(true);
    t.freeze();
    return t;
  }

  /** Values of one field: per doc, zero or more strings. */
  private record FieldValues(String name, FieldType type, String[][] perDoc) {}

  public void testDictionaryAndBinaryColumnsMatchAddDocument() throws IOException {
    Random r = random();
    int numDocs = atLeast(500);
    List<FieldValues> fields = new ArrayList<>();
    fields.add(new FieldValues("verb", KEYWORD, values(r, numDocs, 6, 0, 0)));
    fields.add(new FieldValues("sparse", KEYWORD, values(r, numDocs, 4, 3, 0)));
    fields.add(new FieldValues("multi", KEYWORD, values(r, numDocs, 10, 0, 3)));
    fields.add(new FieldValues("id", KEYWORD, unique(numDocs)));
    fields.add(new FieldValues("msg", TEXT, sentences(r, numDocs)));
    // stays on the row path: positions and norms
    fields.add(new FieldValues("body", TextField.TYPE_NOT_STORED, sentences(r, numDocs)));
    assertSameAsAddDocument(fields, numDocs, true);
  }

  /** A caller that passes a new dictionary instance per batch gets the same index. */
  public void testPerBatchDictionaries() throws IOException {
    Random r = random();
    int numDocs = atLeast(300);
    List<FieldValues> fields = new ArrayList<>();
    fields.add(new FieldValues("verb", KEYWORD, values(r, numDocs, 6, 2, 2)));
    fields.add(new FieldValues("msg", TEXT, sentences(r, numDocs)));
    assertSameAsAddDocument(fields, numDocs, false);
  }

  public void testImmenseTermIsRejectedWithoutAbortingTheWriter() throws IOException {
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig(new MockAnalyzer(random())))) {
      byte[] immense = new byte[IndexWriter.MAX_TERM_LENGTH + 1];
      ColumnBatch batch =
          batch(2, binary("id", new BytesRef[][] {{new BytesRef("a")}, {new BytesRef(immense)}}));
      IllegalArgumentException e =
          expectThrows(IllegalArgumentException.class, () -> w.addBatch(batch));
      assertTrue(e.getMessage(), e.getMessage().contains("immense term"));
      Document d = new Document();
      d.add(new StringField("id", "b", Field.Store.NO));
      w.addDocument(d);
      try (DirectoryReader reader = DirectoryReader.open(w)) {
        assertEquals("the failed batch's docs are deleted", 1, reader.numDocs());
      }
    }
  }

  public void testAnalyzerFailureFailsTheBatchWithoutAbortingTheWriter() throws IOException {
    Analyzer failing =
        new Analyzer() {
          @Override
          protected TokenStreamComponents createComponents(String fieldName) {
            Tokenizer tokenizer = new MockTokenizer(MockTokenizer.WHITESPACE, false);
            TokenStream stream =
                new TokenFilter(tokenizer) {
                  final CharTermAttribute term = addAttribute(CharTermAttribute.class);

                  @Override
                  public boolean incrementToken() throws IOException {
                    if (input.incrementToken() == false) {
                      return false;
                    }
                    if ("boom".contentEquals(term)) {
                      throw new IllegalStateException("analyzer failed on boom");
                    }
                    return true;
                  }
                };
            return new TokenStreamComponents(tokenizer, stream);
          }
        };
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig(failing))) {
      List<BytesRef> entries = List.of(new BytesRef("fine words"), new BytesRef("then boom"));
      DictionaryColumn column =
          new DictionaryColumn("body", TEXT, Column.Density.SPARSE, entries) {
            @Override
            public OrdinalsTupleCursor tuples() {
              return new OrdinalsTupleCursor() {
                int doc = -1;

                @Override
                public int nextDoc() {
                  return ++doc < 2 ? doc : DocIdSetIterator.NO_MORE_DOCS;
                }

                @Override
                public int ordValue() {
                  return doc;
                }
              };
            }
          };
      IllegalStateException e =
          expectThrows(IllegalStateException.class, () -> w.addBatch(batch(2, column)));
      assertTrue(e.getMessage(), e.getMessage().contains("boom"));
      assertNull("the writer must not be aborted", w.getTragicException());
      assertTrue(w.isOpen());
      Document d = new Document();
      d.add(new Field("body", "fine again", TEXT));
      w.addDocument(d);
      try (DirectoryReader reader = DirectoryReader.open(w)) {
        assertEquals("the failed batch's docs are deleted", 1, reader.numDocs());
      }
    }
  }

  public void testOutOfOrderDocIdsAreRejected() throws IOException {
    try (Directory dir = newDirectory();
        IndexWriter w = new IndexWriter(dir, newIndexWriterConfig(new MockAnalyzer(random())))) {
      DictionaryColumn column =
          new DictionaryColumn(
              "verb", KEYWORD, Column.Density.SPARSE, List.of(new BytesRef("GET"))) {
            @Override
            public OrdinalsTupleCursor tuples() {
              return new OrdinalsTupleCursor() {
                final int[] docs = {1, 0};
                int i = -1;

                @Override
                public int nextDoc() {
                  return ++i < docs.length ? docs[i] : DocIdSetIterator.NO_MORE_DOCS;
                }

                @Override
                public int ordValue() {
                  return 0;
                }
              };
            }
          };
      expectThrows(IllegalArgumentException.class, () -> w.addBatch(batch(2, column)));
    }
  }

  /**
   * The bulk shape of a columnar ingest with fallback rows: a batch, then rows that went to the
   * per-document mapper (they repeat batch terms and carry a field the batch never had), then the
   * next batch, whose dictionaries reference terms the row path added first.
   */
  public void testFallbackRowsBetweenBatches() throws IOException {
    int first = 97;
    int fallback = 3;
    int next = 50;
    int numDocs = first + fallback + next;
    String[] codes = {"200", "404", "500"};
    String[] colors = {"red", "blue"};
    String[][] status = new String[numDocs][];
    String[][] color = new String[numDocs][];
    String[][] msg = new String[numDocs][];
    for (int doc = 0; doc < numDocs; doc++) {
      // the fallback rows all say 404, the code the first batch already has
      status[doc] = new String[] {doc >= first && doc < first + fallback ? "404" : codes[doc % 3]};
      // color appears first on the fallback rows ("red" only there), then in the next batch
      color[doc] =
          doc < first
              ? new String[0]
              : doc < first + fallback ? new String[] {"red"} : new String[] {colors[doc % 2]};
      msg[doc] = new String[] {doc % 2 == 0 ? "get cart ok" : "post login slow"};
    }
    List<FieldValues> fields =
        List.of(
            new FieldValues("status", KEYWORD, status),
            new FieldValues("color", KEYWORD, color),
            new FieldValues("msg", TEXT, msg));

    Analyzer analyzer = new StandardAnalyzer();
    long seed = random().nextLong();
    try (Directory rowDir = newDirectory();
        Directory colDir = newDirectory()) {
      try (IndexWriter w = new IndexWriter(rowDir, config(analyzer, seed))) {
        for (int doc = 0; doc < numDocs; doc++) {
          w.addDocument(document(fields, doc));
        }
      }
      // one dictionary per field for the writer, shared by both batches, as LuceneColumnBatch does
      List<Dictionary> dicts = List.of(new Dictionary(), new Dictionary(), new Dictionary());
      try (IndexWriter w = new IndexWriter(colDir, config(analyzer, seed))) {
        w.addBatch(columnsOf(fields, dicts, 0, first));
        for (int doc = first; doc < first + fallback; doc++) {
          w.addDocument(document(fields, doc));
        }
        w.addBatch(columnsOf(fields, dicts, first + fallback, next));
      }
      try (DirectoryReader row = DirectoryReader.open(rowDir);
          DirectoryReader col = DirectoryReader.open(colDir)) {
        assertReaderEquals("batch, fallback rows, batch vs addDocument", row, col);
        assertEquals(numDocs, col.numDocs());
        int withRed = 0;
        for (String[] v : color) {
          withRed += v.length > 0 && v[0].equals("red") ? 1 : 0;
        }
        // 3 fallback rows plus the even rows of the next batch, where "red" comes by term id
        assertEquals(withRed, col.docFreq(new Term("color", "red")));
        int with404 = 0;
        for (String[] v : status) {
          with404 += v[0].equals("404") ? 1 : 0;
        }
        assertEquals(with404, col.docFreq(new Term("status", "404")));
      }
      TestUtil.checkIndex(colDir);
    }
  }

  private static ColumnBatch columnsOf(
      List<FieldValues> fields, List<Dictionary> dicts, int from, int n) {
    List<Column> columns = new ArrayList<>();
    for (int f = 0; f < fields.size(); f++) {
      DictionaryColumn c = dictionary(fields.get(f), from, n, dicts.get(f));
      if (c != null) {
        columns.add(c);
      }
    }
    return batch(n, columns.toArray(new Column[0]));
  }

  // ---------------------------------------------------------------- helpers

  /**
   * Indexes {@code fields} once with addDocument and once with addBatch in random-sized batches
   * (interleaved with some addDocument calls), and compares the two indexes.
   */
  private void assertSameAsAddDocument(List<FieldValues> fields, int numDocs, boolean sharedDicts)
      throws IOException {
    long seed = random().nextLong();
    // deterministic analysis: MockAnalyzer's random payloads would differ between the two writers,
    // which analyze in a different order
    Analyzer analyzer = new StandardAnalyzer();
    try (Directory rowDir = newDirectory();
        Directory colDir = newDirectory()) {
      try (IndexWriter w = new IndexWriter(rowDir, config(analyzer, seed))) {
        for (int doc = 0; doc < numDocs; doc++) {
          w.addDocument(document(fields, doc));
        }
      }
      List<Dictionary> dicts = new ArrayList<>();
      for (int f = 0; f < fields.size(); f++) {
        dicts.add(new Dictionary());
      }
      try (IndexWriter w = new IndexWriter(colDir, config(analyzer, seed))) {
        int from = 0;
        while (from < numDocs) {
          if (random().nextInt(10) == 0) {
            w.addDocument(document(fields, from++)); // the row path in between batches
            continue;
          }
          int n = Math.min(numDocs - from, TestUtil.nextInt(random(), 1, 100));
          List<Column> columns = new ArrayList<>();
          for (int f = 0; f < fields.size(); f++) {
            FieldValues fv = fields.get(f);
            boolean asDictionary =
                fv.name().equals("id") == false && fv.type().indexOptions() == IndexOptions.DOCS;
            if (asDictionary) {
              columns.add(dictionary(fv, from, n, sharedDicts ? dicts.get(f) : new Dictionary()));
            } else if (fv.type().tokenized() == false) {
              columns.add(binary(fv, from, n));
            } else {
              columns.add(binaryText(fv, from, n));
            }
          }
          columns.removeIf(c -> c == null);
          if (columns.isEmpty()) {
            for (int doc = from; doc < from + n; doc++) {
              w.addDocument(new Document());
            }
          } else {
            w.addBatch(batch(n, columns.toArray(new Column[0])));
          }
          from += n;
        }
      }
      try (DirectoryReader row = DirectoryReader.open(rowDir);
          DirectoryReader col = DirectoryReader.open(colDir)) {
        assertReaderEquals("addBatch vs addDocument", row, col);
      }
    }
  }

  private static IndexWriterConfig config(Analyzer analyzer, long seed) {
    IndexWriterConfig c = newIndexWriterConfig(new Random(seed), analyzer);
    c.setMergePolicy(NoMergePolicy.INSTANCE); // keep doc ids aligned between the two writers
    return c;
  }

  private static Document document(List<FieldValues> fields, int doc) {
    Document d = new Document();
    for (FieldValues fv : fields) {
      for (String v : fv.perDoc()[doc]) {
        if (fv.type().tokenized()) {
          d.add(new Field(fv.name(), v, fv.type()));
        } else {
          d.add(new Field(fv.name(), new BytesRef(v), fv.type()));
        }
      }
    }
    return d;
  }

  /** An append-only dictionary: the same list instance for every batch of a field. */
  private static final class Dictionary {
    final BytesRefHash hash = new BytesRefHash();
    final List<BytesRef> view =
        new java.util.AbstractList<>() {
          @Override
          public BytesRef get(int i) {
            return hash.get(i, new BytesRef());
          }

          @Override
          public int size() {
            return hash.size();
          }
        };

    int ord(String v) {
      int o = hash.add(new BytesRef(v));
      return o < 0 ? -o - 1 : o;
    }
  }

  private static DictionaryColumn dictionary(FieldValues fv, int from, int n, Dictionary dict) {
    List<int[]> tuples = new ArrayList<>();
    for (int doc = 0; doc < n; doc++) {
      for (String v : fv.perDoc()[from + doc]) {
        tuples.add(new int[] {doc, dict.ord(v)});
      }
    }
    if (tuples.isEmpty()) {
      return null;
    }
    return new DictionaryColumn(fv.name(), fv.type(), Column.Density.SPARSE, dict.view) {
      @Override
      public OrdinalsTupleCursor tuples() {
        return new OrdinalsTupleCursor() {
          int i = -1;

          @Override
          public int nextDoc() {
            return ++i < tuples.size() ? tuples.get(i)[0] : DocIdSetIterator.NO_MORE_DOCS;
          }

          @Override
          public int ordValue() {
            return tuples.get(i)[1];
          }
        };
      }
    };
  }

  private static BinaryColumn binary(FieldValues fv, int from, int n) {
    BytesRef[][] perDoc = new BytesRef[n][];
    boolean any = false;
    for (int doc = 0; doc < n; doc++) {
      String[] vs = fv.perDoc()[from + doc];
      perDoc[doc] = new BytesRef[vs.length];
      for (int k = 0; k < vs.length; k++) {
        perDoc[doc][k] = new BytesRef(vs[k]);
        any = true;
      }
    }
    return any ? binary(fv.name(), fv.type(), perDoc) : null;
  }

  private static BinaryColumn binaryText(FieldValues fv, int from, int n) {
    return binary(fv, from, n);
  }

  private static BinaryColumn binary(String name, BytesRef[][] perDoc) {
    return binary(name, KEYWORD, perDoc);
  }

  private static BinaryColumn binary(String name, FieldType type, BytesRef[][] perDoc) {
    return new BinaryColumn(name, type, Column.Density.SPARSE) {
      @Override
      public ObjectTupleCursor<BytesRef> tuples() {
        return new ObjectTupleCursor<>() {
          int doc = 0, k = -1;

          @Override
          public int nextDoc() {
            k++;
            while (doc < perDoc.length && k >= perDoc[doc].length) {
              doc++;
              k = 0;
            }
            return doc < perDoc.length ? doc : DocIdSetIterator.NO_MORE_DOCS;
          }

          @Override
          public BytesRef value() {
            return perDoc[doc][k];
          }
        };
      }
    };
  }

  private static ColumnBatch batch(int numDocs, Column... columns) {
    List<Column> list = List.of(columns);
    return new ColumnBatch() {
      @Override
      public int numDocs() {
        return numDocs;
      }

      @Override
      public Iterable<Column> columns() {
        return list;
      }
    };
  }

  /**
   * Per doc: one value from {@code cardinality} (none for 1 in {@code sparse}, up to {@code extra}
   * more).
   */
  private static String[][] values(Random r, int numDocs, int cardinality, int sparse, int extra) {
    String[][] out = new String[numDocs][];
    for (int doc = 0; doc < numDocs; doc++) {
      if (sparse > 0 && r.nextInt(sparse) == 0) {
        out[doc] = new String[0];
        continue;
      }
      int count = 1 + (extra > 0 ? r.nextInt(extra + 1) : 0);
      out[doc] = new String[count];
      for (int k = 0; k < count; k++) {
        out[doc][k] = "v" + r.nextInt(cardinality);
      }
    }
    return out;
  }

  private static String[][] unique(int numDocs) {
    String[][] out = new String[numDocs][];
    for (int doc = 0; doc < numDocs; doc++) {
      out[doc] = new String[] {"id-" + doc};
    }
    return out;
  }

  /**
   * Short sentences from a small vocabulary, with repeated tokens, so dictionary entries repeat.
   */
  private static String[][] sentences(Random r, int numDocs) {
    String[] words = {
      "get", "post", "cart", "login", "ok", "slow", "retry", "cache", "hit", "miss"
    };
    String[][] out = new String[numDocs][];
    for (int doc = 0; doc < numDocs; doc++) {
      StringBuilder sb = new StringBuilder();
      int len = 1 + r.nextInt(4);
      for (int k = 0; k < len; k++) {
        sb.append(k == 0 ? "" : " ").append(words[r.nextInt(words.length)]);
      }
      out[doc] = new String[] {sb.toString()};
    }
    return out;
  }
}
