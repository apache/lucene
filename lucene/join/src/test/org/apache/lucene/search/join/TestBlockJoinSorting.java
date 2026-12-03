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
package org.apache.lucene.search.join;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopFieldDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.BytesRef;
import org.junit.Test;

/** */
public class TestBlockJoinSorting extends LuceneTestCase {

  @Test
  public void testNestedSorting() throws Exception {
    final Directory dir = newDirectory();
    final RandomIndexWriter w =
        new RandomIndexWriter(
            random(),
            dir,
            newIndexWriterConfig(new MockAnalyzer(random())).setMergePolicy(newLogMergePolicy()));

    List<Document> docs = new ArrayList<>();
    Document document = new Document();
    document.add(new StringField("field2", "a", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("a")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "b", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("b")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "c", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("c")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    document.add(new StringField("field1", "a", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);
    w.commit();

    docs.clear();
    document = new Document();
    document.add(new StringField("field2", "c", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("c")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "d", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("d")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "e", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("e")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    document.add(new StringField("field1", "b", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);

    docs.clear();
    document = new Document();
    document.add(new StringField("field2", "e", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("e")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "f", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("f")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "g", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("g")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    document.add(new StringField("field1", "c", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);

    docs.clear();
    document = new Document();
    document.add(new StringField("field2", "g", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("g")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "h", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("h")));
    document.add(new StringField("filter_1", "F", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "i", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("i")));
    document.add(new StringField("filter_1", "F", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    document.add(new StringField("field1", "d", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);
    w.commit();

    docs.clear();
    document = new Document();
    document.add(new StringField("field2", "i", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("i")));
    document.add(new StringField("filter_1", "F", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "j", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("j")));
    document.add(new StringField("filter_1", "F", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "k", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("k")));
    document.add(new StringField("filter_1", "F", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    document.add(new StringField("field1", "f", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);

    docs.clear();
    document = new Document();
    document.add(new StringField("field2", "k", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("k")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "l", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("l")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "m", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("m")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    document.add(new StringField("field1", "g", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);

    docs.clear();
    document = new Document();
    document.add(new StringField("field2", "m", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("m")));
    document.add(new StringField("filter_1", "T", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "n", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("n")));
    document.add(new StringField("filter_1", "F", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("field2", "o", Field.Store.NO));
    document.add(new SortedDocValuesField("field2", new BytesRef("o")));
    document.add(new StringField("filter_1", "F", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    document.add(new StringField("field1", "i", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);
    w.commit();

    IndexSearcher searcher = new IndexSearcher(DirectoryReader.open(w.w));
    w.close();
    BitSetProducer parentFilter =
        new QueryBitSetProducer(new TermQuery(new Term("__type", "parent")));
    CheckJoinIndex.check(searcher.getIndexReader(), parentFilter);
    BitSetProducer childFilter = new QueryBitSetProducer(new PrefixQuery(new Term("field2")));
    ToParentBlockJoinQuery query =
        new ToParentBlockJoinQuery(
            new PrefixQuery(new Term("field2")), parentFilter, ScoreMode.None);

    // Sort by field ascending, order first
    ToParentBlockJoinSortField sortField =
        new ToParentBlockJoinSortField(
            "field2", SortField.Type.STRING, false, parentFilter, childFilter);
    Sort sort = new Sort(sortField);
    TopFieldDocs topDocs = searcher.search(query, 5, sort);
    assertEquals(7, topDocs.totalHits.value());
    assertEquals(5, topDocs.scoreDocs.length);
    assertEquals(3, topDocs.scoreDocs[0].doc);
    assertEquals("a", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]).utf8ToString());
    assertEquals(7, topDocs.scoreDocs[1].doc);
    assertEquals("c", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]).utf8ToString());
    assertEquals(11, topDocs.scoreDocs[2].doc);
    assertEquals("e", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[2]).fields[0]).utf8ToString());
    assertEquals(15, topDocs.scoreDocs[3].doc);
    assertEquals("g", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[3]).fields[0]).utf8ToString());
    assertEquals(19, topDocs.scoreDocs[4].doc);
    assertEquals("i", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[4]).fields[0]).utf8ToString());

    // Sort by field ascending, order last
    sortField =
        notEqual(
            sortField,
            () ->
                new ToParentBlockJoinSortField(
                    "field2", SortField.Type.STRING, false, true, parentFilter, childFilter));

    sort = new Sort(sortField);
    topDocs = searcher.search(query, 5, sort);
    assertEquals(7, topDocs.totalHits.value());
    assertEquals(5, topDocs.scoreDocs.length);
    assertEquals(3, topDocs.scoreDocs[0].doc);
    assertEquals("c", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]).utf8ToString());
    assertEquals(7, topDocs.scoreDocs[1].doc);
    assertEquals("e", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]).utf8ToString());
    assertEquals(11, topDocs.scoreDocs[2].doc);
    assertEquals("g", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[2]).fields[0]).utf8ToString());
    assertEquals(15, topDocs.scoreDocs[3].doc);
    assertEquals("i", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[3]).fields[0]).utf8ToString());
    assertEquals(19, topDocs.scoreDocs[4].doc);
    assertEquals("k", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[4]).fields[0]).utf8ToString());

    // Sort by field descending, order last
    sortField =
        notEqual(
            sortField,
            () ->
                new ToParentBlockJoinSortField(
                    "field2", SortField.Type.STRING, true, parentFilter, childFilter));
    sort = new Sort(sortField);
    topDocs = searcher.search(query, 5, sort);
    assertEquals(topDocs.totalHits.value(), 7);
    assertEquals(5, topDocs.scoreDocs.length);
    assertEquals(27, topDocs.scoreDocs[0].doc);
    assertEquals("o", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]).utf8ToString());
    assertEquals(23, topDocs.scoreDocs[1].doc);
    assertEquals("m", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]).utf8ToString());
    assertEquals(19, topDocs.scoreDocs[2].doc);
    assertEquals("k", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[2]).fields[0]).utf8ToString());
    assertEquals(15, topDocs.scoreDocs[3].doc);
    assertEquals("i", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[3]).fields[0]).utf8ToString());
    assertEquals(11, topDocs.scoreDocs[4].doc);
    assertEquals("g", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[4]).fields[0]).utf8ToString());

    // Sort by field descending, order last, sort filter (filter_1:T)
    BitSetProducer childFilter1T =
        new QueryBitSetProducer(new TermQuery((new Term("filter_1", "T"))));
    query =
        new ToParentBlockJoinQuery(
            new TermQuery((new Term("filter_1", "T"))), parentFilter, ScoreMode.None);

    sortField =
        notEqual(
            sortField,
            () ->
                new ToParentBlockJoinSortField(
                    "field2", SortField.Type.STRING, true, parentFilter, childFilter1T));

    sort = new Sort(sortField);
    topDocs = searcher.search(query, 5, sort);
    assertEquals(6, topDocs.totalHits.value());
    assertEquals(5, topDocs.scoreDocs.length);
    assertEquals(23, topDocs.scoreDocs[0].doc);
    assertEquals("m", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]).utf8ToString());
    assertEquals(27, topDocs.scoreDocs[1].doc);
    assertEquals("m", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]).utf8ToString());
    assertEquals(11, topDocs.scoreDocs[2].doc);
    assertEquals("g", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[2]).fields[0]).utf8ToString());
    assertEquals(15, topDocs.scoreDocs[3].doc);
    assertEquals("g", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[3]).fields[0]).utf8ToString());
    assertEquals(7, topDocs.scoreDocs[4].doc);
    assertEquals("e", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[4]).fields[0]).utf8ToString());

    sortField =
        notEqual(
            sortField,
            () ->
                new ToParentBlockJoinSortField(
                    "field2",
                    SortField.Type.STRING,
                    true,
                    new QueryBitSetProducer(new TermQuery(new Term("__type", "another"))),
                    childFilter1T));

    searcher.getIndexReader().close();
    dir.close();
  }

  @Test
  public void testParentMissingValueNestedSorting() throws Exception {
    final Directory dir = newDirectory();
    final RandomIndexWriter w =
        new RandomIndexWriter(
            random(),
            dir,
            newIndexWriterConfig(new MockAnalyzer(random())).setMergePolicy(newLogMergePolicy()));

    // Parent A (doc 2): children with values
    List<Document> docs = new ArrayList<>();
    Document document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    document.add(new NumericDocValuesField("sort_val", 20));
    docs.add(document);
    document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    document.add(new NumericDocValuesField("sort_val", 40));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);
    w.commit();

    // Parent B (doc 5): children with values
    docs.clear();
    document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    document.add(new NumericDocValuesField("sort_val", 10));
    docs.add(document);
    document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    document.add(new NumericDocValuesField("sort_val", 30));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);

    // Parent C (doc 8): children without values
    docs.clear();
    document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);
    w.commit();

    IndexSearcher searcher = new IndexSearcher(DirectoryReader.open(w.w));
    w.close();
    BitSetProducer parentFilter =
        new QueryBitSetProducer(new TermQuery(new Term("__type", "parent")));
    CheckJoinIndex.check(searcher.getIndexReader(), parentFilter);
    BitSetProducer childFilter = new QueryBitSetProducer(new TermQuery(new Term("child", "true")));
    ToParentBlockJoinQuery query =
        new ToParentBlockJoinQuery(
            new TermQuery(new Term("child", "true")), parentFilter, ScoreMode.None);

    // Sort by ascending, with smaller missing value
    ToParentBlockJoinSortField sortField =
        new ToParentBlockJoinSortField(
            "sort_val", SortField.Type.INT, false, 5, null, parentFilter, childFilter);
    TopFieldDocs topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(3, topDocs.totalHits.value());
    assertEquals(3, topDocs.scoreDocs.length);
    assertEquals(8, topDocs.scoreDocs[0].doc);
    assertEquals(5, (int) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(5, topDocs.scoreDocs[1].doc);
    assertEquals(10, (int) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]);
    assertEquals(2, topDocs.scoreDocs[2].doc);
    assertEquals(20, (int) ((FieldDoc) topDocs.scoreDocs[2]).fields[0]);

    // Sort by descending, with smaller missing value
    sortField =
        new ToParentBlockJoinSortField(
            "sort_val", SortField.Type.INT, true, 5, null, parentFilter, childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(3, topDocs.totalHits.value());
    assertEquals(3, topDocs.scoreDocs.length);
    assertEquals(2, topDocs.scoreDocs[0].doc);
    assertEquals(40, (int) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(5, topDocs.scoreDocs[1].doc);
    assertEquals(30, (int) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]);
    assertEquals(8, topDocs.scoreDocs[2].doc);
    assertEquals(5, (int) ((FieldDoc) topDocs.scoreDocs[2]).fields[0]);

    // Sort by ascending, with greater missing value
    sortField =
        new ToParentBlockJoinSortField(
            "sort_val", SortField.Type.INT, false, 100, null, parentFilter, childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(3, topDocs.totalHits.value());
    assertEquals(3, topDocs.scoreDocs.length);
    assertEquals(5, topDocs.scoreDocs[0].doc);
    assertEquals(10, (int) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(2, topDocs.scoreDocs[1].doc);
    assertEquals(20, (int) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]);
    assertEquals(8, topDocs.scoreDocs[2].doc);
    assertEquals(100, (int) ((FieldDoc) topDocs.scoreDocs[2]).fields[0]);

    // Sort descending with greater missing value
    sortField =
        new ToParentBlockJoinSortField(
            "sort_val", SortField.Type.INT, true, 100, null, parentFilter, childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(3, topDocs.totalHits.value());
    assertEquals(3, topDocs.scoreDocs.length);
    assertEquals(8, topDocs.scoreDocs[0].doc);
    assertEquals(100, (int) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(2, topDocs.scoreDocs[1].doc);
    assertEquals(40, (int) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]);
    assertEquals(5, topDocs.scoreDocs[2].doc);
    assertEquals(30, (int) ((FieldDoc) topDocs.scoreDocs[2]).fields[0]);

    searcher.getIndexReader().close();
    dir.close();
  }

  @Test
  public void testChildMissingValueNestedSorting() throws Exception {
    final Directory dir = newDirectory();
    final RandomIndexWriter w =
        new RandomIndexWriter(
            random(),
            dir,
            newIndexWriterConfig(new MockAnalyzer(random())).setMergePolicy(newLogMergePolicy()));

    // Parent A (doc 2): one child with value, one child without
    List<Document> docs = new ArrayList<>();
    Document document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    document.add(new NumericDocValuesField("sort_numeric_val", 30));
    document.add(new SortedDocValuesField("sort_string_val", new BytesRef("30")));
    docs.add(document);
    document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);
    w.commit();

    // Parent B (doc 5): all children with values
    docs.clear();
    document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    document.add(new NumericDocValuesField("sort_numeric_val", 20));
    document.add(new SortedDocValuesField("sort_string_val", new BytesRef("20")));
    docs.add(document);
    document = new Document();
    document.add(new StringField("child", "true", Field.Store.NO));
    document.add(new NumericDocValuesField("sort_numeric_val", 40));
    document.add(new SortedDocValuesField("sort_string_val", new BytesRef("40")));
    docs.add(document);
    document = new Document();
    document.add(new StringField("__type", "parent", Field.Store.NO));
    docs.add(document);
    w.addDocuments(docs);
    w.commit();

    IndexSearcher searcher = new IndexSearcher(DirectoryReader.open(w.w));
    w.close();
    BitSetProducer parentFilter =
        new QueryBitSetProducer(new TermQuery(new Term("__type", "parent")));
    CheckJoinIndex.check(searcher.getIndexReader(), parentFilter);
    BitSetProducer childFilter = new QueryBitSetProducer(new TermQuery(new Term("child", "true")));
    ToParentBlockJoinQuery query =
        new ToParentBlockJoinQuery(
            new TermQuery(new Term("child", "true")), parentFilter, ScoreMode.None);

    // Sort by ascending with a smaller missing value
    ToParentBlockJoinSortField sortField =
        new ToParentBlockJoinSortField(
            "sort_numeric_val", SortField.Type.INT, false, null, 5, parentFilter, childFilter);
    TopFieldDocs topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(2, topDocs.totalHits.value());
    assertEquals(2, topDocs.scoreDocs.length);
    assertEquals(2, topDocs.scoreDocs[0].doc);
    assertEquals(5, (int) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(5, topDocs.scoreDocs[1].doc);
    assertEquals(20, (int) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]);

    // Sort by descending with a smaller missing value
    sortField =
        new ToParentBlockJoinSortField(
            "sort_numeric_val", SortField.Type.INT, true, null, 5, parentFilter, childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(2, topDocs.totalHits.value());
    assertEquals(2, topDocs.scoreDocs.length);
    assertEquals(5, topDocs.scoreDocs[0].doc);
    assertEquals(40, (int) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(2, topDocs.scoreDocs[1].doc);
    assertEquals(30, (int) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]);

    // Sort by ascending with a greater missing value
    sortField =
        new ToParentBlockJoinSortField(
            "sort_numeric_val", SortField.Type.INT, false, null, 50, parentFilter, childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(2, topDocs.totalHits.value());
    assertEquals(2, topDocs.scoreDocs.length);
    assertEquals(5, topDocs.scoreDocs[0].doc);
    assertEquals(20, (int) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(2, topDocs.scoreDocs[1].doc);
    assertEquals(30, (int) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]);

    // Sort by descending with a greater missing value
    sortField =
        new ToParentBlockJoinSortField(
            "sort_numeric_val", SortField.Type.INT, true, null, 50, parentFilter, childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(2, topDocs.totalHits.value());
    assertEquals(2, topDocs.scoreDocs.length);
    assertEquals(2, topDocs.scoreDocs[0].doc);
    assertEquals(50, (int) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(5, topDocs.scoreDocs[1].doc);
    assertEquals(40, (int) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]);

    // Sort by ascending with a null child missing value, which skips children without a value
    sortField =
        new ToParentBlockJoinSortField(
            "sort_string_val", SortField.Type.STRING, false, null, null, parentFilter, childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(2, topDocs.totalHits.value());
    assertEquals(2, topDocs.scoreDocs.length);
    assertEquals(5, topDocs.scoreDocs[0].doc);
    assertEquals("20", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]).utf8ToString());
    assertEquals(2, topDocs.scoreDocs[1].doc);
    assertEquals("30", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]).utf8ToString());

    // Sort by ascending with missing values first in child level
    sortField =
        new ToParentBlockJoinSortField(
            "sort_string_val",
            SortField.Type.STRING,
            false,
            null,
            SortField.STRING_FIRST,
            parentFilter,
            childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(2, topDocs.totalHits.value());
    assertEquals(2, topDocs.scoreDocs.length);
    assertEquals(2, topDocs.scoreDocs[0].doc);
    assertNull(((FieldDoc) topDocs.scoreDocs[0]).fields[0]);
    assertEquals(5, topDocs.scoreDocs[1].doc);
    assertEquals("20", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]).utf8ToString());

    // Sort by descending with missing values last in child level and last in
    sortField =
        new ToParentBlockJoinSortField(
            "sort_string_val",
            SortField.Type.STRING,
            false,
            null,
            SortField.STRING_LAST,
            parentFilter,
            childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(2, topDocs.totalHits.value());
    assertEquals(2, topDocs.scoreDocs.length);
    assertEquals(5, topDocs.scoreDocs[0].doc);
    assertEquals("20", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]).utf8ToString());
    assertEquals(2, topDocs.scoreDocs[1].doc);
    assertEquals("30", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[1]).fields[0]).utf8ToString());

    // Sort by ascending with missing values first in child level and reverse order in parent
    sortField =
        new ToParentBlockJoinSortField(
            "sort_string_val",
            SortField.Type.STRING,
            true,
            false,
            null,
            SortField.STRING_FIRST,
            parentFilter,
            childFilter);
    topDocs = searcher.search(query, 10, new Sort(sortField));
    assertEquals(2, topDocs.totalHits.value());
    assertEquals(2, topDocs.scoreDocs.length);
    assertEquals(5, topDocs.scoreDocs[0].doc);
    assertEquals("20", ((BytesRef) ((FieldDoc) topDocs.scoreDocs[0]).fields[0]).utf8ToString());
    assertEquals(2, topDocs.scoreDocs[1].doc);
    assertNull(((FieldDoc) topDocs.scoreDocs[1]).fields[0]);

    searcher.getIndexReader().close();
    dir.close();
  }

  public void testChildMissingValueWithFilteredSiblingsAndMissingSelected() throws Exception {
    final Directory dir = newDirectory();
    final RandomIndexWriter w =
        new RandomIndexWriter(
            random(),
            dir,
            newIndexWriterConfig(new MockAnalyzer(random())).setMergePolicy(newLogMergePolicy()));

    // Parent doc 2: one child with a value and one sibling that does not match the child filter
    w.addDocuments(List.of(child(30), doc("child", "false"), doc("__type", "parent")));
    // Parent doc 5: all children have values
    w.addDocuments(List.of(child(20), child(40), doc("__type", "parent")));
    // Parent doc 8: one child with a value and one child without
    w.addDocuments(List.of(child(35), doc("child", "true"), doc("__type", "parent")));

    IndexSearcher searcher = newSearcher(w.getReader());
    w.close();
    BitSetProducer parentFilter =
        new QueryBitSetProducer(new TermQuery(new Term("__type", "parent")));
    CheckJoinIndex.check(searcher.getIndexReader(), parentFilter);
    BitSetProducer childFilter = new QueryBitSetProducer(new TermQuery(new Term("child", "true")));
    ToParentBlockJoinQuery query =
        new ToParentBlockJoinQuery(
            new TermQuery(new Term("child", "true")), parentFilter, ScoreMode.None);

    // The filtered-out sibling of parent 2 must not be treated as a child with a missing value. A
    // null STRING child missing value skips children without a value, like for numerics.
    ToParentBlockJoinSortField sortField =
        new ToParentBlockJoinSortField(
            "sort_numeric_val", SortField.Type.INT, false, null, 5, parentFilter, childFilter);
    assertSorted(searcher.search(query, 10, new Sort(sortField)), 8, 5, 5, 20, 2, 30);

    sortField =
        new ToParentBlockJoinSortField(
            "sort_string_val", SortField.Type.STRING, false, null, null, parentFilter, childFilter);
    assertSorted(searcher.search(query, 10, new Sort(sortField)), 5, "20", 2, "30", 8, "35");

    // A missing child value selected by MAX: parent 8 has no value and uses the parent missing
    // value
    sortField =
        new ToParentBlockJoinSortField(
            "sort_string_val",
            SortField.Type.STRING,
            true,
            SortField.STRING_LAST,
            SortField.STRING_LAST,
            parentFilter,
            childFilter);
    assertSorted(searcher.search(query, 10, new Sort(sortField)), 8, null, 5, "40", 2, "30");

    // A missing child value not selected by MAX
    sortField =
        new ToParentBlockJoinSortField(
            "sort_string_val",
            SortField.Type.STRING,
            true,
            SortField.STRING_LAST,
            SortField.STRING_FIRST,
            parentFilter,
            childFilter);
    assertSorted(searcher.search(query, 10, new Sort(sortField)), 5, "40", 8, "35", 2, "30");

    searcher.getIndexReader().close();
    dir.close();
  }

  private static Document child(int value) {
    Document document = doc("child", "true");
    document.add(new NumericDocValuesField("sort_numeric_val", value));
    document.add(
        new SortedDocValuesField("sort_string_val", new BytesRef(Integer.toString(value))));
    return document;
  }

  private static Document doc(String field, String value) {
    Document document = new Document();
    document.add(new StringField(field, value, Field.Store.NO));
    return document;
  }

  /** Asserts hits as alternating (doc, sort value) pairs. */
  private static void assertSorted(TopFieldDocs topDocs, Object... expected) {
    assertEquals(expected.length / 2, topDocs.scoreDocs.length);
    for (int i = 0; i < topDocs.scoreDocs.length; i++) {
      FieldDoc hit = (FieldDoc) topDocs.scoreDocs[i];
      assertEquals(expected[2 * i], hit.doc);
      Object value = hit.fields[0];
      if (value instanceof BytesRef bytes) {
        value = bytes.utf8ToString();
      }
      assertEquals(expected[2 * i + 1], value);
    }
  }

  private ToParentBlockJoinSortField notEqual(
      ToParentBlockJoinSortField old, Supplier<ToParentBlockJoinSortField> create) {
    final ToParentBlockJoinSortField newObj = create.get();
    assertFalse(old.equals(newObj));
    assertNotSame(old, newObj);

    final ToParentBlockJoinSortField bro = create.get();
    assertEquals(newObj, bro);
    assertEquals(newObj.hashCode(), bro.hashCode());
    assertNotSame(bro, newObj);

    assertFalse(old.equals(bro));
    return newObj;
  }
}
