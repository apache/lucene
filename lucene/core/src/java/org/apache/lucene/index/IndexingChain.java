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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.TermFrequencyAttribute;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.codecs.DocValuesConsumer;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.KnnFieldVectorsWriter;
import org.apache.lucene.codecs.NormsConsumer;
import org.apache.lucene.codecs.NormsFormat;
import org.apache.lucene.codecs.NormsProducer;
import org.apache.lucene.codecs.PointsFormat;
import org.apache.lucene.codecs.PointsWriter;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloat16VectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StoredValue;
import org.apache.lucene.document.column.BinaryColumn;
import org.apache.lucene.document.column.BytesRefValuesCursor;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.ColumnBatch;
import org.apache.lucene.document.column.ColumnFieldAdapter;
import org.apache.lucene.document.column.ColumnValidation;
import org.apache.lucene.document.column.DictionaryColumn;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.LongValuesCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.document.column.OrdinalsCursor;
import org.apache.lucene.document.column.OrdinalsTupleCursor;
import org.apache.lucene.document.column.TokenStreamColumn;
import org.apache.lucene.document.column.ValidatingVectorValuesCursor;
import org.apache.lucene.document.column.VectorColumn;
import org.apache.lucene.document.column.VectorValuesCursor;
import org.apache.lucene.internal.hppc.IntArrayList;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.ByteBlockPool;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefHash.MaxBytesLengthExceededException;
import org.apache.lucene.util.Counter;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.InfoStream;
import org.apache.lucene.util.IntBlockPool;
import org.apache.lucene.util.NumericUtils;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.Version;

/** Default general purpose indexing chain, which handles indexing of all types of fields. */
final class IndexingChain implements Accountable {

  final Counter bytesUsed = Counter.newCounter();
  final FieldInfos.Builder fieldInfos;

  // Writes postings and term vectors:
  final TermsHash termsHash;
  // Shared pool for doc-value terms
  final ByteBlockPool docValuesBytePool;
  // Shared scratch buffers for dense points encoding
  final SharedIndexingScratch sharedIndexingScratch;
  // Writes stored fields
  final StoredFieldsConsumer storedFieldsConsumer;
  final VectorValuesConsumer vectorValuesConsumer;
  final TermVectorsConsumer termVectorsWriter;

  // NOTE: I tried using Hash Map<String,PerField>
  // but it was ~2% slower on Wiki and Geonames with Java
  // 1.7.0_25:
  private PerField[] fieldHash = new PerField[2];
  private int hashMask = 1;

  private int totalFieldCount;
  private long nextFieldGen;

  // Holds fields seen in each document
  private PerField[] fields = new PerField[1];
  private PerField[] docFields = new PerField[2];
  private final InfoStream infoStream;
  private final ByteBlockPool.Allocator byteBlockAllocator;
  private final LiveIndexWriterConfig indexWriterConfig;
  private final int indexCreatedVersionMajor;
  private final Consumer<Throwable> abortingExceptionConsumer;
  private final PerField parentPf;
  private final NumericDocValuesField parentField;
  private boolean hasHitAbortingException;

  IndexingChain(
      int indexCreatedVersionMajor,
      SegmentInfo segmentInfo,
      Directory directory,
      FieldInfos.Builder fieldInfos,
      LiveIndexWriterConfig indexWriterConfig,
      Consumer<Throwable> abortingExceptionConsumer) {
    this.indexCreatedVersionMajor = indexCreatedVersionMajor;
    byteBlockAllocator = new ByteBlockPool.DirectTrackingAllocator(bytesUsed);
    IntBlockPool.Allocator intBlockAllocator = new IntBlockAllocator(bytesUsed);
    this.indexWriterConfig = indexWriterConfig;
    assert segmentInfo.getIndexSort() == indexWriterConfig.getIndexSort();
    this.fieldInfos = fieldInfos;
    this.infoStream = indexWriterConfig.getInfoStream();
    this.abortingExceptionConsumer = abortingExceptionConsumer;
    this.vectorValuesConsumer =
        new VectorValuesConsumer(indexWriterConfig.getCodec(), directory, segmentInfo, infoStream);

    if (segmentInfo.getIndexSort() == null) {
      storedFieldsConsumer =
          new StoredFieldsConsumer(indexWriterConfig.getCodec(), directory, segmentInfo);
      termVectorsWriter =
          new TermVectorsConsumer(
              intBlockAllocator,
              byteBlockAllocator,
              directory,
              segmentInfo,
              indexWriterConfig.getCodec());
    } else {
      storedFieldsConsumer =
          new SortingStoredFieldsConsumer(indexWriterConfig.getCodec(), directory, segmentInfo);
      termVectorsWriter =
          new SortingTermVectorsConsumer(
              intBlockAllocator,
              byteBlockAllocator,
              directory,
              segmentInfo,
              indexWriterConfig.getCodec());
    }
    termsHash =
        new FreqProxTermsWriter(
            intBlockAllocator, byteBlockAllocator, bytesUsed, termVectorsWriter);
    docValuesBytePool = new ByteBlockPool(byteBlockAllocator);
    sharedIndexingScratch = new SharedIndexingScratch(bytesUsed);
    if (indexWriterConfig.getParentField() != null) {
      this.parentField = new NumericDocValuesField(indexWriterConfig.getParentField(), -1);
      parentPf = getOrAddPerField(this.parentField.name());
      updateDocFieldSchema(this.parentField.name(), parentPf.schema, this.parentField.fieldType());
    } else {
      this.parentField = null;
      this.parentPf = null;
    }
  }

  private void onAbortingException(Throwable th) {
    assert th != null;
    this.hasHitAbortingException = true;
    abortingExceptionConsumer.accept(th);
  }

  private LeafReader getDocValuesLeafReader() {
    return new DocValuesLeafReader() {
      @Override
      public NumericDocValues getNumericDocValues(String field) {
        PerField pf = getPerField(field);
        if (pf == null || pf.fieldInfo == null) {
          return null;
        }
        if (pf.fieldInfo.getDocValuesType() == DocValuesType.NUMERIC) {
          return (NumericDocValues) pf.docValuesWriter.getDocValues();
        }
        return null;
      }

      @Override
      public BinaryDocValues getBinaryDocValues(String field) {
        PerField pf = getPerField(field);
        if (pf == null || pf.fieldInfo == null) {
          return null;
        }
        if (pf.fieldInfo.getDocValuesType() == DocValuesType.BINARY) {
          return (BinaryDocValues) pf.docValuesWriter.getDocValues();
        }
        return null;
      }

      @Override
      public SortedDocValues getSortedDocValues(String field) throws IOException {
        PerField pf = getPerField(field);
        if (pf == null || pf.fieldInfo == null) {
          return null;
        }
        if (pf.fieldInfo.getDocValuesType() == DocValuesType.SORTED) {
          return (SortedDocValues) pf.docValuesWriter.getDocValues();
        }
        return null;
      }

      @Override
      public SortedNumericDocValues getSortedNumericDocValues(String field) throws IOException {
        PerField pf = getPerField(field);
        if (pf == null || pf.fieldInfo == null) {
          return null;
        }
        if (pf.fieldInfo.getDocValuesType() == DocValuesType.SORTED_NUMERIC) {
          return (SortedNumericDocValues) pf.docValuesWriter.getDocValues();
        }
        return null;
      }

      @Override
      public SortedSetDocValues getSortedSetDocValues(String field) throws IOException {
        PerField pf = getPerField(field);
        if (pf == null || pf.fieldInfo == null) {
          return null;
        }
        if (pf.fieldInfo.getDocValuesType() == DocValuesType.SORTED_SET) {
          return (SortedSetDocValues) pf.docValuesWriter.getDocValues();
        }
        return null;
      }

      @Override
      public FieldInfos getFieldInfos() {
        return fieldInfos.finish();
      }
    };
  }

  private Sorter.PackableDocMap maybeSortSegment(SegmentWriteState state) throws IOException {
    Sort indexSort = state.segmentInfo.getIndexSort();
    if (indexSort == null) {
      return null;
    }

    LeafReader docValuesReader = getDocValuesLeafReader();
    Function<IndexSorter.DocComparator, IndexSorter.DocComparator> comparatorWrapper =
        Function.identity();

    if (state.segmentInfo.getHasBlocks() && state.fieldInfos.getParentField() != null) {
      final DocIdSetIterator readerValues =
          docValuesReader.getNumericDocValues(state.fieldInfos.getParentField());
      if (readerValues == null) {
        throw new CorruptIndexException(
            "missing doc values for parent field \"" + state.fieldInfos.getParentField() + "\"",
            "IndexingChain");
      }
      BitSet parents = BitSet.of(readerValues, state.segmentInfo.maxDoc());
      comparatorWrapper =
          in ->
              (docID1, docID2) ->
                  in.compare(parents.nextSetBit(docID1), parents.nextSetBit(docID2));
    }
    if (state.segmentInfo.getHasBlocks()
        && state.fieldInfos.getParentField() == null
        && indexCreatedVersionMajor >= Version.LUCENE_10_0_0.major) {
      throw new CorruptIndexException(
          "parent field is not set but the index has blocks and uses index sorting. indexCreatedVersionMajor: "
              + indexCreatedVersionMajor,
          "IndexingChain");
    }
    List<IndexSorter.DocComparator> comparators = new ArrayList<>();
    for (int i = 0; i < indexSort.getSort().length; i++) {
      SortField sortField = indexSort.getSort()[i];
      IndexSorter sorter = sortField.getIndexSorter();
      if (sorter == null) {
        throw new UnsupportedOperationException("Cannot sort index using sort field " + sortField);
      }

      IndexSorter.DocComparator docComparator =
          sorter.getDocComparator(docValuesReader, state.segmentInfo.maxDoc());
      comparators.add(comparatorWrapper.apply(docComparator));
    }
    Sorter sorter = new Sorter(indexSort);
    // returns null if the documents are already sorted
    return sorter.sortAndLeaveUnpacked(
        state.segmentInfo.maxDoc(), comparators.toArray(IndexSorter.DocComparator[]::new));
  }

  Sorter.PackableDocMap flush(SegmentWriteState state) throws IOException {

    // NOTE: caller (DocumentsWriterPerThread) handles
    // aborting on any exception from this method
    Sorter.PackableDocMap sortMap = maybeSortSegment(state);
    int maxDoc = state.segmentInfo.maxDoc();
    long t0 = System.nanoTime();
    writeNorms(state, sortMap);
    if (infoStream.isEnabled("IW")) {
      infoStream.message(
          "IW", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) + " ms to write norms");
    }
    SegmentReadState readState =
        new SegmentReadState(
            state.directory,
            state.segmentInfo,
            state.fieldInfos,
            IOContext.DEFAULT,
            state.segmentSuffix);

    t0 = System.nanoTime();
    writeDocValues(state, sortMap);
    if (infoStream.isEnabled("IW")) {
      infoStream.message(
          "IW", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) + " ms to write docValues");
    }

    t0 = System.nanoTime();
    writePoints(state, sortMap);
    if (infoStream.isEnabled("IW")) {
      infoStream.message(
          "IW", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) + " ms to write points");
    }

    t0 = System.nanoTime();
    vectorValuesConsumer.flush(state, sortMap);
    if (infoStream.isEnabled("IW")) {
      infoStream.message(
          "IW", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) + " ms to write vectors");
    }

    // it's possible all docs hit non-aborting exceptions...
    t0 = System.nanoTime();
    storedFieldsConsumer.finish(maxDoc);
    storedFieldsConsumer.flush(state, sortMap);
    if (infoStream.isEnabled("IW")) {
      infoStream.message(
          "IW",
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) + " ms to finish stored fields");
    }

    t0 = System.nanoTime();
    Map<String, TermsHashPerField> fieldsToFlush = new HashMap<>();
    for (PerField perField : fieldHash) {
      while (perField != null) {
        if (perField.invertState != null) {
          fieldsToFlush.put(perField.fieldInfo.name, perField.termsHashPerField);
        }
        perField = perField.next;
      }
    }

    try (NormsProducer norms =
        readState.fieldInfos.hasNorms()
            ? state.segmentInfo.getCodec().normsFormat().normsProducer(readState)
            : null) {
      NormsProducer normsMergeInstance = null;
      if (norms != null) {
        // Use the merge instance in order to reuse the same IndexInput for all terms
        normsMergeInstance = norms.getMergeInstance();
      }
      termsHash.flush(fieldsToFlush, state, sortMap, normsMergeInstance);
    }
    if (infoStream.isEnabled("IW")) {
      infoStream.message(
          "IW",
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0)
              + " ms to write postings and finish vectors");
    }

    // Important to save after asking consumer to flush so
    // consumer can alter the FieldInfo* if necessary.  EG,
    // FreqProxTermsWriter does this with
    // FieldInfo.storePayload.
    t0 = System.nanoTime();
    indexWriterConfig
        .getCodec()
        .fieldInfosFormat()
        .write(state.directory, state.segmentInfo, "", state.fieldInfos, IOContext.DEFAULT);
    if (infoStream.isEnabled("IW")) {
      infoStream.message(
          "IW", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) + " ms to write fieldInfos");
    }

    return sortMap;
  }

  /** Writes all buffered points. */
  private void writePoints(SegmentWriteState state, Sorter.DocMap sortMap) throws IOException {
    PointsWriter pointsWriter = null;
    try {
      for (int i = 0; i < fieldHash.length; i++) {
        PerField perField = fieldHash[i];
        while (perField != null) {
          if (perField.pointValuesWriter != null) {
            // We could have initialized pointValuesWriter, but failed to write even a single doc
            if (perField.fieldInfo.getPointDimensionCount() > 0) {
              if (pointsWriter == null) {
                // lazy init
                PointsFormat fmt = state.segmentInfo.getCodec().pointsFormat();
                if (fmt == null) {
                  throw new IllegalStateException(
                      "field=\""
                          + perField.fieldInfo.name
                          + "\" was indexed as points but codec does not support points");
                }
                pointsWriter = fmt.fieldsWriter(state);
              }
              perField.pointValuesWriter.flush(state, sortMap, pointsWriter);
            }
            perField.pointValuesWriter = null;
          }
          perField = perField.next;
        }
      }
      if (pointsWriter != null) {
        pointsWriter.finish();
        pointsWriter.close();
      }
    } catch (Throwable t) {
      IOUtils.closeWhileSuppressingExceptions(t, pointsWriter);
      throw t;
    }
  }

  /** Writes all buffered doc values (called from {@link #flush}). */
  private void writeDocValues(SegmentWriteState state, Sorter.DocMap sortMap) throws IOException {
    DocValuesConsumer dvConsumer = null;
    try {
      for (int i = 0; i < fieldHash.length; i++) {
        PerField perField = fieldHash[i];
        while (perField != null) {
          if (perField.docValuesWriter != null) {
            if (perField.fieldInfo.getDocValuesType() == DocValuesType.NONE) {
              // BUG
              throw new AssertionError(
                  "segment="
                      + state.segmentInfo
                      + ": field=\""
                      + perField.fieldInfo.name
                      + "\" has no docValues but wrote them");
            }
            if (dvConsumer == null) {
              // lazy init
              DocValuesFormat fmt = state.segmentInfo.getCodec().docValuesFormat();
              dvConsumer = fmt.fieldsConsumer(state);
            }
            perField.docValuesWriter.flush(state, sortMap, dvConsumer);
            perField.docValuesWriter = null;
          } else if (perField.fieldInfo != null
              && perField.fieldInfo.getDocValuesType() != DocValuesType.NONE) {
            // BUG
            throw new AssertionError(
                "segment="
                    + state.segmentInfo
                    + ": field=\""
                    + perField.fieldInfo.name
                    + "\" has docValues but did not write them");
          }
          perField = perField.next;
        }
      }

      // TODO: catch missing DV fields here?  else we have
      // null/"" depending on how docs landed in segments?
      // but we can't detect all cases, and we should leave
      // this behavior undefined. dv is not "schemaless": it's column-stride.
      if (dvConsumer != null) {
        dvConsumer.close();
      }
    } catch (Throwable t) {
      IOUtils.closeWhileSuppressingExceptions(t, dvConsumer);
      throw t;
    }

    if (state.fieldInfos.hasDocValues() == false) {
      if (dvConsumer != null) {
        // BUG
        throw new AssertionError(
            "segment=" + state.segmentInfo + ": fieldInfos has no docValues but wrote them");
      }
    } else if (dvConsumer == null) {
      // BUG
      throw new AssertionError(
          "segment=" + state.segmentInfo + ": fieldInfos has docValues but did not wrote them");
    }
  }

  private void writeNorms(SegmentWriteState state, Sorter.DocMap sortMap) throws IOException {
    NormsConsumer normsConsumer = null;
    try {
      if (state.fieldInfos.hasNorms()) {
        NormsFormat normsFormat = state.segmentInfo.getCodec().normsFormat();
        assert normsFormat != null;
        normsConsumer = normsFormat.normsConsumer(state);

        for (FieldInfo fi : state.fieldInfos) {
          PerField perField = getPerField(fi.name);
          assert perField != null;

          // we must check the final value of omitNorms for the fieldinfo: it could have
          // changed for this field since the first time we added it.
          if (fi.omitsNorms() == false && fi.getIndexOptions() != IndexOptions.NONE) {
            assert perField.norms != null : "field=" + fi.name;
            perField.norms.finish(state.segmentInfo.maxDoc());
            perField.norms.flush(state, sortMap, normsConsumer);
          }
        }
      }
      if (normsConsumer != null) {
        normsConsumer.close();
      }
    } catch (Throwable t) {
      IOUtils.closeWhileSuppressingExceptions(t, normsConsumer);
      throw t;
    }
  }

  @SuppressWarnings("try")
  void abort() throws IOException {
    // finalizer will e.g. close any open files in the term vectors writer:
    try (Closeable finalizer = termsHash::abort) {
      storedFieldsConsumer.abort();
      vectorValuesConsumer.abort();
    } finally {
      Arrays.fill(fieldHash, null);
    }
  }

  private void rehash() {
    int newHashSize = (fieldHash.length * 2);
    assert newHashSize > fieldHash.length;

    PerField[] newHashArray = new PerField[newHashSize];

    // Rehash
    int newHashMask = newHashSize - 1;
    for (int j = 0; j < fieldHash.length; j++) {
      PerField fp0 = fieldHash[j];
      while (fp0 != null) {
        final int hashPos2 = fp0.fieldName.hashCode() & newHashMask;
        PerField nextFP0 = fp0.next;
        fp0.next = newHashArray[hashPos2];
        newHashArray[hashPos2] = fp0;
        fp0 = nextFP0;
      }
    }

    fieldHash = newHashArray;
    hashMask = newHashMask;
  }

  /** Calls StoredFieldsWriter.startDocument, aborting the segment if it hits any exception. */
  private void startStoredFields(int docID) throws IOException {
    try {
      storedFieldsConsumer.startDocument(docID);
    } catch (Throwable th) {
      onAbortingException(th);
      throw th;
    }
  }

  /** Calls StoredFieldsWriter.finishDocument, aborting the segment if it hits any exception. */
  private void finishStoredFields() throws IOException {
    try {
      storedFieldsConsumer.finishDocument();
    } catch (Throwable th) {
      onAbortingException(th);
      throw th;
    }
  }

  void processDocument(
      int docID, Iterable<? extends IndexableField> document, boolean lastDocInBlock)
      throws IOException {
    // number of unique fields by name which need to be init in segment or full validation
    int fieldsNeedInitOrValidate = 0;
    int indexedFieldCount = 0; // number of unique fields indexed with postings
    long fieldGen = nextFieldGen++;
    int docFieldIdx = 0;

    // NOTE: we need two passes here, in case there are
    // multi-valued fields, because we must process all
    // instances of a given field at once, since the
    // analyzer is free to reuse TokenStream across fields
    // (i.e., we cannot have more than one TokenStream
    // running "at once"):
    termsHash.startDocument();
    startStoredFields(docID);
    try {
      // Handle the parent field first (before document fields). Its schema was already
      // set up in the constructor, so we only need to set the docID and trigger
      // initializeFieldInfo on the first encounter in this segment.
      if (parentPf != null && lastDocInBlock) {
        parentPf.schema.resetJustDocId(docID);
        if (parentPf.fieldInfo == null) {
          fields[fieldsNeedInitOrValidate++] = parentPf;
        }
      }

      // 1st pass over doc fields – verify that doc schema matches the index schema
      // build schema for each unique doc field
      for (IndexableField field : document) {
        final String fieldName = field.name();
        final IndexableFieldType fieldType = field.fieldType();
        PerField pf = getOrAddPerField(fieldName);
        if (pf == parentPf) {
          throw new IllegalArgumentException(
              "\"" + fieldName + "\" is a reserved field and should not be added to any document");
        }
        if (pf.fieldGen != fieldGen) { // first time we see this field in this document
          pf.fieldGen = fieldGen;
          pf.reset(docID, fieldType);
          if (pf.validatedFrozenFieldType == null) {
            fields[fieldsNeedInitOrValidate++] = pf;
          }
        } else if (pf.multiValueForcesDeoptimize(fieldType)) {
          // Multi-valued field with a different field type than the cached frozen type.
          // Drop the validated frozen field type to force the validation path.
          pf.validatedFrozenFieldType = null;
          fields[fieldsNeedInitOrValidate++] = pf;
        }
        if (docFieldIdx >= docFields.length) oversizeDocFields();
        docFields[docFieldIdx++] = pf;
        if (pf.validatedFrozenFieldType == null) {
          updateDocFieldSchema(fieldName, pf.schema, fieldType);
        }
      }

      if (fieldsNeedInitOrValidate > 0) {
        initAndValidateFields(fieldsNeedInitOrValidate);
      }

      // 2nd pass – index parent field first, then document fields
      if (parentPf != null && lastDocInBlock) {
        // parentField is currently a NumericDocValuesField so processField always returns false
        // here, but we check defensively in case the parent field representation changes.
        if (processField(docID, parentField, parentPf)) {
          fields[indexedFieldCount] = parentPf;
          indexedFieldCount++;
        }
      }
      // 2nd pass – document fields
      docFieldIdx = 0;
      for (IndexableField field : document) {
        if (processField(docID, field, docFields[docFieldIdx])) {
          fields[indexedFieldCount] = docFields[docFieldIdx];
          indexedFieldCount++;
        }
        docFieldIdx++;
      }
    } finally {
      if (hasHitAbortingException == false) {
        try {
          // Finish each indexed field name seen in the document:
          for (int i = 0; i < indexedFieldCount; i++) {
            fields[i].finish(docID);
          }
        } finally {
          finishStoredFields();
        }
        // TODO: for broken docs, optimize termsHash.finishDocument
        try {
          termsHash.finishDocument(docID);
        } catch (Throwable th) {
          // Must abort, on the possibility that on-disk term
          // vectors are now corrupt:
          abortingExceptionConsumer.accept(th);
          throw th;
        }
      }
    }
  }

  private void initAndValidateFields(int fieldCount) throws IOException {
    // For each field, if it's the first time we see this field in this segment,
    // initialize its FieldInfo.
    // If we have already seen this field, verify that its schema
    // within the current doc matches its schema in the index.
    for (int i = 0; i < fieldCount; i++) {
      PerField pf = fields[i];
      if (pf.fieldInfo == null) {
        initializeFieldInfo(pf);
      } else {
        pf.schema.assertSameSchema(pf.fieldInfo);
      }
      pf.trySetValidatedFrozenFieldType();
    }
  }

  private void oversizeDocFields() {
    PerField[] newDocFields =
        new PerField
            [ArrayUtil.oversize(docFields.length + 1, RamUsageEstimator.NUM_BYTES_OBJECT_REF)];
    System.arraycopy(docFields, 0, newDocFields, 0, docFields.length);
    docFields = newDocFields;
  }

  /**
   * Process a column-oriented batch of documents. Iterates the batch's columns, validates each
   * column's field type, and feeds values to the appropriate DocValuesWriter.
   *
   * @param baseDocID the segment-level doc ID for the first document in the batch (batch-local doc
   *     0 maps to this value)
   * @param columnBatch the column-oriented batch
   */
  void processBatch(int baseDocID, ColumnBatch columnBatch) throws IOException {
    final int numDocs = columnBatch.numDocs();
    boolean hasRowColumns = false;
    long batchGen = nextFieldGen++;

    // First pass: validate all columns and accumulate each field's schema. A batch may carry more
    // than one column for a field name to combine distinct features (see featureMask).
    int columnIdx = 0;
    int uniqueFieldCount = 0;
    for (Column column : columnBatch.columns()) {
      final String fieldName = column.name();
      final IndexableFieldType fieldType = column.fieldType();

      ColumnValidation.validateColumnHasIndexingFeature(fieldName, fieldType);

      switch (column) {
        case BinaryColumn bc -> ColumnValidation.validateBinaryColumn(bc, fieldType);
        case LongColumn lc -> ColumnValidation.validateLongColumn(lc, fieldType);
        case DictionaryColumn dc -> ColumnValidation.validateDictionaryColumn(dc, fieldType);
        case VectorColumn<?> vc -> ColumnValidation.validateVectorColumn(vc, fieldType);
        case TokenStreamColumn tsc -> ColumnValidation.validateTokenStreamColumn(tsc, fieldType);
        default ->
            throw new IllegalArgumentException(
                "Unknown column type: " + column.getClass().getName());
      }

      if (fieldType.stored() || fieldType.indexOptions() != IndexOptions.NONE) {
        hasRowColumns = true;
      }

      PerField pf = getOrAddPerField(fieldName);
      if (pf == parentPf) {
        throw new IllegalArgumentException(
            "\"" + fieldName + "\" is a reserved field and should not be added to any document");
      }
      if (columnIdx >= docFields.length) {
        oversizeDocFields();
      }
      docFields[columnIdx++] = pf;

      int columnFeatures = ColumnValidation.featureMask(fieldType);
      if (pf.fieldGen != batchGen) {
        // First column for this field name in this batch: start a fresh schema and feature set, and
        // collect the field once so its FieldInfo is initialized/validated after the loop.
        pf.fieldGen = batchGen;
        pf.columnFeatures = (byte) columnFeatures;
        pf.schema.reset(baseDocID);
        fields[uniqueFieldCount++] = pf;
      } else {
        // Each indexing feature must come from a single column for a given field name.
        int overlap = pf.columnFeatures & columnFeatures;
        if (overlap != 0) {
          throw new IllegalArgumentException(
              "ColumnBatch has multiple columns for field \""
                  + fieldName
                  + "\" claiming the same indexing feature "
                  + ColumnValidation.featureNames(overlap)
                  + "; each feature may appear in at most one column.");
        }
        pf.columnFeatures |= (byte) columnFeatures;
      }

      updateDocFieldSchema(fieldName, pf.schema, fieldType);
    }

    // Initialize field infos / validate schemas once per unique field name in the batch.
    if (uniqueFieldCount > 0) {
      initAndValidateFields(uniqueFieldCount);
    }

    if (parentPf != null) {
      processParentFieldForColumnBatch(baseDocID, numDocs);
    }

    // Row-oriented pass: stored fields and term inversion only. Uses fresh tuple cursors.
    if (hasRowColumns) {
      processRowColumns(baseDocID, numDocs, columnBatch.columns());
    }

    // Column-oriented pass: doc values, points, and vectors. Each column is asked for a fresh
    // cursor.
    int colOrientedIdx = 0;
    for (Column column : columnBatch.columns()) {
      final IndexableFieldType fieldType = column.fieldType();
      if (fieldType.docValuesType() == DocValuesType.NONE
          && fieldType.pointDimensionCount() == 0
          && fieldType.vectorDimension() == 0) {
        colOrientedIdx++;
        continue; // no column-oriented features
      }
      PerField pf = docFields[colOrientedIdx++];

      switch (column) {
        case LongColumn longCol -> processLongColumn(baseDocID, numDocs, longCol, pf, fieldType);
        case BinaryColumn binaryCol ->
            processBinaryColumn(baseDocID, numDocs, binaryCol, pf, fieldType);
        case DictionaryColumn dictCol ->
            processDictionaryColumn(baseDocID, numDocs, dictCol, pf, fieldType);
        case VectorColumn<?> vectorCol ->
            processVectorColumn(baseDocID, numDocs, vectorCol, pf, fieldType);
        default ->
            throw new IllegalArgumentException(
                "Unknown column type: " + column.getClass().getName());
      }
    }
  }

  private void processParentFieldForColumnBatch(int baseDocID, int numDocs) throws IOException {
    if (parentPf.fieldInfo == null) {
      initializeFieldInfo(parentPf);
      parentPf.trySetValidatedFrozenFieldType();
    }
    // Index the parent field for every document (each batch doc is an individual document,
    // not part of a block, so every doc is its own parent).
    final NumericDocValuesWriter parentWriter = (NumericDocValuesWriter) parentPf.docValuesWriter;
    parentWriter.addRepeatValues(baseDocID, parentField.numericValue().longValue(), numDocs);
  }

  /**
   * Processes row-oriented features (stored fields and term inversion) for columns that have stored
   * or indexed fields. The outer loop iterates every batch-local doc-id in {@code [0, numDocs)} for
   * row-eligible columns. Per-doc framing for stored fields and term inversion is gated on whether
   * the batch actually has any stored / indexed columns: {@code hasStored} gates {@code
   * startStoredFields}/{@code finishStoredFields} (parallel to {@code hasInverted} gating {@code
   * termsHash}), so an indexed-only batch never forces the segment's {@code StoredFieldsWriter}
   * into existence. {@link StoredFieldsConsumer#startDocument(int)} retroactively fills empty
   * frames for skipped doc-ids when a later doc actually writes a stored field, preserving doc
   * alignment across the {@code addDocument}/{@code addBatch} boundary. Doc values and points are
   * handled separately in the column-oriented pass.
   */
  private void processRowColumns(int baseDocID, int numDocs, Iterable<Column> columns)
      throws IOException {
    // Collect row-oriented columns. PerFields are sourced from processBatch's validation-pass
    // cache in docFields[] (indexed by original column position); rowPfIndices[] stores the
    // original index for each row-mode column so the inner loop can look up via
    // docFields[rowPfIndices[i]].
    int numRowCols = 0;
    ColumnFieldAdapter[] adapters = new ColumnFieldAdapter[4];
    int[] heads = new int[4];
    int[] rowPfIndices = new int[4];
    boolean hasInverted = false;
    boolean hasStored = false;

    int originalIdx = 0;
    for (Column column : columns) {
      IndexableFieldType fieldType = column.fieldType();
      if (fieldType.stored() == false && fieldType.indexOptions() == IndexOptions.NONE) {
        originalIdx++;
        continue;
      }
      PerField columnPf = docFields[originalIdx];
      if (invertsByColumn(column, fieldType, columnPf)) {
        invertColumn(baseDocID, numDocs, column, columnPf);
        originalIdx++;
        continue;
      }
      if (numRowCols >= adapters.length) {
        adapters = ArrayUtil.grow(adapters, numRowCols + 1);
        heads = ArrayUtil.grow(heads, numRowCols + 1);
        rowPfIndices = ArrayUtil.grow(rowPfIndices, numRowCols + 1);
      }
      ColumnFieldAdapter adapter = ColumnFieldAdapter.create(column);
      adapters[numRowCols] = adapter;
      rowPfIndices[numRowCols] = originalIdx;
      heads[numRowCols] = adapter.nextDoc();
      if (fieldType.indexOptions() != IndexOptions.NONE) {
        hasInverted = true;
      }
      if (fieldType.stored()) {
        hasStored = true;
      }
      numRowCols++;
      originalIdx++;
    }
    if (numRowCols == 0) {
      return; // every indexed column was inverted column by column
    }

    // Row-dense outer loop: frame every doc in [0, numDocs). Column cursors stay sparse, but the
    // per-doc framing is fixed so stored fields and termsHash stay aligned with the reserved doc
    // ids even for docs that have no row-oriented values.
    for (int batchDocID = 0; batchDocID < numDocs; batchDocID++) {
      int segDocID = baseDocID + batchDocID;
      long fieldGen = nextFieldGen++;
      int indexedFieldCount = 0;

      if (hasInverted) {
        termsHash.startDocument();
      }
      if (hasStored) {
        startStoredFields(segDocID);
      }
      try {
        for (int i = 0; i < numRowCols; i++) {
          int head = heads[i];
          if (head < batchDocID) {
            throw new IllegalArgumentException(
                "Row column \""
                    + adapters[i].name()
                    + "\" returned out-of-order batch doc-id "
                    + head);
          }
          while (head == batchDocID) {
            PerField pf = docFields[rowPfIndices[i]];
            if (pf.fieldGen != fieldGen) {
              pf.fieldGen = fieldGen;
              pf.reset(segDocID, adapters[i].fieldType());
            }
            if (invertAndStore(segDocID, adapters[i], pf)) {
              fields[indexedFieldCount] = pf;
              indexedFieldCount++;
            }
            head = adapters[i].nextDoc();
          }
          heads[i] = head;
        }
      } finally {
        if (hasHitAbortingException == false) {
          try {
            for (int i = 0; i < indexedFieldCount; i++) {
              fields[i].finish(segDocID);
            }
          } finally {
            if (hasStored) {
              finishStoredFields();
            }
          }
          if (hasInverted) {
            try {
              termsHash.finishDocument(segDocID);
            } catch (Throwable th) {
              abortingExceptionConsumer.accept(th);
              throw th;
            }
          }
        }
      }
    }

    // Any remaining cursor head after the outer loop is a doc-id >= numDocs.
    for (int i = 0; i < numRowCols; i++) {
      if (heads[i] != DocIdSetIterator.NO_MORE_DOCS) {
        throw new IllegalArgumentException(
            "Row column \""
                + adapters[i].name()
                + "\" returned batch doc-id "
                + heads[i]
                + " which is out of range [0, "
                + numDocs
                + ")");
      }
    }
  }

  /**
   * Whether {@code column} is inverted column by column ({@link #invertColumn}) instead of in the
   * row-oriented pass: an untokenized, DOCS-only field without norms, stored values or term
   * vectors, given as a {@link DictionaryColumn} or a {@link BinaryColumn}. Such a field needs no
   * per-document state (no norms, no positions, no term vectors), so its postings can be fed
   * directly.
   */
  private static boolean invertsByColumn(Column column, IndexableFieldType fieldType, PerField pf) {
    final boolean termsOrAnalyzedDictionary =
        fieldType.tokenized()
            ? column instanceof DictionaryColumn && pf.analyzer != null
            : column instanceof DictionaryColumn || column instanceof BinaryColumn;
    return termsOrAnalyzedDictionary
        && fieldType.indexOptions() == IndexOptions.DOCS
        && fieldType.omitNorms()
        && fieldType.stored() == false
        && fieldType.storeTermVectors() == false
        && pf.fieldInfo.omitsNorms()
        && pf.fieldInfo.hasTermVectors() == false
        && pf.fieldInfo.isTermDocField() == false;
  }

  /**
   * Inverts one column straight into its field's postings. A {@link DictionaryColumn} hashes (or,
   * when tokenized, analyzes) each dictionary entry at most once per batch, and records every later
   * occurrence by term ID; a {@link BinaryColumn} records each value. Postings are identical to the
   * row-oriented pass's.
   */
  private void invertColumn(int baseDocID, int numDocs, Column column, PerField pf)
      throws IOException {
    pf.invertState.reset();
    pf.invertState.setAttributeSource(null);
    pf.termsHashPerField.startColumn();
    if (column instanceof DictionaryColumn dictCol) {
      invertDictionary(baseDocID, numDocs, dictCol, pf);
    } else {
      invertBinary(baseDocID, numDocs, (BinaryColumn) column, pf);
    }
  }

  private void invertDictionary(int baseDocID, int numDocs, DictionaryColumn column, PerField pf)
      throws IOException {
    final List<BytesRef> dict = column.dictionary();
    final boolean analyzed = column.fieldType().tokenized();
    final FreqProxTermsWriterPerField postings = (FreqProxTermsWriterPerField) pf.termsHashPerField;
    postings.startDictionary(dict, analyzed);
    final OrdinalsTupleCursor cursor = column.tuples();
    int prev = 0;
    int batchDocID;
    while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
      prev = checkColumnDoc(column, batchDocID, prev, numDocs);
      final int ord = cursor.ordValue();
      if (ord < 0 || ord >= dict.size()) {
        throw new IllegalArgumentException(
            "DictionaryColumn \"" + column.name() + "\" returned out-of-range ordinal " + ord);
      }
      final int docID = baseDocID + batchDocID;
      if (analyzed) {
        final int[] tokens = postings.tokenTermIDs(ord);
        if (tokens == null) {
          postings.setTokenTermIDs(ord, analyzeEntry(pf, dict.get(ord), docID));
        } else {
          for (int termID : tokens) {
            addKnownTerm(pf, termID, docID);
          }
        }
      } else {
        addOrd(pf, postings, ord, docID);
      }
    }
  }

  private void invertBinary(int baseDocID, int numDocs, BinaryColumn column, PerField pf)
      throws IOException {
    final ObjectTupleCursor<BytesRef> cursor = column.tuples();
    int prev = 0;
    int batchDocID;
    while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
      prev = checkColumnDoc(column, batchDocID, prev, numDocs);
      final BytesRef value = cursor.value();
      if (value == null) {
        throw new IllegalArgumentException(
            "BinaryColumn \"" + column.name() + "\" returned a null value");
      }
      addTerm(pf, value, baseDocID + batchDocID);
    }
  }

  /**
   * Adds {@code term} to {@code pf}'s postings for {@code docID} and returns its term ID. Like the
   * row-oriented pass, only a failure while writing into the terms hash aborts the writer: an
   * immense term is rejected with an {@link IllegalArgumentException}, and errors from column
   * cursors or the analyzer just fail the batch.
   */
  private int addTerm(PerField pf, BytesRef term, int docID) throws IOException {
    try {
      return pf.termsHashPerField.addAndGetTermID(term, docID);
    } catch (MaxBytesLengthExceededException e) {
      throw immenseTerm(pf, e);
    } catch (Throwable th) {
      onAbortingException(th);
      throw th;
    }
  }

  /**
   * Records keyword dictionary entry {@code ord} for {@code docID} through the field's ord map;
   * handles failures like {@link #addTerm}.
   */
  private void addOrd(PerField pf, FreqProxTermsWriterPerField postings, int ord, int docID)
      throws IOException {
    try {
      postings.addByOrd(ord, docID);
    } catch (MaxBytesLengthExceededException e) {
      throw immenseTerm(pf, e);
    } catch (Throwable th) {
      onAbortingException(th);
      throw th;
    }
  }

  private static IllegalArgumentException immenseTerm(
      PerField pf, MaxBytesLengthExceededException e) {
    return new IllegalArgumentException(
        "Document contains at least one immense term in field=\""
            + pf.fieldInfo.name
            + "\" (whose UTF8 encoding is longer than the max length "
            + IndexWriter.MAX_TERM_LENGTH
            + ")",
        e);
  }

  /**
   * Records a term ID returned by {@link #addTerm} for {@code docID}; a failure aborts the writer.
   */
  private void addKnownTerm(PerField pf, int termID, int docID) throws IOException {
    try {
      pf.termsHashPerField.addByTermID(termID, docID);
    } catch (Throwable th) {
      onAbortingException(th);
      throw th;
    }
  }

  /**
   * Analyzes one dictionary entry of a DOCS-only field, records its tokens for {@code docID} and
   * returns their term IDs, so other documents with the same entry reuse them without analysis.
   * Applies the row-oriented pass's token checks that matter without positions or offsets.
   */
  private int[] analyzeEntry(PerField pf, BytesRef value, int docID) throws IOException {
    final IntArrayList termIDs = new IntArrayList();
    try (TokenStream stream = pf.analyzer.tokenStream(pf.fieldInfo.name, value.utf8ToString())) {
      final TermToBytesRefAttribute termAtt = stream.getAttribute(TermToBytesRefAttribute.class);
      final TermFrequencyAttribute freqAtt = stream.addAttribute(TermFrequencyAttribute.class);
      final PositionIncrementAttribute posIncrAtt =
          stream.addAttribute(PositionIncrementAttribute.class);
      stream.reset();
      boolean first = true;
      while (stream.incrementToken()) {
        final int posIncr = posIncrAtt.getPositionIncrement();
        if (posIncr < 0 || (first && posIncr == 0)) {
          throw new IllegalArgumentException(
              "invalid position increment " + posIncr + " for field '" + pf.fieldInfo.name + "'");
        }
        if (freqAtt.getTermFrequency() != 1) {
          throw new IllegalStateException(
              "field \""
                  + pf.fieldInfo.name
                  + "\": must index term freq while using custom TermFrequencyAttribute");
        }
        first = false;
        termIDs.add(addTerm(pf, termAtt.getBytesRef(), docID));
      }
      stream.end();
    }
    return termIDs.toArray();
  }

  private static int checkColumnDoc(Column column, int batchDocID, int prev, int numDocs) {
    ColumnValidation.checkDocID(column, batchDocID, numDocs);
    if (batchDocID < prev) {
      throw new IllegalArgumentException(
          "Column \"" + column.name() + "\" returned out-of-order batch doc-id " + batchDocID);
    }
    return batchDocID;
  }

  private static void processLongColumn(
      int baseDocID, int numDocs, LongColumn column, PerField pf, IndexableFieldType fieldType)
      throws IOException {
    final DocValuesType dvType = fieldType.docValuesType();
    final boolean hasPoints = fieldType.pointDimensionCount() != 0;

    // Dense fast path: bulk-feed DV and/or points from a values cursor.
    if (column.density() == Column.Density.DENSE) {
      processDenseLongColumn(baseDocID, numDocs, column, pf, dvType, hasPoints);
      return;
    }

    // Sparse, DV-only: per-doc tuple-cursor path.
    if (hasPoints == false) {
      LongTupleCursor cursor = column.tuples();
      switch (dvType) {
        case NUMERIC -> {
          NumericDocValuesWriter writer = (NumericDocValuesWriter) pf.docValuesWriter;
          int batchDocID;
          while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
            ColumnValidation.checkDocID(column, batchDocID, numDocs);
            writer.addValue(baseDocID + batchDocID, cursor.longValue());
          }
        }
        case SORTED_NUMERIC -> {
          SortedNumericDocValuesWriter writer = (SortedNumericDocValuesWriter) pf.docValuesWriter;
          int batchDocID;
          while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
            ColumnValidation.checkDocID(column, batchDocID, numDocs);
            writer.addValue(baseDocID + batchDocID, cursor.longValue());
          }
        }
        // $CASES-OMITTED$
        default ->
            throw new IllegalArgumentException(
                "LongColumn \"" + column.name() + "\" has incompatible docValuesType: " + dvType);
      }
      return;
    }

    // Sparse, with points (+ optional numeric DV). Per-doc tuple cursor.
    final LongColumn.NumericKind kind = column.numericKind();
    final int byteWidth =
        (kind == LongColumn.NumericKind.INT || kind == LongColumn.NumericKind.FLOAT)
            ? Integer.BYTES
            : Long.BYTES;
    final byte[] pointScratch = new byte[byteWidth];
    final BytesRef pointBytesRef = new BytesRef(pointScratch);
    final PointValuesWriter pointWriter = pf.pointValuesWriter;
    final LongTupleCursor cursor = column.tuples();

    switch (dvType) {
      case NONE -> {
        int batchDocID;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          encodeSortablePointBytes(cursor.longValue(), kind, pointScratch);
          pointWriter.addPackedValue(baseDocID + batchDocID, pointBytesRef);
        }
      }
      case NUMERIC -> {
        NumericDocValuesWriter dvWriter = (NumericDocValuesWriter) pf.docValuesWriter;
        int batchDocID;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          int segDocID = baseDocID + batchDocID;
          long raw = cursor.longValue();
          dvWriter.addValue(segDocID, raw);
          encodeSortablePointBytes(raw, kind, pointScratch);
          pointWriter.addPackedValue(segDocID, pointBytesRef);
        }
      }
      case SORTED_NUMERIC -> {
        SortedNumericDocValuesWriter dvWriter = (SortedNumericDocValuesWriter) pf.docValuesWriter;
        int batchDocID;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          int segDocID = baseDocID + batchDocID;
          long raw = cursor.longValue();
          dvWriter.addValue(segDocID, raw);
          encodeSortablePointBytes(raw, kind, pointScratch);
          pointWriter.addPackedValue(segDocID, pointBytesRef);
        }
      }
      // $CASES-OMITTED$
      default ->
          throw new IllegalArgumentException(
              "LongColumn \"" + column.name() + "\" has incompatible docValuesType: " + dvType);
    }
  }

  private static void encodeSortablePointBytes(
      long raw, LongColumn.NumericKind kind, byte[] scratch) {
    switch (kind) {
      case INT, FLOAT -> NumericUtils.intToSortableBytes((int) raw, scratch, 0);
      case LONG, DOUBLE -> NumericUtils.longToSortableBytes(raw, scratch, 0);
    }
  }

  /**
   * Bulk-feeds DV and/or points from a {@link LongValuesCursor} for a DENSE {@link LongColumn}.
   * Handles every {DV, points} combination; each consumer takes its own fresh cursor.
   *
   * <p>Process the DV pass first: it does minimal transformation on the backing values, so the
   * cursor's source array stays warm in cache for the heavier points pass that follows.
   */
  private static void processDenseLongColumn(
      int baseDocID,
      int numDocs,
      LongColumn column,
      PerField pf,
      DocValuesType dvType,
      boolean hasPoints)
      throws IOException {
    if (dvType != DocValuesType.NONE) {
      LongValuesCursor dvCursor = column.values();
      ColumnValidation.checkDenseCount(column, dvCursor.size(), numDocs);
      switch (dvType) {
        case NUMERIC -> {
          NumericDocValuesWriter writer = (NumericDocValuesWriter) pf.docValuesWriter;
          writer.addDenseValues(baseDocID, dvCursor);
        }
        case SORTED_NUMERIC -> {
          SortedNumericDocValuesWriter writer = (SortedNumericDocValuesWriter) pf.docValuesWriter;
          writer.addDenseValues(baseDocID, dvCursor);
        }
        // $CASES-OMITTED$
        default ->
            throw new IllegalArgumentException(
                "LongColumn \"" + column.name() + "\" has incompatible docValuesType: " + dvType);
      }
    }
    if (hasPoints) {
      LongValuesCursor pointsCursor = column.values();
      ColumnValidation.checkDenseCount(column, pointsCursor.size(), numDocs);
      final LongColumn.NumericKind kind = column.numericKind();
      if (kind == LongColumn.NumericKind.INT || kind == LongColumn.NumericKind.FLOAT) {
        pf.pointValuesWriter.addDense1DIntValues(baseDocID, pointsCursor);
      } else {
        pf.pointValuesWriter.addDense1DLongValues(baseDocID, pointsCursor);
      }
    }
  }

  private static void processBinaryColumn(
      int baseDocID, int numDocs, BinaryColumn column, PerField pf, IndexableFieldType fieldType)
      throws IOException {
    final DocValuesType dvType = fieldType.docValuesType();
    final boolean hasPoints = fieldType.pointDimensionCount() != 0;

    if (column.density() == Column.Density.DENSE) {
      processDenseBinaryColumn(baseDocID, numDocs, column, pf, dvType, hasPoints);
      return;
    }

    final PointValuesWriter pointWriter = hasPoints ? pf.pointValuesWriter : null;
    final ObjectTupleCursor<BytesRef> cursor = column.tuples();

    if (dvType == DocValuesType.NONE) {
      // Points only: bytes are passed through unchanged (caller is responsible for producing
      // sort-encoded bytes of the correct total length).
      int batchDocID;
      while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
        ColumnValidation.checkDocID(column, batchDocID, numDocs);
        pointWriter.addPackedValue(baseDocID + batchDocID, cursor.value());
      }
      return;
    }

    switch (dvType) {
      case BINARY -> {
        BinaryDocValuesWriter writer = (BinaryDocValuesWriter) pf.docValuesWriter;
        int batchDocID;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          int segDocID = baseDocID + batchDocID;
          BytesRef value = cursor.value();
          writer.addValue(segDocID, value);
          if (hasPoints) {
            pointWriter.addPackedValue(segDocID, value);
          }
        }
      }
      case SORTED -> {
        SortedDocValuesWriter writer = (SortedDocValuesWriter) pf.docValuesWriter;
        int batchDocID;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          int segDocID = baseDocID + batchDocID;
          BytesRef value = cursor.value();
          writer.addValue(segDocID, value);
          if (hasPoints) {
            pointWriter.addPackedValue(segDocID, value);
          }
        }
      }
      case SORTED_SET -> {
        SortedSetDocValuesWriter writer = (SortedSetDocValuesWriter) pf.docValuesWriter;
        int batchDocID;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          int segDocID = baseDocID + batchDocID;
          BytesRef value = cursor.value();
          writer.addValue(segDocID, value);
          if (hasPoints) {
            pointWriter.addPackedValue(segDocID, value);
          }
        }
      }
      // $CASES-OMITTED$
      default ->
          throw new IllegalArgumentException(
              "BinaryColumn \"" + column.name() + "\" has incompatible docValuesType: " + dvType);
    }
  }

  private static void processDenseBinaryColumn(
      int baseDocID,
      int numDocs,
      BinaryColumn column,
      PerField pf,
      DocValuesType dvType,
      boolean hasPoints)
      throws IOException {
    // DV pass first: dense values cursor
    if (dvType != DocValuesType.NONE) {
      BytesRefValuesCursor dvCursor = column.values();
      ColumnValidation.checkDenseCount(column, dvCursor.size(), numDocs);
      switch (dvType) {
        case BINARY -> {
          BinaryDocValuesWriter writer = (BinaryDocValuesWriter) pf.docValuesWriter;
          for (int i = 0; i < dvCursor.size(); i++) {
            writer.addValue(baseDocID + i, dvCursor.nextValue());
          }
        }
        case SORTED -> {
          SortedDocValuesWriter writer = (SortedDocValuesWriter) pf.docValuesWriter;
          for (int i = 0; i < dvCursor.size(); i++) {
            writer.addValue(baseDocID + i, dvCursor.nextValue());
          }
        }
        case SORTED_SET -> {
          SortedSetDocValuesWriter writer = (SortedSetDocValuesWriter) pf.docValuesWriter;
          for (int i = 0; i < dvCursor.size(); i++) {
            writer.addValue(baseDocID + i, dvCursor.nextValue());
          }
        }
        // $CASES-OMITTED$
        default ->
            throw new IllegalArgumentException(
                "BinaryColumn \"" + column.name() + "\" has incompatible docValuesType: " + dvType);
      }
    }
    if (hasPoints) {
      // Points pass: fresh dense values cursor → bulk ND points add.
      BytesRefValuesCursor pc = column.values();
      ColumnValidation.checkDenseCount(column, pc.size(), numDocs);
      pf.pointValuesWriter.addDenseNDValues(baseDocID, pc);
    }
  }

  private static void processDictionaryColumn(
      int baseDocID,
      int numDocs,
      DictionaryColumn column,
      PerField pf,
      IndexableFieldType fieldType)
      throws IOException {
    final DocValuesType dvType = fieldType.docValuesType();
    final List<BytesRef> dict = column.dictionary();

    switch (dvType) {
      case SORTED -> {
        SortedDocValuesWriter writer = (SortedDocValuesWriter) pf.docValuesWriter;
        if (column.density() == Column.Density.DENSE) {
          OrdinalsCursor cursor = column.values();
          ColumnValidation.checkDenseCount(column, cursor.size(), numDocs);
          writer.addDenseOrdinalValues(baseDocID, dict, cursor);
        } else {
          writer.addOrdinalTuples(baseDocID, dict, column.tuples());
        }
      }
      case SORTED_SET -> {
        SortedSetDocValuesWriter writer = (SortedSetDocValuesWriter) pf.docValuesWriter;
        OrdinalsTupleCursor cursor = column.tuples();
        writer.addOrdinalTuples(baseDocID, dict, cursor);
      }
      // $CASES-OMITTED$
      default ->
          throw new IllegalArgumentException(
              "DictionaryColumn \""
                  + column.name()
                  + "\" has incompatible docValuesType: "
                  + dvType);
    }
  }

  @SuppressWarnings("unchecked")
  private static void processVectorColumn(
      int baseDocID, int numDocs, VectorColumn<?> column, PerField pf, IndexableFieldType fieldType)
      throws IOException {
    // Dense fast path: hand the writer a values cursor for the whole batch.
    if (column.density() == Column.Density.DENSE) {
      processDenseVectorColumn(baseDocID, numDocs, column, pf, fieldType);
      return;
    }

    final VectorEncoding encoding = fieldType.vectorEncoding();
    final int dimension = fieldType.vectorDimension();
    final VectorSimilarityFunction similarityFunction = fieldType.vectorSimilarityFunction();
    final ObjectTupleCursor<?> cursor = column.tuples();
    int prevBatchDocID = -1;
    int batchDocID;
    switch (encoding) {
      case BYTE -> {
        KnnFieldVectorsWriter<byte[]> writer =
            (KnnFieldVectorsWriter<byte[]>) pf.knnFieldVectorsWriter;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          ColumnValidation.checkVectorDocIDStrictlyIncreasing(column, batchDocID, prevBatchDocID);
          byte[] vec = (byte[]) cursor.value();
          ColumnValidation.checkVectorDimension(column, vec.length, dimension, batchDocID);
          ColumnValidation.checkByteVectorValue(column, vec, similarityFunction, batchDocID);
          writer.addValue(baseDocID + batchDocID, vec);
          prevBatchDocID = batchDocID;
        }
      }
      case FLOAT16 -> {
        KnnFieldVectorsWriter<short[]> writer =
            (KnnFieldVectorsWriter<short[]>) pf.knnFieldVectorsWriter;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          ColumnValidation.checkVectorDocIDStrictlyIncreasing(column, batchDocID, prevBatchDocID);
          short[] vec = (short[]) cursor.value();
          ColumnValidation.checkVectorDimension(column, vec.length, dimension, batchDocID);
          ColumnValidation.checkFloat16VectorValue(column, vec, similarityFunction, batchDocID);
          writer.addValue(baseDocID + batchDocID, vec);
          prevBatchDocID = batchDocID;
        }
      }
      case FLOAT32 -> {
        KnnFieldVectorsWriter<float[]> writer =
            (KnnFieldVectorsWriter<float[]>) pf.knnFieldVectorsWriter;
        while ((batchDocID = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          ColumnValidation.checkDocID(column, batchDocID, numDocs);
          ColumnValidation.checkVectorDocIDStrictlyIncreasing(column, batchDocID, prevBatchDocID);
          float[] vec = (float[]) cursor.value();
          ColumnValidation.checkVectorDimension(column, vec.length, dimension, batchDocID);
          ColumnValidation.checkFloatVectorValue(column, vec, similarityFunction, batchDocID);
          writer.addValue(baseDocID + batchDocID, vec);
          prevBatchDocID = batchDocID;
        }
      }
    }
  }

  /**
   * Feeds a DENSE {@link VectorColumn} to the field's vectors writer through a single {@link
   * KnnFieldVectorsWriter#addDenseValues} call. The count and dimension are checked once per batch;
   * the per-value checks run as the writer consumes vectors from the cursor, through {@link
   * ValidatingVectorValuesCursor}.
   */
  @SuppressWarnings("unchecked")
  private static void processDenseVectorColumn(
      int baseDocID, int numDocs, VectorColumn<?> column, PerField pf, IndexableFieldType fieldType)
      throws IOException {
    final VectorValuesCursor<?> cursor = column.values();
    ColumnValidation.checkDenseCount(column, cursor.size(), numDocs);
    ColumnValidation.checkVectorCursorDimension(
        column, cursor.dimension(), fieldType.vectorDimension());
    final VectorSimilarityFunction similarityFunction = fieldType.vectorSimilarityFunction();
    final ValidatingVectorValuesCursor<?> validating =
        switch (fieldType.vectorEncoding()) {
          case BYTE -> {
            ValidatingVectorValuesCursor<byte[]> values =
                ValidatingVectorValuesCursor.ofBytes(
                    column, (VectorValuesCursor<byte[]>) cursor, similarityFunction);
            ((KnnFieldVectorsWriter<byte[]>) pf.knnFieldVectorsWriter)
                .addDenseValues(baseDocID, values);
            yield values;
          }
          case FLOAT16 -> {
            ValidatingVectorValuesCursor<short[]> values =
                ValidatingVectorValuesCursor.ofFloat16s(
                    column, (VectorValuesCursor<short[]>) cursor, similarityFunction);
            ((KnnFieldVectorsWriter<short[]>) pf.knnFieldVectorsWriter)
                .addDenseValues(baseDocID, values);
            yield values;
          }
          case FLOAT32 -> {
            ValidatingVectorValuesCursor<float[]> values =
                ValidatingVectorValuesCursor.ofFloats(
                    column, (VectorValuesCursor<float[]>) cursor, similarityFunction);
            ((KnnFieldVectorsWriter<float[]>) pf.knnFieldVectorsWriter)
                .addDenseValues(baseDocID, values);
            yield values;
          }
        };
    if (validating.consumed() != numDocs) {
      throw new IllegalStateException(
          "vectors writer for field \""
              + column.name()
              + "\" consumed "
              + validating.consumed()
              + " of "
              + numDocs
              + " dense vectors");
    }
  }

  private void initializeFieldInfo(PerField pf) throws IOException {
    // Create and add a new fieldInfo to fieldInfos for this segment.
    // During the creation of FieldInfo there is also verification of the correctness of all its
    // parameters.

    // If the fieldInfo doesn't exist in globalFieldNumbers for the whole index,
    // it will be added there.
    // If the field already exists in globalFieldNumbers (i.e. field present in other segments),
    // we check consistency of its schema with schema for the whole index.
    FieldSchema s = pf.schema;
    if (indexWriterConfig.getIndexSort() != null && s.docValuesType != DocValuesType.NONE) {
      final Sort indexSort = indexWriterConfig.getIndexSort();
      validateIndexSortDVType(indexSort, pf.fieldName, s.docValuesType);
    }
    if (s.vectorDimension != 0) {
      validateMaxVectorDimension(
          pf.fieldName,
          s.vectorDimension,
          indexWriterConfig.getCodec().knnVectorsFormat().getMaxDimensions(pf.fieldName));
    }
    FieldInfo fi =
        fieldInfos.add(
            new FieldInfo(
                pf.fieldName,
                -1,
                s.storeTermVector,
                s.omitNorms,
                // storePayloads is set up during indexing, if payloads were seen
                false,
                s.indexOptions,
                s.docValuesType,
                s.docValuesSkipIndex,
                -1,
                s.attributes,
                s.pointDimensionCount,
                s.pointIndexDimensionCount,
                s.pointNumBytes,
                s.vectorDimension,
                s.vectorEncoding,
                s.vectorSimilarityFunction,
                pf.fieldName.equals(fieldInfos.getSoftDeletesFieldName()),
                pf.fieldName.equals(fieldInfos.getParentFieldName())));
    pf.setFieldInfo(fi);
    if (fi.getIndexOptions() != IndexOptions.NONE) {
      pf.setInvertState();
    }
    DocValuesType dvType = fi.getDocValuesType();
    switch (dvType) {
      case NONE:
        break;
      case NUMERIC:
        pf.docValuesWriter = new NumericDocValuesWriter(fi, bytesUsed);
        break;
      case BINARY:
        pf.docValuesWriter = new BinaryDocValuesWriter(fi, bytesUsed);
        break;
      case SORTED:
        pf.docValuesWriter =
            new SortedDocValuesWriter(fi, bytesUsed, docValuesBytePool, sharedIndexingScratch);
        break;
      case SORTED_NUMERIC:
        pf.docValuesWriter = new SortedNumericDocValuesWriter(fi, bytesUsed);
        break;
      case SORTED_SET:
        pf.docValuesWriter =
            new SortedSetDocValuesWriter(fi, bytesUsed, docValuesBytePool, sharedIndexingScratch);
        break;
      default:
        throw new AssertionError("unrecognized DocValues.Type: " + dvType);
    }
    if (fi.getPointDimensionCount() != 0) {
      pf.pointValuesWriter = new PointValuesWriter(bytesUsed, fi, sharedIndexingScratch);
    }
    if (fi.getVectorDimension() != 0) {
      try {
        pf.knnFieldVectorsWriter = vectorValuesConsumer.addField(fi);
      } catch (Throwable th) {
        onAbortingException(th);
        throw th;
      }
    }
  }

  /** Index each field Returns {@code true}, if we are indexing a unique field with postings */
  private boolean processField(int docID, IndexableField field, PerField pf) throws IOException {
    boolean indexedField = invertAndStore(docID, field, pf);
    IndexableFieldType fieldType = field.fieldType();
    DocValuesType dvType = fieldType.docValuesType();
    if (dvType != DocValuesType.NONE) {
      indexDocValue(docID, pf, dvType, field);
    }
    if (fieldType.pointDimensionCount() != 0) {
      pf.pointValuesWriter.addPackedValue(docID, field.binaryValue());
    }
    if (fieldType.vectorDimension() != 0) {
      indexVectorValue(docID, pf, fieldType.vectorEncoding(), field);
    }
    return indexedField;
  }

  /**
   * Inverts indexed fields and writes stored fields. Shared by the single-doc row path ({@link
   * #processField}) and the column-batch row pass ({@link #processRowColumns}). Returns {@code
   * true} if this is a unique indexed field with postings.
   */
  private boolean invertAndStore(int docID, IndexableField field, PerField pf) throws IOException {
    IndexableFieldType fieldType = field.fieldType();
    boolean indexedField = false;

    if (fieldType.indexOptions() != IndexOptions.NONE) {
      if (pf.first) { // first time we see this field in this doc
        pf.invert(docID, field, true);
        pf.first = false;
        indexedField = true;
      } else {
        pf.invert(docID, field, false);
      }
    }

    if (fieldType.stored()) {
      StoredValue storedValue = field.storedValue();
      if (storedValue == null) {
        throw new IllegalArgumentException("Cannot store a null value");
      } else if (storedValue.getType() == StoredValue.Type.STRING
          && storedValue.getStringValue().length() > IndexWriter.MAX_STORED_STRING_LENGTH) {
        throw new IllegalArgumentException(
            "stored field \""
                + field.name()
                + "\" is too large ("
                + storedValue.getStringValue().length()
                + " characters) to store");
      }
      try {
        storedFieldsConsumer.writeField(pf.fieldInfo, storedValue);
      } catch (Throwable th) {
        onAbortingException(th);
        throw th;
      }
    }

    return indexedField;
  }

  /**
   * Returns a previously created {@link PerField}, absorbing the type information from {@link
   * FieldType}, and creates a new {@link PerField} if this field name wasn't seen yet.
   */
  private PerField getOrAddPerField(String fieldName) {
    final int hashPos = fieldName.hashCode() & hashMask;
    PerField pf = fieldHash[hashPos];
    while (pf != null && pf.fieldName.equals(fieldName) == false) {
      pf = pf.next;
    }
    if (pf == null) {
      // first time we encounter field with this name in this segment
      FieldSchema schema = new FieldSchema(fieldName);
      pf =
          new PerField(
              fieldName,
              indexCreatedVersionMajor,
              schema,
              indexWriterConfig.getSimilarity(),
              indexWriterConfig.getInfoStream(),
              indexWriterConfig.getAnalyzer());
      pf.next = fieldHash[hashPos];
      fieldHash[hashPos] = pf;
      totalFieldCount++;
      // At most 50% load factor:
      if (totalFieldCount >= fieldHash.length / 2) {
        rehash();
      }
      if (totalFieldCount > fields.length) {
        PerField[] newFields =
            new PerField
                [ArrayUtil.oversize(totalFieldCount, RamUsageEstimator.NUM_BYTES_OBJECT_REF)];
        System.arraycopy(fields, 0, newFields, 0, fields.length);
        fields = newFields;
      }
    }
    return pf;
  }

  // update schema for field as seen in a particular document
  private static void updateDocFieldSchema(
      String fieldName, FieldSchema schema, IndexableFieldType fieldType) {
    if (fieldType.indexOptions() != IndexOptions.NONE) {
      schema.setIndexOptions(
          fieldType.indexOptions(), fieldType.omitNorms(), fieldType.storeTermVectors());
    } else {
      // TODO: should this be checked when a fieldType is created?
      verifyUnIndexedFieldType(fieldName, fieldType);
    }
    if (fieldType.docValuesType() != DocValuesType.NONE) {
      schema.setDocValues(fieldType.docValuesType(), fieldType.docValuesSkipIndexType());
    } else if (fieldType.docValuesSkipIndexType() != DocValuesSkipIndexType.NONE) {
      throw new IllegalArgumentException(
          "field '"
              + schema.name
              + "' cannot have docValuesSkipIndexType="
              + fieldType.docValuesSkipIndexType()
              + " without doc values");
    }
    if (fieldType.pointDimensionCount() != 0) {
      schema.setPoints(
          fieldType.pointDimensionCount(),
          fieldType.pointIndexDimensionCount(),
          fieldType.pointNumBytes());
    }
    if (fieldType.vectorDimension() != 0) {
      schema.setVectors(
          fieldType.vectorEncoding(),
          fieldType.vectorSimilarityFunction(),
          fieldType.vectorDimension());
    }
    if (fieldType.getAttributes() != null && fieldType.getAttributes().isEmpty() == false) {
      schema.updateAttributes(fieldType.getAttributes());
    }
  }

  private static void verifyUnIndexedFieldType(String name, IndexableFieldType ft) {
    if (ft.storeTermVectors()) {
      throw new IllegalArgumentException(
          "cannot store term vectors "
              + "for a field that is not indexed (field=\""
              + name
              + "\")");
    }
    if (ft.storeTermVectorPositions()) {
      throw new IllegalArgumentException(
          "cannot store term vector positions "
              + "for a field that is not indexed (field=\""
              + name
              + "\")");
    }
    if (ft.storeTermVectorOffsets()) {
      throw new IllegalArgumentException(
          "cannot store term vector offsets "
              + "for a field that is not indexed (field=\""
              + name
              + "\")");
    }
    if (ft.storeTermVectorPayloads()) {
      throw new IllegalArgumentException(
          "cannot store term vector payloads "
              + "for a field that is not indexed (field=\""
              + name
              + "\")");
    }
  }

  private static void validateMaxVectorDimension(
      String fieldName, int vectorDim, int maxVectorDim) {
    if (vectorDim > maxVectorDim) {
      throw new IllegalArgumentException(
          "Field ["
              + fieldName
              + "] vector's dimensions must be <= ["
              + maxVectorDim
              + "]; got "
              + vectorDim);
    }
  }

  private void validateIndexSortDVType(Sort indexSort, String fieldToValidate, DocValuesType dvType)
      throws IOException {
    for (SortField sortField : indexSort.getSort()) {
      IndexSorter sorter = sortField.getIndexSorter();
      if (sorter == null) {
        throw new IllegalStateException("Cannot sort index with sort order " + sortField);
      }
      sorter.getDocComparator(
          new DocValuesLeafReader() {
            @Override
            public NumericDocValues getNumericDocValues(String field) {
              if (Objects.equals(field, fieldToValidate) && dvType != DocValuesType.NUMERIC) {
                throw new IllegalArgumentException(
                    "SortField "
                        + sortField
                        + " expected field ["
                        + field
                        + "] to be NUMERIC but it is ["
                        + dvType
                        + "]");
              }
              return DocValues.emptyNumeric();
            }

            @Override
            public BinaryDocValues getBinaryDocValues(String field) {
              if (Objects.equals(field, fieldToValidate) && dvType != DocValuesType.BINARY) {
                throw new IllegalArgumentException(
                    "SortField "
                        + sortField
                        + " expected field ["
                        + field
                        + "] to be BINARY but it is ["
                        + dvType
                        + "]");
              }
              return DocValues.emptyBinary();
            }

            @Override
            public SortedDocValues getSortedDocValues(String field) {
              if (Objects.equals(field, fieldToValidate) && dvType != DocValuesType.SORTED) {
                throw new IllegalArgumentException(
                    "SortField "
                        + sortField
                        + " expected field ["
                        + field
                        + "] to be SORTED but it is ["
                        + dvType
                        + "]");
              }
              return DocValues.emptySorted();
            }

            @Override
            public SortedNumericDocValues getSortedNumericDocValues(String field) {
              if (Objects.equals(field, fieldToValidate)
                  && dvType != DocValuesType.SORTED_NUMERIC) {
                throw new IllegalArgumentException(
                    "SortField "
                        + sortField
                        + " expected field ["
                        + field
                        + "] to be SORTED_NUMERIC but it is ["
                        + dvType
                        + "]");
              }
              return DocValues.emptySortedNumeric();
            }

            @Override
            public SortedSetDocValues getSortedSetDocValues(String field) {
              if (Objects.equals(field, fieldToValidate) && dvType != DocValuesType.SORTED_SET) {
                throw new IllegalArgumentException(
                    "SortField "
                        + sortField
                        + " expected field ["
                        + field
                        + "] to be SORTED_SET but it is ["
                        + dvType
                        + "]");
              }
              return DocValues.emptySortedSet();
            }

            @Override
            public FieldInfos getFieldInfos() {
              throw new UnsupportedOperationException();
            }
          },
          0);
    }
  }

  /** Called from processDocument to index one field's doc value */
  private void indexDocValue(int docID, PerField fp, DocValuesType dvType, IndexableField field) {
    switch (dvType) {
      case NUMERIC:
        if (field.numericValue() == null) {
          throw new IllegalArgumentException(
              "field=\"" + fp.fieldInfo.name + "\": null value not allowed");
        }
        ((NumericDocValuesWriter) fp.docValuesWriter)
            .addValue(docID, field.numericValue().longValue());
        break;

      case BINARY:
        ((BinaryDocValuesWriter) fp.docValuesWriter).addValue(docID, field.binaryValue());
        break;

      case SORTED:
        ((SortedDocValuesWriter) fp.docValuesWriter).addValue(docID, field.binaryValue());
        break;

      case SORTED_NUMERIC:
        ((SortedNumericDocValuesWriter) fp.docValuesWriter)
            .addValue(docID, field.numericValue().longValue());
        break;

      case SORTED_SET:
        ((SortedSetDocValuesWriter) fp.docValuesWriter).addValue(docID, field.binaryValue());
        break;

      case NONE:
      default:
        throw new AssertionError("unrecognized DocValues.Type: " + dvType);
    }
  }

  @SuppressWarnings("unchecked")
  private void indexVectorValue(
      int docID, PerField pf, VectorEncoding vectorEncoding, IndexableField field)
      throws IOException {
    switch (vectorEncoding) {
      case BYTE ->
          ((KnnFieldVectorsWriter<byte[]>) pf.knnFieldVectorsWriter)
              .addValue(docID, ((KnnByteVectorField) field).vectorValue());
      case FLOAT16 ->
          ((KnnFieldVectorsWriter<short[]>) pf.knnFieldVectorsWriter)
              .addValue(docID, ((KnnFloat16VectorField) field).vectorValue());
      case FLOAT32 ->
          ((KnnFieldVectorsWriter<float[]>) pf.knnFieldVectorsWriter)
              .addValue(docID, ((KnnFloatVectorField) field).vectorValue());
    }
  }

  /** Returns a previously created {@link PerField}, or null if this field name wasn't seen yet. */
  private PerField getPerField(String name) {
    final int hashPos = name.hashCode() & hashMask;
    PerField fp = fieldHash[hashPos];
    while (fp != null && !fp.fieldName.equals(name)) {
      fp = fp.next;
    }
    return fp;
  }

  @Override
  public long ramBytesUsed() {
    return bytesUsed.get()
        + storedFieldsConsumer.accountable.ramBytesUsed()
        + termVectorsWriter.accountable.ramBytesUsed()
        + vectorValuesConsumer.getAccountable().ramBytesUsed();
  }

  @Override
  public Collection<Accountable> getChildResources() {
    return List.of(
        storedFieldsConsumer.accountable,
        termVectorsWriter.accountable,
        vectorValuesConsumer.getAccountable());
  }

  /** NOTE: not static: accesses at least docState, termsHash. */
  private final class PerField implements Comparable<PerField> {
    final String fieldName;
    final int indexCreatedVersionMajor;
    final FieldSchema schema;
    FieldInfo fieldInfo;
    final Similarity similarity;

    FieldInvertState invertState;
    TermsHashPerField termsHashPerField;

    // Non-null if this field ever had doc values in this
    // segment:
    DocValuesWriter<?> docValuesWriter;

    // Non-null if this field ever had points in this segment:
    PointValuesWriter pointValuesWriter;

    // Non-null if this field had vectors in this segment
    KnnFieldVectorsWriter<?> knnFieldVectorsWriter;

    /** We use this to know when a PerField is seen for the first time in the current document. */
    long fieldGen = -1;

    /**
     * Bit set of indexing features (as returned by {@link ColumnValidation#featureMask}) already
     * claimed for this field name within the current {@code addBatch} call. A column batch may
     * carry several columns for one field name to combine distinct features (e.g. a stored column
     * plus an inverted column), but each feature — inversion, stored, doc values, points, vectors —
     * must come from a single column. Reset to 0 on the first sighting of the name in a batch
     * (keyed off {@code fieldGen}).
     */
    byte columnFeatures;

    // Used by the hash table
    PerField next;

    // Lazy init'd:
    NormValuesWriter norms;

    // reused
    TokenStream tokenStream;
    private final InfoStream infoStream;
    private final Analyzer analyzer;
    private boolean first; // first in a document

    /**
     * Allows IndexingChain to skip schema validation if fields keep using the same frozen field
     * type
     */
    private FieldType validatedFrozenFieldType;

    private IndexableFieldType candidateFieldType;

    PerField(
        String fieldName,
        int indexCreatedVersionMajor,
        FieldSchema schema,
        Similarity similarity,
        InfoStream infoStream,
        Analyzer analyzer) {
      this.fieldName = fieldName;
      this.indexCreatedVersionMajor = indexCreatedVersionMajor;
      this.schema = schema;
      this.similarity = similarity;
      this.infoStream = infoStream;
      this.analyzer = analyzer;
    }

    void reset(int docId, IndexableFieldType fieldType) {
      first = true;
      candidateFieldType = fieldType;
      if (fieldType == validatedFrozenFieldType) {
        schema.resetJustDocId(docId);
      } else {
        // Encountered new FieldType. Deoptimize the schema validation skip.
        validatedFrozenFieldType = null;
        schema.reset(docId);
      }
    }

    boolean multiValueForcesDeoptimize(IndexableFieldType fieldType) {
      return validatedFrozenFieldType != null && fieldType != validatedFrozenFieldType;
    }

    void trySetValidatedFrozenFieldType() {
      assert fieldInfo != null;
      if (candidateFieldType instanceof FieldType ft && ft.isFrozen()) {
        validatedFrozenFieldType = ft;
      }
      candidateFieldType = null;
    }

    void setFieldInfo(FieldInfo fieldInfo) {
      assert this.fieldInfo == null;
      this.fieldInfo = fieldInfo;
    }

    void setInvertState() {
      invertState =
          new FieldInvertState(
              indexCreatedVersionMajor, fieldInfo.name, fieldInfo.getIndexOptions());
      termsHashPerField = termsHash.addField(invertState, fieldInfo);
      if (fieldInfo.omitsNorms() == false) {
        assert norms == null;
        // Even if no documents actually succeed in setting a norm, we still write norms for this
        // segment
        norms = new NormValuesWriter(fieldInfo, bytesUsed);
      }
      if (fieldInfo.hasTermVectors()) {
        termVectorsWriter.setHasVectors();
      }
    }

    @Override
    public int compareTo(PerField other) {
      return this.fieldName.compareTo(other.fieldName);
    }

    public void finish(int docID) throws IOException {
      if (fieldInfo.omitsNorms() == false) {
        long normValue;
        if (invertState.length == 0) {
          // the field exists in this document, but it did not have
          // any indexed tokens, so we assign a default value of zero
          // to the norm
          normValue = 0;
        } else {
          normValue = similarity.computeNorm(invertState);
          if (normValue == 0) {
            throw new IllegalStateException(
                "Similarity " + similarity + " return 0 for non-empty field");
          }
        }
        norms.addValue(docID, normValue);
      }
      termsHashPerField.finish();
    }

    /**
     * Inverts one field for one document; first is true if this is the first time we are seeing
     * this field name in this document.
     */
    public void invert(int docID, IndexableField field, boolean first) throws IOException {
      assert field.fieldType().indexOptions().subsumes(IndexOptions.DOCS);

      if (first) {
        // First time we're seeing this field (indexed) in this document
        invertState.reset();
      }

      switch (field.invertableType()) {
        case BINARY:
          invertTerm(docID, field, first);
          break;
        case TOKEN_STREAM:
          invertTokenStream(docID, field, first);
          break;
        default:
          throw new AssertionError();
      }
    }

    private void invertTokenStream(int docID, IndexableField field, boolean first)
        throws IOException {
      final boolean analyzed = field.fieldType().tokenized() && analyzer != null;
      /*
       * To assist people in tracking down problems in analysis components, we wish to write the field name to the
       * infostream
       * when we fail. We expect some caller to eventually deal with the real exception, so we don't want any 'catch'
       *  clauses,
       * but rather a finally that takes note of the problem.
       */
      boolean succeededInProcessingField = false;
      try (TokenStream stream = tokenStream = field.tokenStream(analyzer, tokenStream)) {
        // reset the TokenStream to the first token
        stream.reset();
        invertState.setAttributeSource(stream);
        termsHashPerField.start(field, first);

        while (stream.incrementToken()) {

          // If we hit an exception in stream.next below
          // (which is fairly common, e.g. if analyzer
          // chokes on a given document), then it's
          // non-aborting and (above) this one document
          // will be marked as deleted, but still
          // consume a docID

          int posIncr = invertState.posIncrAttribute.getPositionIncrement();
          invertState.position += posIncr;
          if (invertState.position < invertState.lastPosition) {
            if (posIncr == 0) {
              throw new IllegalArgumentException(
                  "first position increment must be > 0 (got 0) for field '" + field.name() + "'");
            } else if (posIncr < 0) {
              throw new IllegalArgumentException(
                  "position increment must be >= 0 (got "
                      + posIncr
                      + ") for field '"
                      + field.name()
                      + "'");
            } else {
              throw new IllegalArgumentException(
                  "position overflowed Integer.MAX_VALUE (got posIncr="
                      + posIncr
                      + " lastPosition="
                      + invertState.lastPosition
                      + " position="
                      + invertState.position
                      + ") for field '"
                      + field.name()
                      + "'");
            }
          } else if (invertState.position > IndexWriter.MAX_POSITION) {
            throw new IllegalArgumentException(
                "position "
                    + invertState.position
                    + " is too large for field '"
                    + field.name()
                    + "': max allowed position is "
                    + IndexWriter.MAX_POSITION);
          }
          invertState.lastPosition = invertState.position;
          if (posIncr == 0) {
            invertState.numOverlap++;
          }

          int startOffset = invertState.offset + invertState.offsetAttribute.startOffset();
          int endOffset = invertState.offset + invertState.offsetAttribute.endOffset();
          if (startOffset < invertState.lastStartOffset || endOffset < startOffset) {
            throw new IllegalArgumentException(
                "startOffset must be non-negative, and endOffset must be >= startOffset, and offsets must not go "
                    + "backwards "
                    + "startOffset="
                    + startOffset
                    + ",endOffset="
                    + endOffset
                    + ",lastStartOffset="
                    + invertState.lastStartOffset
                    + " for field '"
                    + field.name()
                    + "'");
          }
          invertState.lastStartOffset = startOffset;

          try {
            if (fieldInfo.isTermDocField()) {
              invertState.length = Math.addExact(invertState.length, 1);
            } else {
              invertState.length =
                  Math.addExact(
                      invertState.length, invertState.termFreqAttribute.getTermFrequency());
            }
          } catch (ArithmeticException ae) {
            throw new IllegalArgumentException(
                "too many tokens for field \"" + field.name() + "\"", ae);
          }

          // System.out.println("  term=" + invertState.termAttribute);

          // If we hit an exception in here, we abort
          // all buffered documents since the last
          // flush, on the likelihood that the
          // internal state of the terms hash is now
          // corrupt and should not be flushed to a
          // new segment:
          try {
            termsHashPerField.add(invertState.termAttribute.getBytesRef(), docID);
          } catch (MaxBytesLengthExceededException e) {
            BytesRef bigTerm = invertState.termAttribute.getBytesRef();
            byte[] prefix =
                ArrayUtil.copyOfSubArray(bigTerm.bytes, bigTerm.offset, bigTerm.offset + 30);
            String msg =
                "Document contains at least one immense term in field=\""
                    + fieldInfo.name
                    + "\" (whose UTF8 encoding is longer than the max length "
                    + IndexWriter.MAX_TERM_LENGTH
                    + "), all of which were skipped.  Please correct the analyzer to not produce such terms.  The "
                    + "prefix of the first immense term is: '"
                    + Arrays.toString(prefix)
                    + "...', original message: "
                    + e.getMessage();
            if (infoStream.isEnabled("IW")) {
              infoStream.message("IW", "ERROR: " + msg);
            }
            // Document will be deleted above:
            throw new IllegalArgumentException(msg, e);
          } catch (TermsHashPerField.DuplicateTermException e) {
            throw new IllegalArgumentException(
                "Document update skipped due to duplicate termdoc term", e);
          } catch (Throwable th) {
            onAbortingException(th);
            throw th;
          }
        }

        // trigger streams to perform end-of-stream operations
        stream.end();

        // TODO: maybe add some safety? then again, it's already checked
        // when we come back around to the field...
        invertState.position += invertState.posIncrAttribute.getPositionIncrement();
        invertState.offset += invertState.offsetAttribute.endOffset();

        /* if there is an exception coming through, we won't set this to true here:*/
        succeededInProcessingField = true;
      } finally {
        if (!succeededInProcessingField && infoStream.isEnabled("DW")) {
          infoStream.message(
              "DW", "An exception was thrown while processing field " + fieldInfo.name);
        }
      }

      if (analyzed) {
        invertState.position += analyzer.getPositionIncrementGap(fieldInfo.name);
        invertState.offset += analyzer.getOffsetGap(fieldInfo.name);
      }
    }

    private void invertTerm(int docID, IndexableField field, boolean first) throws IOException {
      BytesRef binaryValue = field.binaryValue();
      if (binaryValue == null) {
        throw new IllegalArgumentException(
            "Field "
                + field.name()
                + " returns TERM for invertableType() and null for binaryValue(), which is illegal");
      }
      final IndexableFieldType fieldType = field.fieldType();
      if (fieldType.tokenized()
          || fieldType.indexOptions().subsumes(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS)
          || fieldType.storeTermVectorPositions()
          || fieldType.storeTermVectorOffsets()
          || fieldType.storeTermVectorPayloads()) {
        throw new IllegalArgumentException(
            "Fields that are tokenized or index proximity data must produce a non-null TokenStream, but "
                + field.name()
                + " did not");
      }
      invertState.setAttributeSource(null);
      invertState.position++;
      invertState.length++;
      termsHashPerField.start(field, first);
      invertState.length = Math.addExact(invertState.length, 1);
      try {
        termsHashPerField.add(binaryValue, docID);
      } catch (MaxBytesLengthExceededException e) {
        byte[] prefix =
            ArrayUtil.copyOfSubArray(
                binaryValue.bytes, binaryValue.offset, binaryValue.offset + 30);
        String msg =
            "Document contains at least one immense term in field=\""
                + fieldInfo.name
                + "\" (whose length is longer than the max length "
                + IndexWriter.MAX_TERM_LENGTH
                + "), all of which were skipped. The prefix of the first immense term is: '"
                + Arrays.toString(prefix)
                + "...'";
        if (infoStream.isEnabled("IW")) {
          infoStream.message("IW", "ERROR: " + msg);
        }
        throw new IllegalArgumentException(msg, e);
      }
    }
  }

  DocIdSetIterator getHasDocValues(String field) {
    PerField perField = getPerField(field);
    if (perField != null) {
      if (perField.docValuesWriter != null) {
        if (perField.fieldInfo.getDocValuesType() == DocValuesType.NONE) {
          return null;
        }

        return perField.docValuesWriter.getDocValues();
      }
    }
    return null;
  }

  private static class IntBlockAllocator extends IntBlockPool.Allocator {
    private final Counter bytesUsed;

    IntBlockAllocator(Counter bytesUsed) {
      super(IntBlockPool.INT_BLOCK_SIZE);
      this.bytesUsed = bytesUsed;
    }

    /* Allocate another int[] from the shared pool */
    @Override
    public int[] getIntBlock() {
      int[] b = new int[IntBlockPool.INT_BLOCK_SIZE];
      bytesUsed.addAndGet(IntBlockPool.INT_BLOCK_SIZE * Integer.BYTES);
      return b;
    }

    @Override
    public void recycleIntBlocks(int[][] blocks, int offset, int length) {
      bytesUsed.addAndGet(-(length * (IntBlockPool.INT_BLOCK_SIZE * Integer.BYTES)));
    }
  }

  /**
   * A schema of the field in the current document. With every new document this schema is reset. As
   * the document fields are processed, we update the schema with options encountered in this
   * document. Once the processing for the document is done, we compare the built schema of the
   * current document with the corresponding FieldInfo (FieldInfo is built on a first document in
   * the segment where we encounter this field). If there is inconsistency, we raise an error. This
   * ensures that a field has the same data structures across all documents.
   */
  private static final class FieldSchema {
    private final String name;
    private int docID = 0;
    private final Map<String, String> attributes = new HashMap<>();
    private boolean omitNorms = false;
    private boolean storeTermVector = false;
    private IndexOptions indexOptions = IndexOptions.NONE;
    private DocValuesType docValuesType = DocValuesType.NONE;
    private DocValuesSkipIndexType docValuesSkipIndex = DocValuesSkipIndexType.NONE;
    private int pointDimensionCount = 0;
    private int pointIndexDimensionCount = 0;
    private int pointNumBytes = 0;
    private int vectorDimension = 0;
    private VectorEncoding vectorEncoding = VectorEncoding.FLOAT32;
    private VectorSimilarityFunction vectorSimilarityFunction = VectorSimilarityFunction.EUCLIDEAN;

    private static final String errMsg =
        "Inconsistency of field data structures across documents for field ";

    FieldSchema(String name) {
      this.name = name;
    }

    private void assertSame(String label, boolean expected, boolean given) {
      if (expected != given) {
        raiseNotSame(label, expected, given);
      }
    }

    private void assertSame(String label, int expected, int given) {
      if (expected != given) {
        raiseNotSame(label, expected, given);
      }
    }

    private <T extends Enum<?>> void assertSame(String label, T expected, T given) {
      if (expected != given) {
        raiseNotSame(label, expected, given);
      }
    }

    private void raiseNotSame(String label, Object expected, Object given) {
      throw new IllegalArgumentException(
          errMsg
              + "["
              + name
              + "] of doc ["
              + docID
              + "]. "
              + label
              + ": expected '"
              + expected
              + "', but it has '"
              + given
              + "'.");
    }

    void updateAttributes(Map<String, String> attrs) {
      attrs.forEach((k, v) -> this.attributes.put(k, v));
    }

    void setIndexOptions(
        IndexOptions newIndexOptions, boolean newOmitNorms, boolean newStoreTermVector) {
      if (indexOptions == IndexOptions.NONE) {
        indexOptions = newIndexOptions;
        omitNorms = newOmitNorms;
        storeTermVector = newStoreTermVector;
      } else {
        assertSame("index options", indexOptions, newIndexOptions);
        assertSame("omit norms", omitNorms, newOmitNorms);
        assertSame("store term vector", storeTermVector, newStoreTermVector);
      }
    }

    void setDocValues(
        DocValuesType newDocValuesType, DocValuesSkipIndexType newDocValuesSkipIndex) {
      if (docValuesType == DocValuesType.NONE) {
        this.docValuesType = newDocValuesType;
        this.docValuesSkipIndex = newDocValuesSkipIndex;
      } else {
        assertSame("doc values type", docValuesType, newDocValuesType);
        assertSame("doc values skip index type", docValuesSkipIndex, newDocValuesSkipIndex);
      }
    }

    void setPoints(int dimensionCount, int indexDimensionCount, int numBytes) {
      if (pointIndexDimensionCount == 0) {
        pointDimensionCount = dimensionCount;
        pointIndexDimensionCount = indexDimensionCount;
        pointNumBytes = numBytes;
      } else {
        assertSame("point dimension", pointDimensionCount, dimensionCount);
        assertSame("point index dimension", pointIndexDimensionCount, indexDimensionCount);
        assertSame("point num bytes", pointNumBytes, numBytes);
      }
    }

    void setVectors(
        VectorEncoding encoding, VectorSimilarityFunction similarityFunction, int dimension) {
      if (vectorDimension == 0) {
        this.vectorEncoding = encoding;
        this.vectorSimilarityFunction = similarityFunction;
        this.vectorDimension = dimension;
      } else {
        assertSame("vector encoding", vectorEncoding, encoding);
        assertSame("vector similarity function", vectorSimilarityFunction, similarityFunction);
        assertSame("vector dimension", vectorDimension, dimension);
      }
    }

    void resetJustDocId(int doc) {
      docID = doc;
    }

    void reset(int doc) {
      resetJustDocId(doc);
      omitNorms = false;
      storeTermVector = false;
      indexOptions = IndexOptions.NONE;
      docValuesType = DocValuesType.NONE;
      pointDimensionCount = 0;
      pointIndexDimensionCount = 0;
      pointNumBytes = 0;
      vectorDimension = 0;
      vectorEncoding = VectorEncoding.FLOAT32;
      vectorSimilarityFunction = VectorSimilarityFunction.EUCLIDEAN;
    }

    void assertSameSchema(FieldInfo fi) {
      assertSame("index options", fi.getIndexOptions(), indexOptions);
      assertSame("omit norms", fi.omitsNorms(), omitNorms);
      assertSame("store term vector", fi.hasTermVectors(), storeTermVector);
      assertSame("doc values type", fi.getDocValuesType(), docValuesType);
      assertSame("doc values skip index type", fi.docValuesSkipIndexType(), docValuesSkipIndex);
      assertSame(
          "vector similarity function", fi.getVectorSimilarityFunction(), vectorSimilarityFunction);
      assertSame("vector encoding", fi.getVectorEncoding(), vectorEncoding);
      assertSame("vector dimension", fi.getVectorDimension(), vectorDimension);
      assertSame("point dimension", fi.getPointDimensionCount(), pointDimensionCount);
      assertSame(
          "point index dimension", fi.getPointIndexDimensionCount(), pointIndexDimensionCount);
      assertSame("point num bytes", fi.getPointNumBytes(), pointNumBytes);
    }
  }
}
