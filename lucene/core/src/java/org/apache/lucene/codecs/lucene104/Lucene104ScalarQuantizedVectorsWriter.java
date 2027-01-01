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

import static org.apache.lucene.codecs.KnnVectorsWriter.MergedVectorValues.hasVectorValues;
import static org.apache.lucene.codecs.lucene104.Lucene104ScalarQuantizedVectorsFormat.DIRECT_MONOTONIC_BLOCK_SHIFT;
import static org.apache.lucene.codecs.lucene104.Lucene104ScalarQuantizedVectorsFormat.QUANTIZED_VECTOR_COMPONENT;
import static org.apache.lucene.codecs.lucene104.Lucene104ScalarQuantizedVectorsFormat.writeCorrections;
import static org.apache.lucene.codecs.lucene104.Lucene104ScalarQuantizedVectorsFormat.writeQueryRecord;
import static org.apache.lucene.index.VectorSimilarityFunction.COSINE;
import static org.apache.lucene.search.DocIdSetIterator.NO_MORE_DOCS;
import static org.apache.lucene.util.RamUsageEstimator.shallowSizeOfInstance;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.hnsw.FlatFieldVectorsWriter;
import org.apache.lucene.codecs.hnsw.FlatVectorsReader;
import org.apache.lucene.codecs.hnsw.FlatVectorsWriter;
import org.apache.lucene.codecs.lucene104.Lucene104ScalarQuantizedVectorsFormat.ByteVectorQuantization;
import org.apache.lucene.codecs.lucene95.OrdToDocDISIReaderConfiguration;
import org.apache.lucene.document.column.VectorValuesCursor;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.DocIDMerger;
import org.apache.lucene.index.DocsWithFieldSet;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.Float16VectorValues;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.MergeState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.Sorter;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.internal.hppc.FloatArrayList;
import org.apache.lucene.search.TaskExecutor;
import org.apache.lucene.store.ByteArrayDataOutput;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FileDataHint;
import org.apache.lucene.store.FileTypeHint;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.IORunnable;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.VectorUtil;
import org.apache.lucene.util.hnsw.CloseableRandomVectorScorerSupplier;
import org.apache.lucene.util.quantization.OptimizedScalarQuantizer;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues.ScalarEncoding;

/**
 * Writes quantized vector values and metadata to index segments in the format for Lucene 10.4.
 *
 * @lucene.experimental
 */
public class Lucene104ScalarQuantizedVectorsWriter extends FlatVectorsWriter {
  private static final long SHALLOW_RAM_BYTES_USED =
      shallowSizeOfInstance(Lucene104ScalarQuantizedVectorsWriter.class);

  private final SegmentWriteState segmentWriteState;
  private final List<FieldWriter<?>> fields = new ArrayList<>();
  private final IndexOutput meta, vectorData;
  private final ScalarEncoding encoding;
  private final FlatVectorsWriter rawVectorDelegate;
  private final Lucene104ScalarQuantizedVectorScorer vectorScorer;
  private final int numMergeWorkers;
  private final TaskExecutor mergeExec;
  private final ByteVectorQuantization byteVectorQuantization;
  private boolean finished;

  /** Creates a writer that quantizes merged vectors on the merging thread. */
  public Lucene104ScalarQuantizedVectorsWriter(
      SegmentWriteState state,
      ScalarEncoding encoding,
      FlatVectorsWriter rawVectorDelegate,
      Lucene104ScalarQuantizedVectorScorer vectorsScorer)
      throws IOException {
    this(state, encoding, rawVectorDelegate, vectorsScorer, 1, null, ByteVectorQuantization.RAW);
  }

  /**
   * Creates a writer that quantizes merged vectors on {@code numMergeWorkers} tasks, as the HNSW
   * graph merge does.
   *
   * @param numMergeWorkers tasks that quantize the vectors of a merged field; 1 quantizes them on
   *     the merging thread
   * @param mergeExec the executor for those tasks, or null to use the merge's {@link
   *     MergeState#intraMergeTaskExecutor}
   * @param byteVectorQuantization whether byte fields get quantized vectors too, and whether merges
   *     build their graphs from them
   */
  Lucene104ScalarQuantizedVectorsWriter(
      SegmentWriteState state,
      ScalarEncoding encoding,
      FlatVectorsWriter rawVectorDelegate,
      Lucene104ScalarQuantizedVectorScorer vectorsScorer,
      int numMergeWorkers,
      TaskExecutor mergeExec,
      ByteVectorQuantization byteVectorQuantization)
      throws IOException {
    super(vectorsScorer);
    this.byteVectorQuantization = byteVectorQuantization;
    this.numMergeWorkers = numMergeWorkers;
    this.mergeExec = mergeExec;
    this.vectorScorer = vectorsScorer;
    this.encoding = encoding;
    this.segmentWriteState = state;
    String metaFileName =
        IndexFileNames.segmentFileName(
            state.segmentInfo.name,
            state.segmentSuffix,
            Lucene104ScalarQuantizedVectorsFormat.META_EXTENSION);

    String vectorDataFileName =
        IndexFileNames.segmentFileName(
            state.segmentInfo.name,
            state.segmentSuffix,
            Lucene104ScalarQuantizedVectorsFormat.VECTOR_DATA_EXTENSION);
    this.rawVectorDelegate = rawVectorDelegate;
    try {
      meta = state.directory.createOutput(metaFileName, state.context);
      vectorData =
          state.directory.createOutput(
              vectorDataFileName, state.context.union(FileTypeHint.DATA, FileDataHint.KNN_VECTORS));

      CodecUtil.writeIndexHeader(
          meta,
          Lucene104ScalarQuantizedVectorsFormat.META_CODEC_NAME,
          Lucene104ScalarQuantizedVectorsFormat.VERSION_CURRENT,
          state.segmentInfo.getId(),
          state.segmentSuffix);
      CodecUtil.writeIndexHeader(
          vectorData,
          Lucene104ScalarQuantizedVectorsFormat.VECTOR_DATA_CODEC_NAME,
          Lucene104ScalarQuantizedVectorsFormat.VERSION_CURRENT,
          state.segmentInfo.getId(),
          state.segmentSuffix);
    } catch (Throwable t) {
      IOUtils.closeWhileSuppressingExceptions(t, this);
      throw t;
    }
  }

  @Override
  public FlatFieldVectorsWriter<?> addField(FieldInfo fieldInfo) throws IOException {
    FlatFieldVectorsWriter<?> rawVectorDelegate = this.rawVectorDelegate.addField(fieldInfo);
    if (quantizes(fieldInfo.getVectorEncoding())) {
      FieldWriter<?> fieldWriter = FieldWriter.create(fieldInfo, rawVectorDelegate);
      fields.add(fieldWriter);
      return fieldWriter;
    }
    return rawVectorDelegate;
  }

  @Override
  public void flush(int maxDoc, Sorter.DocMap sortMap) throws IOException {
    rawVectorDelegate.flush(maxDoc, sortMap);
    for (FieldWriter<?> field : fields) {
      final float[] clusterCenter = field.computeCentroid();
      if (segmentWriteState.infoStream.isEnabled(QUANTIZED_VECTOR_COMPONENT)) {
        segmentWriteState.infoStream.message(
            QUANTIZED_VECTOR_COMPONENT, "Vectors' count:" + field.getVectors().size());
      }
      OptimizedScalarQuantizer quantizer =
          new OptimizedScalarQuantizer(field.fieldInfo.getVectorSimilarityFunction());
      if (sortMap == null) {
        writeField(field, clusterCenter, maxDoc, quantizer);
      } else {
        writeSortingField(field, clusterCenter, maxDoc, sortMap, quantizer);
      }
      field.finish();
    }
  }

  private void writeField(
      FieldWriter<?> fieldData,
      float[] clusterCenter,
      int maxDoc,
      OptimizedScalarQuantizer quantizer)
      throws IOException {
    // write vector values
    long vectorDataOffset = vectorData.alignFilePointer(Float.BYTES);
    writeVectors(fieldData, clusterCenter, quantizer);
    long vectorDataLength = vectorData.getFilePointer() - vectorDataOffset;
    float centroidDp =
        !fieldData.getVectors().isEmpty() ? VectorUtil.dotProduct(clusterCenter, clusterCenter) : 0;

    writeMeta(
        fieldData.fieldInfo,
        maxDoc,
        vectorDataOffset,
        vectorDataLength,
        clusterCenter,
        centroidDp,
        fieldData.getDocsWithFieldSet());
  }

  private void writeVectors(
      FieldWriter<?> fieldData, float[] clusterCenter, OptimizedScalarQuantizer scalarQuantizer)
      throws IOException {
    byte[] scratch =
        new byte[encoding.getDiscreteDimensions(fieldData.fieldInfo.getVectorDimension())];
    byte[] vector =
        switch (encoding) {
          case UNSIGNED_BYTE, SEVEN_BIT -> scratch;
          case PACKED_NIBBLE, SINGLE_BIT_QUERY_NIBBLE, DIBIT_QUERY_NIBBLE ->
              new byte[encoding.getDocPackedLength(scratch.length)];
        };
    for (int i = 0; i < fieldData.getVectors().size(); i++) {
      OptimizedScalarQuantizer.QuantizationResult corrections =
          scalarQuantizer.scalarQuantize(
              fieldData.floatVectorValue(i), scratch, encoding.getBits(), clusterCenter);
      packIndexRecord(encoding, scratch, vector);
      vectorData.writeBytes(vector, vector.length);
      writeCorrections(vectorData, corrections);
    }
  }

  private void writeSortingField(
      FieldWriter<?> fieldData,
      float[] clusterCenter,
      int maxDoc,
      Sorter.DocMap sortMap,
      OptimizedScalarQuantizer scalarQuantizer)
      throws IOException {
    final int[] ordMap =
        new int[fieldData.getDocsWithFieldSet().cardinality()]; // new ord to old ord

    DocsWithFieldSet newDocsWithField = new DocsWithFieldSet();
    mapOldOrdToNewOrd(fieldData.getDocsWithFieldSet(), sortMap, null, ordMap, newDocsWithField);

    // write vector values
    long vectorDataOffset = vectorData.alignFilePointer(Float.BYTES);
    writeSortedVectors(fieldData, clusterCenter, ordMap, scalarQuantizer);
    long quantizedVectorLength = vectorData.getFilePointer() - vectorDataOffset;

    float centroidDp = VectorUtil.dotProduct(clusterCenter, clusterCenter);
    writeMeta(
        fieldData.fieldInfo,
        maxDoc,
        vectorDataOffset,
        quantizedVectorLength,
        clusterCenter,
        centroidDp,
        newDocsWithField);
  }

  private void writeSortedVectors(
      FieldWriter<?> fieldData,
      float[] clusterCenter,
      int[] ordMap,
      OptimizedScalarQuantizer scalarQuantizer)
      throws IOException {
    byte[] scratch =
        new byte[encoding.getDiscreteDimensions(fieldData.fieldInfo.getVectorDimension())];
    byte[] vector =
        switch (encoding) {
          case UNSIGNED_BYTE, SEVEN_BIT -> scratch;
          case PACKED_NIBBLE, SINGLE_BIT_QUERY_NIBBLE, DIBIT_QUERY_NIBBLE ->
              new byte[encoding.getDocPackedLength(scratch.length)];
        };
    for (int ordinal : ordMap) {
      OptimizedScalarQuantizer.QuantizationResult corrections =
          scalarQuantizer.scalarQuantize(
              fieldData.floatVectorValue(ordinal), scratch, encoding.getBits(), clusterCenter);
      packIndexRecord(encoding, scratch, vector);
      vectorData.writeBytes(vector, vector.length);
      writeCorrections(vectorData, corrections);
    }
  }

  private void writeMeta(
      FieldInfo field,
      int maxDoc,
      long vectorDataOffset,
      long vectorDataLength,
      float[] clusterCenter,
      float centroidDp,
      DocsWithFieldSet docsWithField)
      throws IOException {
    meta.writeInt(field.number);
    meta.writeInt(field.getVectorEncoding().ordinal());
    meta.writeInt(field.getVectorSimilarityFunction().ordinal());
    meta.writeVInt(field.getVectorDimension());
    meta.writeVLong(vectorDataOffset);
    meta.writeVLong(vectorDataLength);
    int count = docsWithField.cardinality();
    meta.writeVInt(count);
    if (count > 0) {
      meta.writeVInt(encoding.getWireNumber());
      final ByteBuffer buffer =
          ByteBuffer.allocate(field.getVectorDimension() * Float.BYTES)
              .order(ByteOrder.LITTLE_ENDIAN);
      buffer.asFloatBuffer().put(clusterCenter);
      meta.writeBytes(buffer.array(), buffer.array().length);
      meta.writeInt(Float.floatToIntBits(centroidDp));
    }
    OrdToDocDISIReaderConfiguration.writeStoredMeta(
        DIRECT_MONOTONIC_BLOCK_SHIFT, meta, vectorData, count, maxDoc, docsWithField);
  }

  @Override
  public void finish() throws IOException {
    if (finished) {
      throw new IllegalStateException("already finished");
    }
    finished = true;
    rawVectorDelegate.finish();
    if (meta != null) {
      // write end of fields marker
      meta.writeInt(-1);
      CodecUtil.writeFooter(meta);
    }
    if (vectorData != null) {
      CodecUtil.writeFooter(vectorData);
    }
  }

  @Override
  public void mergeOneFlatVectorField(FieldInfo fieldInfo, MergeState mergeState)
      throws IOException {
    mergeOneFlatVectorField(fieldInfo, mergeState, _ -> false);
  }

  /**
   * {@inheritDoc}
   *
   * <p>HNSW merges call this overload rather than {@link #mergeOneFlatVectorField(FieldInfo,
   * MergeState)}, so subclasses that customize merging must override this method too.
   */
  @Override
  public MergeScorerData mergeOneFlatVectorFieldForMergeScorer(
      FieldInfo fieldInfo, MergeState mergeState, IntPredicate needsMergeScorer)
      throws IOException {
    return mergeOneFlatVectorField(fieldInfo, mergeState, needsMergeScorer);
  }

  private MergeScorerData mergeOneFlatVectorField(
      FieldInfo fieldInfo, MergeState mergeState, IntPredicate needsMergeScorer)
      throws IOException {
    // Don't need access to the random vectors, we can just use the merged
    rawVectorDelegate.mergeOneFlatVectorField(fieldInfo, mergeState);
    if (quantizes(fieldInfo.getVectorEncoding()) == false) {
      return null;
    }
    // the merge workers, resolved once for the centroid and the records
    TaskExecutor executor = mergeExecutor(mergeState);
    final float[] mergedCentroid = new float[fieldInfo.getVectorDimension()];
    int vectorCount =
        mergeAndRecalculateCentroids(
            mergeState, fieldInfo, mergedCentroid, executor, numMergeWorkers);
    if (segmentWriteState.infoStream.isEnabled(QUANTIZED_VECTOR_COMPONENT)) {
      segmentWriteState.infoStream.message(
          QUANTIZED_VECTOR_COMPONENT, "Vectors' count:" + vectorCount);
    }
    // Only asymmetric encodings have query-side records. Floating-point fields always build the
    // merged graph from the quantized vectors; byte fields only with QUANTIZED_MERGE_GRAPH, and
    // otherwise from their raw bytes, as the flush does.
    boolean prepareQueryData =
        encoding.isAsymmetric()
            && buildsMergeGraphFromQuantized(fieldInfo.getVectorEncoding())
            && needsMergeScorer.test(vectorCount);
    long vectorDataOffset = vectorData.alignFilePointer(Float.BYTES);
    DocsWithFieldSet docsWithField = new DocsWithFieldSet();
    MergeScorerData mergeScorerData =
        writeVectorAndQueryData(
            fieldInfo,
            mergeState,
            mergedCentroid,
            vectorCount,
            executor,
            numMergeWorkers,
            prepareQueryData,
            docsWithField);
    try {
      long vectorDataLength = vectorData.getFilePointer() - vectorDataOffset;
      float centroidDp =
          docsWithField.cardinality() > 0
              ? VectorUtil.dotProduct(mergedCentroid, mergedCentroid)
              : 0;
      writeMeta(
          fieldInfo,
          segmentWriteState.segmentInfo.maxDoc(),
          vectorDataOffset,
          vectorDataLength,
          mergedCentroid,
          centroidDp,
          docsWithField);
      return mergeScorerData;
    } catch (Throwable t) {
      // The handle was never returned, so nobody else can release its records.
      IOUtils.closeWhileSuppressingExceptions(t, mergeScorerData);
      throw t;
    }
  }

  /**
   * The quantized query vectors staged for the merge scorer. A graph build reads them by ordinal as
   * it walks, so they are read at random.
   */
  private IOContext queryDataContext() {
    return segmentWriteState.context.withHints(
        FileTypeHint.DATA, FileDataHint.KNN_VECTORS, DataAccessHint.RANDOM);
  }

  /**
   * Writes merged index-side records and, if {@code withQueries}, query-side records, in one pass.
   * Index-side records go to the quantized vector data file, while query-side records go to a
   * temporary file owned by the returned handle. Without query-side records, returns null.
   *
   * @param docsWithField filled with the documents that were written
   */
  private MergeScorerData writeVectorAndQueryData(
      FieldInfo fieldInfo,
      MergeState mergeState,
      float[] centroid,
      int vectorCount,
      TaskExecutor executor,
      int numWorkers,
      boolean withQueries,
      DocsWithFieldSet docsWithField)
      throws IOException {
    List<SourceIterator> sources = sourceSegments(fieldInfo, mergeState);
    // one task per worker, but no more tasks than chunks of vectors
    int numTasks =
        Math.clamp(Math.ceilDiv(vectorCount, MergedRecordWriter.CHUNK_SIZE), 1, numWorkers);
    OptimizedScalarQuantizer quantizer =
        new OptimizedScalarQuantizer(fieldInfo.getVectorSimilarityFunction());
    boolean indexIsSorted = mergeState.needsIndexSort;
    int blockSize = Math.clamp(vectorCount, 1, QUANTIZE_BLOCK_SIZE);
    MergedRecordWriter records =
        new MergedRecordWriter(
            executor, numTasks, sources, indexIsSorted, quantizer, encoding, centroid, blockSize);
    IndexOutput queryOut = null;
    if (withQueries) {
      queryOut =
          segmentWriteState.directory.createTempOutput(
              segmentWriteState.segmentInfo.name, "queries", queryDataContext());
    }
    try (IndexOutput queryData = queryOut) {
      records.write(vectorData, queryData, docsWithField);
      if (queryData != null) {
        CodecUtil.writeFooter(queryData);
      }
    } catch (Throwable t) {
      if (queryOut != null) {
        IOUtils.deleteFilesSuppressingExceptions(
            t, segmentWriteState.directory, queryOut.getName());
      }
      throw t;
    }
    if (queryOut == null) {
      return null;
    }
    return new PreparedQueryData(
        segmentWriteState.directory,
        queryDataContext(),
        fieldInfo,
        vectorScorer,
        queryOut.getName());
  }

  /** Owns one field's temporary query-side records until its graph scorer takes them over. */
  private static final class PreparedQueryData implements MergeScorerData {
    private final Directory directory;
    private final IOContext context;
    private final FieldInfo fieldInfo;
    private final Lucene104ScalarQuantizedVectorScorer vectorScorer;
    private final String fileName;
    private boolean spent;

    PreparedQueryData(
        Directory directory,
        IOContext context,
        FieldInfo fieldInfo,
        Lucene104ScalarQuantizedVectorScorer vectorScorer,
        String fileName) {
      this.directory = directory;
      this.context = context;
      this.fieldInfo = fieldInfo;
      this.vectorScorer = vectorScorer;
      this.fileName = fileName;
    }

    @Override
    public CloseableRandomVectorScorerSupplier scorerSupplier(FlatVectorsReader mergedReader)
        throws IOException {
      if (spent) {
        throw new IllegalStateException("already consumed or closed: " + fileName);
      }
      spent = true;
      boolean handedOver = false;
      try {
        QuantizedByteVectorValues indexVectors =
            mergedReader.unwrapReaderForField(fieldInfo.name)
                    instanceof Lucene104ScalarQuantizedVectorsReader quantizedReader
                ? quantizedReader.getQuantizedVectorValues(fieldInfo.name)
                : null;
        if (indexVectors == null) {
          // not this format's reader, even after unwrapping
          return null;
        }
        handedOver = true;
        return Lucene104ScalarQuantizedVectorsReader.mergeScorerSupplier(
            fieldInfo, indexVectors, vectorScorer, directory, context, fileName);
      } finally {
        if (handedOver == false) {
          IOUtils.deleteFilesIgnoringExceptions(directory, fileName);
        }
      }
    }

    @Override
    public void close() {
      if (spent == false) {
        spent = true;
        IOUtils.deleteFilesIgnoringExceptions(directory, fileName);
      }
    }
  }

  /**
   * Vectors in one block of merged records. Most of the memory this costs is the encoded records of
   * two blocks: 5.5 MB each at 1024 dimensions with 1-bit codes and 4-bit queries.
   */
  static final int QUANTIZE_BLOCK_SIZE = 8192;

  /**
   * The executor that computes the centroid and quantizes a merged field. As for the HNSW graph
   * merge, with more than one merge worker this is the format's executor if it has one and the
   * merge's own otherwise; with one worker, or without either executor, tasks run on the merging
   * thread.
   */
  private TaskExecutor mergeExecutor(MergeState mergeState) {
    if (numMergeWorkers > 1) {
      if (mergeExec != null) {
        return mergeExec;
      }
      if (mergeState.intraMergeTaskExecutor != null) {
        return new TaskExecutor(mergeState.intraMergeTaskExecutor);
      }
    }
    return new TaskExecutor(Runnable::run);
  }

  /**
   * The source segments of a merged field, each read as the quantizer reads it: inflated from fp16
   * and normalized for COSINE. Segments without vectors are skipped, as their values cannot be
   * copied.
   */
  private static List<SourceIterator> sourceSegments(FieldInfo fieldInfo, MergeState mergeState)
      throws IOException {
    List<SourceIterator> sources = new ArrayList<>();
    for (int i = 0; i < mergeState.knnVectorsReaders.length; i++) {
      KnnVectorsReader reader = mergeState.knnVectorsReaders[i];
      if (reader == null || hasVectorValues(mergeState.fieldInfos[i], fieldInfo.name) == false) {
        continue;
      }
      FloatVectorValues values = floatingPointVectorValues(reader, fieldInfo);
      if (values == null || values.size() == 0) {
        continue;
      }
      if (fieldInfo.getVectorSimilarityFunction() == COSINE) {
        values = new NormalizedFloatVectorValues(values);
      }
      sources.add(new SourceIterator(mergeState.docMaps[i], sources.size(), values));
    }
    return sources;
  }

  /** A source segment of a merge: its vectors, walked in merged order by a {@link DocIDMerger}. */
  static final class SourceIterator extends DocIDMerger.Sub {
    final int segment;
    final FloatVectorValues values;
    final KnnVectorValues.DocIndexIterator iterator;

    SourceIterator(MergeState.DocMap docMap, int segment, FloatVectorValues values) {
      super(docMap);
      this.segment = segment;
      this.values = values;
      this.iterator = values.iterator();
    }

    @Override
    public int nextDoc() throws IOException {
      return iterator.nextDoc();
    }
  }

  /** Bytes of the corrective terms that follow each record. */
  private static final int CORRECTIONS_LENGTH = 3 * Float.BYTES + Integer.BYTES;

  /**
   * Writes the quantized records of a merged field in merged order, on one or more tasks. A {@link
   * DocIDMerger} over the source segments gives the merged order, and each task reads the source
   * segments through its own copies of their values.
   *
   * <p>For each block of up to {@code blockSize} merged documents:
   *
   * <ol>
   *   <li>the merging thread takes the next documents from the merger and notes the source segment
   *       and ordinal of each one's vector;
   *   <li>the tasks claim chunks of the block and encode them into the block's byte arrays (see
   *       {@link #parallelFor});
   *   <li>meanwhile the merging thread writes the previous block, with one call per file.
   * </ol>
   *
   * <p>So two blocks are in use, about 21 MB each at 4096 dimensions with 1-bit codes and 4-bit
   * queries. Each record goes to its fixed offset in its block, so the bytes do not depend on the
   * number of tasks. Writes stay on the merging thread, because {@code OneMergeProgress#pauseNanos}
   * expects the merge's rate limiter to pause that thread only.
   */
  static final class MergedRecordWriter {
    /** Vectors that a task claims at a time within a block. */
    static final int CHUNK_SIZE = 16;

    private final TaskExecutor executor;
    private final DocIDMerger<SourceIterator> merger;
    // [task][segment]: each task reads the source segments through its own copies
    private final FloatVectorValues[][] readers;
    private final OptimizedScalarQuantizer quantizer;
    private final ScalarEncoding encoding;
    private final float[] centroid;
    private final byte[] bits;
    private final int blockSize;
    private final int discreteDims;
    private final int indexPackedLength;
    private final int queryPackedLength;

    /**
     * Reads {@code sources} on {@code numTasks} tasks of {@code executor}, in blocks of {@code
     * blockSize} vectors, and quantizes them around {@code centroid}. A single task runs on the
     * merging thread, so it reads the source values themselves instead of copies.
     */
    MergedRecordWriter(
        TaskExecutor executor,
        int numTasks,
        List<SourceIterator> sources,
        boolean indexIsSorted,
        OptimizedScalarQuantizer quantizer,
        ScalarEncoding encoding,
        float[] centroid,
        int blockSize)
        throws IOException {
      this.executor = executor;
      this.merger = DocIDMerger.of(sources, indexIsSorted);
      this.readers = new FloatVectorValues[numTasks][sources.size()];
      for (int t = 0; t < numTasks; t++) {
        for (int s = 0; s < sources.size(); s++) {
          FloatVectorValues values = sources.get(s).values;
          readers[t][s] = numTasks == 1 ? values : values.copy();
        }
      }
      this.quantizer = quantizer;
      this.encoding = encoding;
      this.centroid = centroid;
      this.bits = new byte[] {encoding.getBits(), encoding.getQueryBits()};
      this.blockSize = blockSize;
      this.discreteDims = encoding.getDiscreteDimensions(centroid.length);
      this.indexPackedLength =
          switch (encoding) {
            case UNSIGNED_BYTE, SEVEN_BIT -> discreteDims;
            case PACKED_NIBBLE, SINGLE_BIT_QUERY_NIBBLE, DIBIT_QUERY_NIBBLE ->
                encoding.getDocPackedLength(discreteDims);
          };
      this.queryPackedLength = encoding.getQueryPackedLength(discreteDims);
    }

    /**
     * Writes the index-side records to {@code vectorData} and, if {@code queryData} is not null,
     * the query-side records to it, and adds the merged documents to {@code docsWithField}.
     */
    void write(IndexOutput vectorData, IndexOutput queryData, DocsWithFieldSet docsWithField)
        throws IOException {
      int indexLength = indexPackedLength + CORRECTIONS_LENGTH;
      int queryLength = 0;
      if (queryData != null) {
        queryLength = queryPackedLength + CORRECTIONS_LENGTH;
      }
      Block encodingBlock = new Block(blockSize, indexLength, queryLength);
      Block writtenBlock = new Block(blockSize, indexLength, queryLength); // empty at first
      boolean more;
      do {
        collectNextDocs(encodingBlock);
        // a short block means the merger is exhausted; it must not be called again
        more = encodingBlock.count == blockSize;
        // effectively final copies for the lambdas
        Block toEncode = encodingBlock;
        Block toWrite = writtenBlock;
        IORangeConsumer encode =
            (task, from, to) -> encodeVectorAndQueryData(toEncode, readers[task], from, to);
        IORunnable writePrevious = () -> writeBlock(toWrite, vectorData, queryData, docsWithField);
        parallelFor(executor, readers.length, toEncode.count, CHUNK_SIZE, encode, writePrevious);
        encodingBlock = toWrite;
        writtenBlock = toEncode;
      } while (more);
      writeBlock(writtenBlock, vectorData, queryData, docsWithField);
    }

    /**
     * Quantizes vectors {@code from} to {@code to} of {@code block}, read through {@code segments},
     * and writes their records at their final offsets in the block.
     */
    private void encodeVectorAndQueryData(
        Block block, FloatVectorValues[] segments, int from, int to) throws IOException {
      // scratch for this range: a few KB, small next to reading and quantizing its vectors
      float[] vector = new float[centroid.length];
      byte[] indexQuantized = new byte[discreteDims];
      byte[] indexPacked = indexQuantized;
      if (indexPackedLength != discreteDims) {
        indexPacked = new byte[indexPackedLength];
      }
      byte[] queryQuantized = new byte[discreteDims];
      byte[] queryPacked = new byte[queryPackedLength];
      byte[][] destinations = {indexQuantized, queryQuantized};
      DataOutput index =
          new ByteArrayDataOutput(
              block.indexRecords, from * block.indexLength, (to - from) * block.indexLength);
      DataOutput query = null;
      if (block.queryLength > 0) {
        query =
            new ByteArrayDataOutput(
                block.queryRecords, from * block.queryLength, (to - from) * block.queryLength);
      }
      for (int i = from; i < to; i++) {
        // a copy, because the quantizer centers its input in place
        float[] source = segments[block.segments[i]].vectorValue(block.ords[i]);
        System.arraycopy(source, 0, vector, 0, vector.length);
        OptimizedScalarQuantizer.QuantizationResult indexCorrections;
        if (query == null) {
          indexCorrections =
              quantizer.scalarQuantize(vector, indexQuantized, encoding.getBits(), centroid);
        } else {
          // centers the vector once and quantizes it at both bit widths: index side, then query
          OptimizedScalarQuantizer.QuantizationResult[] corrections =
              quantizer.multiScalarQuantize(vector, destinations, bits, centroid);
          indexCorrections = corrections[0];
          writeQueryRecord(query, queryQuantized, queryPacked, corrections[1]);
        }
        packIndexRecord(encoding, indexQuantized, indexPacked);
        index.writeBytes(indexPacked, indexPacked.length);
        writeCorrections(index, indexCorrections);
      }
    }

    private void collectNextDocs(Block block) throws IOException {
      int count = 0;
      for (SourceIterator sub; count < blockSize && (sub = merger.next()) != null; count++) {
        block.docs[count] = sub.mappedDocID;
        block.segments[count] = sub.segment;
        block.ords[count] = sub.iterator.index();
      }
      block.count = count;
    }

    private void writeBlock(
        Block block, IndexOutput vectorData, IndexOutput queryData, DocsWithFieldSet docsWithField)
        throws IOException {
      vectorData.writeBytes(block.indexRecords, block.count * block.indexLength);
      if (queryData != null) {
        queryData.writeBytes(block.queryRecords, block.count * block.queryLength);
      }
      for (int i = 0; i < block.count; i++) {
        docsWithField.add(block.docs[i]);
      }
    }
  }

  /** One block of merged vectors: for each, its merged doc, source segment and ordinal in it. */
  static final class Block {
    final int[] docs;
    final int[] segments;
    final int[] ords;
    // the encoded records; queryLength is 0 without query-side records
    final int indexLength;
    final int queryLength;
    final byte[] indexRecords;
    final byte[] queryRecords;
    int count;

    Block(int size, int indexLength, int queryLength) {
      this.indexLength = indexLength;
      this.queryLength = queryLength;
      docs = new int[size];
      segments = new int[size];
      ords = new int[size];
      indexRecords = new byte[size * indexLength];
      queryRecords = new byte[size * queryLength];
    }
  }

  /**
   * Like {@code IOConsumer}, for items {@code from} to {@code to} processed by task {@code task}.
   */
  @FunctionalInterface
  interface IORangeConsumer {
    void accept(int task, int from, int to) throws IOException;
  }

  /**
   * A parallel for-loop: runs {@code body} over items 0 to {@code count} on up to {@code numTasks}
   * tasks of {@code executor}. Each task claims the next {@code chunkSize} items until none are
   * left, so a slow task does not hold up the others. Task {@code t} always calls {@code body} with
   * {@code task == t}, so a body can keep state per task.
   *
   * <p>If {@code onMergingThread} is not null, it runs once on the calling thread while the tasks
   * run: the task that runs on the calling thread runs it first ({@link TaskExecutor#invokeAll}
   * always runs at least one task on the calling thread), and if none did, it runs after them.
   */
  static void parallelFor(
      TaskExecutor executor,
      int numTasks,
      int count,
      int chunkSize,
      IORangeConsumer body,
      IORunnable onMergingThread)
      throws IOException {
    Thread callingThread = Thread.currentThread();
    AtomicBoolean hookDone = new AtomicBoolean(onMergingThread == null);
    AtomicInteger nextChunk = new AtomicInteger();
    int tasksToRun = Math.clamp(Math.ceilDiv(count, chunkSize), 1, numTasks);
    List<Callable<Void>> tasks = new ArrayList<>(tasksToRun);
    for (int t = 0; t < tasksToRun; t++) {
      int task = t;
      tasks.add(() -> {
        if (Thread.currentThread() == callingThread && hookDone.compareAndSet(false, true)) {
          onMergingThread.run();
        }
        for (int from = nextChunk.getAndAdd(chunkSize);
            from < count;
            from = nextChunk.getAndAdd(chunkSize)) {
          body.accept(task, from, Math.min(count, from + chunkSize));
        }
        return null;
      });
    }
    executor.invokeAll(tasks);
    if (hookDone.compareAndSet(false, true)) {
      onMergingThread.run();
    }
  }

  /**
   * Packs a quantized index-side record from {@code scratch} into {@code dest}. {@link
   * ScalarEncoding#UNSIGNED_BYTE} and {@link ScalarEncoding#SEVEN_BIT} write the quantized bytes as
   * they are, so for them this is a copy, and callers that pass the same array for both save it.
   */
  static void packIndexRecord(ScalarEncoding encoding, byte[] scratch, byte[] dest) {
    switch (encoding) {
      case PACKED_NIBBLE -> OffHeapScalarQuantizedVectorValues.packNibbles(scratch, dest);
      case SINGLE_BIT_QUERY_NIBBLE -> OptimizedScalarQuantizer.packAsBinary(scratch, dest);
      case DIBIT_QUERY_NIBBLE -> OptimizedScalarQuantizer.transposeDibit(scratch, dest);
      case UNSIGNED_BYTE, SEVEN_BIT -> {
        if (dest != scratch) {
          System.arraycopy(scratch, 0, dest, 0, scratch.length);
        }
      }
    }
  }

  @Override
  public void close() throws IOException {
    // Query-side records are deliberately not released here: this writer is closed before the
    // caller can open the reader a merge scorer needs, so every handle it handed out is pending.
    IOUtils.close(meta, vectorData, rawVectorDelegate);
  }

  static float[] getCentroid(KnnVectorsReader vectorsReader, String fieldName) {
    vectorsReader = vectorsReader.unwrapReaderForField(fieldName);
    if (vectorsReader instanceof Lucene104ScalarQuantizedVectorsReader reader) {
      return reader.getCentroid(fieldName);
    }
    return null;
  }

  /**
   * Returns the reader's vectors viewed as fp32, inflating fp16 and widening bytes on read, or null
   * when the field is absent from this reader.
   */
  private static FloatVectorValues floatingPointVectorValues(
      KnnVectorsReader reader, FieldInfo fieldInfo) throws IOException {
    return switch (fieldInfo.getVectorEncoding()) {
      case FLOAT32 -> reader.getFloatVectorValues(fieldInfo.name);
      case FLOAT16 -> {
        Float16VectorValues f16 = reader.getFloat16VectorValues(fieldInfo.name);
        yield f16 == null ? null : new Float16AsFloatVectorValues(f16);
      }
      case BYTE -> {
        ByteVectorValues bytes = reader.getByteVectorValues(fieldInfo.name);
        yield bytes == null ? null : new ByteAsFloatVectorValues(bytes);
      }
    };
  }

  /**
   * Computes the centroid of the merged vectors into {@code mergedCentroid} and returns their
   * count. Recomputing it reads every vector, on up to {@code workers} tasks of {@code executor};
   * with one worker, pass an executor that runs tasks on the calling thread.
   */
  static int mergeAndRecalculateCentroids(
      MergeState mergeState,
      FieldInfo fieldInfo,
      float[] mergedCentroid,
      TaskExecutor executor,
      int workers)
      throws IOException {
    boolean recalculate = false;
    int totalVectorCount = 0;
    for (int i = 0; i < mergeState.knnVectorsReaders.length; i++) {
      KnnVectorsReader knnVectorsReader = mergeState.knnVectorsReaders[i];
      if (knnVectorsReader == null || !hasVectorValues(mergeState.fieldInfos[i], fieldInfo.name)) {
        continue;
      }
      KnnVectorValues values = floatingPointVectorValues(knnVectorsReader, fieldInfo);
      if (values == null) {
        continue;
      }
      int vectorCount = values.size();
      if (vectorCount == 0) {
        continue;
      }
      float[] centroid = getCentroid(knnVectorsReader, fieldInfo.name);
      totalVectorCount += vectorCount;
      // If there aren't centroids, or previously clustered with more than one cluster
      // or if there are deleted docs, we must recalculate the centroid
      if (centroid == null || mergeState.liveDocs[i] != null) {
        recalculate = true;
        break;
      }
      for (int j = 0; j < centroid.length; j++) {
        mergedCentroid[j] += centroid[j] * vectorCount;
      }
    }
    if (totalVectorCount == 0) {
      return 0;
    } else if (recalculate) {
      return calculateCentroid(mergeState, fieldInfo, mergedCentroid, executor, workers);
    } else {
      for (int j = 0; j < mergedCentroid.length; j++) {
        mergedCentroid[j] = mergedCentroid[j] / totalVectorCount;
      }
      if (fieldInfo.getVectorSimilarityFunction() == COSINE) {
        VectorUtil.l2normalize(mergedCentroid);
      }
      return totalVectorCount;
    }
  }

  /**
   * Live vectors that one task sums when a merge recomputes the centroid. Fixed, so that the
   * centroid does not depend on the number of workers.
   */
  static final int CENTROID_CHUNK_SIZE = 1024;

  static int calculateCentroid(
      MergeState mergeState,
      FieldInfo fieldInfo,
      float[] centroid,
      TaskExecutor executor,
      int workers)
      throws IOException {
    assert supportsQuantization(fieldInfo.getVectorEncoding());
    // clear out the centroid
    Arrays.fill(centroid, 0);
    double[] sums = new double[centroid.length];
    int count = 0;
    for (int i = 0; i < mergeState.knnVectorsReaders.length; i++) {
      KnnVectorsReader knnVectorsReader = mergeState.knnVectorsReaders[i];
      if (knnVectorsReader == null || !hasVectorValues(mergeState.fieldInfos[i], fieldInfo.name)) {
        continue;
      }
      count +=
          accumulateCentroid(
              knnVectorsReader, fieldInfo, mergeState.liveDocs[i], sums, executor, workers);
    }
    if (count == 0) {
      return count;
    }
    for (int i = 0; i < centroid.length; i++) {
      centroid[i] = (float) (sums[i] / count);
    }
    if (fieldInfo.getVectorSimilarityFunction() == COSINE) {
      VectorUtil.l2normalize(centroid);
    }
    return count;
  }

  private static int accumulateCentroid(
      KnnVectorsReader reader,
      FieldInfo fieldInfo,
      Bits liveDocs,
      double[] sums,
      TaskExecutor executor,
      int workers)
      throws IOException {
    FloatVectorValues vectorValues = floatingPointVectorValues(reader, fieldInfo);
    if (vectorValues == null) {
      return 0;
    }
    return sumVectors(vectorValues, liveDocs, sums, executor, workers);
  }

  /**
   * Adds the live vectors of {@code values} to {@code sums} and returns how many there are. The
   * merging thread collects the ordinals of up to {@code numWorkers} chunks of {@link
   * #CENTROID_CHUNK_SIZE} live vectors at a time, the tasks each sum one chunk in doubles (see
   * {@link #parallelFor}), and the merging thread adds the chunk sums in chunk order. So the result
   * does not depend on the number of workers.
   */
  static int sumVectors(
      FloatVectorValues values, Bits liveDocs, double[] sums, TaskExecutor executor, int numWorkers)
      throws IOException {
    int numTasks = Math.clamp(Math.ceilDiv(values.size(), CENTROID_CHUNK_SIZE), 1, numWorkers);
    // each task reads through its own copy; a single task runs on the merging thread
    FloatVectorValues[] readers = new FloatVectorValues[numTasks];
    for (int t = 0; t < numTasks; t++) {
      readers[t] = numTasks == 1 ? values : values.copy();
    }
    int[] ords = new int[numTasks * CENTROID_CHUNK_SIZE];
    double[][] chunkSums = new double[numTasks][sums.length];
    KnnVectorValues.DocIndexIterator iterator = values.iterator();
    int count = 0;
    int live;
    do {
      live = nextLiveOrds(iterator, liveDocs, ords);
      IORangeConsumer sumChunk =
          (task, from, to) -> {
            assert from % CENTROID_CHUNK_SIZE == 0 && to - from <= CENTROID_CHUNK_SIZE;
            double[] chunkSum = chunkSums[from / CENTROID_CHUNK_SIZE];
            Arrays.fill(chunkSum, 0);
            for (int i = from; i < to; i++) {
              float[] vector = readers[task].vectorValue(ords[i]);
              for (int d = 0; d < vector.length; d++) {
                chunkSum[d] += vector[d];
              }
            }
          };
      parallelFor(executor, numTasks, live, CENTROID_CHUNK_SIZE, sumChunk, null);
      for (int c = 0; c < Math.ceilDiv(live, CENTROID_CHUNK_SIZE); c++) {
        for (int d = 0; d < sums.length; d++) {
          sums[d] += chunkSums[c][d];
        }
      }
      count += live;
    } while (live == ords.length);
    return count;
  }

  /**
   * Fills {@code ords} with the ordinals of the next live vectors of {@code iterator}, and returns
   * how many it found; fewer than {@code ords.length} means the iterator is exhausted.
   */
  private static int nextLiveOrds(
      KnnVectorValues.DocIndexIterator iterator, Bits liveDocs, int[] ords) throws IOException {
    int count = 0;
    while (count < ords.length) {
      int doc = iterator.nextDoc();
      if (doc == NO_MORE_DOCS) {
        break;
      }
      if (liveDocs == null || liveDocs.get(doc)) {
        ords[count++] = iterator.index();
      }
    }
    return count;
  }

  @Override
  public long ramBytesUsed() {
    long total = SHALLOW_RAM_BYTES_USED;
    // The rawVectorDelegate tracks the flat vector data for every field; our FieldWriter adds the
    // quantization-specific overhead (magnitudes, dimensionSums) on top.
    total += rawVectorDelegate.ramBytesUsed();
    for (FieldWriter<?> field : fields) {
      // quantizationOverheadBytesUsed() intentionally excludes flatFieldVectorsWriter
      // because rawVectorDelegate.ramBytesUsed() already accounts for all flat vector
      // data at the writer level. Calling field.ramBytesUsed() here would double-count.
      total += field.quantizationOverheadBytesUsed();
    }
    return total;
  }

  abstract static class FieldWriter<T> extends FlatFieldVectorsWriter<T> {
    private static final long SHALLOW_SIZE = shallowSizeOfInstance(FieldWriter.class);
    protected final FieldInfo fieldInfo;
    private boolean finished;
    protected final FlatFieldVectorsWriter<T> flatFieldVectorsWriter;
    private final float[] dimensionSums;
    private final FloatArrayList magnitudes = new FloatArrayList();
    protected final int dim;

    FieldWriter(FieldInfo fieldInfo, FlatFieldVectorsWriter<T> flatFieldVectorsWriter) {
      this.fieldInfo = fieldInfo;
      this.flatFieldVectorsWriter = flatFieldVectorsWriter;
      this.dim = fieldInfo.getVectorDimension();
      this.dimensionSums = new float[dim];
    }

    @SuppressWarnings("unchecked")
    static FieldWriter<?> create(
        FieldInfo fieldInfo, FlatFieldVectorsWriter<?> flatFieldVectorsWriter) {
      return switch (fieldInfo.getVectorEncoding()) {
        case BYTE ->
            new ByteFieldWriter(fieldInfo, (FlatFieldVectorsWriter<byte[]>) flatFieldVectorsWriter);
        case FLOAT32 ->
            new Float32FieldWriter(
                fieldInfo, (FlatFieldVectorsWriter<float[]>) flatFieldVectorsWriter);
        case FLOAT16 ->
            new Float16FieldWriter(
                fieldInfo, (FlatFieldVectorsWriter<short[]>) flatFieldVectorsWriter);
      };
    }

    @Override
    public List<T> getVectors() {
      return flatFieldVectorsWriter.getVectors();
    }

    @Override
    public T copyValue(T vectorValue) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void addValue(int docID, T vectorValue) throws IOException {
      flatFieldVectorsWriter.addValue(docID, vectorValue);
      accumulate(vectorValue);
    }

    /**
     * Adds the batch to the flat writer, then accumulates the new vectors. The flat writer records
     * nothing if the cursor throws, so neither does this writer.
     */
    @Override
    public void addDenseValues(int firstDocID, VectorValuesCursor<T> values) throws IOException {
      final int firstOrd = getVectors().size();
      flatFieldVectorsWriter.addDenseValues(firstDocID, values);
      final List<T> vectors = getVectors();
      for (int ord = firstOrd; ord < vectors.size(); ord++) {
        accumulate(vectors.get(ord));
      }
    }

    /** Adds a stored vector to the centroid sums and caches its magnitude when COSINE. */
    abstract void accumulate(T vector);

    @Override
    public DocsWithFieldSet getDocsWithFieldSet() {
      return flatFieldVectorsWriter.getDocsWithFieldSet();
    }

    @Override
    public void finish() throws IOException {
      if (finished) {
        return;
      }
      assert flatFieldVectorsWriter.isFinished();
      finished = true;
    }

    @Override
    public boolean isFinished() {
      return finished && flatFieldVectorsWriter.isFinished();
    }

    /**
     * The ordinal's stored vector as fp32, ready for quantization. Scaled to unit length for
     * COSINE. DOT_PRODUCT vectors are expected to already be unit length.
     */
    abstract float[] floatVectorValue(int ord);

    /**
     * Adds {@code vector} to the centroid sums, unit-scaled when COSINE, and caches its magnitude
     * for {@link #scaleToUnitLength}.
     */
    protected final void accumulateFloats(float[] vector) {
      if (fieldInfo.getVectorSimilarityFunction() == COSINE) {
        float dp = VectorUtil.dotProduct(vector, vector);
        float divisor = (float) Math.sqrt(dp);
        magnitudes.add(divisor);
        for (int i = 0; i < vector.length; i++) {
          dimensionSums[i] += (vector[i] / divisor);
        }
      } else {
        for (int i = 0; i < vector.length; i++) {
          dimensionSums[i] += vector[i];
        }
      }
    }

    /**
     * Returns the mean of the accumulated vectors, unit-length for COSINE, used as the quantization
     * centroid. All zeroes when no vectors were added.
     */
    protected final float[] computeCentroid() {
      float[] centroid = new float[dim];
      int vectorCount = getVectors().size();
      if (vectorCount > 0) {
        for (int i = 0; i < dim; i++) {
          centroid[i] = dimensionSums[i] / vectorCount;
        }
        if (fieldInfo.getVectorSimilarityFunction() == COSINE) {
          VectorUtil.l2normalize(centroid);
        }
      }
      return centroid;
    }

    /**
     * Writes {@code src} into {@code dst} scaled to unit length, using the magnitude cached for
     * {@code ord}. The two arrays may be the same.
     */
    protected final void scaleToUnitLength(float[] src, float[] dst, int ord) {
      float magnitude = magnitudes.get(ord);
      for (int i = 0; i < src.length; i++) {
        dst[i] = src[i] / magnitude;
      }
    }

    /**
     * Returns the RAM usage of quantization-specific state only (magnitudes, dimensionSums, shallow
     * object overhead). The underlying flat vector data is tracked separately by the
     * rawVectorDelegate at the writer level to avoid double-counting.
     */
    long quantizationOverheadBytesUsed() {
      long size = SHALLOW_SIZE;
      size += magnitudes.ramBytesUsed();
      size += RamUsageEstimator.sizeOf(dimensionSums);
      return size;
    }

    @Override
    public long ramBytesUsed() {
      long size = quantizationOverheadBytesUsed();
      size += flatFieldVectorsWriter.ramBytesUsed();
      return size;
    }
  }

  private static class Float32FieldWriter extends FieldWriter<float[]> {
    private final float[] normalized;

    Float32FieldWriter(
        FieldInfo fieldInfo, FlatFieldVectorsWriter<float[]> flatFieldVectorsWriter) {
      super(fieldInfo, flatFieldVectorsWriter);
      this.normalized = new float[dim];
    }

    @Override
    void accumulate(float[] vector) {
      accumulateFloats(vector);
    }

    @Override
    float[] floatVectorValue(int ord) {
      float[] vector = flatFieldVectorsWriter.getVectors().get(ord);
      if (fieldInfo.getVectorSimilarityFunction() == COSINE) {
        scaleToUnitLength(vector, normalized, ord);
        return normalized;
      }
      return vector;
    }

    @Override
    long quantizationOverheadBytesUsed() {
      return super.quantizationOverheadBytesUsed() + RamUsageEstimator.sizeOf(normalized);
    }
  }

  private static class Float16FieldWriter extends FieldWriter<short[]> {
    private final float[] inflated;

    Float16FieldWriter(
        FieldInfo fieldInfo, FlatFieldVectorsWriter<short[]> flatFieldVectorsWriter) {
      super(fieldInfo, flatFieldVectorsWriter);
      this.inflated = new float[dim];
    }

    @Override
    void accumulate(short[] vector) {
      inflate(vector);
      accumulateFloats(inflated);
    }

    @Override
    float[] floatVectorValue(int ord) {
      inflate(flatFieldVectorsWriter.getVectors().get(ord));
      if (fieldInfo.getVectorSimilarityFunction() == COSINE) {
        scaleToUnitLength(inflated, inflated, ord);
      }
      return inflated;
    }

    /** Inflates an fp16 vector into {@link #inflated}. */
    private void inflate(short[] vectorValue) {
      for (int i = 0; i < vectorValue.length; i++) {
        inflated[i] = Float.float16ToFloat(vectorValue[i]);
      }
    }

    @Override
    long quantizationOverheadBytesUsed() {
      return super.quantizationOverheadBytesUsed() + RamUsageEstimator.sizeOf(inflated);
    }
  }

  /**
   * Quantizes byte vectors by widening each component to float as is. The raw tier keeps the bytes,
   * so the codes are computed from exactly the values that rescoring later reads. Widening without
   * a scale multiplies every vector by the same constant, which changes scores but not their order;
   * the field should use {@code MAXIMUM_INNER_PRODUCT}, since the float {@code DOT_PRODUCT} score
   * assumes unit vectors and clips at zero.
   */
  private static class ByteFieldWriter extends FieldWriter<byte[]> {
    private final float[] widened;

    ByteFieldWriter(FieldInfo fieldInfo, FlatFieldVectorsWriter<byte[]> flatFieldVectorsWriter) {
      super(fieldInfo, flatFieldVectorsWriter);
      this.widened = new float[dim];
    }

    @Override
    void accumulate(byte[] vector) {
      widen(vector);
      accumulateFloats(widened);
    }

    @Override
    float[] floatVectorValue(int ord) {
      widen(flatFieldVectorsWriter.getVectors().get(ord));
      if (fieldInfo.getVectorSimilarityFunction() == COSINE) {
        scaleToUnitLength(widened, widened, ord);
      }
      return widened;
    }

    /** Widens a byte vector into {@link #widened}. */
    private void widen(byte[] vectorValue) {
      for (int i = 0; i < vectorValue.length; i++) {
        widened[i] = vectorValue[i];
      }
    }

    @Override
    long quantizationOverheadBytesUsed() {
      return super.quantizationOverheadBytesUsed() + RamUsageEstimator.sizeOf(widened);
    }
  }

  /** Whether fields of this encoding can have quantized vectors alongside the raw ones. */
  static boolean supportsQuantization(VectorEncoding encoding) {
    return encoding.isFloatingPoint() || encoding == VectorEncoding.BYTE;
  }

  /**
   * Whether this writer quantizes fields of this encoding. Floating-point fields always get
   * quantized vectors; byte fields only if the format opted in.
   */
  private boolean quantizes(VectorEncoding encoding) {
    return encoding.isFloatingPoint()
        || (byteVectorQuantization != ByteVectorQuantization.RAW
            && encoding == VectorEncoding.BYTE);
  }

  /** Whether merges of fields of this encoding build the graph from the quantized vectors. */
  private boolean buildsMergeGraphFromQuantized(VectorEncoding encoding) {
    return encoding.isFloatingPoint()
        || (byteVectorQuantization == ByteVectorQuantization.QUANTIZED_MERGE_GRAPH
            && encoding == VectorEncoding.BYTE);
  }

  /**
   * Exposes a {@link Float16VectorValues} as {@link FloatVectorValues}, inflating fp16 to fp32 on
   * read, so the merge path can reuse the fp32 quantization classes.
   */
  static final class Float16AsFloatVectorValues extends FloatVectorValues {
    private final Float16VectorValues values;
    private final float[] floatVector;

    Float16AsFloatVectorValues(Float16VectorValues values) {
      this.values = values;
      this.floatVector = new float[values.dimension()];
    }

    @Override
    public int dimension() {
      return values.dimension();
    }

    @Override
    public int size() {
      return values.size();
    }

    @Override
    public int ordToDoc(int ord) {
      return values.ordToDoc(ord);
    }

    @Override
    public float[] vectorValue(int ord) throws IOException {
      short[] v = values.vectorValue(ord);
      for (int i = 0; i < v.length; i++) {
        floatVector[i] = Float.float16ToFloat(v[i]);
      }
      return floatVector;
    }

    @Override
    public DocIndexIterator iterator() {
      return values.iterator();
    }

    @Override
    public Float16AsFloatVectorValues copy() throws IOException {
      return new Float16AsFloatVectorValues(values.copy());
    }
  }

  /**
   * Exposes a {@link ByteVectorValues} as {@link FloatVectorValues}, widening each byte to float as
   * is, so the merge path can reuse the fp32 quantization classes.
   */
  static final class ByteAsFloatVectorValues extends FloatVectorValues {
    private final ByteVectorValues values;
    private final float[] floatVector;

    ByteAsFloatVectorValues(ByteVectorValues values) {
      this.values = values;
      this.floatVector = new float[values.dimension()];
    }

    @Override
    public int dimension() {
      return values.dimension();
    }

    @Override
    public int size() {
      return values.size();
    }

    @Override
    public int ordToDoc(int ord) {
      return values.ordToDoc(ord);
    }

    @Override
    public float[] vectorValue(int ord) throws IOException {
      byte[] v = values.vectorValue(ord);
      for (int i = 0; i < v.length; i++) {
        floatVector[i] = v[i];
      }
      return floatVector;
    }

    @Override
    public DocIndexIterator iterator() {
      return values.iterator();
    }

    @Override
    public ByteAsFloatVectorValues copy() throws IOException {
      return new ByteAsFloatVectorValues(values.copy());
    }
  }
}
