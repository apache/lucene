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

import static org.apache.lucene.codecs.lucene104.Lucene104ScalarQuantizedVectorsFormat.VECTOR_DATA_EXTENSION;
import static org.apache.lucene.codecs.lucene104.Lucene104ScalarQuantizedVectorsFormat.writeQueryRecord;
import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsReader.readSimilarityFunction;
import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsReader.readVectorEncoding;
import static org.apache.lucene.search.DocIdSetIterator.NO_MORE_DOCS;

import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.hnsw.FlatVectorsReader;
import org.apache.lucene.codecs.hnsw.FlatVectorsScorer;
import org.apache.lucene.codecs.lucene95.OrdToDocDISIReaderConfiguration;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DocsWithFieldSet;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.Float16VectorValues;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.search.VectorScorer;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FileDataHint;
import org.apache.lucene.store.FileTypeHint;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.hnsw.CloseableRandomVectorScorerSupplier;
import org.apache.lucene.util.hnsw.RandomVectorScorer;
import org.apache.lucene.util.hnsw.RandomVectorScorerSupplier;
import org.apache.lucene.util.quantization.OptimizedScalarQuantizer;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues.ScalarEncoding;
import org.apache.lucene.util.quantization.QuantizedVectorsReader;
import org.apache.lucene.util.quantization.ScalarQuantizer;

/**
 * Reader for scalar quantized vectors in the Lucene 10.4 format.
 *
 * @lucene.experimental
 */
public class Lucene104ScalarQuantizedVectorsReader extends FlatVectorsReader
    implements QuantizedVectorsReader {

  private static final long SHALLOW_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(Lucene104ScalarQuantizedVectorsReader.class);

  private final Map<String, FieldEntry> fields;
  private final IndexInput quantizedVectorData;
  private final FlatVectorsReader rawVectorsReader;
  private final Lucene104ScalarQuantizedVectorScorer vectorScorer;
  private final IOContext dataContext;
  private final Directory directory;
  private final String quantizedVectorDataFN;
  // the reader this one was created from
  private final Lucene104ScalarQuantizedVectorsReader original;
  // opened lazily for merges and sequential reads, closed with this reader, guarded by this
  private IndexInput mergeQuantizedVectorData;
  private IndexInput sequentialQuantizedVectorData;
  // guarded by this
  private boolean closed;
  public static final int EXHAUSTIVE_BULK_SCORE_ORDS = 64;

  public Lucene104ScalarQuantizedVectorsReader(
      SegmentReadState state,
      FlatVectorsReader rawVectorsReader,
      Lucene104ScalarQuantizedVectorScorer vectorsScorer)
      throws IOException {
    this.fields = new HashMap<>();
    this.vectorScorer = vectorsScorer;
    this.rawVectorsReader = rawVectorsReader;
    this.directory = state.directory;
    this.original = this;
    // how these are read is up to whoever wraps this format
    this.dataContext = state.context.union(FileTypeHint.DATA, FileDataHint.KNN_VECTORS);
    this.quantizedVectorDataFN =
        IndexFileNames.segmentFileName(
            state.segmentInfo.name, state.segmentSuffix, VECTOR_DATA_EXTENSION);
    int versionMeta = -1;
    String metaFileName =
        IndexFileNames.segmentFileName(
            state.segmentInfo.name,
            state.segmentSuffix,
            Lucene104ScalarQuantizedVectorsFormat.META_EXTENSION);
    try (ChecksumIndexInput meta = state.directory.openChecksumInput(metaFileName)) {
      Throwable priorE = null;
      try {
        versionMeta =
            CodecUtil.checkIndexHeader(
                meta,
                Lucene104ScalarQuantizedVectorsFormat.META_CODEC_NAME,
                Lucene104ScalarQuantizedVectorsFormat.VERSION_START,
                Lucene104ScalarQuantizedVectorsFormat.VERSION_CURRENT,
                state.segmentInfo.getId(),
                state.segmentSuffix);
        readFields(meta, state.fieldInfos);
      } catch (Throwable exception) {
        priorE = exception;
      } finally {
        CodecUtil.checkFooter(meta, priorE);
      }

      quantizedVectorData =
          openDataInput(
              state,
              versionMeta,
              quantizedVectorDataFN,
              Lucene104ScalarQuantizedVectorsFormat.VECTOR_DATA_CODEC_NAME,
              dataContext);
    } catch (Throwable t) {
      IOUtils.closeWhileSuppressingExceptions(t, this);
      throw t;
    }
  }

  /**
   * Copy constructor for {@link #getMergeInstance()}: the copy shares {@code reader}'s open state
   * and reads raw vectors through {@code rawVectorsReader}, normally the original raw reader's
   * merge instance. It is used only by the merging thread and is never closed: {@link
   * #finishMerge()} releases the raw merge instance.
   */
  protected Lucene104ScalarQuantizedVectorsReader(
      Lucene104ScalarQuantizedVectorsReader reader, FlatVectorsReader rawVectorsReader) {
    this(reader, rawVectorsReader, reader.quantizedVectorData);
  }

  /**
   * Copy constructor for {@link #getMergeInstance()}: reads raw vectors through {@code
   * rawVectorsReader} and quantized vectors through {@code quantizedVectorData}.
   */
  protected Lucene104ScalarQuantizedVectorsReader(
      Lucene104ScalarQuantizedVectorsReader reader,
      FlatVectorsReader rawVectorsReader,
      IndexInput quantizedVectorData) {
    this.fields = reader.fields;
    this.quantizedVectorData = quantizedVectorData;
    this.rawVectorsReader = rawVectorsReader;
    this.vectorScorer = reader.vectorScorer;
    this.dataContext = reader.dataContext;
    this.directory = reader.directory;
    this.quantizedVectorDataFN = reader.quantizedVectorDataFN;
    this.original = reader.original;
  }

  /**
   * Returns a copy of this reader that reads raw and quantized vectors through merge-optimized
   * inputs. A subclass must override this method and build its own copy through the {@link
   * #Lucene104ScalarQuantizedVectorsReader(Lucene104ScalarQuantizedVectorsReader,
   * FlatVectorsReader, IndexInput) copy constructor}, or its merge instance will be a plain {@code
   * Lucene104ScalarQuantizedVectorsReader}.
   */
  @Override
  public FlatVectorsReader getMergeInstance() throws IOException {
    IndexInput quantizedData = original.mergeQuantizedVectorData();
    FlatVectorsReader rawMergeInstance = rawVectorsReader.getMergeInstance();
    if (rawMergeInstance == rawVectorsReader && quantizedData == quantizedVectorData) {
      return this;
    }
    return new Lucene104ScalarQuantizedVectorsReader(
        this,
        rawMergeInstance,
        quantizedData == quantizedVectorData ? quantizedData : quantizedData.clone());
  }

  /** Returns the quantized input for merges, opening the data file again if needed. */
  private synchronized IndexInput mergeQuantizedVectorData() throws IOException {
    assert original == this;
    ensureOpen();
    if (mergeQuantizedVectorData == null) {
      mergeQuantizedVectorData =
          quantizedVectorDataFor(
              IOContext.merge().withHints(sequentialHints()), sequentialQuantizedVectorData);
    }
    return mergeQuantizedVectorData;
  }

  /**
   * Returns the quantized input for sequential reads by searches, opening the data file again if
   * needed.
   */
  private synchronized IndexInput sequentialQuantizedVectorData() throws IOException {
    assert original == this;
    ensureOpen();
    if (sequentialQuantizedVectorData == null) {
      // read by searches, even on a reader a merge opened
      sequentialQuantizedVectorData =
          quantizedVectorDataFor(
              IOContext.DEFAULT.withHints(sequentialHints()), mergeQuantizedVectorData);
    }
    return sequentialQuantizedVectorData;
  }

  /** Returns an input efficient for {@code context}, opening the data file again if none is. */
  private IndexInput quantizedVectorDataFor(IOContext context, IndexInput other)
      throws IOException {
    if (quantizedVectorData.isEfficientFor(context)) {
      return quantizedVectorData;
    }
    if (other != null && other.isEfficientFor(context)) {
      return other;
    }
    try {
      return directory.openInput(quantizedVectorDataFN, context);
    } catch (FileNotFoundException | NoSuchFileException _) {
      // an open reader outlives its files, so read through the input it already holds
      return quantizedVectorData;
    }
  }

  private void ensureOpen() {
    if (closed) {
      throw new AlreadyClosedException("this reader is closed");
    }
  }

  /** Returns the hints of the quantized data file with sequential access. */
  private IOContext.FileOpenHint[] sequentialHints() {
    return Stream.concat(
            dataContext.removeHints(DataAccessHint.class), Stream.of(DataAccessHint.SEQUENTIAL))
        .toArray(IOContext.FileOpenHint[]::new);
  }

  @Override
  public void finishMerge() throws IOException {
    rawVectorsReader.finishMerge();
  }

  private void readFields(ChecksumIndexInput meta, FieldInfos infos) throws IOException {
    for (int fieldNumber = meta.readInt(); fieldNumber != -1; fieldNumber = meta.readInt()) {
      FieldInfo info = infos.fieldInfo(fieldNumber);
      if (info == null) {
        throw new CorruptIndexException("Invalid field number: " + fieldNumber, meta);
      }
      FieldEntry fieldEntry = readField(meta, info);
      validateFieldEntry(info, fieldEntry);
      fields.put(info.name, fieldEntry);
    }
  }

  static void validateFieldEntry(FieldInfo info, FieldEntry fieldEntry) {
    int dimension = info.getVectorDimension();
    if (dimension != fieldEntry.dimension) {
      throw new IllegalStateException(
          "Inconsistent vector dimension for field=\""
              + info.name
              + "\"; "
              + dimension
              + " != "
              + fieldEntry.dimension);
    }

    long numQuantizedVectorBytes =
        Math.multiplyExact(
            (fieldEntry.scalarEncoding.getDocPackedLength(dimension)
                + (Float.BYTES * 3)
                + Integer.BYTES),
            (long) fieldEntry.size);
    if (numQuantizedVectorBytes != fieldEntry.vectorDataLength) {
      throw new IllegalStateException(
          "vector data length "
              + fieldEntry.vectorDataLength
              + " not matching size = "
              + fieldEntry.size
              + " * (dims="
              + dimension
              + " + 16"
              + ") = "
              + numQuantizedVectorBytes);
    }
  }

  @Override
  public FlatVectorsScorer getFlatVectorScorer(String field) throws IOException {
    return vectorScorer;
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(String field, float[] target) throws IOException {
    FieldEntry fi = fields.get(field);
    if (fi == null) {
      return null;
    }
    return vectorScorer.getRandomVectorScorer(
        fi.similarityFunction, loadQuantizedVectorValues(fi), target);
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(String field, byte[] target) throws IOException {
    return rawVectorsReader.getRandomVectorScorer(field, target);
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(String field, short[] target) throws IOException {
    FieldEntry fi = fields.get(field);
    if (fi == null) {
      return null;
    }
    return vectorScorer.getRandomVectorScorer(
        fi.similarityFunction, loadQuantizedVectorValues(fi), target);
  }

  @Override
  public void checkIntegrity(MergePolicy.OneMerge merge) throws IOException {
    rawVectorsReader.checkIntegrity(merge);
    CodecUtil.checksumEntireFile(quantizedVectorData, merge);
  }

  @Override
  public FloatVectorValues getFloatVectorValues(String field) throws IOException {
    return withQuantized(
        field, () -> rawVectorsReader.getFloatVectorValues(field), () -> quantizedVectorData);
  }

  @Override
  public FloatVectorValues getFloatVectorValues(String field, DataAccessHint access)
      throws IOException {
    return withQuantized(
        field,
        () -> rawVectorsReader.getFloatVectorValues(field, access),
        access == DataAccessHint.SEQUENTIAL
            ? original::sequentialQuantizedVectorData
            : () -> quantizedVectorData);
  }

  /** The raw vectors of {@code field} paired with its quantized vectors. */
  private FloatVectorValues withQuantized(
      String field,
      IOSupplier<FloatVectorValues> rawValues,
      IOSupplier<IndexInput> quantizedDataSupplier)
      throws IOException {
    FieldEntry fi = fields.get(field);
    if (fi == null) {
      return null;
    }
    if (fi.vectorEncoding != VectorEncoding.FLOAT32) {
      throw new IllegalArgumentException(
          "field=\""
              + field
              + "\" is encoded as: "
              + fi.vectorEncoding
              + " expected: "
              + VectorEncoding.FLOAT32);
    }

    IndexInput quantizedData = quantizedDataSupplier.get();
    FloatVectorValues rawFloatVectorValues = rawValues.get();

    OffHeapScalarQuantizedVectorValues sqvv = loadQuantizedVectorValues(fi, quantizedData);

    if (rawFloatVectorValues.size() == 0) {
      // Full-precision vectors were dropped. Wrap the dequantizing read view with sqvv so scorer()
      // stays quantized (as in the full-precision branch) while vectorValue()/rescorer()
      // dequantize.
      // Passing the dequantized view straight to a scorer would misroute to the non-quantized flat
      // scorer over the quantized slice.
      FloatVectorValues dequantizedRawVectorValues =
          OffHeapScalarQuantizedFloatVectorValues.load(
              fi.ordToDocDISIReaderConfiguration,
              fi.dimension,
              fi.size,
              fi.scalarEncoding,
              fi.similarityFunction,
              vectorScorer,
              fi.centroid,
              fi.vectorDataOffset,
              fi.vectorDataLength,
              quantizedData);
      return new ScalarQuantizedVectorValues(dequantizedRawVectorValues, sqvv);
    }

    return new ScalarQuantizedVectorValues(rawFloatVectorValues, sqvv);
  }

  @Override
  public ByteVectorValues getByteVectorValues(String field) throws IOException {
    return rawVectorsReader.getByteVectorValues(field);
  }

  @Override
  public Float16VectorValues getFloat16VectorValues(String field) throws IOException {
    FieldEntry fi = fields.get(field);
    if (fi == null) {
      return null;
    }
    if (fi.vectorEncoding != VectorEncoding.FLOAT16) {
      throw new IllegalArgumentException(
          "field=\""
              + field
              + "\" is encoded as: "
              + fi.vectorEncoding
              + " expected: "
              + VectorEncoding.FLOAT16);
    }

    Float16VectorValues rawFloat16VectorValues = rawVectorsReader.getFloat16VectorValues(field);

    OffHeapScalarQuantizedVectorValues sqvv = loadQuantizedVectorValues(fi);

    if (rawFloat16VectorValues.size() == 0) {
      // The raw float16 vectors were dropped, so reads reconstruct values by dequantizing. Pair
      // that view with sqvv so scorer() scores in quantized space while vectorValue() and
      // rescorer() dequantize.
      Float16VectorValues dequantizedRawVectorValues =
          OffHeapScalarQuantizedFloat16VectorValues.load(
              fi.ordToDocDISIReaderConfiguration,
              fi.dimension,
              fi.size,
              fi.scalarEncoding,
              fi.similarityFunction,
              vectorScorer,
              fi.centroid,
              fi.vectorDataOffset,
              fi.vectorDataLength,
              quantizedVectorData);
      return new ScalarQuantizedFloat16VectorValues(dequantizedRawVectorValues, sqvv);
    }

    return new ScalarQuantizedFloat16VectorValues(rawFloat16VectorValues, sqvv);
  }

  @Override
  public void search(String field, byte[] target, KnnCollector knnCollector, AcceptDocs acceptDocs)
      throws IOException {
    rawVectorsReader.search(field, target, knnCollector, acceptDocs);
  }

  @Override
  public void search(String field, float[] target, KnnCollector knnCollector, AcceptDocs acceptDocs)
      throws IOException {
    if (knnCollector.k() == 0) return;
    exhaustiveBulkScore(getRandomVectorScorer(field, target), knnCollector, acceptDocs);
  }

  @Override
  public void search(String field, short[] target, KnnCollector knnCollector, AcceptDocs acceptDocs)
      throws IOException {
    if (knnCollector.k() == 0) return;
    exhaustiveBulkScore(getRandomVectorScorer(field, target), knnCollector, acceptDocs);
  }

  /**
   * Scores every accepted vector with the given scorer, collecting into {@code knnCollector}.
   * Scoring happens in batches of {@link #EXHAUSTIVE_BULK_SCORE_ORDS} ordinals.
   */
  private static void exhaustiveBulkScore(
      RandomVectorScorer scorer, KnnCollector knnCollector, AcceptDocs acceptDocs)
      throws IOException {
    if (scorer == null) return;
    Bits acceptedOrds = scorer.getAcceptOrds(acceptDocs.bits());
    int[] ords = new int[EXHAUSTIVE_BULK_SCORE_ORDS];
    float[] scores = new float[EXHAUSTIVE_BULK_SCORE_ORDS];
    int numOrds = 0;
    int numVectors = scorer.maxOrd();
    for (int i = 0; i < numVectors; i++) {
      if (acceptedOrds == null || acceptedOrds.get(i)) {
        if (knnCollector.earlyTerminated()) {
          break;
        }
        ords[numOrds++] = i;
        if (numOrds == ords.length) {
          knnCollector.incVisitedCount(numOrds);
          if (scorer.bulkScore(ords, scores, numOrds) > knnCollector.minCompetitiveSimilarity()) {
            for (int j = 0; j < numOrds; j++) {
              knnCollector.collect(scorer.ordToDoc(ords[j]), scores[j]);
            }
          }
          numOrds = 0;
        }
      }
    }

    if (numOrds > 0) {
      knnCollector.incVisitedCount(numOrds);
      if (scorer.bulkScore(ords, scores, numOrds) > knnCollector.minCompetitiveSimilarity()) {
        for (int j = 0; j < numOrds; j++) {
          knnCollector.collect(scorer.ordToDoc(ords[j]), scores[j]);
        }
      }
    }
  }

  @Override
  public void close() throws IOException {
    if (original != this) {
      return;
    }
    // the inputs can be the same
    Set<Closeable> toClose = new LinkedHashSet<>();
    synchronized (this) {
      if (closed) {
        return;
      }
      closed = true;
      toClose.add(quantizedVectorData);
      toClose.add(mergeQuantizedVectorData);
      toClose.add(sequentialQuantizedVectorData);
      toClose.add(rawVectorsReader);
      mergeQuantizedVectorData = null;
      sequentialQuantizedVectorData = null;
    }
    IOUtils.close(toClose);
  }

  @Override
  public long ramBytesUsed() {
    long size = SHALLOW_SIZE;
    size +=
        RamUsageEstimator.sizeOfMap(
            fields, RamUsageEstimator.shallowSizeOfInstance(FieldEntry.class));
    size += rawVectorsReader.ramBytesUsed();
    return size;
  }

  @Override
  public Map<String, Long> getOffHeapByteSize(FieldInfo fieldInfo) {
    Objects.requireNonNull(fieldInfo);
    var raw = rawVectorsReader.getOffHeapByteSize(fieldInfo);
    var fieldEntry = fields.get(fieldInfo.name);
    if (fieldEntry == null) {
      assert fieldInfo.getVectorEncoding() == VectorEncoding.BYTE;
      return raw;
    }
    var quant = Map.of(VECTOR_DATA_EXTENSION, fieldEntry.vectorDataLength());
    return KnnVectorsReader.mergeOffHeapByteSizeMaps(raw, quant);
  }

  @Override
  public int getVectorCount(FieldInfo fieldInfo) throws IOException {
    Objects.requireNonNull(fieldInfo);
    FieldEntry fieldEntry = fields.get(fieldInfo.name);
    if (fieldEntry == null) {
      assert fieldInfo.getVectorEncoding() == VectorEncoding.BYTE;
      return rawVectorsReader.getVectorCount(fieldInfo);
    }
    return fieldEntry.size();
  }

  public float[] getCentroid(String field) {
    FieldEntry fieldEntry = fields.get(field);
    if (fieldEntry != null) {
      return fieldEntry.centroid;
    }
    return null;
  }

  private static IndexInput openDataInput(
      SegmentReadState state, int versionMeta, String fileName, String codecName, IOContext context)
      throws IOException {
    IndexInput in = state.directory.openInput(fileName, context);
    try {
      int versionVectorData =
          CodecUtil.checkIndexHeader(
              in,
              codecName,
              Lucene104ScalarQuantizedVectorsFormat.VERSION_START,
              Lucene104ScalarQuantizedVectorsFormat.VERSION_CURRENT,
              state.segmentInfo.getId(),
              state.segmentSuffix);
      if (versionMeta != versionVectorData) {
        throw new CorruptIndexException(
            "Format versions mismatch: meta="
                + versionMeta
                + ", "
                + codecName
                + "="
                + versionVectorData,
            in);
      }
      CodecUtil.retrieveChecksum(in);
      return in;
    } catch (Throwable t) {
      IOUtils.closeWhileSuppressingExceptions(t, in);
      throw t;
    }
  }

  private FieldEntry readField(IndexInput input, FieldInfo info) throws IOException {
    VectorEncoding vectorEncoding = readVectorEncoding(input);
    VectorSimilarityFunction similarityFunction = readSimilarityFunction(input);
    if (similarityFunction != info.getVectorSimilarityFunction()) {
      throw new IllegalStateException(
          "Inconsistent vector similarity function for field=\""
              + info.name
              + "\"; "
              + similarityFunction
              + " != "
              + info.getVectorSimilarityFunction());
    }
    return FieldEntry.create(input, vectorEncoding, info.getVectorSimilarityFunction());
  }

  @Override
  public QuantizedByteVectorValues getQuantizedVectorValues(String field) throws IOException {
    FieldEntry fi = fields.get(field);
    if (fi == null) {
      return null;
    }
    if (fi.vectorEncoding.isFloatingPoint() == false) {
      throw new IllegalArgumentException(
          "field=\""
              + field
              + "\" is encoded as: "
              + fi.vectorEncoding
              + " expected: "
              + VectorEncoding.FLOAT32
              + " or "
              + VectorEncoding.FLOAT16);
    }
    return loadQuantizedVectorValues(fi);
  }

  private OffHeapScalarQuantizedVectorValues loadQuantizedVectorValues(FieldEntry fi)
      throws IOException {
    return loadQuantizedVectorValues(fi, quantizedVectorData);
  }

  private OffHeapScalarQuantizedVectorValues loadQuantizedVectorValues(
      FieldEntry fi, IndexInput quantizedData) throws IOException {
    return OffHeapScalarQuantizedVectorValues.load(
        fi.ordToDocDISIReaderConfiguration,
        fi.dimension,
        fi.size,
        new OptimizedScalarQuantizer(fi.similarityFunction),
        fi.scalarEncoding,
        fi.similarityFunction,
        vectorScorer,
        fi.centroid,
        fi.centroidDP,
        fi.vectorDataOffset,
        fi.vectorDataLength,
        quantizedData);
  }

  @Override
  public ScalarQuantizer getQuantizationState(String fieldName) {
    return null;
  }

  @Override
  public CloseableRandomVectorScorerSupplier getRandomVectorScorerSupplierForMerge(
      FieldInfo fieldInfo, SegmentWriteState segmentWriteState) throws IOException {
    FieldEntry fi = fields.get(fieldInfo.name);
    if (fi == null) {
      return null;
    }
    QuantizedByteVectorValues vectorValues = getQuantizedVectorValues(fieldInfo.name);
    if (fi.scalarEncoding.isAsymmetric() == false) {
      RandomVectorScorerSupplier supplier =
          vectorScorer.getRandomVectorScorerSupplier(
              fieldInfo.getVectorSimilarityFunction(), vectorValues);
      return CloseableRandomVectorScorerSupplier.create(supplier, vectorValues.size(), () -> {});
    }
    FloatVectorValues floatVectorValues =
        fieldInfo.getVectorEncoding() == VectorEncoding.FLOAT16
            ? new Lucene104ScalarQuantizedVectorsWriter.Float16AsFloatVectorValues(
                getFloat16VectorValues(fieldInfo.name))
            : getFloatVectorValues(fieldInfo.name);
    if (fieldInfo.getVectorSimilarityFunction() == VectorSimilarityFunction.COSINE) {
      // the index side of this segment was quantized from normalized vectors, the query side must
      // be too
      floatVectorValues = new NormalizedFloatVectorValues(floatVectorValues);
    }
    OptimizedScalarQuantizer quantizer =
        new OptimizedScalarQuantizer(fieldInfo.getVectorSimilarityFunction());
    String tempScoreQuantizedVectorName = null;
    DocsWithFieldSet docsWithField;
    try (IndexOutput tempScoreQuantizedVector =
        segmentWriteState.directory.createTempOutput(
            segmentWriteState.segmentInfo.name, "queries", segmentWriteState.context)) {
      tempScoreQuantizedVectorName = tempScoreQuantizedVector.getName();
      docsWithField =
          writeBinarizedQueryData(
              vectorValues,
              fi.scalarEncoding,
              tempScoreQuantizedVector,
              floatVectorValues,
              quantizer);
      CodecUtil.writeFooter(tempScoreQuantizedVector);
    } catch (Throwable t) {
      if (tempScoreQuantizedVectorName != null) {
        IOUtils.deleteFilesSuppressingExceptions(
            t, segmentWriteState.directory, tempScoreQuantizedVectorName);
      }
      throw t;
    }
    assert docsWithField.cardinality() == vectorValues.size();
    return mergeScorerSupplier(
        fieldInfo,
        vectorValues,
        vectorScorer,
        segmentWriteState.directory,
        segmentWriteState.context,
        tempScoreQuantizedVectorName);
  }

  /**
   * Builds a supplier that scores query-side records in {@code queryDataName} against the segment's
   * own {@code indexVectors}. The query records use the layout written by {@link
   * #writeBinarizedQueryData}.
   *
   * <p>This method takes ownership of the file. The returned supplier deletes it when closed, and
   * this method deletes it if supplier construction fails.
   */
  static CloseableRandomVectorScorerSupplier mergeScorerSupplier(
      FieldInfo fieldInfo,
      QuantizedByteVectorValues indexVectors,
      Lucene104ScalarQuantizedVectorScorer vectorScorer,
      Directory directory,
      IOContext context,
      String queryDataName)
      throws IOException {
    IndexInput queryData = null;
    try {
      queryData = directory.openInput(queryDataName, context);
      // Query-side and index-side data contain one record per field vector.
      OffHeapScalarQuantizedVectorValues queryVectors =
          new OffHeapScalarQuantizedVectorValues.DenseOffHeapVectorValues(
              true,
              fieldInfo.getVectorDimension(),
              indexVectors.size(),
              indexVectors.getCentroid(),
              indexVectors.getCentroidDP(),
              new OptimizedScalarQuantizer(fieldInfo.getVectorSimilarityFunction()),
              indexVectors.getScalarEncoding(),
              fieldInfo.getVectorSimilarityFunction(),
              vectorScorer,
              queryData);
      RandomVectorScorerSupplier scorerSupplier =
          vectorScorer.getRandomVectorScorerSupplier(
              fieldInfo.getVectorSimilarityFunction(), queryVectors, indexVectors);
      final IndexInput queryDataInput = queryData;
      return CloseableRandomVectorScorerSupplier.create(
          scorerSupplier,
          indexVectors.size(),
          () -> {
            try {
              IOUtils.close(queryDataInput);
            } finally {
              IOUtils.deleteFilesIgnoringExceptions(directory, queryDataName);
            }
          });
    } catch (Throwable t) {
      try {
        IOUtils.closeWhileSuppressingExceptions(t, queryData);
      } finally {
        IOUtils.deleteFilesIgnoringExceptions(directory, queryDataName);
      }
      throw t;
    }
  }

  static DocsWithFieldSet writeBinarizedQueryData(
      QuantizedByteVectorValues quantizedByteVectorValues,
      ScalarEncoding encoding,
      IndexOutput binarizedQueryData,
      FloatVectorValues floatVectorValues,
      OptimizedScalarQuantizer binaryQuantizer)
      throws IOException {
    if (encoding.isAsymmetric() == false) {
      throw new IllegalArgumentException("encoding and queryEncoding must be different");
    }
    DocsWithFieldSet docsWithField = new DocsWithFieldSet();
    int discretizedDims = encoding.getDiscreteDimensions(floatVectorValues.dimension());
    byte[] quantizationScratch = new byte[discretizedDims];
    byte[] toQuery = new byte[encoding.getQueryPackedLength(discretizedDims)];
    KnnVectorValues.DocIndexIterator iterator = floatVectorValues.iterator();
    for (int docV = iterator.nextDoc(); docV != NO_MORE_DOCS; docV = iterator.nextDoc()) {
      // write index vector
      OptimizedScalarQuantizer.QuantizationResult r =
          binaryQuantizer.scalarQuantize(
              floatVectorValues.vectorValue(iterator.index()),
              quantizationScratch,
              encoding.getQueryBits(),
              quantizedByteVectorValues.getCentroid());
      docsWithField.add(docV);
      writeQueryRecord(binarizedQueryData, quantizationScratch, toQuery, r);
    }
    return docsWithField;
  }

  private record FieldEntry(
      VectorSimilarityFunction similarityFunction,
      VectorEncoding vectorEncoding,
      int dimension,
      long vectorDataOffset,
      long vectorDataLength,
      int size,
      ScalarEncoding scalarEncoding,
      float[] centroid,
      float centroidDP,
      OrdToDocDISIReaderConfiguration ordToDocDISIReaderConfiguration) {

    static FieldEntry create(
        IndexInput input,
        VectorEncoding vectorEncoding,
        VectorSimilarityFunction similarityFunction)
        throws IOException {
      int dimension = input.readVInt();
      long vectorDataOffset = input.readVLong();
      long vectorDataLength = input.readVLong();
      int size = input.readVInt();
      final float[] centroid;
      float centroidDP = 0;
      ScalarEncoding scalarEncoding = ScalarEncoding.UNSIGNED_BYTE;
      if (size > 0) {
        int wireNumber = input.readVInt();
        scalarEncoding =
            ScalarEncoding.fromWireNumber(wireNumber)
                .orElseThrow(() ->
                    new IllegalStateException(
                        "Could not get ScalarEncoding from wire number: " + wireNumber));
        centroid = new float[dimension];
        input.readFloats(centroid, 0, dimension);
        centroidDP = Float.intBitsToFloat(input.readInt());
      } else {
        centroid = null;
      }
      OrdToDocDISIReaderConfiguration conf =
          OrdToDocDISIReaderConfiguration.fromStoredMeta(input, size);
      return new FieldEntry(
          similarityFunction,
          vectorEncoding,
          dimension,
          vectorDataOffset,
          vectorDataLength,
          size,
          scalarEncoding,
          centroid,
          centroidDP,
          conf);
    }
  }

  /** Vector values holding row and quantized vector values */
  protected static final class ScalarQuantizedVectorValues extends FloatVectorValues {
    private final FloatVectorValues rawVectorValues;
    private final QuantizedByteVectorValues quantizedVectorValues;

    ScalarQuantizedVectorValues(
        FloatVectorValues rawVectorValues, QuantizedByteVectorValues quantizedVectorValues) {
      this.rawVectorValues = rawVectorValues;
      this.quantizedVectorValues = quantizedVectorValues;
    }

    @Override
    public int dimension() {
      return rawVectorValues.dimension();
    }

    @Override
    public int size() {
      return rawVectorValues.size();
    }

    @Override
    public float[] vectorValue(int ord) throws IOException {
      return rawVectorValues.vectorValue(ord);
    }

    @Override
    public boolean prefetch(int ord, int count) throws IOException {
      // vectorValue()/rescorer() read the raw full-precision vectors, so prefetch those.
      return rawVectorValues.prefetch(ord, count);
    }

    @Override
    public ScalarQuantizedVectorValues copy() throws IOException {
      return new ScalarQuantizedVectorValues(rawVectorValues.copy(), quantizedVectorValues.copy());
    }

    @Override
    public Bits getAcceptOrds(Bits acceptDocs) {
      return rawVectorValues.getAcceptOrds(acceptDocs);
    }

    @Override
    public int ordToDoc(int ord) {
      return rawVectorValues.ordToDoc(ord);
    }

    @Override
    public DocIndexIterator iterator() {
      return rawVectorValues.iterator();
    }

    @Override
    public VectorScorer scorer(float[] query) throws IOException {
      return quantizedVectorValues.scorer(query);
    }

    @Override
    public VectorScorer rescorer(float[] target) throws IOException {
      return rawVectorValues.rescorer(target);
    }

    QuantizedByteVectorValues getQuantizedVectorValues() throws IOException {
      return quantizedVectorValues;
    }
  }

  /** Vector values holding raw and quantized vector values */
  protected static final class ScalarQuantizedFloat16VectorValues extends Float16VectorValues {
    private final Float16VectorValues rawVectorValues;
    private final QuantizedByteVectorValues quantizedVectorValues;

    ScalarQuantizedFloat16VectorValues(
        Float16VectorValues rawVectorValues, QuantizedByteVectorValues quantizedVectorValues) {
      this.rawVectorValues = rawVectorValues;
      this.quantizedVectorValues = quantizedVectorValues;
    }

    @Override
    public int dimension() {
      return rawVectorValues.dimension();
    }

    @Override
    public int size() {
      return rawVectorValues.size();
    }

    @Override
    public short[] vectorValue(int ord) throws IOException {
      return rawVectorValues.vectorValue(ord);
    }

    @Override
    public boolean prefetch(int ord, int count) throws IOException {
      return rawVectorValues.prefetch(ord, count);
    }

    @Override
    public ScalarQuantizedFloat16VectorValues copy() throws IOException {
      return new ScalarQuantizedFloat16VectorValues(
          rawVectorValues.copy(), quantizedVectorValues.copy());
    }

    @Override
    public Bits getAcceptOrds(Bits acceptDocs) {
      return rawVectorValues.getAcceptOrds(acceptDocs);
    }

    @Override
    public int ordToDoc(int ord) {
      return rawVectorValues.ordToDoc(ord);
    }

    @Override
    public DocIndexIterator iterator() {
      return rawVectorValues.iterator();
    }

    @Override
    public VectorScorer scorer(short[] query) throws IOException {
      return quantizedVectorValues.scorer(query);
    }

    @Override
    public VectorScorer rescorer(short[] target) throws IOException {
      return rawVectorValues.rescorer(target);
    }

    QuantizedByteVectorValues getQuantizedVectorValues() throws IOException {
      return quantizedVectorValues;
    }
  }
}
