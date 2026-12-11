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

package org.apache.lucene.backward_codecs.lucene99;

import static org.apache.lucene.backward_codecs.lucene99.Lucene99ScalarQuantizedVectorsFormat.VECTOR_DATA_EXTENSION;
import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsReader.readSimilarityFunction;
import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsReader.readVectorEncoding;

import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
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
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.Float16VectorValues;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.internal.hppc.IntObjectHashMap;
import org.apache.lucene.search.VectorScorer;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FileDataHint;
import org.apache.lucene.store.FileTypeHint;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.hnsw.CloseableRandomVectorScorerSupplier;
import org.apache.lucene.util.hnsw.RandomVectorScorer;
import org.apache.lucene.util.quantization.LegacyQuantizedByteVectorValues;
import org.apache.lucene.util.quantization.QuantizedVectorsReader;
import org.apache.lucene.util.quantization.ScalarQuantizer;

/**
 * Reads Scalar Quantized vectors from the index segments along with index data structures.
 *
 * @lucene.experimental
 */
public final class Lucene99ScalarQuantizedVectorsReader extends FlatVectorsReader
    implements QuantizedVectorsReader {

  private static final long SHALLOW_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(Lucene99ScalarQuantizedVectorsReader.class);

  private final IntObjectHashMap<FieldEntry> fields;
  private final FlatVectorsScorer vectorScorer;
  private final IndexInput quantizedVectorData;
  private final FlatVectorsReader rawVectorsReader;
  private final FieldInfos fieldInfos;
  private final IOContext dataContext;
  private final Directory directory;
  private final String quantizedVectorDataFN;
  // the reader this one was created from
  private final Lucene99ScalarQuantizedVectorsReader original;
  // opened lazily for merges and sequential reads, closed with this reader, guarded by this
  private IndexInput mergeQuantizedVectorData;
  private IndexInput sequentialQuantizedVectorData;
  // guarded by this
  private boolean closed;

  /** Sole constructor */
  public Lucene99ScalarQuantizedVectorsReader(
      SegmentReadState state, FlatVectorsReader rawVectorsReader, FlatVectorsScorer scorer)
      throws IOException {
    this.fields = new IntObjectHashMap<>();
    this.vectorScorer = scorer;
    this.rawVectorsReader = rawVectorsReader;
    this.fieldInfos = state.fieldInfos;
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
            Lucene99ScalarQuantizedVectorsFormat.META_EXTENSION);
    try (ChecksumIndexInput meta = state.directory.openChecksumInput(metaFileName)) {
      Throwable priorE = null;
      try {
        versionMeta =
            CodecUtil.checkIndexHeader(
                meta,
                Lucene99ScalarQuantizedVectorsFormat.META_CODEC_NAME,
                Lucene99ScalarQuantizedVectorsFormat.VERSION_START,
                Lucene99ScalarQuantizedVectorsFormat.VERSION_CURRENT,
                state.segmentInfo.getId(),
                state.segmentSuffix);
        readFields(meta, versionMeta, state.fieldInfos);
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
              Lucene99ScalarQuantizedVectorsFormat.VECTOR_DATA_CODEC_NAME,
              dataContext);
    } catch (Throwable t) {
      IOUtils.closeWhileSuppressingExceptions(t, this);
      throw t;
    }
  }

  /**
   * Copy constructor for {@link #getMergeInstance()}: the copy shares {@code reader}'s open state
   * and reads raw vectors through {@code rawVectorsReader} and quantized vectors through {@code
   * quantizedVectorData}. It is used only by the merging thread and is never closed: {@link
   * #finishMerge()} releases the raw merge instance.
   */
  private Lucene99ScalarQuantizedVectorsReader(
      Lucene99ScalarQuantizedVectorsReader reader,
      FlatVectorsReader rawVectorsReader,
      IndexInput quantizedVectorData) {
    this.fields = reader.fields;
    this.vectorScorer = reader.vectorScorer;
    this.quantizedVectorData = quantizedVectorData;
    this.rawVectorsReader = rawVectorsReader;
    this.fieldInfos = reader.fieldInfos;
    this.dataContext = reader.dataContext;
    this.directory = reader.directory;
    this.quantizedVectorDataFN = reader.quantizedVectorDataFN;
    this.original = reader.original;
  }

  @Override
  public FlatVectorsReader getMergeInstance() throws IOException {
    IndexInput quantizedData = original.mergeQuantizedVectorData();
    FlatVectorsReader rawMergeInstance = rawVectorsReader.getMergeInstance();
    if (rawMergeInstance == rawVectorsReader && quantizedData == quantizedVectorData) {
      return this;
    }
    return new Lucene99ScalarQuantizedVectorsReader(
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

  private void readFields(ChecksumIndexInput meta, int versionMeta, FieldInfos infos)
      throws IOException {
    for (int fieldNumber = meta.readInt(); fieldNumber != -1; fieldNumber = meta.readInt()) {
      FieldInfo info = infos.fieldInfo(fieldNumber);
      if (info == null) {
        throw new CorruptIndexException("Invalid field number: " + fieldNumber, meta);
      }
      FieldEntry fieldEntry = readField(meta, versionMeta, info);
      validateFieldEntry(info, fieldEntry);
      fields.put(info.number, fieldEntry);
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

    final long quantizedVectorBytes;
    if (fieldEntry.bits <= 4 && fieldEntry.compress) {
      // two dimensions -> one byte
      quantizedVectorBytes = ((dimension + 1) >> 1) + Float.BYTES;
    } else {
      // one dimension -> one byte
      quantizedVectorBytes = dimension + Float.BYTES;
    }
    long numQuantizedVectorBytes = Math.multiplyExact(quantizedVectorBytes, fieldEntry.size);
    if (numQuantizedVectorBytes != fieldEntry.vectorDataLength) {
      throw new IllegalStateException(
          "Quantized vector data length "
              + fieldEntry.vectorDataLength
              + " not matching size="
              + fieldEntry.size
              + " * (dim="
              + dimension
              + " + 4)"
              + " = "
              + numQuantizedVectorBytes);
    }
  }

  @Override
  public void checkIntegrity(MergePolicy.OneMerge merge) throws IOException {
    rawVectorsReader.checkIntegrity(merge);
    CodecUtil.checksumEntireFile(quantizedVectorData, merge);
  }

  private FieldEntry getFieldEntry(String field) {
    final FieldInfo info = fieldInfos.fieldInfo(field);
    final FieldEntry fieldEntry;
    if (info == null || (fieldEntry = fields.get(info.number)) == null) {
      throw new IllegalArgumentException("field=\"" + field + "\" not found");
    }
    if (fieldEntry.vectorEncoding != VectorEncoding.FLOAT32) {
      throw new IllegalArgumentException(
          "field=\""
              + field
              + "\" is encoded as: "
              + fieldEntry.vectorEncoding
              + " expected: "
              + VectorEncoding.FLOAT32);
    }
    return fieldEntry;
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
    final FieldEntry fieldEntry = getFieldEntry(field);
    final IndexInput quantizedData = quantizedDataSupplier.get();
    final FloatVectorValues rawVectorValues = rawValues.get();

    OffHeapQuantizedByteVectorValues quantizedByteVectorValues =
        OffHeapQuantizedByteVectorValues.load(
            fieldEntry.ordToDoc,
            fieldEntry.dimension,
            fieldEntry.size,
            fieldEntry.scalarQuantizer,
            fieldEntry.similarityFunction,
            vectorScorer,
            fieldEntry.compress,
            fieldEntry.vectorDataOffset,
            fieldEntry.vectorDataLength,
            quantizedData);

    if (rawVectorValues.size() == 0) {
      // Full-precision vectors were dropped. Wrap the dequantizing read view with the quantized
      // values so scorer() stays quantized (as in the full-precision branch) while
      // vectorValue()/rescorer() dequantize. Passing the dequantized view straight to a scorer
      // would misroute to the non-quantized flat scorer over the quantized slice.
      FloatVectorValues dequantizedRawVectorValues =
          OffHeapQuantizedFloatVectorValues.load(
              fieldEntry.ordToDoc,
              fieldEntry.dimension,
              fieldEntry.size,
              fieldEntry.scalarQuantizer,
              fieldEntry.similarityFunction,
              vectorScorer,
              fieldEntry.compress,
              fieldEntry.vectorDataOffset,
              fieldEntry.vectorDataLength,
              quantizedData);
      return new QuantizedVectorValues(dequantizedRawVectorValues, quantizedByteVectorValues);
    }

    return new QuantizedVectorValues(rawVectorValues, quantizedByteVectorValues);
  }

  @Override
  public ByteVectorValues getByteVectorValues(String field) throws IOException {
    return rawVectorsReader.getByteVectorValues(field);
  }

  @Override
  public Float16VectorValues getFloat16VectorValues(String field) throws IOException {
    throw new UnsupportedOperationException();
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
              Lucene99ScalarQuantizedVectorsFormat.VERSION_START,
              Lucene99ScalarQuantizedVectorsFormat.VERSION_CURRENT,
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

  @Override
  public FlatVectorsScorer getFlatVectorScorer(String field) throws IOException {
    return vectorScorer;
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(String field, float[] target) throws IOException {
    final FieldEntry fieldEntry = getFieldEntry(field);
    if (fieldEntry.scalarQuantizer == null) {
      return rawVectorsReader.getRandomVectorScorer(field, target);
    }
    OffHeapQuantizedByteVectorValues vectorValues =
        OffHeapQuantizedByteVectorValues.load(
            fieldEntry.ordToDoc,
            fieldEntry.dimension,
            fieldEntry.size,
            fieldEntry.scalarQuantizer,
            fieldEntry.similarityFunction,
            vectorScorer,
            fieldEntry.compress,
            fieldEntry.vectorDataOffset,
            fieldEntry.vectorDataLength,
            quantizedVectorData);
    return vectorScorer.getRandomVectorScorer(fieldEntry.similarityFunction, vectorValues, target);
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(String field, short[] target) throws IOException {
    throw new UnsupportedOperationException();
  }

  @Override
  public RandomVectorScorer getRandomVectorScorer(String field, byte[] target) throws IOException {
    return rawVectorsReader.getRandomVectorScorer(field, target);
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
    return SHALLOW_SIZE + fields.ramBytesUsed() + rawVectorsReader.ramBytesUsed();
  }

  @Override
  public Map<String, Long> getOffHeapByteSize(FieldInfo fieldInfo) {
    var raw = rawVectorsReader.getOffHeapByteSize(fieldInfo);
    var fieldEntry = fields.get(fieldInfo.number);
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
    FieldEntry fieldEntry = fields.get(fieldInfo.number);
    if (fieldEntry == null) {
      assert fieldInfo.getVectorEncoding() == VectorEncoding.BYTE;
      return rawVectorsReader.getVectorCount(fieldInfo);
    }
    return fieldEntry.size();
  }

  private FieldEntry readField(IndexInput input, int versionMeta, FieldInfo info)
      throws IOException {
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
    return FieldEntry.create(
        input, versionMeta, vectorEncoding, info.getVectorSimilarityFunction());
  }

  @Override
  public LegacyQuantizedByteVectorValues getQuantizedVectorValues(String field) throws IOException {
    final FieldEntry fieldEntry = getFieldEntry(field);
    return OffHeapQuantizedByteVectorValues.load(
        fieldEntry.ordToDoc,
        fieldEntry.dimension,
        fieldEntry.size,
        fieldEntry.scalarQuantizer,
        fieldEntry.similarityFunction,
        vectorScorer,
        fieldEntry.compress,
        fieldEntry.vectorDataOffset,
        fieldEntry.vectorDataLength,
        quantizedVectorData);
  }

  @Override
  public ScalarQuantizer getQuantizationState(String field) {
    final FieldEntry fieldEntry = getFieldEntry(field);
    return fieldEntry.scalarQuantizer;
  }

  @Override
  public CloseableRandomVectorScorerSupplier getRandomVectorScorerSupplierForMerge(
      FieldInfo fieldInfo, SegmentWriteState segmentWriteState) throws IOException {
    LegacyQuantizedByteVectorValues quantizedByteVectorValues =
        getQuantizedVectorValues(fieldInfo.name);
    return CloseableRandomVectorScorerSupplier.create(
        vectorScorer.getRandomVectorScorerSupplier(
            fieldInfo.getVectorSimilarityFunction(), quantizedByteVectorValues),
        quantizedByteVectorValues.size(),
        () -> {});
  }

  private record FieldEntry(
      VectorSimilarityFunction similarityFunction,
      VectorEncoding vectorEncoding,
      int dimension,
      long vectorDataOffset,
      long vectorDataLength,
      ScalarQuantizer scalarQuantizer,
      int size,
      byte bits,
      boolean compress,
      OrdToDocDISIReaderConfiguration ordToDoc) {

    static FieldEntry create(
        IndexInput input,
        int versionMeta,
        VectorEncoding vectorEncoding,
        VectorSimilarityFunction similarityFunction)
        throws IOException {
      final var vectorDataOffset = input.readVLong();
      final var vectorDataLength = input.readVLong();
      final var dimension = input.readVInt();
      final var size = input.readInt();
      final ScalarQuantizer scalarQuantizer;
      final byte bits;
      final boolean compress;
      if (size > 0) {
        if (versionMeta < Lucene99ScalarQuantizedVectorsFormat.VERSION_ADD_BITS) {
          int floatBits = input.readInt(); // confidenceInterval, unused
          if (floatBits == -1) { // indicates a null confidence interval
            throw new CorruptIndexException(
                "Missing confidence interval for scalar quantizer", input);
          }
          float confidenceInterval = Float.intBitsToFloat(floatBits);
          // indicates a dynamic interval, which shouldn't be provided in this version
          if (confidenceInterval
              == Lucene99ScalarQuantizedVectorsFormat.DYNAMIC_CONFIDENCE_INTERVAL) {
            throw new CorruptIndexException(
                "Invalid confidence interval for scalar quantizer: " + confidenceInterval, input);
          }
          bits = (byte) 7;
          compress = false;
          float minQuantile = Float.intBitsToFloat(input.readInt());
          float maxQuantile = Float.intBitsToFloat(input.readInt());
          scalarQuantizer = new ScalarQuantizer(minQuantile, maxQuantile, (byte) 7);
        } else {
          input.readInt(); // confidenceInterval, unused
          bits = input.readByte();
          compress = input.readByte() == 1;
          float minQuantile = Float.intBitsToFloat(input.readInt());
          float maxQuantile = Float.intBitsToFloat(input.readInt());
          scalarQuantizer = new ScalarQuantizer(minQuantile, maxQuantile, bits);
        }
      } else {
        scalarQuantizer = null;
        bits = (byte) 7;
        compress = false;
      }
      final var ordToDoc = OrdToDocDISIReaderConfiguration.fromStoredMeta(input, size);
      return new FieldEntry(
          similarityFunction,
          vectorEncoding,
          dimension,
          vectorDataOffset,
          vectorDataLength,
          scalarQuantizer,
          size,
          bits,
          compress,
          ordToDoc);
    }
  }

  private static final class QuantizedVectorValues extends FloatVectorValues {
    private final FloatVectorValues rawVectorValues;
    private final LegacyQuantizedByteVectorValues quantizedVectorValues;

    QuantizedVectorValues(
        FloatVectorValues rawVectorValues, LegacyQuantizedByteVectorValues quantizedVectorValues) {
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
    public int ordToDoc(int ord) {
      return rawVectorValues.ordToDoc(ord);
    }

    @Override
    public QuantizedVectorValues copy() throws IOException {
      return new QuantizedVectorValues(rawVectorValues.copy(), quantizedVectorValues.copy());
    }

    @Override
    public VectorScorer scorer(float[] query) throws IOException {
      return quantizedVectorValues.scorer(query);
    }

    @Override
    public VectorScorer rescorer(float[] query) throws IOException {
      return rawVectorValues.rescorer(query);
    }

    @Override
    public DocIndexIterator iterator() {
      return rawVectorValues.iterator();
    }
  }
}
