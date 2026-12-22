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
package org.apache.lucene.codecs.lucene90;

import static org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat.SKIP_INDEX_JUMP_LENGTH_PER_LEVEL;
import static org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat.SKIP_INDEX_MAX_LEVEL;
import static org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat.TERMS_DICT_BLOCK_LZ4_SHIFT;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.BaseTermsEnum;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.ImpactsEnum;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.MemorySegmentBinaryDocValues;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.index.TermsEnum.SeekStatus;
import org.apache.lucene.internal.hppc.IntObjectHashMap;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.FileTypeHint;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.MemorySegmentAccessInput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.LongValues;
import org.apache.lucene.util.compress.LZ4;
import org.apache.lucene.util.packed.DirectMonotonicReader;
import org.apache.lucene.util.packed.DirectReader;

/** reader for {@link Lucene90DocValuesFormat} */
final class Lucene90DocValuesProducer extends DocValuesProducer {
  private final IntObjectHashMap<NumericEntry> numerics;
  private final IntObjectHashMap<BinaryEntry> binaries;
  private final IntObjectHashMap<SortedEntry> sorted;
  private final IntObjectHashMap<SortedSetEntry> sortedSets;
  private final IntObjectHashMap<SortedNumericEntry> sortedNumerics;
  private final IntObjectHashMap<DocValuesSkipperEntry> skippers;
  private final IndexInput data;
  private final IndexInput skipIndexData;
  // Sparse-field presence (IndexedDISI) file. Null for pre-VERSION_DISI_SEPARATE_FILE segments,
  // which still keep the IndexedDISI in .dvd.
  private final IndexInput disiData;
  private final int maxDoc;
  private int version = -1;
  private final boolean merging;

  /** expert: instantiates a new reader */
  Lucene90DocValuesProducer(
      SegmentReadState state,
      String dataCodec,
      String dataExtension,
      String metaCodec,
      String metaExtension,
      String skipIndexCodec,
      String skipIndexExtension,
      String disiCodec,
      String disiExtension)
      throws IOException {
    String metaName =
        IndexFileNames.segmentFileName(state.segmentInfo.name, state.segmentSuffix, metaExtension);
    this.maxDoc = state.segmentInfo.maxDoc();
    numerics = new IntObjectHashMap<>();
    binaries = new IntObjectHashMap<>();
    sorted = new IntObjectHashMap<>();
    sortedSets = new IntObjectHashMap<>();
    sortedNumerics = new IntObjectHashMap<>();
    skippers = new IntObjectHashMap<>();
    merging = false;

    // read in the entries from the metadata file.
    try (ChecksumIndexInput in = state.directory.openChecksumInput(metaName)) {
      Throwable priorE = null;

      try {
        version =
            CodecUtil.checkIndexHeader(
                in,
                metaCodec,
                Lucene90DocValuesFormat.VERSION_START,
                Lucene90DocValuesFormat.VERSION_CURRENT,
                state.segmentInfo.getId(),
                state.segmentSuffix);

        readFields(in, state.fieldInfos);

        if (version < Lucene90DocValuesFormat.VERSION_SKIPPER_MAX_VALUE_COUNT) {
          inferMaxValueCounts(state.fieldInfos);
        }

      } catch (Throwable exception) {
        priorE = exception;
      } finally {
        CodecUtil.checkFooter(in, priorE);
      }
    }

    String dataName =
        IndexFileNames.segmentFileName(state.segmentInfo.name, state.segmentSuffix, dataExtension);
    // Doc-values have a forward-only access pattern
    this.data = state.directory.openInput(dataName, state.context.withHints(FileTypeHint.DATA));
    try {
      final int version2 =
          CodecUtil.checkIndexHeader(
              data,
              dataCodec,
              Lucene90DocValuesFormat.VERSION_START,
              Lucene90DocValuesFormat.VERSION_CURRENT,
              state.segmentInfo.getId(),
              state.segmentSuffix);
      if (version != version2) {
        throw new CorruptIndexException(
            "Format versions mismatch: meta=" + version + ", data=" + version2, data);
      }

      // NOTE: data file is too costly to verify checksum against all the bytes on open,
      // but for now we at least verify proper structure of the checksum footer: which looks
      // for FOOTER_MAGIC + algorithmID. This is cheap and can detect some forms of corruption
      // such as file truncation.
      CodecUtil.retrieveChecksum(data);
    } catch (Throwable t) {
      IOUtils.closeWhileSuppressingExceptions(t, data);
      throw t;
    }

    if (version >= Lucene90DocValuesFormat.VERSION_SKIPPER_SEPARATE_FILE) {
      IndexInput skipIn = null;
      try {
        String skipIndexName =
            IndexFileNames.segmentFileName(
                state.segmentInfo.name, state.segmentSuffix, skipIndexExtension);
        skipIn =
            state.directory.openInput(skipIndexName, state.context.withHints(FileTypeHint.INDEX));
        final int skipVersion =
            CodecUtil.checkIndexHeader(
                skipIn,
                skipIndexCodec,
                Lucene90DocValuesFormat.VERSION_SKIPPER_SEPARATE_FILE,
                Lucene90DocValuesFormat.VERSION_CURRENT,
                state.segmentInfo.getId(),
                state.segmentSuffix);
        if (version != skipVersion) {
          throw new CorruptIndexException(
              "Format versions mismatch: meta=" + version + ", skipIndex=" + skipVersion, skipIn);
        }
        CodecUtil.retrieveChecksum(skipIn);
      } catch (Throwable t) {
        IOUtils.closeWhileSuppressingExceptions(t, data, skipIn);
        throw t;
      }
      this.skipIndexData = skipIn;
    } else {
      this.skipIndexData = null;
    }

    if (version >= Lucene90DocValuesFormat.VERSION_DISI_SEPARATE_FILE) {
      IndexInput disiIn = null;
      try {
        String disiName =
            IndexFileNames.segmentFileName(
                state.segmentInfo.name, state.segmentSuffix, disiExtension);
        disiIn = state.directory.openInput(disiName, state.context.withHints(FileTypeHint.INDEX));
        final int disiVersion =
            CodecUtil.checkIndexHeader(
                disiIn,
                disiCodec,
                Lucene90DocValuesFormat.VERSION_DISI_SEPARATE_FILE,
                Lucene90DocValuesFormat.VERSION_CURRENT,
                state.segmentInfo.getId(),
                state.segmentSuffix);
        if (version != disiVersion) {
          throw new CorruptIndexException(
              "Format versions mismatch: meta=" + version + ", disi=" + disiVersion, disiIn);
        }
        CodecUtil.retrieveChecksum(disiIn);
      } catch (Throwable t) {
        IOUtils.closeWhileSuppressingExceptions(t, data, skipIndexData, disiIn);
        throw t;
      }
      this.disiData = disiIn;
    } else {
      this.disiData = null;
    }
  }

  // Used for cloning
  private Lucene90DocValuesProducer(
      IntObjectHashMap<NumericEntry> numerics,
      IntObjectHashMap<BinaryEntry> binaries,
      IntObjectHashMap<SortedEntry> sorted,
      IntObjectHashMap<SortedSetEntry> sortedSets,
      IntObjectHashMap<SortedNumericEntry> sortedNumerics,
      IntObjectHashMap<DocValuesSkipperEntry> skippers,
      IndexInput data,
      IndexInput skipIndexData,
      IndexInput disiData,
      int maxDoc,
      int version,
      boolean merging) {
    this.numerics = numerics;
    this.binaries = binaries;
    this.sorted = sorted;
    this.sortedSets = sortedSets;
    this.sortedNumerics = sortedNumerics;
    this.skippers = skippers;
    this.data = data.clone();
    this.skipIndexData = skipIndexData != null ? skipIndexData.clone() : null;
    this.disiData = disiData != null ? disiData.clone() : null;
    this.maxDoc = maxDoc;
    this.version = version;
    this.merging = merging;
  }

  @Override
  public DocValuesProducer getMergeInstance() {
    return new Lucene90DocValuesProducer(
        numerics,
        binaries,
        sorted,
        sortedSets,
        sortedNumerics,
        skippers,
        data,
        skipIndexData,
        disiData,
        maxDoc,
        version,
        true);
  }

  /**
   * Builds a sparse field's {@link IndexedDISI}.
   *
   * <p>Since {@link Lucene90DocValuesFormat#VERSION_DISI_SEPARATE_FILE} the bytes live in the
   * {@code .dvp} file; for older segments they are inline in {@code .dvd}. The offset, length and
   * shape are read from the metadata in both cases.
   */
  private IndexedDISI newIndexedDISI(
      long docsWithFieldOffset,
      long docsWithFieldLength,
      short jumpTableEntryCount,
      byte denseRankPower,
      long numValues)
      throws IOException {
    final IndexInput in = disiData != null ? disiData : data;
    return new IndexedDISI(
        in,
        docsWithFieldOffset,
        docsWithFieldLength,
        jumpTableEntryCount,
        denseRankPower,
        numValues);
  }

  private void inferMaxValueCounts(FieldInfos fieldInfos) {
    for (var cursor : skippers) {
      DocValuesSkipperEntry entry = cursor.value;
      if (entry.maxValueCount == -1 && entry.docCount != 0) {
        int fieldNumber = cursor.key;
        FieldInfo info = fieldInfos.fieldInfo(fieldNumber);
        int inferredMaxValueCount = -1;
        if (info != null) {
          switch (info.getDocValuesType()) {
            case NUMERIC, SORTED -> inferredMaxValueCount = 1;
            case SORTED_NUMERIC -> {
              SortedNumericEntry sne = sortedNumerics.get(fieldNumber);
              if (sne != null && sne.numValues == sne.numDocsWithField) {
                inferredMaxValueCount = 1;
              }
            }
            case SORTED_SET -> {
              SortedSetEntry sse = sortedSets.get(fieldNumber);
              if (sse != null) {
                if (sse.singleValueEntry != null) {
                  inferredMaxValueCount = 1;
                } else if (sse.ordsEntry != null
                    && sse.ordsEntry.numValues == sse.ordsEntry.numDocsWithField) {
                  inferredMaxValueCount = 1;
                }
              }
            }
            // $CASES-OMITTED$
            default -> {
              // leave as -1
            }
          }
        }
        if (inferredMaxValueCount != -1) {
          skippers.put(
              fieldNumber,
              new DocValuesSkipperEntry(
                  entry.offset,
                  entry.length,
                  entry.minValue,
                  entry.maxValue,
                  entry.docCount,
                  entry.maxDocId,
                  inferredMaxValueCount));
        }
      }
    }
  }

  private void readFields(IndexInput meta, FieldInfos infos) throws IOException {
    for (int fieldNumber = meta.readInt(); fieldNumber != -1; fieldNumber = meta.readInt()) {
      FieldInfo info = infos.fieldInfo(fieldNumber);
      if (info == null) {
        throw new CorruptIndexException("Invalid field number: " + fieldNumber, meta);
      }
      byte type = meta.readByte();
      DocValuesSkipperEntry skipper = null;
      if (info.docValuesSkipIndexType() != DocValuesSkipIndexType.NONE) {
        skipper = readDocValueSkipperMeta(meta);
        skippers.put(info.number, skipper);
      }
      switch (type) {
        case Lucene90DocValuesFormat.NUMERIC ->
            numerics.put(info.number, readNumeric(meta, skipper));
        case Lucene90DocValuesFormat.BINARY -> binaries.put(info.number, readBinary(meta));
        case Lucene90DocValuesFormat.SORTED -> sorted.put(info.number, readSorted(meta, skipper));
        case Lucene90DocValuesFormat.SORTED_SET ->
            sortedSets.put(info.number, readSortedSet(meta, skipper));
        case Lucene90DocValuesFormat.SORTED_NUMERIC ->
            sortedNumerics.put(info.number, readSortedNumeric(meta, skipper));
        default -> throw new CorruptIndexException("invalid type: " + type, meta);
      }
    }
  }

  private NumericEntry readNumeric(IndexInput meta, DocValuesSkipperEntry skipper)
      throws IOException {
    NumericEntry entry = new NumericEntry();
    readNumeric(meta, entry, skipper);
    return entry;
  }

  private DocValuesSkipperEntry readDocValueSkipperMeta(IndexInput meta) throws IOException {
    long offset = meta.readLong();
    long length = meta.readLong();
    long maxValue = meta.readLong();
    long minValue = meta.readLong();
    int docCount = meta.readInt();
    int maxDocID = meta.readInt();
    final int maxValueCount;
    if (version >= Lucene90DocValuesFormat.VERSION_SKIPPER_MAX_VALUE_COUNT) {
      maxValueCount = meta.readInt();
    } else {
      maxValueCount = docCount == 0 ? 0 : -1;
    }

    return new DocValuesSkipperEntry(
        offset, length, minValue, maxValue, docCount, maxDocID, maxValueCount);
  }

  private void readNumeric(IndexInput meta, NumericEntry entry, DocValuesSkipperEntry skipper)
      throws IOException {
    entry.docsWithFieldOffset = meta.readLong();
    if (entry.docsWithFieldOffset == -3) {
      if (version < Lucene90DocValuesFormat.VERSION_VALUES_FROM_SKIPPER
          || skipper == null
          || skipper.docCount != maxDoc
          || skipper.maxValueCount != 1) {
        throw new CorruptIndexException(
            "values can only be read from a dense single-valued skip index", meta);
      }
      entry.valuesSkipper = skipper;
    }
    entry.docsWithFieldLength = meta.readLong();
    entry.jumpTableEntryCount = meta.readShort();
    entry.denseRankPower = meta.readByte();
    entry.numValues = meta.readLong();
    int tableSize = meta.readInt();
    if (tableSize > 256) {
      throw new CorruptIndexException("invalid table size: " + tableSize, meta);
    }
    if (tableSize >= 0) {
      entry.table = new long[tableSize];
      for (int i = 0; i < tableSize; ++i) {
        entry.table[i] = meta.readLong();
      }
    }
    if (tableSize < -1) {
      entry.blockShift = -2 - tableSize;
    } else {
      entry.blockShift = -1;
    }
    entry.bitsPerValue = meta.readByte();
    entry.minValue = meta.readLong();
    entry.gcd = meta.readLong();
    entry.valuesOffset = meta.readLong();
    entry.valuesLength = meta.readLong();
    entry.valueJumpTableOffset = meta.readLong();
  }

  private BinaryEntry readBinary(IndexInput meta) throws IOException {
    final BinaryEntry entry = new BinaryEntry();
    entry.dataOffset = meta.readLong();
    entry.dataLength = meta.readLong();
    entry.docsWithFieldOffset = meta.readLong();
    entry.docsWithFieldLength = meta.readLong();
    entry.jumpTableEntryCount = meta.readShort();
    entry.denseRankPower = meta.readByte();
    entry.numDocsWithField = meta.readInt();
    entry.minLength = meta.readInt();
    entry.maxLength = meta.readInt();
    if (entry.minLength < entry.maxLength) {
      entry.addressesOffset = meta.readLong();

      // Old count of uncompressed addresses
      long numAddresses = entry.numDocsWithField + 1L;

      final int blockShift = meta.readVInt();
      entry.addressesMeta = DirectMonotonicReader.loadMeta(meta, numAddresses, blockShift);
      entry.addressesLength = meta.readLong();
    }
    return entry;
  }

  private SortedEntry readSorted(IndexInput meta, DocValuesSkipperEntry skipper)
      throws IOException {
    SortedEntry entry = new SortedEntry();
    entry.ordsEntry = new NumericEntry();
    readNumeric(meta, entry.ordsEntry, skipper);
    entry.termsDictEntry = new TermsDictEntry();
    readTermDict(meta, entry.termsDictEntry);
    return entry;
  }

  private SortedSetEntry readSortedSet(IndexInput meta, DocValuesSkipperEntry skipper)
      throws IOException {
    SortedSetEntry entry = new SortedSetEntry();
    byte multiValued = meta.readByte();
    switch (multiValued) {
      case 0: // singlevalued
        entry.singleValueEntry = readSorted(meta, skipper);
        return entry;
      case 1: // multivalued
        break;
      default:
        throw new CorruptIndexException("Invalid multiValued flag: " + multiValued, meta);
    }
    entry.ordsEntry = new SortedNumericEntry();
    readSortedNumeric(meta, entry.ordsEntry, skipper);
    entry.termsDictEntry = new TermsDictEntry();
    readTermDict(meta, entry.termsDictEntry);
    return entry;
  }

  private static void readTermDict(IndexInput meta, TermsDictEntry entry) throws IOException {
    entry.termsDictSize = meta.readVLong();
    final int blockShift = meta.readInt();
    final long addressesSize =
        (entry.termsDictSize + (1L << TERMS_DICT_BLOCK_LZ4_SHIFT) - 1)
            >>> TERMS_DICT_BLOCK_LZ4_SHIFT;
    entry.termsAddressesMeta = DirectMonotonicReader.loadMeta(meta, addressesSize, blockShift);
    entry.maxTermLength = meta.readInt();
    entry.maxBlockLength = meta.readInt();
    entry.termsDataOffset = meta.readLong();
    entry.termsDataLength = meta.readLong();
    entry.termsAddressesOffset = meta.readLong();
    entry.termsAddressesLength = meta.readLong();
    entry.termsDictIndexShift = meta.readInt();
    final long indexSize =
        (entry.termsDictSize + (1L << entry.termsDictIndexShift) - 1) >>> entry.termsDictIndexShift;
    entry.termsIndexAddressesMeta = DirectMonotonicReader.loadMeta(meta, 1 + indexSize, blockShift);
    entry.termsIndexOffset = meta.readLong();
    entry.termsIndexLength = meta.readLong();
    entry.termsIndexAddressesOffset = meta.readLong();
    entry.termsIndexAddressesLength = meta.readLong();
  }

  private SortedNumericEntry readSortedNumeric(IndexInput meta, DocValuesSkipperEntry skipper)
      throws IOException {
    SortedNumericEntry entry = new SortedNumericEntry();
    readSortedNumeric(meta, entry, skipper);
    return entry;
  }

  private SortedNumericEntry readSortedNumeric(
      IndexInput meta, SortedNumericEntry entry, DocValuesSkipperEntry skipper) throws IOException {
    readNumeric(meta, entry, skipper);
    entry.numDocsWithField = meta.readInt();
    if (entry.numDocsWithField != entry.numValues) {
      entry.addressesOffset = meta.readLong();
      final int blockShift = meta.readVInt();
      entry.addressesMeta =
          DirectMonotonicReader.loadMeta(meta, entry.numDocsWithField + 1, blockShift);
      entry.addressesLength = meta.readLong();
    }
    return entry;
  }

  @Override
  public void close() throws IOException {
    IOUtils.close(data, skipIndexData, disiData);
  }

  private record DocValuesSkipperEntry(
      long offset,
      long length,
      long minValue,
      long maxValue,
      int docCount,
      int maxDocId,
      int maxValueCount) {}

  // Cached VectorizationProvider instance to avoid repeated stack walks in ensureCaller()
  private static final org.apache.lucene.internal.vectorization.DocValuesRangeSupport
      DOC_VALUES_RANGE_SUPPORT =
          org.apache.lucene.internal.vectorization.VectorizationProvider.getInstance()
              .getDocValuesRangeSupport();
  private static final org.apache.lucene.internal.vectorization.DocValuesBulkDecodeSupport
      DOC_VALUES_BULK_DECODE_SUPPORT =
          org.apache.lucene.internal.vectorization.VectorizationProvider.getInstance()
              .getDocValuesBulkDecodeSupport();

  static void rangeIntoBitSet(
      org.apache.lucene.util.LongValues values,
      int fromDoc,
      int toDoc,
      long minValue,
      long maxValue,
      FixedBitSet bitSet,
      int offset) {
    DOC_VALUES_RANGE_SUPPORT.rangeIntoBitSet(
        values, fromDoc, toDoc, minValue, maxValue, bitSet, offset);
  }

  /**
   * Transforms query bounds {@code [minValue, maxValue]} into the encoded domain where stored
   * values satisfy {@code stored = raw * mul + delta}. Returns {@code {encodedMin, encodedMax}} or
   * {@code null} if the range is empty (no raw value can match).
   */
  static long[] transformGcdBounds(
      long minValue, long maxValue, long mul, long delta, int bitsPerValue) {
    assert mul > 0;
    if (maxValue < delta) {
      return null;
    }
    assert canTransformGcdBounds(minValue, maxValue, delta, bitsPerValue);
    long encodedMin = minValue <= delta ? 0 : Math.ceilDiv(minValue - delta, mul);
    long encodedMax =
        maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : Math.floorDiv(maxValue - delta, mul);
    if (encodedMin > encodedMax) {
      return null;
    }
    return new long[] {encodedMin, encodedMax};
  }

  /** Checks whether query bounds can be safely transformed to encoded bounds. */
  static boolean canTransformGcdBounds(long minValue, long maxValue, long delta, int bitsPerValue) {
    if (maxValue < delta || delta >= 0) {
      return true;
    }
    long highestSafeBound = Long.MAX_VALUE + delta;
    boolean lowerSafe = minValue <= delta || minValue <= highestSafeBound;
    boolean upperSafe =
        maxValue <= highestSafeBound || (maxValue == Long.MAX_VALUE && bitsPerValue < Long.SIZE);
    return lowerSafe && upperSafe;
  }

  private static long[] transformTableBounds(long[] table, long minValue, long maxValue) {
    int minOrd = Arrays.binarySearch(table, minValue);
    if (minOrd < 0) {
      // lower bound: (-1 - minOrd) gives back insertionPoint, the index of the first value ≥
      // minValue.
      minOrd = -1 - minOrd;
    }
    int maxOrd = Arrays.binarySearch(table, maxValue);
    if (maxOrd < 0) {
      // upper bound: (-2 - maxOrd) gives insertionPoint - 1, the index of the last value ≤
      // maxValue.
      maxOrd = -2 - maxOrd;
    }
    return minOrd > maxOrd ? null : new long[] {minOrd, maxOrd};
  }

  /**
   * Maps the raw query bounds {@code [minValue, maxValue]} into the encoded domain and runs the
   * SIMD range scan directly on packed values.
   */
  private static void rangeGcdDeltaIntoBitSet(
      LongValues values,
      int fromDoc,
      int toDoc,
      long minValue,
      long maxValue,
      long mul,
      long delta,
      int bitsPerValue,
      FixedBitSet bitSet,
      int offset) {
    long[] bounds = transformGcdBounds(minValue, maxValue, mul, delta, bitsPerValue);
    if (bounds != null) {
      rangeIntoBitSet(values, fromDoc, toDoc, bounds[0], bounds[1], bitSet, offset);
    }
  }

  private static int fixedCardinality(
      SortedNumericEntry entry, DocValuesSkipperEntry skipperEntry) {
    if (skipperEntry == null
        || skipperEntry.maxValueCount <= 1
        || entry.numDocsWithField == 0
        || entry.numValues % entry.numDocsWithField != 0) {
      return -1;
    }
    long cardinality = entry.numValues / entry.numDocsWithField;
    if (cardinality > Integer.MAX_VALUE || cardinality != skipperEntry.maxValueCount) {
      return -1;
    }
    return (int) cardinality;
  }

  private static boolean sortedNumericMatchesRange(
      LongValues values, long start, long end, long minValue, long maxValue) {
    for (long valueOffset = start; valueOffset < end; valueOffset++) {
      long value = values.get(valueOffset);
      if (value >= minValue) {
        return value <= maxValue;
      }
    }
    return false;
  }

  private static boolean canBulkDecodeByteAligned(NumericEntry entry) {
    return entry.blockShift < 0 && entry.bitsPerValue > 0 && (entry.bitsPerValue & 0x07) == 0;
  }

  private static boolean isContiguous(int size, int[] docs, int docsOffset) {
    return size == 0 || docs[docsOffset + size - 1] - docs[docsOffset] == size - 1;
  }

  private static int paddingBytesNeededForBulkDecode(int bitsPerValue) {
    if (bitsPerValue == 24) {
      return 1;
    } else if (bitsPerValue == 40 || bitsPerValue == 48 || bitsPerValue == 56) {
      return Long.BYTES - bitsPerValue / Byte.SIZE;
    }
    return 0;
  }

  private static byte[] bulkDecodeByteAlignedValues(
      RandomAccessInput slice,
      NumericEntry entry,
      int size,
      int[] docs,
      int docsOffset,
      long[] values,
      int valuesOffset,
      byte[] bytes)
      throws IOException {
    if (canBulkDecodeByteAligned(entry) == false || isContiguous(size, docs, docsOffset) == false) {
      return null;
    }

    final int bytesPerValue = entry.bitsPerValue / Byte.SIZE;
    final long byteCountLong = (long) size * bytesPerValue;
    if (byteCountLong > Integer.MAX_VALUE) {
      return null;
    }
    final int byteCount = (int) byteCountLong;
    final int readByteCount =
        byteCount == 0 ? 0 : byteCount + paddingBytesNeededForBulkDecode(entry.bitsPerValue);
    final long offset = byteCount == 0 ? 0 : (long) docs[docsOffset] * bytesPerValue;
    if (offset + readByteCount > slice.length()) {
      return null;
    }
    if (bytes.length < readByteCount) {
      bytes = new byte[readByteCount];
    }
    if (byteCount != 0) {
      slice.readBytes(offset, bytes, 0, readByteCount);
      DOC_VALUES_BULK_DECODE_SUPPORT.decodeByteAligned(
          bytes, 0, entry.bitsPerValue, values, valuesOffset, size);
    }
    return bytes;
  }

  private static void applyTable(long[] values, int valuesOffset, long[] table, int size) {
    for (int i = valuesOffset, end = valuesOffset + size; i < end; i++) {
      values[i] = table[(int) values[i]];
    }
  }

  private static void applyGcdDelta(
      long[] values, int valuesOffset, long mul, long delta, int size) {
    for (int i = valuesOffset, end = valuesOffset + size; i < end; i++) {
      values[i] = mul * values[i] + delta;
    }
  }

  private static class NumericEntry {
    long[] table;
    int blockShift;
    byte bitsPerValue;
    long docsWithFieldOffset;
    long docsWithFieldLength;
    short jumpTableEntryCount;
    byte denseRankPower;
    long numValues;
    long minValue;
    long gcd;
    long valuesOffset;
    long valuesLength;
    long valueJumpTableOffset; // -1 if no jump-table
    // non-null if values are read from the skip index
    DocValuesSkipperEntry valuesSkipper;
  }

  private static class BinaryEntry {
    long dataOffset;
    long dataLength;
    long docsWithFieldOffset;
    long docsWithFieldLength;
    short jumpTableEntryCount;
    byte denseRankPower;
    int numDocsWithField;
    int minLength;
    int maxLength;
    long addressesOffset;
    long addressesLength;
    DirectMonotonicReader.Meta addressesMeta;
  }

  private static class TermsDictEntry {
    long termsDictSize;
    DirectMonotonicReader.Meta termsAddressesMeta;
    int maxTermLength;
    long termsDataOffset;
    long termsDataLength;
    long termsAddressesOffset;
    long termsAddressesLength;
    int termsDictIndexShift;
    DirectMonotonicReader.Meta termsIndexAddressesMeta;
    long termsIndexOffset;
    long termsIndexLength;
    long termsIndexAddressesOffset;
    long termsIndexAddressesLength;

    int maxBlockLength;
  }

  private static class SortedEntry {
    NumericEntry ordsEntry;
    TermsDictEntry termsDictEntry;
  }

  private static class SortedSetEntry {
    SortedEntry singleValueEntry;
    SortedNumericEntry ordsEntry;
    TermsDictEntry termsDictEntry;
  }

  private static class SortedNumericEntry extends NumericEntry {
    int numDocsWithField;
    DirectMonotonicReader.Meta addressesMeta;
    long addressesOffset;
    long addressesLength;
  }

  @Override
  public NumericDocValues getNumeric(FieldInfo field) throws IOException {
    NumericEntry entry = numerics.get(field.number);
    return getNumeric(entry);
  }

  private abstract static class DenseNumericDocValues extends NumericDocValues {

    final int maxDoc;
    int doc = -1;

    DenseNumericDocValues(int maxDoc) {
      this.maxDoc = maxDoc;
    }

    @Override
    public int docID() {
      return doc;
    }

    @Override
    public int nextDoc() throws IOException {
      return advance(doc + 1);
    }

    @Override
    public int advance(int target) throws IOException {
      if (target >= maxDoc) {
        return doc = NO_MORE_DOCS;
      }
      return doc = target;
    }

    @Override
    public boolean advanceExact(int target) {
      doc = target;
      return true;
    }

    @Override
    public long cost() {
      return maxDoc;
    }

    @Override
    public int docIDRunEnd() throws IOException {
      return maxDoc;
    }

    @Override
    public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
      assert offset <= doc;
      upTo = Math.min(upTo, maxDoc);
      if (upTo > doc) {
        bitSet.set(doc - offset, upTo - offset);
        advance(upTo);
      }
    }
  }

  private abstract static class SparseNumericDocValues extends NumericDocValues {

    final IndexedDISI disi;

    SparseNumericDocValues(IndexedDISI disi) {
      this.disi = disi;
    }

    @Override
    public int advance(int target) throws IOException {
      return disi.advance(target);
    }

    @Override
    public boolean advanceExact(int target) throws IOException {
      return disi.advanceExact(target);
    }

    @Override
    public int nextDoc() throws IOException {
      return disi.nextDoc();
    }

    @Override
    public int docID() {
      return disi.docID();
    }

    @Override
    public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
      disi.intoBitSet(upTo, bitSet, offset);
    }

    @Override
    public long cost() {
      return disi.cost();
    }

    @Override
    public int docIDRunEnd() throws IOException {
      return disi.docIDRunEnd();
    }
  }

  private LongValues getDirectReaderInstance(
      RandomAccessInput slice, int bitsPerValue, long offset, long numValues) {
    if (merging) {
      return DirectReader.getMergeInstance(slice, bitsPerValue, offset, numValues);
    } else {
      return DirectReader.getInstance(slice, bitsPerValue, offset);
    }
  }

  /**
   * Dense values read from a skip index whose intervals each hold a single value and together cover
   * all documents.
   */
  private final class SkipperNumericDocValues extends DenseNumericDocValues {

    private final DocValuesSkipper skipper;

    SkipperNumericDocValues(DocValuesSkipperEntry skipperEntry) {
      super(Lucene90DocValuesProducer.this.maxDoc);
      this.skipper = getSkipper(skipperEntry);
    }

    /** Positions the skipper on the interval that contains {@code target}. */
    private void positionSkipper(int target) throws IOException {
      if (target > skipper.maxDocID(0)) {
        skipper.advance(target);
      }
      assert skipper.minDocID(0) <= target && target <= skipper.maxDocID(0);
      assert skipper.minValue(0) == skipper.maxValue(0);
    }

    @Override
    public long longValue() throws IOException {
      positionSkipper(doc);
      return skipper.minValue(0);
    }

    @Override
    public void longValues(
        int size, int[] docs, int docsOffset, long[] values, int valuesOffset, long defaultValue)
        throws IOException {
      for (int i = 0; i < size; ) {
        final int target = docs[docsOffset + i];
        positionSkipper(target);
        final int intervalEnd = skipper.maxDocID(0);
        // docs are sorted without duplicates, so at most this many of them are in the interval
        int end = i + Math.min(size - i, intervalEnd - target + 1);
        if (docs[docsOffset + end - 1] > intervalEnd) {
          end = i + 1;
          while (docs[docsOffset + end] <= intervalEnd) {
            end++;
          }
        }
        Arrays.fill(values, valuesOffset + i, valuesOffset + end, skipper.minValue(0));
        i = end;
      }
      if (size != 0) {
        doc = docs[docsOffset + size - 1];
      }
    }

    @Override
    public void rangeIntoBitSet(
        int fromDoc, int toDoc, long minValue, long maxValue, FixedBitSet bitSet, int offset)
        throws IOException {
      for (int d = fromDoc; d < toDoc; ) {
        positionSkipper(d);
        final int intervalEnd = Math.min(skipper.maxDocID(0) + 1, toDoc);
        final long value = skipper.minValue(0);
        if (value >= minValue && value <= maxValue) {
          bitSet.set(d - offset, intervalEnd - offset);
        }
        d = intervalEnd;
      }
    }
  }

  private NumericDocValues getNumeric(NumericEntry entry) throws IOException {
    if (entry.docsWithFieldOffset == -2) {
      // empty
      return DocValues.emptyNumeric();
    } else if (entry.docsWithFieldOffset == -3) {
      // dense, values read from the skip index
      return new SkipperNumericDocValues(entry.valuesSkipper);
    } else if (entry.docsWithFieldOffset == -1) {
      // dense
      if (entry.bitsPerValue == 0) {
        return new DenseNumericDocValues(maxDoc) {
          @Override
          public long longValue() throws IOException {
            return entry.minValue;
          }

          @Override
          public void longValues(
              int size,
              int[] docs,
              int docsOffset,
              long[] values,
              int valuesOffset,
              long defaultValue)
              throws IOException {
            Arrays.fill(values, valuesOffset, valuesOffset + size, entry.minValue);
            if (size != 0) {
              doc = docs[docsOffset + size - 1];
            }
          }
        };
      } else {
        final RandomAccessInput slice =
            data.randomAccessSlice(entry.valuesOffset, entry.valuesLength);
        // Prefetch the first page of data. Following pages are expected to get prefetched through
        // read-ahead.
        if (slice.length() > 0) {
          slice.prefetch(0, 1);
        }
        if (entry.blockShift >= 0) {
          // dense but split into blocks of different bits per value
          return new DenseNumericDocValues(maxDoc) {
            final VaryingBPVReader vBPVReader = new VaryingBPVReader(entry, slice);

            @Override
            public long longValue() throws IOException {
              return vBPVReader.getLongValue(doc);
            }

            @Override
            public void longValues(
                int size,
                int[] docs,
                int docsOffset,
                long[] values,
                int valuesOffset,
                long defaultValue)
                throws IOException {
              // Delegate to help performance: when the super call inlines, calls to
              // #advanceExact/#longValue become monomorphic.
              super.longValues(size, docs, docsOffset, values, valuesOffset, defaultValue);
            }
          };
        } else {
          final LongValues values =
              getDirectReaderInstance(slice, entry.bitsPerValue, 0L, entry.numValues);
          if (entry.table != null) {
            final long[] table = entry.table;
            return new DenseNumericDocValues(maxDoc) {
              private byte[] bulkBytes = new byte[0];

              @Override
              public long longValue() throws IOException {
                return table[(int) values.get(doc)];
              }

              @Override
              public void rangeIntoBitSet(
                  int fromDoc,
                  int toDoc,
                  long minValue,
                  long maxValue,
                  FixedBitSet bitSet,
                  int offset) {
                long[] bounds = transformTableBounds(table, minValue, maxValue);
                if (bounds != null) {
                  Lucene90DocValuesProducer.rangeIntoBitSet(
                      values, fromDoc, toDoc, bounds[0], bounds[1], bitSet, offset);
                }
              }

              @Override
              public void longValues(
                  int size,
                  int[] docs,
                  int docsOffset,
                  long[] values,
                  int valuesOffset,
                  long defaultValue)
                  throws IOException {
                byte[] bytes =
                    bulkDecodeByteAlignedValues(
                        slice, entry, size, docs, docsOffset, values, valuesOffset, bulkBytes);
                if (bytes == null) {
                  super.longValues(size, docs, docsOffset, values, valuesOffset, defaultValue);
                } else {
                  applyTable(values, valuesOffset, table, size);
                  bulkBytes = bytes;
                  if (size != 0) {
                    doc = docs[docsOffset + size - 1];
                  }
                }
              }
            };
          } else if (entry.gcd == 1 && entry.minValue == 0) {
            // Common case for ordinals, which are encoded as numerics
            return new DenseNumericDocValues(maxDoc) {
              private byte[] bulkBytes = new byte[0];

              @Override
              public long longValue() throws IOException {
                return values.get(doc);
              }

              @Override
              public void longValues(
                  int size,
                  int[] docs,
                  int docsOffset,
                  long[] values,
                  int valuesOffset,
                  long defaultValue)
                  throws IOException {
                byte[] bytes =
                    bulkDecodeByteAlignedValues(
                        slice, entry, size, docs, docsOffset, values, valuesOffset, bulkBytes);
                if (bytes == null) {
                  super.longValues(size, docs, docsOffset, values, valuesOffset, defaultValue);
                } else {
                  bulkBytes = bytes;
                  if (size != 0) {
                    doc = docs[docsOffset + size - 1];
                  }
                }
              }

              @Override
              public void rangeIntoBitSet(
                  int fromDoc,
                  int toDoc,
                  long minValue,
                  long maxValue,
                  FixedBitSet bitSet,
                  int offset) {
                // Bulk range evaluation via DocValuesRangeSupport
                Lucene90DocValuesProducer.rangeIntoBitSet(
                    values, fromDoc, toDoc, minValue, maxValue, bitSet, offset);
              }
            };
          } else {
            final long mul = entry.gcd;
            final long delta = entry.minValue;
            return new DenseNumericDocValues(maxDoc) {
              private byte[] bulkBytes = new byte[0];
              private LongValues decodedValues;

              @Override
              public long longValue() throws IOException {
                return mul * values.get(doc) + delta;
              }

              @Override
              public void longValues(
                  int size,
                  int[] docs,
                  int docsOffset,
                  long[] values,
                  int valuesOffset,
                  long defaultValue)
                  throws IOException {
                byte[] bytes =
                    bulkDecodeByteAlignedValues(
                        slice, entry, size, docs, docsOffset, values, valuesOffset, bulkBytes);
                if (bytes == null) {
                  super.longValues(size, docs, docsOffset, values, valuesOffset, defaultValue);
                } else {
                  applyGcdDelta(values, valuesOffset, mul, delta, size);
                  bulkBytes = bytes;
                  if (size != 0) {
                    doc = docs[docsOffset + size - 1];
                  }
                }
              }

              @Override
              public void rangeIntoBitSet(
                  int fromDoc,
                  int toDoc,
                  long minValue,
                  long maxValue,
                  FixedBitSet bitSet,
                  int offset) {
                if (canTransformGcdBounds(minValue, maxValue, delta, entry.bitsPerValue)) {
                  Lucene90DocValuesProducer.rangeGcdDeltaIntoBitSet(
                      values,
                      fromDoc,
                      toDoc,
                      minValue,
                      maxValue,
                      mul,
                      delta,
                      entry.bitsPerValue,
                      bitSet,
                      offset);
                } else {
                  if (decodedValues == null) {
                    decodedValues =
                        new LongValues() {
                          @Override
                          public long get(long index) {
                            return mul * values.get(index) + delta;
                          }
                        };
                  }
                  Lucene90DocValuesProducer.rangeIntoBitSet(
                      decodedValues, fromDoc, toDoc, minValue, maxValue, bitSet, offset);
                }
              }
            };
          }
        }
      }
    } else {
      // sparse
      final IndexedDISI disi =
          newIndexedDISI(
              entry.docsWithFieldOffset,
              entry.docsWithFieldLength,
              entry.jumpTableEntryCount,
              entry.denseRankPower,
              entry.numValues);
      if (entry.bitsPerValue == 0) {
        return new SparseNumericDocValues(disi) {
          @Override
          public long longValue() throws IOException {
            return entry.minValue;
          }
        };
      } else {
        final RandomAccessInput slice =
            data.randomAccessSlice(entry.valuesOffset, entry.valuesLength);
        // Prefetch the first page of data. Following pages are expected to get prefetched through
        // read-ahead.
        if (slice.length() > 0) {
          slice.prefetch(0, 1);
        }
        if (entry.blockShift >= 0) {
          // sparse and split into blocks of different bits per value
          return new SparseNumericDocValues(disi) {
            final VaryingBPVReader vBPVReader = new VaryingBPVReader(entry, slice);

            @Override
            public long longValue() throws IOException {
              final int index = disi.index();
              return vBPVReader.getLongValue(index);
            }
          };
        } else {
          final LongValues values =
              getDirectReaderInstance(slice, entry.bitsPerValue, 0L, entry.numValues);
          if (entry.table != null) {
            final long[] table = entry.table;
            return new SparseNumericDocValues(disi) {
              @Override
              public long longValue() throws IOException {
                return table[(int) values.get(disi.index())];
              }

              @Override
              public void rangeIntoBitSet(
                  int fromDoc,
                  int toDoc,
                  long minValue,
                  long maxValue,
                  FixedBitSet bitSet,
                  int offset)
                  throws IOException {
                int endDoc = Math.min(toDoc, maxDoc);
                if (fromDoc >= endDoc) {
                  return;
                }
                long[] bounds = transformTableBounds(table, minValue, maxValue);
                if (bounds == null || fromDoc >= endDoc) {
                  return;
                }
                int currentDoc = disi.docID();
                if (currentDoc < fromDoc) {
                  currentDoc = disi.advance(fromDoc);
                } else if (currentDoc < endDoc && disi.advanceExact(currentDoc) == false) {
                  currentDoc = disi.nextDoc();
                }
                for (; currentDoc < endDoc; currentDoc = disi.nextDoc()) {
                  long ord = values.get(disi.index());
                  if (ord >= bounds[0] && ord <= bounds[1]) {
                    bitSet.set(currentDoc - offset);
                  }
                }
              }
            };
          } else if (entry.gcd == 1 && entry.minValue == 0) {
            return new SparseNumericDocValues(disi) {
              @Override
              public long longValue() throws IOException {
                return values.get(disi.index());
              }
            };
          } else {
            final long mul = entry.gcd;
            final long delta = entry.minValue;
            return new SparseNumericDocValues(disi) {
              @Override
              public long longValue() throws IOException {
                return mul * values.get(disi.index()) + delta;
              }
            };
          }
        }
      }
    }
  }

  private LongValues getNumericValues(NumericEntry entry) throws IOException {
    if (entry.bitsPerValue == 0) {
      return new LongValues() {
        @Override
        public long get(long index) {
          return entry.minValue;
        }
      };
    } else {
      final RandomAccessInput slice =
          data.randomAccessSlice(entry.valuesOffset, entry.valuesLength);
      // Prefetch the first page of data. Following pages are expected to get prefetched through
      // read-ahead.
      if (slice.length() > 0) {
        slice.prefetch(0, 1);
      }
      if (entry.blockShift >= 0) {
        return new LongValues() {
          final VaryingBPVReader vBPVReader = new VaryingBPVReader(entry, slice);

          @Override
          public long get(long index) {
            try {
              return vBPVReader.getLongValue(index);
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          }
        };
      } else {
        final LongValues values =
            getDirectReaderInstance(slice, entry.bitsPerValue, 0L, entry.numValues);
        if (entry.table != null) {
          final long[] table = entry.table;
          return new LongValues() {
            @Override
            public long get(long index) {
              return table[(int) values.get(index)];
            }
          };
        } else if (entry.gcd != 1) {
          final long gcd = entry.gcd;
          final long minValue = entry.minValue;
          return new LongValues() {
            @Override
            public long get(long index) {
              return values.get(index) * gcd + minValue;
            }
          };
        } else if (entry.minValue != 0) {
          final long minValue = entry.minValue;
          return new LongValues() {
            @Override
            public long get(long index) {
              return values.get(index) + minValue;
            }
          };
        } else {
          return values;
        }
      }
    }
  }

  private abstract static class DenseBinaryDocValues extends BinaryDocValues
      implements MemorySegmentBinaryDocValues {

    final int maxDoc;
    int doc = -1;

    DenseBinaryDocValues(int maxDoc) {
      this.maxDoc = maxDoc;
    }

    @Override
    public int nextDoc() throws IOException {
      return advance(doc + 1);
    }

    @Override
    public int docID() {
      return doc;
    }

    @Override
    public long cost() {
      return maxDoc;
    }

    @Override
    public int advance(int target) throws IOException {
      if (target >= maxDoc) {
        return doc = NO_MORE_DOCS;
      }
      return doc = target;
    }

    @Override
    public boolean advanceExact(int target) throws IOException {
      doc = target;
      return true;
    }

    @Override
    public int docIDRunEnd() throws IOException {
      return maxDoc;
    }

    @Override
    public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
      assert offset <= doc;
      upTo = Math.min(upTo, maxDoc);
      if (upTo > doc) {
        bitSet.set(doc - offset, upTo - offset);
        advance(upTo);
      }
    }
  }

  private abstract static class SparseBinaryDocValues extends BinaryDocValues
      implements MemorySegmentBinaryDocValues {

    final IndexedDISI disi;

    SparseBinaryDocValues(IndexedDISI disi) {
      this.disi = disi;
    }

    @Override
    public int nextDoc() throws IOException {
      return disi.nextDoc();
    }

    @Override
    public int docID() {
      return disi.docID();
    }

    @Override
    public long cost() {
      return disi.cost();
    }

    @Override
    public int advance(int target) throws IOException {
      return disi.advance(target);
    }

    @Override
    public boolean advanceExact(int target) throws IOException {
      return disi.advanceExact(target);
    }

    @Override
    public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
      disi.intoBitSet(upTo, bitSet, offset);
    }

    @Override
    public int docIDRunEnd() throws IOException {
      return disi.docIDRunEnd();
    }
  }

  /** Returns a view of mapped memory if possible, otherwise a heap copy. */
  private static MemorySegment segmentOf(RandomAccessInput input, long start, int length)
      throws IOException {
    if (input instanceof MemorySegmentAccessInput msai) {
      MemorySegment segment = msai.segmentSliceOrNull(start, length);
      if (segment != null) {
        return segment;
      }
    }
    byte[] copy = new byte[length];
    input.readBytes(start, copy, 0, length);
    return MemorySegment.ofArray(copy).asReadOnly();
  }

  @Override
  public BinaryDocValues getBinary(FieldInfo field) throws IOException {
    BinaryEntry entry = binaries.get(field.number);

    if (entry.docsWithFieldOffset == -2) {
      return DocValues.emptyBinary();
    }

    final RandomAccessInput bytesSlice = data.randomAccessSlice(entry.dataOffset, entry.dataLength);
    // Prefetch the first page of data. Following pages are expected to get prefetched through
    // read-ahead.
    if (bytesSlice.length() > 0) {
      bytesSlice.prefetch(0, 1);
    }

    if (entry.docsWithFieldOffset == -1) {
      // dense
      if (entry.minLength == entry.maxLength) {
        // fixed length
        final int length = entry.maxLength;
        return new DenseBinaryDocValues(maxDoc) {
          final BytesRef bytes = new BytesRef(new byte[length], 0, length);

          @Override
          public BytesRef binaryValue() throws IOException {
            bytesSlice.readBytes((long) doc * length, bytes.bytes, 0, length);
            return bytes;
          }

          @Override
          public MemorySegment binaryValueSegment() throws IOException {
            return segmentOf(bytesSlice, (long) doc * length, length);
          }

          @Override
          public void binaryValues(
              int size, int[] docs, int docsOffset, BytesRef[] values, int valuesOffset)
              throws IOException {
            if (size == 0) {
              return;
            }
            byte[] bulk = new byte[size * length];
            if (isContiguous(size, docs, docsOffset)) {
              bytesSlice.readBytes((long) docs[docsOffset] * length, bulk, 0, bulk.length);
            } else {
              for (int di = docsOffset, bi = 0, end = docsOffset + size; di < end; di++, bi++) {
                bytesSlice.readBytes((long) docs[di] * length, bulk, bi * length, length);
              }
            }
            for (int i = 0; i < size; i++) {
              values[valuesOffset + i] = new BytesRef(bulk, i * length, length);
            }
            doc = docs[docsOffset + size - 1];
          }
        };
      } else {
        // variable length
        final RandomAccessInput addressesData =
            this.data.randomAccessSlice(entry.addressesOffset, entry.addressesLength);
        // Prefetch the first page of data. Following pages are expected to get prefetched through
        // read-ahead.
        if (addressesData.length() > 0) {
          addressesData.prefetch(0, 1);
        }
        final LongValues addresses =
            DirectMonotonicReader.getInstance(entry.addressesMeta, addressesData, merging);
        return new DenseBinaryDocValues(maxDoc) {
          final BytesRef bytes = new BytesRef(new byte[entry.maxLength], 0, entry.maxLength);

          @Override
          public BytesRef binaryValue() throws IOException {
            long startOffset = addresses.get(doc);
            bytes.length = (int) (addresses.get(doc + 1L) - startOffset);
            bytesSlice.readBytes(startOffset, bytes.bytes, 0, bytes.length);
            return bytes;
          }

          @Override
          public MemorySegment binaryValueSegment() throws IOException {
            long startOffset = addresses.get(doc);
            int len = (int) (addresses.get(doc + 1L) - startOffset);
            return segmentOf(bytesSlice, startOffset, len);
          }

          @Override
          public void binaryValues(
              int size, int[] docs, int docsOffset, BytesRef[] values, int valuesOffset)
              throws IOException {
            if (size == 0) {
              return;
            }
            if (isContiguous(size, docs, docsOffset)) {
              long firstStart = addresses.get(docs[docsOffset]);
              long lastEnd = addresses.get(docs[docsOffset + size - 1] + 1L);
              int totalBytes = (int) (lastEnd - firstStart);
              byte[] bulk = new byte[totalBytes];
              bytesSlice.readBytes(firstStart, bulk, 0, totalBytes);
              for (int di = docsOffset, vi = valuesOffset, end = docsOffset + size;
                  di < end;
                  di++, vi++) {
                int offset = (int) (addresses.get(docs[di]) - firstStart);
                int len = (int) (addresses.get(docs[di] + 1L) - addresses.get(docs[di]));
                values[vi] = new BytesRef(bulk, offset, len);
              }
            } else {
              for (int di = docsOffset, vi = valuesOffset, end = docsOffset + size;
                  di < end;
                  di++, vi++) {
                int d = docs[di];
                long startOffset = addresses.get(d);
                int len = (int) (addresses.get(d + 1L) - startOffset);
                byte[] b = new byte[len];
                bytesSlice.readBytes(startOffset, b, 0, len);
                values[vi] = new BytesRef(b, 0, len);
              }
            }
            doc = docs[docsOffset + size - 1];
          }
        };
      }
    } else {
      // sparse
      final IndexedDISI disi =
          newIndexedDISI(
              entry.docsWithFieldOffset,
              entry.docsWithFieldLength,
              entry.jumpTableEntryCount,
              entry.denseRankPower,
              entry.numDocsWithField);
      if (entry.minLength == entry.maxLength) {
        // fixed length
        final int length = entry.maxLength;
        return new SparseBinaryDocValues(disi) {
          final BytesRef bytes = new BytesRef(new byte[length], 0, length);

          @Override
          public BytesRef binaryValue() throws IOException {
            bytesSlice.readBytes((long) disi.index() * length, bytes.bytes, 0, length);
            return bytes;
          }

          @Override
          public MemorySegment binaryValueSegment() throws IOException {
            return segmentOf(bytesSlice, (long) disi.index() * length, length);
          }
        };
      } else {
        // variable length
        final RandomAccessInput addressesData =
            this.data.randomAccessSlice(entry.addressesOffset, entry.addressesLength);
        // Prefetch the first page of data. Following pages are expected to get prefetched through
        // read-ahead.
        if (addressesData.length() > 0) {
          addressesData.prefetch(0, 1);
        }
        final LongValues addresses =
            DirectMonotonicReader.getInstance(entry.addressesMeta, addressesData);
        return new SparseBinaryDocValues(disi) {
          final BytesRef bytes = new BytesRef(new byte[entry.maxLength], 0, entry.maxLength);

          @Override
          public BytesRef binaryValue() throws IOException {
            final int index = disi.index();
            long startOffset = addresses.get(index);
            bytes.length = (int) (addresses.get(index + 1L) - startOffset);
            bytesSlice.readBytes(startOffset, bytes.bytes, 0, bytes.length);
            return bytes;
          }

          @Override
          public MemorySegment binaryValueSegment() throws IOException {
            final int index = disi.index();
            long startOffset = addresses.get(index);
            int len = (int) (addresses.get(index + 1L) - startOffset);
            return segmentOf(bytesSlice, startOffset, len);
          }
        };
      }
    }
  }

  @Override
  public SortedDocValues getSorted(FieldInfo field) throws IOException {
    SortedEntry entry = sorted.get(field.number);
    return getSorted(entry);
  }

  private SortedDocValues getSorted(SortedEntry entry) throws IOException {
    // Specialize the common case for ordinals: single block of packed integers.
    final NumericEntry ordsEntry = entry.ordsEntry;
    if (ordsEntry.blockShift < 0 // single block
        && ordsEntry.bitsPerValue > 0) { // more than 1 value

      if (ordsEntry.gcd != 1 || ordsEntry.minValue != 0 || ordsEntry.table != null) {
        throw new IllegalStateException("Ordinals shouldn't use GCD, offset or table compression");
      }

      final RandomAccessInput slice =
          data.randomAccessSlice(ordsEntry.valuesOffset, ordsEntry.valuesLength);
      // Prefetch the first page of data. Following pages are expected to get prefetched through
      // read-ahead.
      if (slice.length() > 0) {
        slice.prefetch(0, 1);
      }
      final LongValues values =
          getDirectReaderInstance(slice, ordsEntry.bitsPerValue, 0L, ordsEntry.numValues);

      if (ordsEntry.docsWithFieldOffset == -1) { // dense
        return new BaseSortedDocValues(entry) {

          private final int maxDoc = Lucene90DocValuesProducer.this.maxDoc;
          private int doc = -1;

          @Override
          public int ordValue() throws IOException {
            return (int) values.get(doc);
          }

          @Override
          public boolean advanceExact(int target) throws IOException {
            doc = target;
            return true;
          }

          @Override
          public int docID() {
            return doc;
          }

          @Override
          public int nextDoc() throws IOException {
            return advance(doc + 1);
          }

          @Override
          public int advance(int target) throws IOException {
            if (target >= maxDoc) {
              return doc = NO_MORE_DOCS;
            }
            return doc = target;
          }

          @Override
          public long cost() {
            return maxDoc;
          }

          @Override
          public int docIDRunEnd() throws IOException {
            return maxDoc;
          }

          @Override
          public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
            assert offset <= doc;
            upTo = Math.min(upTo, maxDoc);
            if (upTo > doc) {
              bitSet.set(doc - offset, upTo - offset);
              advance(upTo);
            }
          }

          @Override
          public void ordinalRangeIntoBitSet(
              int fromDoc, int toDoc, long minOrd, long maxOrd, FixedBitSet bitSet, int offset)
              throws IOException {
            // Dense packed ordinals: bulk evaluate via the same SIMD path as NumericDocValues
            Lucene90DocValuesProducer.rangeIntoBitSet(
                values, fromDoc, toDoc, minOrd, maxOrd, bitSet, offset);
          }
        };
      } else if (ordsEntry.docsWithFieldOffset >= 0) { // sparse but non-empty
        final IndexedDISI disi =
            newIndexedDISI(
                ordsEntry.docsWithFieldOffset,
                ordsEntry.docsWithFieldLength,
                ordsEntry.jumpTableEntryCount,
                ordsEntry.denseRankPower,
                ordsEntry.numValues);

        return new BaseSortedDocValues(entry) {

          @Override
          public int ordValue() throws IOException {
            return (int) values.get(disi.index());
          }

          @Override
          public boolean advanceExact(int target) throws IOException {
            return disi.advanceExact(target);
          }

          @Override
          public int docID() {
            return disi.docID();
          }

          @Override
          public int nextDoc() throws IOException {
            return disi.nextDoc();
          }

          @Override
          public int advance(int target) throws IOException {
            return disi.advance(target);
          }

          @Override
          public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
            disi.intoBitSet(upTo, bitSet, offset);
          }

          @Override
          public long cost() {
            return disi.cost();
          }

          @Override
          public int docIDRunEnd() throws IOException {
            return disi.docIDRunEnd();
          }
        };
      }
    }

    final NumericDocValues ords = getNumeric(entry.ordsEntry);
    return new BaseSortedDocValues(entry) {

      @Override
      public int ordValue() throws IOException {
        return (int) ords.longValue();
      }

      @Override
      public boolean advanceExact(int target) throws IOException {
        return ords.advanceExact(target);
      }

      @Override
      public int docID() {
        return ords.docID();
      }

      @Override
      public int nextDoc() throws IOException {
        return ords.nextDoc();
      }

      @Override
      public int advance(int target) throws IOException {
        return ords.advance(target);
      }

      @Override
      public long cost() {
        return ords.cost();
      }

      @Override
      public int docIDRunEnd() throws IOException {
        return ords.docIDRunEnd();
      }

      @Override
      public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
        ords.intoBitSet(upTo, bitSet, offset);
      }

      @Override
      public void ordinalRangeIntoBitSet(
          int fromDoc, int toDoc, long minOrd, long maxOrd, FixedBitSet bitSet, int offset)
          throws IOException {
        // Delegate to the underlying NumericDocValues which already has a (possibly SIMD)
        // rangeIntoBitSet override.
        ords.rangeIntoBitSet(fromDoc, toDoc, minOrd, maxOrd, bitSet, offset);
      }
    };
  }

  private abstract class BaseSortedDocValues extends SortedDocValues {

    final SortedEntry entry;
    final TermsEnum termsEnum;

    BaseSortedDocValues(SortedEntry entry) throws IOException {
      this.entry = entry;
      this.termsEnum = termsEnum();
    }

    @Override
    public int getValueCount() {
      return Math.toIntExact(entry.termsDictEntry.termsDictSize);
    }

    @Override
    public BytesRef lookupOrd(int ord) throws IOException {
      termsEnum.seekExact(ord);
      return termsEnum.term();
    }

    @Override
    public int lookupTerm(BytesRef key) throws IOException {
      SeekStatus status = termsEnum.seekCeil(key);
      switch (status) {
        case FOUND:
          return Math.toIntExact(termsEnum.ord());
        case NOT_FOUND:
        case END:
        default:
          return Math.toIntExact(-1L - termsEnum.ord());
      }
    }

    @Override
    public TermsEnum termsEnum() throws IOException {
      return new TermsDict(entry.termsDictEntry, data);
    }
  }

  private abstract class BaseSortedSetDocValues extends SortedSetDocValues {

    final SortedSetEntry entry;
    final IndexInput data;
    final TermsEnum termsEnum;

    BaseSortedSetDocValues(SortedSetEntry entry, IndexInput data) throws IOException {
      this.entry = entry;
      this.data = data;
      this.termsEnum = termsEnum();
    }

    @Override
    public long getValueCount() {
      return entry.termsDictEntry.termsDictSize;
    }

    @Override
    public BytesRef lookupOrd(long ord) throws IOException {
      termsEnum.seekExact(ord);
      return termsEnum.term();
    }

    @Override
    public long lookupTerm(BytesRef key) throws IOException {
      SeekStatus status = termsEnum.seekCeil(key);
      switch (status) {
        case FOUND:
          return termsEnum.ord();
        case NOT_FOUND:
        case END:
        default:
          return -1L - termsEnum.ord();
      }
    }

    @Override
    public TermsEnum termsEnum() throws IOException {
      return new TermsDict(entry.termsDictEntry, data);
    }
  }

  private class TermsDict extends BaseTermsEnum {
    static final int LZ4_DECOMPRESSOR_PADDING = 7;

    final TermsDictEntry entry;
    final LongValues blockAddresses;
    final IndexInput bytes;
    final long blockMask;
    final LongValues indexAddresses;
    final RandomAccessInput indexBytes;
    final BytesRef term;
    final BytesRef blockBuffer;
    final ByteArrayDataInput blockInput;
    long ord = -1;
    long currentCompressedBlockStart = -1;
    long currentCompressedBlockEnd = -1;

    TermsDict(TermsDictEntry entry, IndexInput data) throws IOException {
      this.entry = entry;
      RandomAccessInput addressesSlice =
          data.randomAccessSlice(entry.termsAddressesOffset, entry.termsAddressesLength);
      blockAddresses =
          DirectMonotonicReader.getInstance(entry.termsAddressesMeta, addressesSlice, merging);
      bytes = data.slice("terms", entry.termsDataOffset, entry.termsDataLength);
      blockMask = (1L << TERMS_DICT_BLOCK_LZ4_SHIFT) - 1;
      RandomAccessInput indexAddressesSlice =
          data.randomAccessSlice(entry.termsIndexAddressesOffset, entry.termsIndexAddressesLength);
      indexAddresses =
          DirectMonotonicReader.getInstance(
              entry.termsIndexAddressesMeta, indexAddressesSlice, merging);
      indexBytes = data.randomAccessSlice(entry.termsIndexOffset, entry.termsIndexLength);
      term = new BytesRef(entry.maxTermLength);

      // add the max term length for the dictionary
      // add 7 padding bytes can help decompression run faster.
      int bufferSize = entry.maxBlockLength + entry.maxTermLength + LZ4_DECOMPRESSOR_PADDING;
      blockBuffer = new BytesRef(new byte[bufferSize], 0, bufferSize);
      blockInput = new ByteArrayDataInput();
    }

    @Override
    public BytesRef next() throws IOException {
      if (++ord >= entry.termsDictSize) {
        return null;
      }

      if ((ord & blockMask) == 0L) {
        decompressBlock();
      } else {
        DataInput input = blockInput;
        final int token = Byte.toUnsignedInt(input.readByte());
        int prefixLength = token & 0x0F;
        int suffixLength = 1 + (token >>> 4);
        if (prefixLength == 15) {
          prefixLength += input.readVInt();
        }
        if (suffixLength == 16) {
          suffixLength += input.readVInt();
        }
        term.length = prefixLength + suffixLength;
        input.readBytes(term.bytes, prefixLength, suffixLength);
      }
      return term;
    }

    @Override
    public void seekExact(long ord) throws IOException {
      if (ord < 0 || ord >= entry.termsDictSize) {
        throw new IndexOutOfBoundsException();
      }
      // Signed shift since ord is -1 when the terms enum is not positioned
      final long currentBlockIndex = this.ord >> TERMS_DICT_BLOCK_LZ4_SHIFT;
      final long blockIndex = ord >> TERMS_DICT_BLOCK_LZ4_SHIFT;
      if (ord < this.ord || blockIndex != currentBlockIndex) {
        // The looked up ord is before the current ord or belongs to a different block, seek again
        final long blockAddress = blockAddresses.get(blockIndex);
        bytes.seek(blockAddress);
        this.ord = (blockIndex << TERMS_DICT_BLOCK_LZ4_SHIFT) - 1;
      }
      // Scan to the looked up ord
      while (this.ord < ord) {
        next();
      }
    }

    private BytesRef getTermFromIndex(long index) throws IOException {
      assert index >= 0 && index <= (entry.termsDictSize - 1) >>> entry.termsDictIndexShift;
      final long start = indexAddresses.get(index);
      term.length = (int) (indexAddresses.get(index + 1) - start);
      indexBytes.readBytes(start, term.bytes, 0, term.length);
      return term;
    }

    private long seekTermsIndex(BytesRef text) throws IOException {
      long lo = 0L;
      long hi = (entry.termsDictSize - 1) >> entry.termsDictIndexShift;
      while (lo <= hi) {
        final long mid = (lo + hi) >>> 1;
        getTermFromIndex(mid);
        final int cmp = term.compareTo(text);
        if (cmp <= 0) {
          lo = mid + 1;
        } else {
          hi = mid - 1;
        }
      }

      assert hi < 0 || getTermFromIndex(hi).compareTo(text) <= 0;
      assert hi == ((entry.termsDictSize - 1) >> entry.termsDictIndexShift)
          || getTermFromIndex(hi + 1).compareTo(text) > 0;
      assert hi < 0 ^ entry.termsDictSize > 0; // return -1 iff empty term dict

      return hi;
    }

    private BytesRef getFirstTermFromBlock(long block) throws IOException {
      assert block >= 0 && block <= (entry.termsDictSize - 1) >>> TERMS_DICT_BLOCK_LZ4_SHIFT;
      final long blockAddress = blockAddresses.get(block);
      bytes.seek(blockAddress);
      term.length = bytes.readVInt();
      bytes.readBytes(term.bytes, 0, term.length);
      return term;
    }

    private long seekBlock(BytesRef text) throws IOException {
      long index = seekTermsIndex(text);
      if (index == -1L) {
        // empty terms dict
        this.ord = 0;
        return -2L;
      }

      long ordLo = index << entry.termsDictIndexShift;
      long ordHi = Math.min(entry.termsDictSize, ordLo + (1L << entry.termsDictIndexShift)) - 1L;

      long blockLo = ordLo >>> TERMS_DICT_BLOCK_LZ4_SHIFT;
      long blockHi = ordHi >>> TERMS_DICT_BLOCK_LZ4_SHIFT;

      while (blockLo <= blockHi) {
        final long blockMid = (blockLo + blockHi) >>> 1;
        getFirstTermFromBlock(blockMid);
        final int cmp = term.compareTo(text);
        if (cmp <= 0) {
          blockLo = blockMid + 1;
        } else {
          blockHi = blockMid - 1;
        }
      }

      assert blockHi < 0 || getFirstTermFromBlock(blockHi).compareTo(text) <= 0;
      assert blockHi == ((entry.termsDictSize - 1) >>> TERMS_DICT_BLOCK_LZ4_SHIFT)
          || getFirstTermFromBlock(blockHi + 1).compareTo(text) > 0;

      // read the block only if term dict is not empty
      assert entry.termsDictSize > 0;
      // reset ord and bytes to the ceiling block even if
      // text is before the first term (blockHi == -1)
      final long block = Math.max(blockHi, 0);
      final long blockAddress = blockAddresses.get(block);
      this.ord = block << TERMS_DICT_BLOCK_LZ4_SHIFT;
      bytes.seek(blockAddress);
      decompressBlock();

      return blockHi;
    }

    @Override
    public SeekStatus seekCeil(BytesRef text) throws IOException {
      final long block = seekBlock(text);
      if (block == -2) {
        // empty terms dict
        assert entry.termsDictSize == 0;
        return SeekStatus.END;
      } else if (block == -1) {
        // before the first term
        return SeekStatus.NOT_FOUND;
      }

      while (true) {
        int cmp = term.compareTo(text);
        if (cmp == 0) {
          return SeekStatus.FOUND;
        } else if (cmp > 0) {
          return SeekStatus.NOT_FOUND;
        }
        if (next() == null) {
          return SeekStatus.END;
        }
      }
    }

    private void decompressBlock() throws IOException {
      // The first term is kept uncompressed, so no need to decompress block if only
      // look up the first term when doing seek block.
      term.length = bytes.readVInt();
      bytes.readBytes(term.bytes, 0, term.length);
      long offset = bytes.getFilePointer();
      if (offset < entry.termsDataLength - 1) {
        // Avoid decompress again if we are reading a same block.
        if (currentCompressedBlockStart != offset) {
          blockBuffer.offset = term.length;
          blockBuffer.length = bytes.readVInt();
          // Decompress the remaining of current block, using the first term as a dictionary
          System.arraycopy(term.bytes, 0, blockBuffer.bytes, 0, blockBuffer.offset);
          LZ4.decompress(bytes, blockBuffer.length, blockBuffer.bytes, blockBuffer.offset);
          currentCompressedBlockStart = offset;
          currentCompressedBlockEnd = bytes.getFilePointer();
        } else {
          // Skip decompression but need to re-seek to block end.
          bytes.seek(currentCompressedBlockEnd);
        }

        // Reset the buffer.
        blockInput.reset(blockBuffer.bytes, blockBuffer.offset, blockBuffer.length);
      }
    }

    @Override
    public BytesRef term() throws IOException {
      return term;
    }

    @Override
    public long ord() throws IOException {
      return ord;
    }

    @Override
    public long totalTermFreq() throws IOException {
      return -1L;
    }

    @Override
    public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException {
      throw new UnsupportedOperationException();
    }

    @Override
    public ImpactsEnum impacts(int flags) throws IOException {
      throw new UnsupportedOperationException();
    }

    @Override
    public int docFreq() throws IOException {
      throw new UnsupportedOperationException();
    }
  }

  @Override
  public SortedNumericDocValues getSortedNumeric(FieldInfo field) throws IOException {
    SortedNumericEntry entry = sortedNumerics.get(field.number);
    return getSortedNumeric(entry, skippers.get(field.number));
  }

  private SortedNumericDocValues getSortedNumeric(
      SortedNumericEntry entry, DocValuesSkipperEntry skipperEntry) throws IOException {
    if (entry.numValues == entry.numDocsWithField) {
      return DocValues.singleton(getNumeric(entry));
    }

    final RandomAccessInput addressesInput =
        data.randomAccessSlice(entry.addressesOffset, entry.addressesLength);
    // Prefetch the first page of data. Following pages are expected to get prefetched through
    // read-ahead.
    if (addressesInput.length() > 0) {
      addressesInput.prefetch(0, 1);
    }
    final LongValues addresses =
        DirectMonotonicReader.getInstance(entry.addressesMeta, addressesInput, merging);

    final LongValues values = getNumericValues(entry);
    final int denseFixedCardinality = fixedCardinality(entry, skipperEntry);

    final boolean hasGcdEncoding =
        entry.bitsPerValue > 0
            && entry.blockShift < 0
            && entry.table == null
            && (entry.gcd != 1 || entry.minValue != 0);

    if (entry.docsWithFieldOffset == -1) {
      // dense
      return new SortedNumericDocValues() {

        int doc = -1;
        long start, end;
        int count;
        LongValues rawValues;

        @Override
        public int nextDoc() throws IOException {
          return advance(doc + 1);
        }

        @Override
        public int docID() {
          return doc;
        }

        @Override
        public long cost() {
          return maxDoc;
        }

        @Override
        public int advance(int target) throws IOException {
          if (target >= maxDoc) {
            return doc = NO_MORE_DOCS;
          }
          start = addresses.get(target);
          end = addresses.get(target + 1L);
          count = (int) (end - start);
          return doc = target;
        }

        @Override
        public boolean advanceExact(int target) throws IOException {
          start = addresses.get(target);
          end = addresses.get(target + 1L);
          count = (int) (end - start);
          doc = target;
          return true;
        }

        @Override
        public long nextValue() throws IOException {
          return values.get(start++);
        }

        @Override
        public int docValueCount() {
          return count;
        }

        @Override
        public void rangeIntoBitSet(
            int fromDoc, int toDoc, long minValue, long maxValue, FixedBitSet bitSet, int offset)
            throws IOException {
          int endDoc = Math.min(toDoc, maxDoc);
          if (fromDoc >= endDoc) {
            return;
          }
          if (entry.bitsPerValue == 0) {
            if (entry.minValue >= minValue && entry.minValue <= maxValue) {
              bitSet.set(fromDoc - offset, endDoc - offset);
            }
            return;
          }
          LongValues v;
          long lo, hi;
          if (entry.table != null
              || (hasGcdEncoding
                  && canTransformGcdBounds(
                      minValue, maxValue, entry.minValue, entry.bitsPerValue))) {
            long[] bounds =
                entry.table != null
                    ? transformTableBounds(entry.table, minValue, maxValue)
                    : transformGcdBounds(
                        minValue, maxValue, entry.gcd, entry.minValue, entry.bitsPerValue);
            if (bounds == null) {
              return;
            }
            if (rawValues == null) {
              RandomAccessInput rawSlice =
                  data.randomAccessSlice(entry.valuesOffset, entry.valuesLength);
              rawValues =
                  getDirectReaderInstance(rawSlice, entry.bitsPerValue, 0L, entry.numValues);
            }
            v = rawValues;
            lo = bounds[0];
            hi = bounds[1];
          } else {
            v = values;
            lo = minValue;
            hi = maxValue;
          }
          int cardinality = denseFixedCardinality;
          if (cardinality > 1) {
            DOC_VALUES_RANGE_SUPPORT.sortedNumericRangeIntoBitSet(
                v, fromDoc, endDoc, cardinality, lo, hi, bitSet, offset);
            return;
          }
          long startOffset = addresses.get(fromDoc);
          for (int currentDoc = fromDoc; currentDoc < endDoc; currentDoc++) {
            long endOffset = addresses.get(currentDoc + 1L);
            if (sortedNumericMatchesRange(v, startOffset, endOffset, lo, hi)) {
              bitSet.set(currentDoc - offset);
            }
            startOffset = endOffset;
          }
        }

        @Override
        public int docIDRunEnd() throws IOException {
          return maxDoc;
        }

        @Override
        public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
          assert offset <= doc;
          upTo = Math.min(upTo, maxDoc);
          if (upTo > doc) {
            bitSet.set(doc - offset, upTo - offset);
            advance(upTo);
          }
        }
      };
    } else {
      // sparse
      final IndexedDISI disi =
          newIndexedDISI(
              entry.docsWithFieldOffset,
              entry.docsWithFieldLength,
              entry.jumpTableEntryCount,
              entry.denseRankPower,
              entry.numDocsWithField);
      return new SortedNumericDocValues() {

        boolean set;
        long start, end;
        int count;
        LongValues rawValues;

        @Override
        public int nextDoc() throws IOException {
          set = false;
          return disi.nextDoc();
        }

        @Override
        public int docID() {
          return disi.docID();
        }

        @Override
        public long cost() {
          return disi.cost();
        }

        @Override
        public int advance(int target) throws IOException {
          set = false;
          return disi.advance(target);
        }

        @Override
        public boolean advanceExact(int target) throws IOException {
          set = false;
          return disi.advanceExact(target);
        }

        @Override
        public long nextValue() throws IOException {
          set();
          return values.get(start++);
        }

        @Override
        public int docValueCount() {
          set();
          return count;
        }

        @Override
        public void rangeIntoBitSet(
            int fromDoc, int toDoc, long minValue, long maxValue, FixedBitSet bitSet, int offset)
            throws IOException {
          set = false;
          int endDoc = Math.min(toDoc, maxDoc);
          if (fromDoc >= endDoc) {
            return;
          }
          int currentDoc = disi.docID();
          if (currentDoc < fromDoc) {
            currentDoc = disi.advance(fromDoc);
          } else if (entry.table != null
              && currentDoc < endDoc
              && disi.advanceExact(currentDoc) == false) {
            currentDoc = disi.nextDoc();
          }
          if (currentDoc >= endDoc) {
            return;
          }
          if (entry.bitsPerValue == 0) {
            if (entry.minValue >= minValue && entry.minValue <= maxValue) {
              disi.intoBitSet(endDoc, bitSet, offset);
            }
            set = false;
            return;
          }
          LongValues v;
          long lo, hi;
          if (entry.table != null
              || (hasGcdEncoding
                  && canTransformGcdBounds(
                      minValue, maxValue, entry.minValue, entry.bitsPerValue))) {
            long[] bounds =
                entry.table != null
                    ? transformTableBounds(entry.table, minValue, maxValue)
                    : transformGcdBounds(
                        minValue, maxValue, entry.gcd, entry.minValue, entry.bitsPerValue);
            if (bounds == null) {
              set = false;
              return;
            }
            if (rawValues == null) {
              RandomAccessInput rawSlice =
                  data.randomAccessSlice(entry.valuesOffset, entry.valuesLength);
              rawValues =
                  getDirectReaderInstance(rawSlice, entry.bitsPerValue, 0L, entry.numValues);
            }
            v = rawValues;
            lo = bounds[0];
            hi = bounds[1];
          } else {
            v = values;
            lo = minValue;
            hi = maxValue;
          }
          for (; currentDoc < endDoc; currentDoc = disi.nextDoc()) {
            int index = disi.index();
            long startOffset = addresses.get(index);
            long endOffset = addresses.get(index + 1L);
            if (sortedNumericMatchesRange(v, startOffset, endOffset, lo, hi)) {
              bitSet.set(currentDoc - offset);
            }
          }
          set = false;
        }

        @Override
        public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
          set = false;
          disi.intoBitSet(upTo, bitSet, offset);
        }

        private void set() {
          if (set == false) {
            final int index = disi.index();
            start = addresses.get(index);
            end = addresses.get(index + 1L);
            count = (int) (end - start);
            set = true;
          }
        }

        @Override
        public int docIDRunEnd() throws IOException {
          return disi.docIDRunEnd();
        }
      };
    }
  }

  @Override
  public SortedSetDocValues getSortedSet(FieldInfo field) throws IOException {
    SortedSetEntry entry = sortedSets.get(field.number);
    if (entry.singleValueEntry != null) {
      return DocValues.singleton(getSorted(entry.singleValueEntry));
    }

    // Specialize the common case for ordinals: single block of packed integers.
    SortedNumericEntry ordsEntry = entry.ordsEntry;
    if (ordsEntry.blockShift < 0 && ordsEntry.bitsPerValue > 0) {
      if (ordsEntry.gcd != 1 || ordsEntry.minValue != 0 || ordsEntry.table != null) {
        throw new IllegalStateException("Ordinals shouldn't use GCD, offset or table compression");
      }

      final RandomAccessInput addressesInput =
          data.randomAccessSlice(ordsEntry.addressesOffset, ordsEntry.addressesLength);
      // Prefetch the first page of data. Following pages are expected to get prefetched through
      // read-ahead.
      if (addressesInput.length() > 0) {
        addressesInput.prefetch(0, 1);
      }
      final LongValues addresses =
          DirectMonotonicReader.getInstance(ordsEntry.addressesMeta, addressesInput);

      final RandomAccessInput slice =
          data.randomAccessSlice(ordsEntry.valuesOffset, ordsEntry.valuesLength);
      // Prefetch the first page of data. Following pages are expected to get prefetched through
      // read-ahead.
      if (slice.length() > 0) {
        slice.prefetch(0, 1);
      }
      final LongValues values = DirectReader.getInstance(slice, ordsEntry.bitsPerValue);

      if (ordsEntry.docsWithFieldOffset == -1) { // dense
        return new BaseSortedSetDocValues(entry, data) {

          private final int maxDoc = Lucene90DocValuesProducer.this.maxDoc;
          private int doc = -1;
          private long curr;
          private int count;

          @Override
          public long nextOrd() throws IOException {
            return values.get(curr++);
          }

          @Override
          public boolean advanceExact(int target) throws IOException {
            curr = addresses.get(target);
            long end = addresses.get(target + 1L);
            count = (int) (end - curr);
            doc = target;
            return true;
          }

          @Override
          public int docValueCount() {
            return count;
          }

          @Override
          public int docID() {
            return doc;
          }

          @Override
          public int nextDoc() throws IOException {
            return advance(doc + 1);
          }

          @Override
          public int advance(int target) throws IOException {
            if (target >= maxDoc) {
              return doc = NO_MORE_DOCS;
            }
            curr = addresses.get(target);
            long end = addresses.get(target + 1L);
            count = (int) (end - curr);
            return doc = target;
          }

          @Override
          public long cost() {
            return maxDoc;
          }

          @Override
          public int docIDRunEnd() throws IOException {
            return maxDoc;
          }

          @Override
          public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
            assert offset <= doc;
            upTo = Math.min(upTo, maxDoc);
            if (upTo > doc) {
              bitSet.set(doc - offset, upTo - offset);
              advance(upTo);
            }
          }
        };
      } else if (ordsEntry.docsWithFieldOffset >= 0) { // sparse but non-empty
        final IndexedDISI disi =
            newIndexedDISI(
                ordsEntry.docsWithFieldOffset,
                ordsEntry.docsWithFieldLength,
                ordsEntry.jumpTableEntryCount,
                ordsEntry.denseRankPower,
                ordsEntry.numValues);

        return new BaseSortedSetDocValues(entry, data) {

          boolean set;
          long curr;
          int count;

          @Override
          public long nextOrd() throws IOException {
            set();
            return values.get(curr++);
          }

          @Override
          public boolean advanceExact(int target) throws IOException {
            set = false;
            return disi.advanceExact(target);
          }

          @Override
          public int docValueCount() {
            set();
            return count;
          }

          @Override
          public int docID() {
            return disi.docID();
          }

          @Override
          public int nextDoc() throws IOException {
            set = false;
            return disi.nextDoc();
          }

          @Override
          public int advance(int target) throws IOException {
            set = false;
            return disi.advance(target);
          }

          @Override
          public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
            set = false;
            disi.intoBitSet(upTo, bitSet, offset);
          }

          @Override
          public long cost() {
            return disi.cost();
          }

          private void set() {
            if (set == false) {
              final int index = disi.index();
              curr = addresses.get(index);
              long end = addresses.get(index + 1L);
              count = (int) (end - curr);
              set = true;
            }
          }

          @Override
          public int docIDRunEnd() throws IOException {
            return disi.docIDRunEnd();
          }
        };
      }
    }

    final SortedNumericDocValues ords = getSortedNumeric(ordsEntry, null);
    return new BaseSortedSetDocValues(entry, data) {

      @Override
      public long nextOrd() throws IOException {
        return ords.nextValue();
      }

      @Override
      public int docValueCount() {
        return ords.docValueCount();
      }

      @Override
      public boolean advanceExact(int target) throws IOException {
        return ords.advanceExact(target);
      }

      @Override
      public int docID() {
        return ords.docID();
      }

      @Override
      public int nextDoc() throws IOException {
        return ords.nextDoc();
      }

      @Override
      public int advance(int target) throws IOException {
        return ords.advance(target);
      }

      @Override
      public long cost() {
        return ords.cost();
      }

      @Override
      public int docIDRunEnd() throws IOException {
        return ords.docIDRunEnd();
      }

      @Override
      public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
        ords.intoBitSet(upTo, bitSet, offset);
      }
    };
  }

  @Override
  public void checkIntegrity(MergePolicy.OneMerge merge) throws IOException {
    CodecUtil.checksumEntireFile(data, merge);
    if (skipIndexData != null) {
      CodecUtil.checksumEntireFile(skipIndexData, merge);
    }
    if (disiData != null) {
      CodecUtil.checksumEntireFile(disiData, merge);
    }
  }

  /**
   * Reader for longs split into blocks of different bits per values. The longs are requested by
   * index and must be accessed in monotonically increasing order.
   */
  // Note: The order requirement could be removed as the jump-tables allow for backwards iteration
  // Note 2: The rankSlice is only used if an advance of > 1 block is called. Its construction could
  // be lazy
  private class VaryingBPVReader {
    final RandomAccessInput slice; // 2 slices to avoid cache thrashing when using rank
    final RandomAccessInput rankSlice;
    final NumericEntry entry;
    final int shift;
    final long mul;
    final int mask;

    long block = -1;
    long delta;
    long offset;
    long blockEndOffset;
    LongValues values;

    VaryingBPVReader(NumericEntry entry, RandomAccessInput slice) throws IOException {
      this.entry = entry;
      this.slice = slice;
      this.rankSlice =
          entry.valueJumpTableOffset == -1
              ? null
              : data.randomAccessSlice(
                  entry.valueJumpTableOffset, data.length() - entry.valueJumpTableOffset);
      if (rankSlice != null && rankSlice.length() > 0) {
        // Prefetch the first page of data. Following pages are expected to get prefetched through
        // read-ahead.
        rankSlice.prefetch(0, 1);
      }
      shift = entry.blockShift;
      mul = entry.gcd;
      mask = (1 << shift) - 1;
    }

    long getLongValue(long index) throws IOException {
      final long block = index >>> shift;
      if (this.block != block) {
        int bitsPerValue;
        do {
          // If the needed block is the one directly following the current block, it is cheaper to
          // avoid the cache
          if (rankSlice != null && block != this.block + 1) {
            blockEndOffset = rankSlice.readLong(block * Long.BYTES) - entry.valuesOffset;
            this.block = block - 1;
          }
          offset = blockEndOffset;
          bitsPerValue = slice.readByte(offset++);
          delta = slice.readLong(offset);
          offset += Long.BYTES;
          if (bitsPerValue == 0) {
            blockEndOffset = offset;
          } else {
            final int length = slice.readInt(offset);
            offset += Integer.BYTES;
            blockEndOffset = offset + length;
          }
          this.block++;
        } while (this.block != block);
        final int numValues =
            Math.toIntExact(Math.min(1 << shift, entry.numValues - (block << shift)));
        values =
            bitsPerValue == 0
                ? LongValues.ZEROES
                : getDirectReaderInstance(slice, bitsPerValue, offset, numValues);
      }
      return mul * values.get(index & mask) + delta;
    }
  }

  @Override
  public DocValuesSkipper getSkipper(FieldInfo field) {
    return getSkipper(skippers.get(field.number));
  }

  private DocValuesSkipper getSkipper(DocValuesSkipperEntry entry) {
    final IndexInput skipperSource = skipIndexData != null ? skipIndexData : data;

    // TODO: should we write to disk the actual max level for this segment?
    return new DocValuesSkipper() {

      IndexInput input;

      final int[] minDocID = new int[SKIP_INDEX_MAX_LEVEL];
      final int[] maxDocID = new int[SKIP_INDEX_MAX_LEVEL];

      {
        for (int i = 0; i < SKIP_INDEX_MAX_LEVEL; i++) {
          minDocID[i] = maxDocID[i] = -1;
        }
      }

      final long[] minValue = new long[SKIP_INDEX_MAX_LEVEL];
      final long[] maxValue = new long[SKIP_INDEX_MAX_LEVEL];
      final int[] docCount = new int[SKIP_INDEX_MAX_LEVEL];
      int levels = 1;

      @Override
      public void advance(int target) throws IOException {
        if (input == null) {
          input = skipperSource.slice("doc value skipper", entry.offset, entry.length);
        }
        if (target > entry.maxDocId) {
          // skipper is exhausted
          for (int i = 0; i < SKIP_INDEX_MAX_LEVEL; i++) {
            minDocID[i] = maxDocID[i] = DocIdSetIterator.NO_MORE_DOCS;
          }
        } else {
          // find next interval
          assert target > maxDocID[0]
              : "target " + target + " must be bigger that current interval " + maxDocID[0];
          while (true) {
            levels = input.readByte();
            assert levels <= SKIP_INDEX_MAX_LEVEL && levels > 0
                : "level out of range [" + levels + "]";
            boolean valid = true;
            // check if current interval is competitive or we can jump to the next position
            for (int level = levels - 1; level >= 0; level--) {
              if ((maxDocID[level] = input.readInt()) < target) {
                input.skipBytes(SKIP_INDEX_JUMP_LENGTH_PER_LEVEL[level]); // the jump for the level
                valid = false;
                break;
              }
              minDocID[level] = input.readInt();
              maxValue[level] = input.readLong();
              minValue[level] = input.readLong();
              docCount[level] = input.readInt();
            }
            if (valid) {
              // adjust levels
              while (levels < SKIP_INDEX_MAX_LEVEL && maxDocID[levels] >= target) {
                levels++;
              }
              break;
            }
          }
        }
      }

      @Override
      public int numLevels() {
        return levels;
      }

      @Override
      public int minDocID(int level) {
        return minDocID[level];
      }

      @Override
      public int maxDocID(int level) {
        return maxDocID[level];
      }

      @Override
      public long minValue(int level) {
        return minValue[level];
      }

      @Override
      public long maxValue(int level) {
        return maxValue[level];
      }

      @Override
      public int docCount(int level) {
        return docCount[level];
      }

      @Override
      public long minValue() {
        return entry.minValue;
      }

      @Override
      public long maxValue() {
        return entry.maxValue;
      }

      @Override
      public int docCount() {
        return entry.docCount;
      }

      @Override
      public int maxValueCount() {
        return entry.maxValueCount;
      }
    };
  }
}
