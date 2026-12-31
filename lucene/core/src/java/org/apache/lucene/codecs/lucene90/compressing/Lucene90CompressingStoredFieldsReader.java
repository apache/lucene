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
package org.apache.lucene.codecs.lucene90.compressing;

import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.BYTE_ARR;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.DAY;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.DAY_ENCODING;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.FIELDS_EXTENSION;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.HOUR;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.HOUR_ENCODING;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.INDEX_CODEC_NAME;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.INDEX_EXTENSION;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.META_EXTENSION;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.META_VERSION_START;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.NUMERIC_DOUBLE;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.NUMERIC_FLOAT;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.NUMERIC_INT;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.NUMERIC_LONG;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.SECOND;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.SECOND_ENCODING;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.STRING;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.TYPE_BITS;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.TYPE_MASK;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.VERSION_CHUNK_CHECKSUM;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.VERSION_CURRENT;
import static org.apache.lucene.codecs.lucene90.compressing.Lucene90CompressingStoredFieldsWriter.VERSION_START;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.Arrays;
import java.util.stream.Stream;
import java.util.zip.CRC32C;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.StoredFieldsReader;
import org.apache.lucene.codecs.compressing.CompressionMode;
import org.apache.lucene.codecs.compressing.Decompressor;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.StoredFieldDataInput;
import org.apache.lucene.index.StoredFieldVisitor;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FileTypeHint;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.NoReuseHint;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BitUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.LongsRef;

/**
 * {@link StoredFieldsReader} impl for {@link Lucene90CompressingStoredFieldsFormat}.
 *
 * @lucene.experimental
 */
public final class Lucene90CompressingStoredFieldsReader extends StoredFieldsReader {

  private static final int PREFETCH_CACHE_SIZE = 1 << 4;
  private static final int PREFETCH_CACHE_MASK = PREFETCH_CACHE_SIZE - 1;

  private final int version;
  private final FieldInfos fieldInfos;
  private final FieldsIndex indexReader;
  private final long maxPointer;
  private final IndexInput fieldsStream;
  private final int chunkSize;
  private final CompressionMode compressionMode;
  private final Decompressor decompressor;
  private final int numDocs;
  private final boolean merging;
  private final BlockState state;
  private final long numChunks; // number of written blocks
  private final long numDirtyChunks; // number of incomplete compressed blocks written
  private final long numDirtyDocs; // cumulative number of docs in incomplete chunks
  // Cache of recently prefetched block IDs. This helps reduce chances of prefetching the same block
  // multiple times, which is otherwise likely due to index sorting or recursive graph bisection
  // clustering similar documents together. NOTE: this cache must be small since it's fully scanned.
  private final long[] prefetchedBlockIDCache;
  private int prefetchedBlockIDCacheIndex;
  private volatile boolean closed;
  // to open the data file again for merge instances
  private final Directory directory;
  private final String fieldsStreamFN;
  private final IOContext dataContext;
  // the reader this one was cloned from
  private final Lucene90CompressingStoredFieldsReader original;
  // the input for merges and other sequential reads, opened lazily and closed with this reader
  private IndexInput mergeInstanceFieldsStream;

  // used by clone
  private Lucene90CompressingStoredFieldsReader(
      Lucene90CompressingStoredFieldsReader reader, boolean merging, IndexInput fieldsStream) {
    this.version = reader.version;
    this.fieldInfos = reader.fieldInfos;
    this.fieldsStream = fieldsStream;
    this.directory = reader.directory;
    this.fieldsStreamFN = reader.fieldsStreamFN;
    this.dataContext = reader.dataContext;
    this.original = reader.original;
    this.indexReader = reader.indexReader.clone();
    this.maxPointer = reader.maxPointer;
    this.chunkSize = reader.chunkSize;
    this.compressionMode = reader.compressionMode;
    this.decompressor = reader.decompressor.clone();
    this.numDocs = reader.numDocs;
    this.numChunks = reader.numChunks;
    this.numDirtyChunks = reader.numDirtyChunks;
    this.numDirtyDocs = reader.numDirtyDocs;
    this.prefetchedBlockIDCache = new long[PREFETCH_CACHE_SIZE];
    Arrays.fill(prefetchedBlockIDCache, -1);
    this.merging = merging;
    this.state = new BlockState();
    this.closed = false;
  }

  /** Sole constructor. */
  public Lucene90CompressingStoredFieldsReader(
      Directory d,
      SegmentInfo si,
      String segmentSuffix,
      FieldInfos fn,
      IOContext context,
      String formatName,
      CompressionMode compressionMode)
      throws IOException {
    this.compressionMode = compressionMode;
    final String segment = si.name;
    fieldInfos = fn;
    numDocs = si.maxDoc();
    this.directory = d;
    this.dataContext =
        context.overrideHints(FileTypeHint.DATA, DataAccessHint.RANDOM, NoReuseHint.INSTANCE);
    this.original = this;

    this.fieldsStreamFN = IndexFileNames.segmentFileName(segment, segmentSuffix, FIELDS_EXTENSION);
    ChecksumIndexInput metaIn = null;
    try {
      // Open the data file
      fieldsStream = d.openInput(fieldsStreamFN, dataContext);
      version =
          CodecUtil.checkIndexHeader(
              fieldsStream, formatName, VERSION_START, VERSION_CURRENT, si.getId(), segmentSuffix);
      assert CodecUtil.indexHeaderLength(formatName, segmentSuffix)
          == fieldsStream.getFilePointer();

      final String metaStreamFN =
          IndexFileNames.segmentFileName(segment, segmentSuffix, META_EXTENSION);
      metaIn = d.openChecksumInput(metaStreamFN);
      CodecUtil.checkIndexHeader(
          metaIn,
          INDEX_CODEC_NAME + "Meta",
          META_VERSION_START,
          version,
          si.getId(),
          segmentSuffix);

      chunkSize = metaIn.readVInt();

      decompressor = compressionMode.newDecompressor();
      this.prefetchedBlockIDCache = new long[PREFETCH_CACHE_SIZE];
      Arrays.fill(prefetchedBlockIDCache, -1);
      this.merging = false;
      this.state = new BlockState();

      // NOTE: data file is too costly to verify checksum against all the bytes on open,
      // but for now we at least verify proper structure of the checksum footer: which looks
      // for FOOTER_MAGIC + algorithmID. This is cheap and can detect some forms of corruption
      // such as file truncation.
      CodecUtil.retrieveChecksum(fieldsStream);

      long maxPointer = -1;
      FieldsIndex indexReader = null;

      FieldsIndexReader fieldsIndexReader =
          new FieldsIndexReader(
              d,
              si.name,
              segmentSuffix,
              INDEX_EXTENSION,
              INDEX_CODEC_NAME,
              si.getId(),
              metaIn,
              context);
      indexReader = fieldsIndexReader;
      maxPointer = fieldsIndexReader.getMaxPointer();

      this.maxPointer = maxPointer;
      this.indexReader = indexReader;

      numChunks = metaIn.readVLong();
      numDirtyChunks = metaIn.readVLong();
      numDirtyDocs = metaIn.readVLong();

      if (numChunks < numDirtyChunks) {
        throw new CorruptIndexException(
            "Cannot have more dirty chunks than chunks: numChunks="
                + numChunks
                + ", numDirtyChunks="
                + numDirtyChunks,
            metaIn);
      }
      if ((numDirtyChunks == 0) != (numDirtyDocs == 0)) {
        throw new CorruptIndexException(
            "Cannot have dirty chunks without dirty docs or vice-versa: numDirtyChunks="
                + numDirtyChunks
                + ", numDirtyDocs="
                + numDirtyDocs,
            metaIn);
      }
      if (numDirtyDocs < numDirtyChunks) {
        throw new CorruptIndexException(
            "Cannot have more dirty chunks than documents within dirty chunks: numDirtyChunks="
                + numDirtyChunks
                + ", numDirtyDocs="
                + numDirtyDocs,
            metaIn);
      }

      CodecUtil.checkFooter(metaIn, null);
      metaIn.close();
    } catch (Throwable t) {
      try {
        if (metaIn != null) {
          CodecUtil.checkFooter(metaIn, t);
          throw new AssertionError("unreachable");
        } else {
          throw t;
        }
      } finally {
        IOUtils.closeWhileSuppressingExceptions(t, this, metaIn);
      }
    }
  }

  /**
   * @throws AlreadyClosedException if this FieldsReader is closed
   */
  private void ensureOpen() throws AlreadyClosedException {
    if (closed) {
      throw new AlreadyClosedException("this FieldsReader is closed");
    }
  }

  /** Close the underlying {@link IndexInput}s. */
  @Override
  public void close() throws IOException {
    IndexInput merge;
    synchronized (this) {
      if (closed) {
        return;
      }
      closed = true;
      merge =
          original == this && mergeInstanceFieldsStream != fieldsStream
              ? mergeInstanceFieldsStream
              : null;
      mergeInstanceFieldsStream = null;
    }
    IOUtils.close(indexReader, fieldsStream, merge);
  }

  static void readField(
      DataInput in, StoredFieldVisitor visitor, FieldInfo info, int bits, DataInput source)
      throws IOException {
    switch (bits & TYPE_MASK) {
      case BYTE_ARR:
        int length = in.readVInt();
        visitor.binaryField(info, new StoredFieldDataInput(in, length));
        break;
      case STRING:
        visitor.stringField(info, in.readString());
        break;
      case NUMERIC_INT:
        visitor.intField(info, in.readZInt());
        break;
      case NUMERIC_FLOAT:
        visitor.floatField(info, readZFloat(in));
        break;
      case NUMERIC_LONG:
        visitor.longField(info, readTLong(in));
        break;
      case NUMERIC_DOUBLE:
        visitor.doubleField(info, readZDouble(in));
        break;
      default:
        throw new CorruptIndexException("Unknown type flag: " + Integer.toHexString(bits), source);
    }
  }

  static void skipField(DataInput in, int bits, DataInput source) throws IOException {
    switch (bits & TYPE_MASK) {
      case BYTE_ARR:
      case STRING:
        final int length = in.readVInt();
        in.skipBytes(length);
        break;
      case NUMERIC_INT:
        in.readZInt();
        break;
      case NUMERIC_FLOAT:
        readZFloat(in);
        break;
      case NUMERIC_LONG:
        readTLong(in);
        break;
      case NUMERIC_DOUBLE:
        readZDouble(in);
        break;
      default:
        throw new CorruptIndexException("Unknown type flag: " + Integer.toHexString(bits), source);
    }
  }

  /**
   * Reads a float in a variable-length format. Reads between one and five bytes. Small integral
   * values typically take fewer bytes.
   */
  static float readZFloat(DataInput in) throws IOException {
    int b = in.readByte() & 0xFF;
    if (b == 0xFF) {
      // negative value
      return Float.intBitsToFloat(in.readInt());
    } else if ((b & 0x80) != 0) {
      // small integer [-1..125]
      return (b & 0x7f) - 1;
    } else {
      // positive float
      int bits = b << 24 | ((in.readShort() & 0xFFFF) << 8) | (in.readByte() & 0xFF);
      return Float.intBitsToFloat(bits);
    }
  }

  /**
   * Reads a double in a variable-length format. Reads between one and nine bytes. Small integral
   * values typically take fewer bytes.
   */
  static double readZDouble(DataInput in) throws IOException {
    int b = in.readByte() & 0xFF;
    if (b == 0xFF) {
      // negative value
      return Double.longBitsToDouble(in.readLong());
    } else if (b == 0xFE) {
      // float
      return Float.intBitsToFloat(in.readInt());
    } else if ((b & 0x80) != 0) {
      // small integer [-1..124]
      return (b & 0x7f) - 1;
    } else {
      // positive double
      long bits =
          ((long) b) << 56
              | ((in.readInt() & 0xFFFFFFFFL) << 24)
              | ((in.readShort() & 0xFFFFL) << 8)
              | (in.readByte() & 0xFFL);
      return Double.longBitsToDouble(bits);
    }
  }

  /**
   * Reads a long in a variable-length format. Reads between one andCorePropLo nine bytes. Small
   * values typically take fewer bytes.
   */
  static long readTLong(DataInput in) throws IOException {
    int header = in.readByte() & 0xFF;

    long bits = header & 0x1F;
    if ((header & 0x20) != 0) {
      // continuation bit
      bits |= in.readVLong() << 5;
    }

    long l = BitUtil.zigZagDecode(bits);

    switch (header & DAY_ENCODING) {
      case SECOND_ENCODING:
        l *= SECOND;
        break;
      case HOUR_ENCODING:
        l *= HOUR;
        break;
      case DAY_ENCODING:
        l *= DAY;
        break;
      case 0:
        // uncompressed
        break;
      default:
        throw new AssertionError();
    }

    return l;
  }

  /**
   * A serialized document, you need to decode its input in order to get an actual {@link Document}.
   */
  static class SerializedDocument {

    // the serialized data
    final DataInput in;

    // the number of bytes on which the document is encoded
    final int length;

    // the number of stored fields
    final int numStoredFields;

    private SerializedDocument(DataInput in, int length, int numStoredFields) {
      this.in = in;
      this.length = length;
      this.numStoredFields = numStoredFields;
    }
  }

  /** Keeps state about the current block of documents. */
  private class BlockState {

    private int docBase, chunkDocs;

    // whether the block has been sliced, this happens for large documents
    private boolean sliced;

    private long[] offsets = LongsRef.EMPTY_LONGS;
    private long[] numStoredFields = LongsRef.EMPTY_LONGS;

    // the start pointer at which you can read the compressed documents
    private long startPointer;
    // whether the preset dictionary has been decompressed and can be reused
    private boolean dictDecompressed;

    private final byte[] chunkCrcScratch = new byte[8192];
    private final BytesRef spare;
    private final BytesRef bytes;

    BlockState() {
      if (merging) {
        spare = new BytesRef();
        bytes = new BytesRef();
      } else {
        spare = bytes = null;
      }
    }

    boolean contains(int docID) {
      return docID >= docBase && docID < docBase + chunkDocs;
    }

    /** Reset this block so that it stores state for the block that contains the given doc id. */
    void reset(int docID) throws IOException {
      try {
        doReset(docID);
      } catch (Throwable t) {
        // if the read failed, set chunkDocs to 0 so that it does not
        // contain any docs anymore and is not reused. This should help
        // get consistent exceptions when trying to get several
        // documents which are in the same corrupted block since it will
        // force the header to be decoded again
        chunkDocs = 0;
        throw t;
      }
    }

    private void doReset(int docID) throws IOException {
      dictDecompressed = false;
      docBase = fieldsStream.readVInt();
      final int token = fieldsStream.readVInt();
      chunkDocs = token >>> 2;
      if (contains(docID) == false || docBase + chunkDocs > numDocs) {
        throw new CorruptIndexException(
            "Corrupted: docID="
                + docID
                + ", docBase="
                + docBase
                + ", chunkDocs="
                + chunkDocs
                + ", numDocs="
                + numDocs,
            fieldsStream);
      }

      sliced = (token & 1) != 0;

      offsets = ArrayUtil.growNoCopy(offsets, chunkDocs + 1);
      numStoredFields = ArrayUtil.growNoCopy(numStoredFields, chunkDocs);

      if (chunkDocs == 1) {
        numStoredFields[0] = fieldsStream.readVInt();
        offsets[1] = fieldsStream.readVInt();
      } else {
        // Number of stored fields per document
        StoredFieldsInts.readInts(fieldsStream, chunkDocs, numStoredFields, 0);
        // The stream encodes the length of each document and we decode
        // it into a list of monotonically increasing offsets
        StoredFieldsInts.readInts(fieldsStream, chunkDocs, offsets, 1);
        for (int i = 0; i < chunkDocs; ++i) {
          offsets[i + 1] += offsets[i];
        }

        // Additional validation: only the empty document has a serialized length of 0
        for (int i = 0; i < chunkDocs; ++i) {
          final long len = offsets[i + 1] - offsets[i];
          final long storedFields = numStoredFields[i];
          if ((len == 0) != (storedFields == 0)) {
            throw new CorruptIndexException(
                "length=" + len + ", numStoredFields=" + storedFields, fieldsStream);
          }
        }
      }

      startPointer = fieldsStream.getFilePointer();

      if (version >= VERSION_CHUNK_CHECKSUM) {
        // Verify the compressed bytes before anything decompresses them. Leaves the stream where it
        // was, so startPointer keeps its meaning.
        verifyCompressedChunk(docID, startPointer);
      }

      if (merging) {
        final int totalLength = Math.toIntExact(offsets[chunkDocs]);
        // decompress eagerly
        if (sliced) {
          bytes.offset = bytes.length = 0;
          for (int decompressed = 0; decompressed < totalLength; ) {
            final int toDecompress = Math.min(totalLength - decompressed, chunkSize);
            decompressor.decompress(fieldsStream, toDecompress, 0, toDecompress, spare);
            bytes.bytes = ArrayUtil.grow(bytes.bytes, bytes.length + spare.length);
            System.arraycopy(spare.bytes, spare.offset, bytes.bytes, bytes.length, spare.length);
            bytes.length += spare.length;
            decompressed += toDecompress;
          }
        } else {
          decompressor.decompress(fieldsStream, totalLength, 0, totalLength, bytes);
        }
        if (bytes.length != totalLength) {
          throw new CorruptIndexException(
              "Corrupted: expected chunk size = " + totalLength + ", got " + bytes.length,
              fieldsStream);
        }
      }
    }

    /**
     * Verifies the CRC32C that follows a chunk's compressed bytes, before anything decompresses
     * them.
     *
     * <p>Without this, a corrupt byte inside a chunk surfaces as whatever the decompressor happens
     * to do with it: an {@link ArrayIndexOutOfBoundsException} from LZ4, or no error at all and a
     * different document than the one that was stored. The frame format of LZ4 specifies the same
     * check over the same bytes, "before decoding", but Lucene implements the block format, which
     * has no checksum of its own.
     *
     * <p>The chunk's length comes from the fields index rather than from the file, so a corrupt
     * length cannot be used to read out of the chunk. Leaves the stream where it was found.
     */
    private void verifyCompressedChunk(int docID, long compressedStart) throws IOException {
      final long blockID = indexReader.getBlockID(docID);
      final long blockEnd =
          indexReader.getBlockStartPointer(blockID) + indexReader.getBlockLength(blockID);
      final long compressedLength = blockEnd - Integer.BYTES - compressedStart;
      if (compressedLength < 0) {
        throw new CorruptIndexException(
            "chunk shorter than its checksum: docBase="
                + docBase
                + ", chunkDocs="
                + chunkDocs
                + ", length="
                + compressedLength,
            fieldsStream);
      }

      final CRC32C crc = new CRC32C();
      long remaining = compressedLength;
      while (remaining > 0) {
        final int n = (int) Math.min(chunkCrcScratch.length, remaining);
        fieldsStream.readBytes(chunkCrcScratch, 0, n);
        crc.update(chunkCrcScratch, 0, n);
        remaining -= n;
      }
      final int actual = (int) crc.getValue();
      final int expected = fieldsStream.readInt();
      if (actual != expected) {
        throw new CorruptIndexException(
            "chunk checksum mismatch: docBase="
                + docBase
                + ", chunkDocs="
                + chunkDocs
                + ", compressedLength="
                + compressedLength
                + ", expected="
                + Integer.toHexString(expected)
                + ", actual="
                + Integer.toHexString(actual),
            fieldsStream);
      }
      fieldsStream.seek(compressedStart);
    }

    /**
     * Get the serialized representation of the given docID. This docID has to be contained in the
     * current block.
     */
    SerializedDocument document(int docID) throws IOException {
      if (contains(docID) == false) {
        throw new IllegalArgumentException();
      }

      final int index = docID - docBase;
      final int offset = Math.toIntExact(offsets[index]);
      final int length = Math.toIntExact(offsets[index + 1]) - offset;
      final int totalLength = Math.toIntExact(offsets[chunkDocs]);
      final int numStoredFields = Math.toIntExact(this.numStoredFields[index]);

      final BytesRef bytes;
      if (merging) {
        bytes = this.bytes;
      } else {
        bytes = new BytesRef();
      }

      final DataInput documentInput;
      if (length == 0) {
        // empty
        documentInput = new ByteArrayDataInput();
      } else if (merging) {
        // already decompressed
        documentInput = new ByteArrayDataInput(bytes.bytes, bytes.offset + offset, length);
      } else if (sliced) {
        if (decompressor instanceof Lucene90SkippableDecompressor skippableDecompressor) {
          fieldsStream.seek(startPointer);
          final int firstLength = Math.min(length, chunkSize - offset);
          final Lucene90DecompressingDataInput firstInput =
              skippableDecompressor.decompressingDataInput(
                  fieldsStream, chunkSize, offset, firstLength);

          // This dataInput iterate slices and skip them by current slice's dataInput.
          documentInput =
              new Lucene90DecompressingDataInput() {

                // Current slice's dateInput.
                Lucene90DecompressingDataInput input = firstInput;
                int decompressed = firstLength;

                void loadNextSlice() throws IOException {
                  if (decompressed == length) {
                    throw new EOFException();
                  }
                  final int toDecompress = Math.min(length - decompressed, chunkSize);
                  input =
                      skippableDecompressor.decompressingDataInput(
                          fieldsStream, toDecompress, 0, toDecompress);
                  decompressed += toDecompress;
                }

                @Override
                public byte readByte() throws IOException {
                  try {
                    return input.readByte();
                  } catch (EOFException _) {
                    loadNextSlice();
                    return input.readByte();
                  }
                }

                @Override
                public void readBytes(byte[] b, int offset, int len) throws IOException {
                  while (len > 0) {
                    final int actualRead = input.readBytesUpTo(b, offset, len);
                    if (actualRead == len) {
                      return;
                    }
                    offset += actualRead;
                    len -= actualRead;
                    loadNextSlice();
                  }
                }

                @Override
                public long skipBytesUpTo(long numBytes) throws IOException {
                  if (numBytes < 0) {
                    throw new IllegalArgumentException("numBytes must be >= 0, got " + numBytes);
                  }
                  long skipped = 0;
                  while (skipped < numBytes) {
                    // Use current slice's dataInput to skip sub-blocks.
                    final long actualSkipped = input.skipBytesUpTo(numBytes - skipped);
                    skipped += actualSkipped;
                    if (skipped == numBytes || decompressed == length) {
                      return skipped;
                    }

                    // Load next slice to skip.
                    loadNextSlice();
                  }
                  return skipped;
                }
              };
        } else {
          fieldsStream.seek(startPointer);
          decompressor.decompress(
              fieldsStream, chunkSize, offset, Math.min(length, chunkSize - offset), bytes);
          documentInput =
              new DataInput() {

                int decompressed = bytes.length;

                void fillBuffer() throws IOException {
                  assert decompressed <= length;
                  if (decompressed == length) {
                    throw new EOFException();
                  }
                  final int toDecompress = Math.min(length - decompressed, chunkSize);
                  decompressor.decompress(fieldsStream, toDecompress, 0, toDecompress, bytes);
                  decompressed += toDecompress;
                }

                @Override
                public byte readByte() throws IOException {
                  if (bytes.length == 0) {
                    fillBuffer();
                  }
                  --bytes.length;
                  return bytes.bytes[bytes.offset++];
                }

                @Override
                public void readBytes(byte[] b, int offset, int len) throws IOException {
                  while (len > bytes.length) {
                    System.arraycopy(bytes.bytes, bytes.offset, b, offset, bytes.length);
                    len -= bytes.length;
                    offset += bytes.length;
                    fillBuffer();
                  }
                  System.arraycopy(bytes.bytes, bytes.offset, b, offset, len);
                  bytes.offset += len;
                  bytes.length -= len;
                }

                @Override
                public void skipBytes(long numBytes) throws IOException {
                  if (numBytes < 0) {
                    throw new IllegalArgumentException("numBytes must be >= 0, got " + numBytes);
                  }
                  while (numBytes > bytes.length) {
                    numBytes -= bytes.length;
                    fillBuffer();
                  }
                  bytes.offset += numBytes;
                  bytes.length -= numBytes;
                }
              };
        }
      } else {
        fieldsStream.seek(startPointer);
        boolean reuseIfPossible = dictDecompressed;
        // Clear first so a failed initialization cannot leave stale reusable state.
        dictDecompressed = false;
        if (decompressor instanceof Lucene90SkippableDecompressor skippableDecompressor) {
          documentInput =
              skippableDecompressor.decompressingDataInput(
                  fieldsStream, totalLength, offset, length, reuseIfPossible);
        } else {
          decompressor.decompress(
              fieldsStream, totalLength, offset, length, bytes, reuseIfPossible);
          assert bytes.length == length;
          documentInput = new ByteArrayDataInput(bytes.bytes, bytes.offset, bytes.length);
        }
        dictDecompressed = true;
      }

      return new SerializedDocument(documentInput, length, numStoredFields);
    }
  }

  @Override
  public void prefetch(int docID) throws IOException {
    final long blockID = indexReader.getBlockID(docID);

    for (long prefetchedBlockID : prefetchedBlockIDCache) {
      if (prefetchedBlockID == blockID) {
        return;
      }
    }

    final long blockStartPointer = indexReader.getBlockStartPointer(blockID);
    final long blockLength = indexReader.getBlockLength(blockID);
    fieldsStream.prefetch(blockStartPointer, blockLength);

    prefetchedBlockIDCache[prefetchedBlockIDCacheIndex++ & PREFETCH_CACHE_MASK] = blockID;
  }

  SerializedDocument serializedDocument(int docID) throws IOException {
    if (state.contains(docID) == false) {
      fieldsStream.seek(indexReader.getStartPointer(docID));
      state.reset(docID);
    }
    assert state.contains(docID);
    return state.document(docID);
  }

  /** Checks if a given docID was loaded in the current block state. */
  boolean isLoaded(int docID) {
    if (merging == false) {
      throw new IllegalStateException("isLoaded should only ever get called on a merge instance");
    }
    if (version != VERSION_CURRENT) {
      throw new IllegalStateException(
          "isLoaded should only ever get called when the reader is on the current version");
    }
    return state.contains(docID);
  }

  @Override
  public void document(int docID, StoredFieldVisitor visitor) throws IOException {

    final SerializedDocument doc = serializedDocument(docID);

    for (int fieldIDX = 0; fieldIDX < doc.numStoredFields; fieldIDX++) {
      final long infoAndBits = doc.in.readVLong();
      final int fieldNumber = (int) (infoAndBits >>> TYPE_BITS);
      final FieldInfo fieldInfo = fieldInfos.fieldInfo(fieldNumber);
      if (fieldInfo == null) {
        throw new CorruptIndexException(
            "Unknown field number: " + fieldNumber + ", docID=" + docID, fieldsStream);
      }

      final int bits = (int) (infoAndBits & TYPE_MASK);
      assert bits <= NUMERIC_DOUBLE : "bits=" + Integer.toHexString(bits);

      switch (visitor.needsField(fieldInfo)) {
        case YES:
          readField(doc.in, visitor, fieldInfo, bits, fieldsStream);
          break;
        case NO:
          if (fieldIDX
              == doc.numStoredFields - 1) { // don't skipField on last field value; treat like STOP
            return;
          }
          skipField(doc.in, bits, fieldsStream);
          break;
        case STOP:
          return;
      }
    }
  }

  @Override
  public StoredFieldsReader clone() {
    ensureOpen();
    return new Lucene90CompressingStoredFieldsReader(this, false, fieldsStream.clone());
  }

  @Override
  public StoredFieldsReader getMergeInstance() throws IOException {
    ensureOpen();
    return new Lucene90CompressingStoredFieldsReader(
        this, true, original.mergeInstanceFieldsStream().clone());
  }

  /** Returns the input for merge instances, opening the data file again if needed. */
  private synchronized IndexInput mergeInstanceFieldsStream() throws IOException {
    assert original == this;
    ensureOpen();
    if (mergeInstanceFieldsStream == null) {
      IOContext context = mergeInstanceContext();
      if (fieldsStream.isEfficientFor(context)) {
        mergeInstanceFieldsStream = fieldsStream;
      } else {
        try {
          mergeInstanceFieldsStream = directory.openInput(fieldsStreamFN, context);
        } catch (FileNotFoundException | NoSuchFileException _) {
          // an open reader outlives its files, so read through the input it already holds
          mergeInstanceFieldsStream = fieldsStream;
        }
      }
    }
    return mergeInstanceFieldsStream;
  }

  /** Returns the context merge instances read the data file with. */
  private IOContext mergeInstanceContext() {
    return IOContext.merge()
        .withHints(
            Stream.concat(
                    dataContext.removeHints(DataAccessHint.class),
                    Stream.of(DataAccessHint.SEQUENTIAL))
                .toArray(IOContext.FileOpenHint[]::new));
  }

  int getVersion() {
    return version;
  }

  CompressionMode getCompressionMode() {
    return compressionMode;
  }

  FieldsIndex getIndexReader() {
    return indexReader;
  }

  long getMaxPointer() {
    return maxPointer;
  }

  IndexInput getFieldsStream() {
    return fieldsStream;
  }

  int getChunkSize() {
    return chunkSize;
  }

  long getNumDirtyDocs() {
    if (version != VERSION_CURRENT) {
      throw new IllegalStateException(
          "getNumDirtyDocs should only ever get called when the reader is on the current version");
    }
    assert numDirtyDocs >= 0;
    return numDirtyDocs;
  }

  long getNumDirtyChunks() {
    if (version != VERSION_CURRENT) {
      throw new IllegalStateException(
          "getNumDirtyChunks should only ever get called when the reader is on the current version");
    }
    assert numDirtyChunks >= 0;
    return numDirtyChunks;
  }

  long getNumChunks() {
    if (version != VERSION_CURRENT) {
      throw new IllegalStateException(
          "getNumChunks should only ever get called when the reader is on the current version");
    }
    assert numChunks >= 0;
    return numChunks;
  }

  int getNumDocs() {
    return numDocs;
  }

  @Override
  public void checkIntegrity(MergePolicy.OneMerge merge) throws IOException {
    indexReader.checkIntegrity(merge);
    CodecUtil.checksumEntireFile(fieldsStream, merge);
  }

  @Override
  public String toString() {
    return getClass().getSimpleName()
        + "(mode="
        + compressionMode
        + ",chunksize="
        + chunkSize
        + ")";
  }
}
