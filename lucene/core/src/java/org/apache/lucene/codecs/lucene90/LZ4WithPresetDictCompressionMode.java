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

import java.io.IOException;
import org.apache.lucene.codecs.compressing.CompressionMode;
import org.apache.lucene.codecs.compressing.Compressor;
import org.apache.lucene.codecs.compressing.Decompressor;
import org.apache.lucene.codecs.lucene90.compressing.Lucene90DecompressingDataInput;
import org.apache.lucene.codecs.lucene90.compressing.Lucene90SkippableDecompressor;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.ByteBuffersDataInput;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.compress.LZ4;

/**
 * A compression mode that compromises on the compression ratio to provide fast compression and
 * decompression.
 *
 * @lucene.internal
 */
public final class LZ4WithPresetDictCompressionMode extends CompressionMode {

  // Shoot for 10 sub blocks
  private static final int NUM_SUB_BLOCKS = 10;
  // And a dictionary whose size is about 2x smaller than sub blocks
  private static final int DICT_SIZE_FACTOR = 2;

  /** Sole constructor. */
  public LZ4WithPresetDictCompressionMode() {}

  @Override
  public Compressor newCompressor() {
    return new LZ4WithPresetDictCompressor();
  }

  @Override
  public Decompressor newDecompressor() {
    return new LZ4WithPresetDictDecompressor();
  }

  @Override
  public String toString() {
    return "BEST_SPEED";
  }

  private static final class LZ4WithPresetDictDecompressor extends Decompressor
      implements Lucene90SkippableDecompressor {

    private int[] compressedLengths;
    private byte[] buffer;

    LZ4WithPresetDictDecompressor() {
      compressedLengths = new int[0];
      buffer = new byte[0];
    }

    private int readCompressedLengths(
        DataInput in, int originalLength, int dictLength, int blockLength) throws IOException {
      compressedLengths = ArrayUtil.growNoCopy(compressedLengths, originalLength / blockLength + 2);
      int i = 0;
      compressedLengths[i++] = in.readVInt(); // compressed length of the dictionary
      int totalLength = dictLength;
      while (totalLength < originalLength) {
        compressedLengths[i++] = in.readVInt();
        totalLength += blockLength;
      }
      return i - 1;
    }

    @Override
    public void decompress(DataInput in, int originalLength, int offset, int length, BytesRef bytes)
        throws IOException {
      decompress(in, originalLength, offset, length, bytes, false);
    }

    @Override
    public void decompress(
        DataInput in,
        int originalLength,
        int offset,
        int length,
        BytesRef bytes,
        boolean reuseIfPossible)
        throws IOException {
      assert offset + length <= originalLength;

      if (length == 0) {
        bytes.length = 0;
        return;
      }

      final int dictLength = in.readVInt();
      final int blockLength = in.readVInt();
      if (dictLength < 0 || dictLength > originalLength) {
        throw new CorruptIndexException(
            "Illegal dict length: " + dictLength + ", originalLength=" + originalLength, in);
      }
      if (blockLength <= 0 || blockLength > originalLength) {
        throw new CorruptIndexException(
            "Illegal block length: " + blockLength + ", originalLength=" + originalLength, in);
      }

      final int numBlocks = readCompressedLengths(in, originalLength, dictLength, blockLength);
      bytes.length = 0;
      if (reuseIfPossible) {
        assert buffer.length >= dictLength + blockLength;
        in.skipBytes(compressedLengths[0]);
      } else {
        // Read the dictionary
        buffer = ArrayUtil.growNoCopy(buffer, dictLength + blockLength);
        if (LZ4.decompress(in, dictLength, buffer, 0) != dictLength) {
          throw new CorruptIndexException("Illegal dict length", in);
        }
      }

      int offsetInBlock = dictLength;
      int offsetInBytesRef = offset;
      if (offset >= dictLength) {
        offsetInBytesRef -= dictLength;

        // Skip unneeded blocks
        // NOTE: For stored fields, this skips only data blocks that belong entirely to earlier
        // documents.
        int numBytesToSkip = 0;
        for (int i = 0; i < numBlocks && offsetInBlock + blockLength < offset; ++i) {
          int compressedBlockLength = compressedLengths[i + 1];
          numBytesToSkip += compressedBlockLength;
          offsetInBlock += blockLength;
          offsetInBytesRef -= blockLength;
        }
        in.skipBytes(numBytesToSkip);
      } else {
        // The dictionary contains some bytes we need, copy its content to the BytesRef
        bytes.bytes = ArrayUtil.growNoCopy(bytes.bytes, dictLength);
        System.arraycopy(buffer, 0, bytes.bytes, 0, dictLength);
        bytes.length = dictLength;
      }

      // Read blocks that intersect with the interval we need
      if (offsetInBlock < offset + length) {
        bytes.bytes = ArrayUtil.grow(bytes.bytes, bytes.length + offset + length - offsetInBlock);
      }
      while (offsetInBlock < offset + length) {
        final int bytesToDecompress = Math.min(blockLength, offset + length - offsetInBlock);
        LZ4.decompress(in, bytesToDecompress, buffer, dictLength);
        System.arraycopy(buffer, dictLength, bytes.bytes, bytes.length, bytesToDecompress);
        bytes.length += bytesToDecompress;
        offsetInBlock += blockLength;
      }

      bytes.offset = offsetInBytesRef;
      bytes.length = length;
      assert bytes.isValid();
    }

    @Override
    public Lucene90DecompressingDataInput decompressingDataInput(
        DataInput in, int originalLength, int offset, int length) throws IOException {
      return decompressingDataInput(in, originalLength, offset, length, false);
    }

    @Override
    public Lucene90DecompressingDataInput decompressingDataInput(
        DataInput in, int originalLength, int offset, int length, boolean reuseIfPossible)
        throws IOException {
      assert offset + length <= originalLength;

      if (length == 0) {
        // An empty input leaves the cached dictionary associated with its original block.
        return new Lucene90DecompressingDataInput() {
          @Override
          public byte readByte() throws IOException {
            throw new java.io.EOFException();
          }

          @Override
          public void readBytes(byte[] b, int offset, int len) throws IOException {
            if (len != 0) {
              throw new java.io.EOFException();
            }
          }

          @Override
          public long skipBytesUpTo(long numBytes) {
            return 0;
          }
        };
      }

      final int dictLength = in.readVInt();
      final int blockLength = in.readVInt();
      final int numBlocks = readCompressedLengths(in, originalLength, dictLength, blockLength);

      final BytesRef bytes = new BytesRef();
      bytes.length = 0;
      if (reuseIfPossible) {
        assert buffer.length >= dictLength + blockLength;
        in.skipBytes(compressedLengths[0]);
      } else {
        buffer = ArrayUtil.growNoCopy(buffer, dictLength + blockLength);
        if (LZ4.decompress(in, dictLength, buffer, 0) != dictLength) {
          throw new CorruptIndexException("Illegal dict length", in);
        }
      }

      int offsetInBlock = dictLength;
      int offsetInBytesRef = offset;
      int numBlocksConsumed = 0;
      if (offset >= dictLength) {
        offsetInBytesRef -= dictLength;

        // Skip unneeded blocks
        // NOTE: For stored fields, this skips only data blocks that belong entirely to earlier
        // documents.
        int numBytesToSkip = 0;
        for (int i = 0; i < numBlocks && offsetInBlock + blockLength < offset; ++i) {
          numBytesToSkip += compressedLengths[i + 1];
          offsetInBlock += blockLength;
          offsetInBytesRef -= blockLength;
          numBlocksConsumed++;
        }
        in.skipBytes(numBytesToSkip);
      } else {
        bytes.bytes = ArrayUtil.growNoCopy(bytes.bytes, dictLength);
        System.arraycopy(buffer, 0, bytes.bytes, 0, dictLength);
        bytes.length = dictLength;
      }

      final int endOffset = offset + length;
      final int[] compressedLengths = this.compressedLengths;
      final byte[] buffer = this.buffer;
      final int startOffsetInBlock = offsetInBlock;
      final int startOffsetInBytesRef = offsetInBytesRef;
      final int startNumBlocksConsumed = numBlocksConsumed;

      // This dataInput skip sub-blocks within a slice.
      Lucene90DecompressingDataInput dataInput =
          new Lucene90DecompressingDataInput() {

            int offsetInBlock = startOffsetInBlock;
            int numBlocksConsumed = startNumBlocksConsumed;

            private void decompressSubBlock() throws IOException {
              if (bytes.length != 0 || offsetInBlock >= endOffset) {
                return;
              }
              final int bytesToDecompress = Math.min(blockLength, endOffset - offsetInBlock);
              assert bytesToDecompress > 0;
              LZ4.decompress(in, bytesToDecompress, buffer, dictLength);
              bytes.bytes = ArrayUtil.growNoCopy(bytes.bytes, bytesToDecompress);
              System.arraycopy(buffer, dictLength, bytes.bytes, 0, bytesToDecompress);
              bytes.offset = 0;
              bytes.length = bytesToDecompress;
              offsetInBlock += bytesToDecompress;
              numBlocksConsumed++;
            }

            @Override
            public byte readByte() throws IOException {
              if (bytes.length == 0) {
                decompressSubBlock();
              }
              if (bytes.length == 0) {
                throw new java.io.EOFException();
              }
              bytes.length--;
              return bytes.bytes[bytes.offset++];
            }

            @Override
            public int readBytesUpTo(byte[] b, int offset, int len) throws IOException {
              int read = 0;
              while (len > bytes.length) {
                // TODO: can we decompress into b directly, without copy by bytes?
                System.arraycopy(bytes.bytes, bytes.offset, b, offset, bytes.length);
                read += bytes.length;
                len -= bytes.length;
                offset += bytes.length;
                bytes.offset += bytes.length;
                bytes.length = 0;
                decompressSubBlock();
                if (bytes.length == 0) {
                  return read;
                }
              }
              System.arraycopy(bytes.bytes, bytes.offset, b, offset, len);
              bytes.offset += len;
              bytes.length -= len;
              read += len;
              return read;
            }

            @Override
            public long skipBytesUpTo(long numBytes) throws IOException {
              if (numBytes < 0) {
                throw new IllegalArgumentException("numBytes must be >= 0, got " + numBytes);
              }
              if (numBytes <= bytes.length) {
                bytes.offset += numBytes;
                bytes.length -= numBytes;
                return numBytes;
              }

              long skipped = bytes.length;
              bytes.offset += bytes.length;
              bytes.length = 0;

              while (skipped < numBytes && numBlocksConsumed < numBlocks) {
                final int currentBlockLength = Math.min(blockLength, endOffset - offsetInBlock);
                if (currentBlockLength <= 0) {
                  break;
                }
                final long remaining = numBytes - skipped;
                if (currentBlockLength <= remaining) {
                  // Skip the entire block without decompressing it.
                  in.skipBytes(compressedLengths[numBlocksConsumed + 1]);
                  //                  System.out.println(
                  //                      "skip compressed block: "
                  //                          + numBlocksConsumed
                  //                          + ", original length: "
                  //                          + currentBlockLength
                  //                          + ", compressed length: "
                  //                          + compressedLengths[numBlocksConsumed + 1]);
                  offsetInBlock += currentBlockLength;
                  numBlocksConsumed++;
                  skipped += currentBlockLength;
                } else {
                  // Skip finished, decompress current sub block.
                  decompressSubBlock();
                  final int bytesToSkip = Math.toIntExact(remaining);
                  bytes.offset += bytesToSkip;
                  bytes.length -= bytesToSkip;
                  skipped += bytesToSkip;
                }
              }

              return skipped;
            }
          };
      dataInput.skipBytes(startOffsetInBytesRef);
      return dataInput;
    }

    @Override
    public Decompressor clone() {
      return new LZ4WithPresetDictDecompressor();
    }
  }

  private static class LZ4WithPresetDictCompressor extends Compressor {

    final ByteBuffersDataOutput compressed;
    final LZ4.FastCompressionHashTable hashTable;
    byte[] buffer;

    LZ4WithPresetDictCompressor() {
      compressed = ByteBuffersDataOutput.newResettableInstance();
      hashTable = new LZ4.FastCompressionHashTable();
      buffer = BytesRef.EMPTY_BYTES;
    }

    private void doCompress(byte[] bytes, int dictLen, int len, DataOutput out) throws IOException {
      long prevCompressedSize = compressed.size();
      LZ4.compressWithDictionary(bytes, 0, dictLen, len, compressed, hashTable);
      // Write the number of compressed bytes
      out.writeVInt(Math.toIntExact(compressed.size() - prevCompressedSize));
    }

    @Override
    public void compress(ByteBuffersDataInput buffersInput, DataOutput out) throws IOException {
      final int len = (int) (buffersInput.length() - buffersInput.position());
      final int dictLength = Math.min(LZ4.MAX_DISTANCE, len / (NUM_SUB_BLOCKS * DICT_SIZE_FACTOR));
      final int blockLength = (len - dictLength + NUM_SUB_BLOCKS - 1) / NUM_SUB_BLOCKS;
      buffer = ArrayUtil.growNoCopy(buffer, dictLength + blockLength);
      out.writeVInt(dictLength);
      out.writeVInt(blockLength);

      compressed.reset();
      // Compress the dictionary first
      buffersInput.readBytes(buffer, 0, dictLength);
      doCompress(buffer, 0, dictLength, out);

      // And then sub blocks
      for (int start = dictLength; start < len; start += blockLength) {
        int l = Math.min(blockLength, len - start);
        buffersInput.readBytes(buffer, dictLength, l);
        doCompress(buffer, dictLength, l, out);
      }

      // We only wrote lengths so far, now write compressed data
      compressed.copyTo(out);
    }

    @Override
    public void close() throws IOException {
      // no-op
    }
  }
}
