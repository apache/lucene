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
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;
import org.apache.lucene.codecs.compressing.CompressionMode;
import org.apache.lucene.codecs.compressing.Compressor;
import org.apache.lucene.codecs.compressing.Decompressor;
import org.apache.lucene.codecs.lucene90.compressing.Lucene90DecompressingDataInput;
import org.apache.lucene.codecs.lucene90.compressing.Lucene90SkippableDecompressor;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.ByteBuffersDataInput;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;

/**
 * A compression mode that trades speed for compression ratio. Although compression and
 * decompression might be slow, this compression mode should provide a good compression ratio. This
 * mode might be interesting if/when your index size is much bigger than your OS cache.
 *
 * @lucene.internal
 */
public final class DeflateWithPresetDictCompressionMode extends CompressionMode {

  // Shoot for 10 sub blocks
  private static final int NUM_SUB_BLOCKS = 10;
  // And a dictionary whose size is about 6x smaller than sub blocks
  private static final int DICT_SIZE_FACTOR = 6;

  /** Sole constructor. */
  public DeflateWithPresetDictCompressionMode() {}

  @Override
  public Compressor newCompressor() {
    // notes:
    // 3 is the highest level that doesn't have lazy match evaluation
    // 6 is the default, higher than that is just a waste of cpu
    return new DeflateWithPresetDictCompressor(6);
  }

  @Override
  public Decompressor newDecompressor() {
    return new DeflateWithPresetDictDecompressor();
  }

  @Override
  public String toString() {
    return "BEST_COMPRESSION";
  }

  private static final class DeflateWithPresetDictDecompressor extends Decompressor
      implements Lucene90SkippableDecompressor {

    byte[] compressed;

    DeflateWithPresetDictDecompressor() {
      compressed = new byte[0];
    }

    private int doDecompress(
        DataInput in, Inflater decompressor, byte[] bytes, int offset, int length)
        throws IOException {
      final int compressedLength = in.readVInt();
      if (compressedLength == 0) {
        return 0;
      }
      // pad with extra "dummy byte": see javadocs for using Inflater(true)
      // we do it for compliance, but it's unnecessary for years in zlib.
      final int paddedLength = compressedLength + 1;
      compressed = ArrayUtil.growNoCopy(compressed, paddedLength);
      in.readBytes(compressed, 0, compressedLength);
      compressed[compressedLength] = 0; // explicitly set dummy byte to 0

      // extra "dummy byte"
      decompressor.setInput(compressed, 0, paddedLength);
      final int decompressedLength;
      try {
        decompressedLength = decompressor.inflate(bytes, offset, length);
      } catch (DataFormatException e) {
        throw new IOException(e);
      }
      if (decompressor.finished() == false) {
        throw new CorruptIndexException(
            "Invalid decoder state: needsInput="
                + decompressor.needsInput()
                + ", needsDict="
                + decompressor.needsDictionary(),
            in);
      }
      return decompressedLength;
    }

    private void doDecompress(DataInput in, Inflater decompressor, BytesRef bytes)
        throws IOException {
      bytes.length +=
          doDecompress(
              in, decompressor, bytes.bytes, bytes.length, bytes.bytes.length - bytes.length);
    }

    @Override
    public void decompress(DataInput in, int originalLength, int offset, int length, BytesRef bytes)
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
      bytes.bytes = ArrayUtil.growNoCopy(bytes.bytes, dictLength);
      bytes.offset = bytes.length = 0;

      final Inflater decompressor = new Inflater(true);
      try {
        // Read the dictionary
        doDecompress(in, decompressor, bytes);
        if (dictLength != bytes.length) {
          throw new CorruptIndexException("Unexpected dict length", in);
        }

        int offsetInBlock = dictLength;
        int offsetInBytesRef = offset;

        // Skip unneeded blocks
        // NOTE: For stored fields, this skips only data blocks that belong entirely to earlier
        // documents.
        while (offsetInBlock + blockLength < offset) {
          final int compressedLength = in.readVInt();
          in.skipBytes(compressedLength);
          offsetInBlock += blockLength;
          offsetInBytesRef -= blockLength;
        }

        // Read blocks that intersect with the interval we need
        while (offsetInBlock < offset + length) {
          bytes.bytes = ArrayUtil.grow(bytes.bytes, bytes.length + blockLength);
          decompressor.reset();
          decompressor.setDictionary(bytes.bytes, 0, dictLength);
          doDecompress(in, decompressor, bytes);
          offsetInBlock += blockLength;
        }

        bytes.offset = offsetInBytesRef;
        bytes.length = length;
        assert bytes.isValid();
      } finally {
        decompressor.end();
      }
    }

    @Override
    public Lucene90DecompressingDataInput decompressingDataInput(
        DataInput in, int originalLength, int offset, int length) throws IOException {
      assert offset + length <= originalLength;

      if (length == 0) {
        // Return an empty input before reading the dictionary from the compressed stream.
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
      final byte[] dictionary = new byte[dictLength];
      Inflater decompressor = new Inflater(true);
      try {
        final int decompressedDictLength =
            doDecompress(in, decompressor, dictionary, 0, dictLength);
        if (dictLength != decompressedDictLength) {
          throw new CorruptIndexException("Unexpected dict length", in);
        }
      } finally {
        decompressor.end();
      }

      final int endOffset = offset + length;
      final BytesRef bytes = new BytesRef();
      bytes.offset = bytes.length = 0;

      int offsetInBlock = dictLength;
      int offsetInBytesRef = offset;
      if (offset < dictLength) {
        bytes.bytes = ArrayUtil.growNoCopy(bytes.bytes, dictLength);
        System.arraycopy(dictionary, 0, bytes.bytes, 0, dictLength);
        bytes.length = dictLength;
      } else {
        offsetInBytesRef -= dictLength;

        // Skip unneeded blocks
        // NOTE: For stored fields, this skips only data blocks that belong entirely to earlier
        // documents.
        while (offsetInBlock + blockLength < offset) {
          final int compressedLength = in.readVInt();
          in.skipBytes(compressedLength);
          offsetInBlock += blockLength;
          offsetInBytesRef -= blockLength;
        }
      }

      final int startOffsetInBlock = offsetInBlock;
      final int startOffsetInBytesRef = offsetInBytesRef;

      // This dataInput skip sub-blocks within a slice.
      Lucene90DecompressingDataInput dataInput =
          new Lucene90DecompressingDataInput() {

            int offsetInBlock = startOffsetInBlock;

            private void decompressSubBlock() throws IOException {
              if (bytes.length != 0 || offsetInBlock >= endOffset) {
                return;
              }
              final int blockBytes = Math.min(blockLength, originalLength - offsetInBlock);
              final int bytesToExpose = Math.min(blockBytes, endOffset - offsetInBlock);
              assert bytesToExpose > 0;
              bytes.bytes = ArrayUtil.growNoCopy(bytes.bytes, blockBytes);
              bytes.offset = bytes.length = 0;
              // TODO: Reuse Inflater across sub-blocks, or even across slices. ensure to call
              // end().
              Inflater decompressor = new Inflater(true);
              try {
                decompressor.setDictionary(dictionary, 0, dictLength);
                final int decompressedLength =
                    doDecompress(in, decompressor, bytes.bytes, 0, blockBytes);
                if (decompressedLength != blockBytes) {
                  throw new CorruptIndexException("Unexpected block length", in);
                }
                bytes.length = bytesToExpose;
              } finally {
                decompressor.end();
              }
              offsetInBlock += blockBytes;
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

              while (skipped < numBytes && offsetInBlock < endOffset) {
                final int currentBlockLength = Math.min(blockLength, endOffset - offsetInBlock);
                if (currentBlockLength <= 0) {
                  break;
                }
                final long remaining = numBytes - skipped;
                if (currentBlockLength <= remaining) {
                  // Skip the entire block without decompressing it.
                  final int compressedLength = in.readVInt();
                  in.skipBytes(compressedLength);
                  //                  System.out.println(
                  //                      "skip compressed block: "
                  //                          + 0
                  //                          + ", original length: "
                  //                          + currentBlockLength
                  //                          + ", compressed length: "
                  //                          + compressedLength);
                  offsetInBlock += currentBlockLength;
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
      return new DeflateWithPresetDictDecompressor();
    }
  }

  private static class DeflateWithPresetDictCompressor extends Compressor {

    final Deflater compressor;
    byte[] compressed;
    boolean closed;
    byte[] buffer;

    DeflateWithPresetDictCompressor(int level) {
      compressor = new Deflater(level, true);
      compressed = new byte[64];
      buffer = BytesRef.EMPTY_BYTES;
    }

    private void doCompress(byte[] bytes, int off, int len, DataOutput out) throws IOException {
      if (len == 0) {
        out.writeVInt(0);
        return;
      }
      compressor.setInput(bytes, off, len);
      compressor.finish();
      if (compressor.needsInput()) {
        throw new IllegalStateException();
      }

      int totalCount = 0;
      for (; ; ) {
        final int count =
            compressor.deflate(compressed, totalCount, compressed.length - totalCount);
        totalCount += count;
        assert totalCount <= compressed.length;
        if (compressor.finished()) {
          break;
        } else {
          compressed = ArrayUtil.grow(compressed);
        }
      }

      out.writeVInt(totalCount);
      out.writeBytes(compressed, totalCount);
    }

    @Override
    public void compress(ByteBuffersDataInput buffersInput, DataOutput out) throws IOException {
      final int len = (int) (buffersInput.length() - buffersInput.position());
      final int dictLength = len / (NUM_SUB_BLOCKS * DICT_SIZE_FACTOR);
      final int blockLength = (len - dictLength + NUM_SUB_BLOCKS - 1) / NUM_SUB_BLOCKS;
      out.writeVInt(dictLength);
      out.writeVInt(blockLength);

      // Compress the dictionary first
      compressor.reset();
      buffer = ArrayUtil.growNoCopy(buffer, dictLength + blockLength);
      buffersInput.readBytes(buffer, 0, dictLength);
      doCompress(buffer, 0, dictLength, out);

      // And then sub blocks
      for (int start = dictLength; start < len; start += blockLength) {
        compressor.reset();
        compressor.setDictionary(buffer, 0, dictLength);
        int l = Math.min(blockLength, len - start);
        buffersInput.readBytes(buffer, dictLength, l);
        doCompress(buffer, dictLength, l, out);
      }
    }

    @Override
    public void close() throws IOException {
      if (closed == false) {
        compressor.end();
        closed = true;
      }
    }
  }
}
