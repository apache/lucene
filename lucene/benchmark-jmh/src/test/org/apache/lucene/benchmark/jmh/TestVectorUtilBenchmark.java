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
package org.apache.lucene.benchmark.jmh;

import java.util.Arrays;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.ArrayUtil;
import org.openjdk.jmh.annotations.Param;

public class TestVectorUtilBenchmark extends LuceneTestCase {

  public void testPackedInt4() throws NoSuchFieldException {
    Param sizes = VectorUtilBenchmark.class.getDeclaredField("size").getAnnotation(Param.class);
    for (String size : sizes.value()) {
      int dimensions = Integer.parseInt(size);
      var bench = new VectorUtilBenchmark();
      bench.size = dimensions;
      bench.init();
      assertEquals(dimensions, bench.halfBytesA.length);
      assertEquals(dimensions, bench.halfBytesB.length);

      int dotProduct = bench.binaryHalfByteDotProductScalar();
      assertEquals(dotProduct, bench.binaryHalfByteDotProductSinglePackedScalar());
      assertEquals(dotProduct, bench.binaryHalfByteDotProductSinglePackedVector());
      assertEquals(dotProduct, bench.binaryHalfByteDotProductBothPackedScalar());
      assertEquals(dotProduct, bench.binaryHalfByteDotProductBothPackedVector());

      int squareDistance = bench.binaryHalfByteSquareScalar();
      assertEquals(squareDistance, bench.binaryHalfByteSquareSinglePackedScalar());
      assertEquals(squareDistance, bench.binaryHalfByteSquareSinglePackedVector());
      assertEquals(squareDistance, bench.binaryHalfByteSquareBothPackedScalar());
      assertEquals(squareDistance, bench.binaryHalfByteSquareBothPackedVector());

      byte[] expected = ArrayUtil.growExact(bench.halfBytesA, dimensions + dimensions % 2);
      // Both methods reuse the same buffer. Every unpacked nibble must overwrite the sentinel.
      Arrays.fill(bench.halfBytesUnpackDest, (byte) -1);
      assertArrayEquals(expected, bench.binaryHalfByteUnpackScalar());
      Arrays.fill(bench.halfBytesUnpackDest, (byte) -1);
      assertArrayEquals(expected, bench.binaryHalfByteUnpackVector());
    }
  }
}
