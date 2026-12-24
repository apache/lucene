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
package org.apache.lucene.spatial.prefix.tree;

/**
 * A cell in the <a href="https://s2geometry.io/">S2 Geometry</a> cell hierarchy, identified by a
 * 64-bit id: three bits for the cube face followed by the position of the cell along the Hilbert
 * curve of that face and a trailing one bit that marks the cell's level.
 *
 * <p>This class contains only the parts of S2 that are needed by {@link S2PrefixTree}. It is
 * derived from the S2 geometry library for Java (<a
 * href="https://github.com/google/s2-geometry-library-java">
 * https://github.com/google/s2-geometry-library-java</a>, commit
 * 77822ec3b6fbf802ef209131171fc151d54ca60b; classes {@code S2CellId}, {@code S2Cell}, {@code
 * S2Projections}, {@code S2LatLng} and {@code S2}), Copyright 2005 Google Inc., licensed under the
 * Apache License, Version 2.0. The cell ids, cell vertices and cell metrics computed here are the
 * same as those computed by that library (using its quadratic projection).
 *
 * @lucene.internal
 */
public final class S2CellId implements Comparable<S2CellId> {

  /** The maximum level of a cell; valid levels are {@code 0..MAX_LEVEL}. */
  public static final int MAX_LEVEL = 30;

  private static final int NUM_FACES = 6;
  private static final int POS_BITS = 2 * MAX_LEVEL + 1;
  private static final int MAX_SIZE = 1 << MAX_LEVEL;

  // toIJOrientation() packs i into bits 33-63, j into bits 2-32 and the orientation into bits 0-1.
  private static final int I_SHIFT = 33;
  private static final int J_SHIFT = 2;
  private static final long J_MASK = (1L << 31) - 1;

  // The following lookup tables convert a 10-bit key of the form "iiiijjjjoo" to a 10-bit value of
  // the form "ppppppppoo" and back; the letters [ijpo] denote bits of "i", "j", the Hilbert curve
  // position and the Hilbert curve orientation, respectively.
  private static final int LOOKUP_BITS = 4;
  private static final int SWAP_MASK = 0x01;
  private static final int INVERT_MASK = 0x02;
  private static final int LOOKUP_MASK = (1 << LOOKUP_BITS) - 1;

  private static final int[] LOOKUP_POS = new int[1 << (2 * LOOKUP_BITS + 2)];
  private static final int[] LOOKUP_IJ = new int[1 << (2 * LOOKUP_BITS + 2)];

  /** Mapping from cell orientation + Hilbert traversal position to IJ-index. */
  private static final int[][] POS_TO_IJ = {
    {0, 1, 3, 2}, // canonical order: (0,0), (0,1), (1,1), (1,0)
    {0, 2, 3, 1}, // axes swapped: (0,0), (1,0), (1,1), (0,1)
    {3, 2, 0, 1}, // bits inverted: (1,1), (1,0), (0,0), (0,1)
    {3, 1, 0, 2}, // swapped & inverted: (1,1), (0,1), (0,0), (1,0)
  };

  /** Orientation modifier of the subcell at each Hilbert traversal position. */
  private static final int[] POS_TO_ORIENTATION = {SWAP_MASK, 0, 0, INVERT_MASK + SWAP_MASK};

  /**
   * The derivative of the maximum cell width (and of the maximum angle span): the maximum width of
   * a cell at level {@code k} is this value times {@code 2^-k}.
   */
  private static final double MAX_WIDTH_DERIV = 1.704897179199218452;

  static {
    initLookupCell(0, 0, 0, 0, 0, 0);
    initLookupCell(0, 0, 0, SWAP_MASK, 0, SWAP_MASK);
    initLookupCell(0, 0, 0, INVERT_MASK, 0, INVERT_MASK);
    initLookupCell(0, 0, 0, SWAP_MASK | INVERT_MASK, 0, SWAP_MASK | INVERT_MASK);
  }

  private static void initLookupCell(
      int level, int i, int j, int origOrientation, int pos, int orientation) {
    if (level == LOOKUP_BITS) {
      int ij = (i << LOOKUP_BITS) + j;
      LOOKUP_POS[(ij << 2) + origOrientation] = (pos << 2) + orientation;
      LOOKUP_IJ[(pos << 2) + origOrientation] = (ij << 2) + orientation;
    } else {
      level++;
      i <<= 1;
      j <<= 1;
      pos <<= 2;
      // Initialize each sub-cell recursively.
      for (int subPos = 0; subPos < 4; subPos++) {
        int ij = POS_TO_IJ[orientation][subPos];
        int orientationMask = POS_TO_ORIENTATION[subPos];
        initLookupCell(
            level,
            i + (ij >>> 1),
            j + (ij & 1),
            origOrientation,
            pos + subPos,
            orientation ^ orientationMask);
      }
    }
  }

  private final long id;

  /**
   * Creates a cell from its 64-bit id.
   *
   * @param id the id of the cell
   */
  public S2CellId(long id) {
    this.id = id;
  }

  /**
   * Returns the cell at the given level that contains the given position along the Hilbert curve of
   * the given face.
   */
  static S2CellId fromFacePosLevel(int face, long pos, int level) {
    return new S2CellId(parentAsLong((((long) face) << POS_BITS) + (pos | 1), level));
  }

  /** Returns the leaf cell containing the point at the given latitude and longitude, in degrees. */
  static S2CellId fromLatLngDegrees(double latDegrees, double lngDegrees) {
    // The point on the unit sphere.
    double phi = latDegrees * (Math.PI / 180);
    double theta = lngDegrees * (Math.PI / 180);
    double cosphi = Math.cos(phi);
    double x = Math.cos(theta) * cosphi;
    double y = Math.sin(theta) * cosphi;
    double z = Math.sin(phi);

    // The cube face of the point and its (u,v) coordinates on that face.
    double absX = Math.abs(x);
    double absY = Math.abs(y);
    double absZ = Math.abs(z);
    double u;
    double v;
    int face;
    if (absX > absY && absX > absZ) {
      if (x < 0) {
        face = 3;
        u = z / x;
        v = y / x;
      } else {
        face = 0;
        u = y / x;
        v = z / x;
      }
    } else if (!(absX > absY) && absY > absZ) {
      if (y < 0) {
        face = 4;
        u = z / y;
        v = -x / y;
      } else {
        face = 1;
        u = -x / y;
        v = z / y;
      }
    } else {
      if (z < 0) {
        face = 5;
        u = -y / z;
        v = -x / z;
      } else {
        face = 2;
        u = -x / z;
        v = -y / z;
      }
    }
    return fromFaceIJ(face, stToIj(uvToST(u)), stToIj(uvToST(v)));
  }

  /** Returns the leaf cell given its cube face and (i,j) coordinates. */
  private static S2CellId fromFaceIJ(int face, int i, int j) {
    // The result is computed as two 32-bit halves that are combined (and shifted one bit to the
    // left) at the end.
    long lsb = 0;
    long msb = ((long) face) << (POS_BITS - 33);

    // Alternating faces have opposite Hilbert curve orientations; this is necessary in order for
    // all faces to have a right-handed coordinate system.
    int bits = (face & SWAP_MASK);

    // Each iteration maps 4 bits of "i" and "j" into 8 bits of the Hilbert curve position.
    for (int k = 7; k >= 4; --k) {
      bits = lookupBits(i, j, k, bits);
      msb = updateBits(msb, k, bits);
      bits = maskBits(bits);
    }
    for (int k = 3; k >= 0; --k) {
      bits = lookupBits(i, j, k, bits);
      lsb = updateBits(lsb, k, bits);
      bits = maskBits(bits);
    }

    return new S2CellId((((msb << 32) + lsb) << 1) + 1);
  }

  private static int lookupBits(int i, int j, int k, int bits) {
    bits += (((i >> (k * LOOKUP_BITS)) & LOOKUP_MASK) << (LOOKUP_BITS + 2));
    bits += (((j >> (k * LOOKUP_BITS)) & LOOKUP_MASK) << 2);
    return LOOKUP_POS[bits];
  }

  private static long updateBits(long sb, int k, int bits) {
    return sb | ((((long) bits) >> 2) << ((k & 0x3) * 2 * LOOKUP_BITS));
  }

  private static int maskBits(int bits) {
    return bits & (SWAP_MASK | INVERT_MASK);
  }

  /**
   * Returns the (i,j) coordinates of the leaf cell corresponding to this cell id and the Hilbert
   * curve orientation of this cell, packed into one long: bits 33-63 contain i, bits 2-32 contain
   * j, and bits 0-1 contain the orientation. Since cells are represented by the Hilbert curve
   * position at the center of the cell, the returned (i,j) for non-leaf cells is a leaf cell
   * adjacent to the cell center.
   */
  private long toIJOrientation() {
    int face = face();
    int bits = (face & SWAP_MASK);

    // Each iteration maps 8 bits of the Hilbert curve position into 4 bits of "i" and "j". On the
    // first iteration we need to be careful to clear out the bits representing the cube face.
    int i = 0;
    int j = 0;
    for (int k = 7; k >= 0; --k) {
      final int nbits = (k == 7) ? (MAX_LEVEL - 7 * LOOKUP_BITS) : LOOKUP_BITS;
      bits += ((int) (id >>> (k * 2 * LOOKUP_BITS + 1)) & ((1 << (2 * nbits)) - 1)) << 2;
      bits = LOOKUP_IJ[bits];
      i += (bits >> (LOOKUP_BITS + 2)) << (k * LOOKUP_BITS);
      j += ((bits >> 2) & LOOKUP_MASK) << (k * LOOKUP_BITS);
      bits = maskBits(bits);
    }

    // The position of a non-leaf cell at level "n" consists of a prefix of 2*n bits that identifies
    // the cell, followed by a suffix of 2*(MAX_LEVEL-n)+1 bits of the form 10*. If n==MAX_LEVEL,
    // the suffix is just "1" and has no effect. Otherwise, it consists of "10", followed by
    // (MAX_LEVEL-n-1) repetitions of "00", followed by "0". The "10" has no effect, while each
    // occurrence of "00" has the effect of reversing the SWAP_MASK bit.
    if ((lowestOnBit() & 0x1111111111111110L) != 0) {
      bits ^= SWAP_MASK;
    }

    return (((long) i) << I_SHIFT) | (((long) j) << J_SHIFT) | bits;
  }

  /**
   * Converts the s- or t-value of a point on a cube face (in the range [0,1]) to the corresponding
   * u- or v-value (in the range [-1,1]), using the quadratic projection.
   */
  private static double stToUV(double s) {
    if (s >= 0.5) {
      return (1 / 3.) * (4 * s * s - 1);
    } else {
      return (1 / 3.) * (1 - 4 * (1 - s) * (1 - s));
    }
  }

  /** The inverse of {@link #stToUV(double)}. */
  private static double uvToST(double u) {
    if (u >= 0) {
      return 0.5 * Math.sqrt(1 + 3 * u);
    } else {
      return 1 - 0.5 * Math.sqrt(1 - 3 * u);
    }
  }

  /** Returns the i- or j-index of the leaf cell containing the given s- or t-value. */
  private static int stToIj(double s) {
    return Math.max(0, Math.min(MAX_SIZE - 1, (int) Math.round(MAX_SIZE * s - 0.5)));
  }

  /**
   * Returns the u- or v-value of the lower edge of the cell of the given size (in leaf cells) that
   * contains the given i- or j-index.
   */
  private static double ijToUV(int ij, int cellSize) {
    return stToUV((1.0 / MAX_SIZE) * (ij & -cellSize));
  }

  private static long lowestOnBitForLevel(int level) {
    return 1L << (2 * (MAX_LEVEL - level));
  }

  private static long parentAsLong(long id, int level) {
    long newLsb = lowestOnBitForLevel(level);
    return (id & -newLsb) | newLsb;
  }

  private long lowestOnBit() {
    return Long.lowestOneBit(id);
  }

  /**
   * Returns the 64-bit id of this cell.
   *
   * @return the id of this cell
   */
  public long id() {
    return id;
  }

  /**
   * Returns the cube face this cell is on.
   *
   * @return the cube face, in the range 0..5
   */
  public int face() {
    return (int) (id >>> POS_BITS);
  }

  /**
   * Returns the subdivision level of this cell.
   *
   * @return the level, in the range 0..{@link #MAX_LEVEL}
   */
  public int level() {
    return MAX_LEVEL - (Long.numberOfTrailingZeros(id) >> 1);
  }

  /** Returns true if this is the id of a cell on one of the six faces, at a valid level. */
  boolean isValid() {
    return face() < NUM_FACES && ((lowestOnBit() & 0x1555555555555555L) != 0);
  }

  /** Returns the ancestor of this cell at the given level. */
  S2CellId parent(int level) {
    assert isValid();
    assert level >= 0;
    assert level <= this.level();
    return new S2CellId(parentAsLong(id, level));
  }

  /** Returns the first child of this cell, in Hilbert curve order. */
  S2CellId childBegin() {
    assert isValid();
    assert level() < MAX_LEVEL;
    long oldLsb = lowestOnBit();
    return new S2CellId(id - oldLsb + (oldLsb >>> 2));
  }

  /** Returns the first descendant of this cell at the given level, in Hilbert curve order. */
  S2CellId childBegin(int level) {
    assert isValid();
    assert level >= this.level();
    assert level <= MAX_LEVEL;
    return new S2CellId(id - lowestOnBit() + lowestOnBitForLevel(level));
  }

  /** Returns the next cell at the same level along the Hilbert curve. */
  S2CellId next() {
    return new S2CellId(id + (lowestOnBit() << 1));
  }

  /**
   * Returns the child position (0..3) of this cell's ancestor at the given level, within the
   * ancestor's parent.
   */
  int childPosition(int level) {
    return (int) (id >>> (2 * (MAX_LEVEL - level) + 1)) & 3;
  }

  /** Returns true if the given cell is contained within this cell. */
  boolean contains(S2CellId other) {
    assert isValid();
    assert other.isValid();
    long lsb = lowestOnBit();
    return Long.compareUnsigned(other.id, id - (lsb - 1)) >= 0
        && Long.compareUnsigned(other.id, id + (lsb - 1)) <= 0;
  }

  /**
   * Returns the k-th vertex of this cell, as a point on the cube face this cell is on. The vertices
   * are returned in counter-clockwise order (lower left, lower right, upper right, upper left in
   * the (u,v) coordinates of the face). The returned point is not normalized: it is not on the unit
   * sphere.
   *
   * @param k the index of the vertex, reduced modulo 4
   * @return the x, y and z coordinates of the vertex
   */
  public double[] getVertexRaw(int k) {
    assert isValid();
    long ijo = toIJOrientation();
    int i = (int) (ijo >>> I_SHIFT);
    int j = (int) ((ijo >>> J_SHIFT) & J_MASK);
    int cellSize = 1 << (MAX_LEVEL - level());

    k &= 3;
    double u = ((k >> 1) ^ (k & 1)) == 0 ? ijToUV(i, cellSize) : ijToUV(i + cellSize, cellSize);
    double v = (k >> 1) == 0 ? ijToUV(j, cellSize) : ijToUV(j + cellSize, cellSize);

    return switch (face()) {
      case 0 -> new double[] {1, u, v};
      case 1 -> new double[] {-u, 1, v};
      case 2 -> new double[] {-u, -v, 1};
      case 3 -> new double[] {-1, -v, -u};
      case 4 -> new double[] {v, -1, -u};
      default -> new double[] {v, u, -1};
    };
  }

  /** Returns the maximum width (in radians) of the cells at the given level. */
  static double maxWidth(int level) {
    return Math.scalb(MAX_WIDTH_DERIV, -level);
  }

  /**
   * Returns the minimum level at which all cells have a width (in radians) that is at most the
   * given value, or {@link #MAX_LEVEL} if there is no such level.
   */
  static int minLevelForMaxWidth(double value) {
    if (value <= 0) {
      return MAX_LEVEL;
    }
    // This is equivalent to computing a floating-point "level" value and rounding up.
    int exponent = Math.getExponent(value / MAX_WIDTH_DERIV);
    return Math.max(0, Math.min(MAX_LEVEL, -exponent));
  }

  /** Compares cells by their unsigned id, that is: in the order of the Hilbert curve. */
  @Override
  public int compareTo(S2CellId that) {
    return Long.compareUnsigned(this.id, that.id);
  }

  @Override
  public boolean equals(Object that) {
    return that instanceof S2CellId other && id == other.id;
  }

  @Override
  public int hashCode() {
    return (int) ((id >>> 32) + id);
  }

  @Override
  public String toString() {
    return "(face="
        + face()
        + ", pos="
        + Long.toHexString(id & (-1L >>> 3))
        + ", level="
        + level()
        + ")";
  }
}
