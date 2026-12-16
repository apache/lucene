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

import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;

/** Tests for {@link S2CellId}. */
public class TestS2CellId extends LuceneTestCase {

  /**
   * A point, the leaf cell containing it, its ancestor at the given level and the four vertices of
   * that ancestor (x, y, z each).
   */
  private record Golden(
      double lat, double lon, int level, long leafId, long cellId, double[] vertices) {}

  /**
   * Values computed with the S2 geometry library (io.sgr:s2-geometry-library-java:1.0.0), which
   * Lucene used before S2CellId was ported. Cell ids are indexed, so they must never change.
   *
   * <p>Each line has: latitude, longitude, level, id of the leaf cell (hex), id of the ancestor of
   * the leaf cell at the level (hex), and the x, y, z coordinates of the four vertices of that
   * ancestor.
   */
  private static final String GOLDEN_VALUES =
      """
      0.0 0.0 0 1000000000000001 1000000000000000 1.0 -1.0 -1.0 1.0 1.0 -1.0 1.0 1.0 1.0 1.0 -1.0 1.0
      0.0 0.0 30 1000000000000001 1000000000000001 1.0 0.0 0.0 1.0 1.241763432820638E-9 0.0 1.0 1.241763432820638E-9 1.241763432820638E-9 1.0 0.0 1.241763432820638E-9
      90.0 0.0 30 5000000000000001 5000000000000001 -0.0 -0.0 1.0 -1.241763432820638E-9 -0.0 1.0 -1.241763432820638E-9 -1.241763432820638E-9 1.0 -0.0 -1.241763432820638E-9 1.0
      -90.0 0.0 12 b000000000000001 b000001000000000 0.0 0.0 -1.0 0.0 3.256003061930338E-4 -1.0 3.256003061930338E-4 3.256003061930338E-4 -1.0 3.256003061930338E-4 0.0 -1.0
      0.0 180.0 30 6fffffffffffffff 6fffffffffffffff -1.0 1.241763432820638E-9 -0.0 -1.0 1.241763432820638E-9 -1.241763432820638E-9 -1.0 -0.0 -1.241763432820638E-9 -1.0 -0.0 -0.0
      0.0 -180.0 7 7000000000000001 7000400000000000 -1.0 -0.0 -0.0 -1.0 -0.0 -0.010498046875 -1.0 -0.010498046875 -0.010498046875 -1.0 -0.010498046875 -0.0
      45.0 45.0 30 4054545155144101 4054545155144101 0.7071067817552728 0.7071067817552728 1.0 0.7071067795614173 0.7071067817552728 1.0 0.7071067795614173 0.7071067795614173 1.0 0.7071067817552728 0.7071067795614173 1.0
      -45.0 -135.0 18 a054545155144101 a054545155000000 -0.7071131176198833 -0.7071131176198833 -1.0 -0.7071131176198833 -0.7071041315793991 -1.0 -0.7071041315793991 -0.7071041315793991 -1.0 -0.7071041315793991 -0.7071131176198833 -1.0
      35.264389682754654 45.0 30 4000000000000001 4000000000000001 1.0 1.0 1.0 0.9999999975164731 1.0 1.0 0.9999999975164731 0.9999999975164731 1.0 1.0 0.9999999975164731 1.0
      -35.264389682754654 -45.0 5 bfffffffffffffff bffc000000000000 0.91796875 -1.0 -1.0 0.91796875 -0.91796875 -1.0 1.0 -0.91796875 -1.0 1.0 -1.0 -1.0
      52.4064 16.9252 30 47045b39d22b5157 47045b39d22b5157 0.7365768960011576 0.22414308726783871 1.0 0.7365768937764487 0.22414308726783871 1.0 0.7365768937764487 0.22414308566195995 1.0 0.7365768960011576 0.22414308566195995 1.0
      52.4064 16.9252 14 47045b39d22b5157 47045b3900000000 0.7366412132978439 0.22423844039440155 1.0 0.7364954153696696 0.22423844039440155 1.0 0.7364954153696696 0.2241331934928894 1.0 0.7366412132978439 0.2241331934928894 1.0
      40.7128 -74.006 21 89c25a220cf80969 89c25a220cfc0000 0.2866319824997845 -1.0 0.8951762541400967 0.2866319824997845 -1.0 0.8951750335815328 0.2866328495680742 -1.0 0.8951750335815328 0.2866328495680742 -1.0 0.8951762541400967
      -33.8688 151.2093 9 6b12ae3ff6290055 6b12ac0000000000 -1.0 0.5511118570963541 -0.76171875 -1.0 0.5511118570963541 -0.7664438883463541 -1.0 0.546875 -0.7664438883463541 -1.0 0.546875 -0.76171875
      -54.8019 -68.303 26 bc4c22dec3330fef bc4c22dec3330f00 0.2607749622639055 -0.6553984711058716 -1.0 0.2607749622639055 -0.6553984368875483 -1.0 0.26077498878871597 -0.6553984368875483 -1.0 0.26077498878871597 -0.6553984711058716 -1.0
      64.1466 -21.9426 3 48d60b2d9a05f47d 48c0000000000000 0.6875 -0.0 1.0 0.41666666666666663 -0.0 1.0 0.41666666666666663 -0.1875 1.0 0.6875 -0.1875 1.0
      1.3521 103.8198 30 31da10cce41eedb7 31da10cce41eedb7 -0.24599001336967685 1.0 0.024306610269102226 -0.24599001500671958 1.0 0.024306610269102226 -0.24599001500671958 1.0 0.02430661155534371 -0.24599001336967685 1.0 0.02430661155534371
      -0.0 -0.0 1 1000000000000001 1400000000000000 1.0 0.0 0.0 1.0 1.0 0.0 1.0 1.0 1.0 1.0 0.0 1.0
      89.99999999999999 179.99999999999997 30 5000000000000001 5000000000000001 -0.0 -0.0 1.0 -1.241763432820638E-9 -0.0 1.0 -1.241763432820638E-9 -1.241763432820638E-9 1.0 -0.0 -1.241763432820638E-9 1.0
      -22.9068 -43.1729 16 9981e0680a77fb 9981e070000000 1.0 -0.9381926857555906 -0.5794379711151123 1.0 -0.9381529502570629 -0.5794379711151123 1.0 -0.9381529502570629 -0.5794043047353625 1.0 -0.9381926857555906 -0.5794043047353625
      0.0 90.0 2 3000000000000001 3100000000000000 -0.0 1.0 0.0 -0.41666666666666663 1.0 0.0 -0.41666666666666663 1.0 0.41666666666666663 -0.0 1.0 0.41666666666666663
      0.0 -90.0 4 9000000000000001 9010000000000000 0.0 -1.0 -0.0 0.0 -1.0 -0.08854166666666666 0.08854166666666666 -1.0 -0.08854166666666666 0.08854166666666666 -1.0 -0.0
      19.4326 -99.1332 23 85d1fecd47f2eb95 85d1fecd47f2c000 -0.16076853326164078 -1.0 0.35732552201415047 -0.16076853326164078 -1.0 0.3573252932219475 -0.1607683397452888 -1.0 0.3573252932219475 -0.1607683397452888 -1.0 0.35732552201415047
      -77.8419 166.6863 11 af77397455560b89 af77394000000000 -0.20970439910888672 0.04922008514404297 -1.0 -0.20970439910888672 0.04991785685221354 -1.0 -0.20887374877929688 0.04991785685221354 -1.0 -0.20887374877929688 0.04922008514404297 -1.0
      """;

  private static List<Golden> golden() {
    List<Golden> golden = new ArrayList<>();
    for (String line : GOLDEN_VALUES.strip().split("\n")) {
      String[] v = line.strip().split(" ");
      assertEquals(line, 5 + 12, v.length);
      double[] vertices = new double[12];
      for (int i = 0; i < vertices.length; i++) {
        vertices[i] = Double.parseDouble(v[5 + i]);
      }
      golden.add(
          new Golden(
              Double.parseDouble(v[0]),
              Double.parseDouble(v[1]),
              Integer.parseInt(v[2]),
              Long.parseUnsignedLong(v[3], 16),
              Long.parseUnsignedLong(v[4], 16),
              vertices));
    }
    assertEquals(24, golden.size());
    return golden;
  }

  private static String describe(Golden golden) {
    return "lat: " + golden.lat + ", lon: " + golden.lon + ", level: " + golden.level;
  }

  public void testGoldenCellIds() {
    for (Golden golden : golden()) {
      S2CellId leaf = S2CellId.fromLatLngDegrees(golden.lat, golden.lon);
      assertEquals(describe(golden), golden.leafId, leaf.id());
      assertEquals(S2CellId.MAX_LEVEL, leaf.level());

      S2CellId cell = leaf.parent(golden.level);
      assertEquals(describe(golden), golden.cellId, cell.id());
      assertEquals(golden.level, cell.level());
      assertEquals(leaf.face(), cell.face());
      assertTrue(cell.contains(leaf));
    }
  }

  public void testGoldenVertices() {
    for (Golden golden : golden()) {
      S2CellId cell = new S2CellId(golden.cellId);
      for (int k = 0; k < 4; k++) {
        double[] xyz = cell.getVertexRaw(k);
        assertEquals(3, xyz.length);
        for (int d = 0; d < 3; d++) {
          assertEquals(
              describe(golden) + ", vertex: " + k + ", axis: " + d,
              Double.doubleToLongBits(golden.vertices[k * 3 + d]),
              Double.doubleToLongBits(xyz[d]));
        }
        assertArrayEquals(xyz, cell.getVertexRaw(k + 4), 0d);
      }
    }
  }

  public void testGoldenMetrics() {
    assertEquals(1.7048971791992185, S2CellId.maxWidth(0), 0d);
    assertEquals(0.8524485895996092, S2CellId.maxWidth(1), 0d);
    assertEquals(0.0016649386515617368, S2CellId.maxWidth(10), 0d);
    assertEquals(1.587809230386483E-9, S2CellId.maxWidth(30), 0d);

    assertEquals(0, S2CellId.minLevelForMaxWidth(4));
    assertEquals(1, S2CellId.minLevelForMaxWidth(1));
    assertEquals(5, S2CellId.minLevelForMaxWidth(0.1));
    assertEquals(11, S2CellId.minLevelForMaxWidth(0.001));
    assertEquals(21, S2CellId.minLevelForMaxWidth(1e-6));
    assertEquals(30, S2CellId.minLevelForMaxWidth(1e-12));
    assertEquals(30, S2CellId.minLevelForMaxWidth(0));
  }

  public void testMetricsAreConsistent() {
    for (int level = 0; level <= S2CellId.MAX_LEVEL; level++) {
      double width = S2CellId.maxWidth(level);
      assertEquals(level, S2CellId.minLevelForMaxWidth(width));
      assertEquals(
          Math.min(S2CellId.MAX_LEVEL, level + 1),
          S2CellId.minLevelForMaxWidth(Math.nextDown(width)));
      if (level > 0) {
        assertEquals(width, S2CellId.maxWidth(level - 1) / 2, 0d);
      }
    }
  }

  public void testFaces() {
    for (int face = 0; face < 6; face++) {
      S2CellId cell = S2CellId.fromFacePosLevel(face, 0, 0);
      assertTrue(cell.isValid());
      assertEquals(face, cell.face());
      assertEquals(0, cell.level());
      assertEquals(((long) face << 61) | (1L << 60), cell.id());
    }
    assertFalse(new S2CellId(0).isValid());
    assertFalse(new S2CellId(-1L << 61 | 1).isValid());
  }

  public void testHierarchy() {
    int iters = atLeast(1000);
    for (int iter = 0; iter < iters; iter++) {
      double lat = random().nextDouble() * 180 - 90;
      double lon = random().nextDouble() * 360 - 180;
      S2CellId leaf = S2CellId.fromLatLngDegrees(lat, lon);
      assertTrue(leaf.isValid());
      assertEquals(S2CellId.MAX_LEVEL, leaf.level());

      int level = TestUtil.nextInt(random(), 0, S2CellId.MAX_LEVEL - 1);
      S2CellId cell = leaf.parent(level);
      assertTrue(cell.isValid());
      assertEquals(level, cell.level());
      assertEquals(leaf.face(), cell.face());
      assertEquals(cell, new S2CellId(cell.id()));
      assertEquals(cell.hashCode(), new S2CellId(cell.id()).hashCode());
      assertEquals(cell, leaf.parent(level + 1).parent(level));
      assertEquals(cell, S2CellId.fromFacePosLevel(leaf.face(), leaf.id() & (-1L >>> 3), level));
      for (int l = 1; l <= level; l++) {
        assertEquals(leaf.childPosition(l), cell.childPosition(l));
      }

      // the four children partition the cell, in the order of the Hilbert curve.
      assertEquals(cell.childBegin(), cell.childBegin(level + 1));
      S2CellId child = cell.childBegin();
      int containing = 0;
      for (int position = 0; position < 4; position++) {
        assertEquals(level + 1, child.level());
        assertEquals(position, child.childPosition(level + 1));
        assertEquals(cell, child.parent(level));
        assertTrue(cell.contains(child));
        assertFalse(child.contains(cell));
        if (child.contains(leaf)) {
          containing++;
          assertEquals(child, leaf.parent(level + 1));
        }
        S2CellId next = child.next();
        if (next.isValid()) {
          assertTrue(child.compareTo(next) < 0);
          assertFalse(child.contains(next));
        }
        child = next;
      }
      assertEquals(1, containing);
      if (child.isValid()) {
        assertEquals(cell.next().childBegin(), child);
      }

      // descendants at a deeper level.
      int deeper = TestUtil.nextInt(random(), level, S2CellId.MAX_LEVEL);
      S2CellId first = cell.childBegin(deeper);
      assertEquals(deeper, first.level());
      assertEquals(cell, first.parent(level));
      assertTrue(cell.contains(first));
      assertTrue(first.compareTo(leaf.parent(deeper)) <= 0);
    }
  }

  public void testCompareIsUnsigned() {
    S2CellId face0 = S2CellId.fromFacePosLevel(0, 0, 0);
    S2CellId face5 = S2CellId.fromFacePosLevel(5, 0, 0);
    assertTrue(face5.id() < 0);
    assertTrue(face0.compareTo(face5) < 0);
    assertTrue(face5.compareTo(face0) > 0);
    assertEquals(0, face5.compareTo(new S2CellId(face5.id())));
    assertTrue(face5.contains(face5.childBegin(S2CellId.MAX_LEVEL)));
    assertFalse(face0.contains(face5.childBegin(S2CellId.MAX_LEVEL)));
  }

  /** The cell of a point contains the point: it lies within the cell's vertices on its face. */
  public void testVerticesEncloseThePoint() {
    int iters = atLeast(1000);
    for (int iter = 0; iter < iters; iter++) {
      double lat = random().nextDouble() * 180 - 90;
      double lon = random().nextDouble() * 360 - 180;
      S2CellId cell =
          S2CellId.fromLatLngDegrees(lat, lon)
              .parent(TestUtil.nextInt(random(), 0, S2CellId.MAX_LEVEL));

      double phi = Math.toRadians(lat);
      double theta = Math.toRadians(lon);
      double[] point = {
        Math.cos(theta) * Math.cos(phi), Math.sin(theta) * Math.cos(phi), Math.sin(phi)
      };
      // the axis of the face: its coordinate is +/-1 for all the vertices of the cell.
      int axis = cell.face() % 3;
      double sign = cell.face() < 3 ? 1 : -1;
      assertTrue(point[axis] * sign > 0);

      double[] min = {Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY};
      double[] max = {Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY};
      for (int k = 0; k < 4; k++) {
        double[] vertex = cell.getVertexRaw(k);
        assertEquals(sign, vertex[axis], 0d);
        for (int d = 0; d < 3; d++) {
          min[d] = Math.min(min[d], vertex[d]);
          max[d] = Math.max(max[d], vertex[d]);
        }
      }
      for (int d = 0; d < 3; d++) {
        // project the point onto the face of the cube.
        double projected = point[d] / Math.abs(point[axis]);
        assertTrue(projected >= min[d] - 1e-9 && projected <= max[d] + 1e-9);
      }
    }
  }
}
