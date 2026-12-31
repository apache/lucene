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

/// This package is about SpatialPrefixTree and any supporting classes. A SpatialPrefixTree divides
/// the world into a hierarchy of cells and names each cell with a string, so that the name of a
/// cell is a prefix of the names of the cells inside it. Shapes are indexed as the names of the
/// cells they cover; longer names mean smaller cells and finer resolution.
///
/// ## Background
///
/// The cells of a prefix tree can be defined in many ways. These are the schemes the trees of this
/// package are based on:
///
/// - <a href="https://en.wikipedia.org/wiki/Quadtree">Quadtree</a>: a rectangle is recursively
///   divided into four smaller rectangles.
/// - <a href="https://en.wikipedia.org/wiki/Geohash">Geohash</a>: the latitude and longitude ranges
///   are halved in turns and every five such divisions add one character to the name of a cell, so
///   each cell has 32 children.
/// - <a href="https://s2geometry.io/">S2 Geometry</a>: the sphere is projected onto the faces of a
///   cube and each face is divided like a quadtree, with the cells numbered along a <a
///   href="https://en.wikipedia.org/wiki/Hilbert_curve">Hilbert curve</a>. The cells have a similar
///   size everywhere on the sphere, including the poles.
///
/// ## Implementations
///
/// [SpatialPrefixTree][org.apache.lucene.spatial.prefix.tree.SpatialPrefixTree] is the base class
/// of all trees. It creates the [Cell][org.apache.lucene.spatial.prefix.tree.Cell]s that cover a
/// shape at a given level of detail and converts cells to the indexed terms and back. The
/// implementations are:
///
/// - [GeohashPrefixTree][org.apache.lucene.spatial.prefix.tree.GeohashPrefixTree]: geohash cells,
///   named with the characters of the geohash.
/// - [QuadPrefixTree][org.apache.lucene.spatial.prefix.tree.QuadPrefixTree]: a quadtree over the
///   bounds of the spatial context; the name of a cell has one character (A, B, C or D) for each
///   level.
/// - [PackedQuadPrefixTree][org.apache.lucene.spatial.prefix.tree.PackedQuadPrefixTree]: the same
///   quadtree with cells encoded in 8 bytes, which limits it to 29 levels.
/// - [S2PrefixTree][org.apache.lucene.spatial.prefix.tree.S2PrefixTree]: S2 cells, described in
///   detail below. It requires a spatial context whose shape factory implements
///   [S2ShapeFactory][org.apache.lucene.spatial.prefix.tree.S2ShapeFactory].
/// - [NumberRangePrefixTree][org.apache.lucene.spatial.prefix.tree.NumberRangePrefixTree] and its
///   subclass [DateRangePrefixTree][org.apache.lucene.spatial.prefix.tree.DateRangePrefixTree]:
///   trees over one-dimensional numbers and ranges of numbers, such as dates, rather than over
///   geographic shapes.
///
/// [SpatialPrefixTreeFactory][org.apache.lucene.spatial.prefix.tree.SpatialPrefixTreeFactory]
/// creates a tree from a map of arguments, by the names `geohash`, `quad`, `packedQuad` and `s2` or
/// by the name of a factory class.
///
/// ## S2 cells
///
/// [S2PrefixTree][org.apache.lucene.spatial.prefix.tree.S2PrefixTree] is based on the cells of <a
/// href="https://s2geometry.io/">S2 Geometry</a>: the sphere is projected onto the six faces of a
/// cube, each face is recursively divided into four cells, 30 times, and the cells of a face are
/// numbered along a Hilbert curve. The two sections below explain these steps.
///
/// ### From a point on the sphere to a cell of a cube face
///
/// Imagine a cube around the unit sphere, both with the center at the origin. A point of the sphere
/// is projected onto the cube by a ray that starts at the center, goes through the point and
/// continues until it hits the cube. The same in two dimensions, with a circle inside a square:
///
/// ```
///         Q              the face y = 1
///   +-----*-----------+
///   |    /            |
///   |   P             |  O: the center
///   |  /              |  P: the point on the sphere
///   | O               |  Q: the point where the ray from O through P hits the cube
/// ```
///
/// For a point `(x, y, z)` on the sphere, this takes three steps:
///
/// 1. **Pick the face.** The ray leaves the cube through the face of the axis on which the point
///    has the largest absolute coordinate: faces 0, 1 and 2 are the faces on the positive side of
///    the x, y and z axis, faces 3, 4 and 5 are those on the negative side of the x, y and z axis.
/// 2. **Find the position on the face.** Dividing the point by its largest coordinate moves it onto
///    the cube. On face 0, the point becomes `(1, y/x, z/x)` and the two remaining values are its
///    coordinates on the face: `u = y/x` and `v = z/x`, both between -1 and 1.
/// 3. **Correct the distortion.** A uniform grid on a face of the cube is not uniform on the
///    sphere: the cells in the corners of a face would be several times smaller than the cells in
///    the middle of it. This is why `u` and `v` are stretched with a quadratic function before the
///    face is divided into cells, which leaves the area of the largest cell of a level only about
///    twice the area of the smallest one.
///
/// The stretched coordinates are then scaled to two integers, the coordinates of a cell in a grid
/// of 2^30 by 2^30 cells that covers the face, and the Hilbert curve turns the face and these two
/// integers into the id of the cell.
///
/// The other direction gives the shape of a cell: the corners of the cell in the grid of its face
/// are converted to `u` and `v` and then to points on the face of the cube, like `(1, u, v)` on
/// face 0. This is what
/// [S2CellId#getVertexRaw(int)][org.apache.lucene.spatial.prefix.tree.S2CellId#getVertexRaw(int)]
/// returns; the caller moves these points back onto the surface of the sphere (or of another planet
/// model).
///
/// ### The Hilbert curve
///
/// A Hilbert curve is a continuous path that visits every cell of a square grid exactly once and
/// never jumps, so each cell is identified by a single number, its position on the path.
///
/// On a 2x2 grid (level 1), the path visits the four cells in the shape of an upside-down U:
///
/// ```
///   1---2
///   |   |
///   0   3
/// ```
///
/// On a 4x4 grid (level 2), each of the four cells is replaced by a smaller copy of the same path
/// and the copies are joined end to end. To make the ends meet, the first and the last copy are
/// turned on their side, the two copies in the middle keep the orientation of their parent:
///
/// ```
///   5---6   9--10
///   |   |   |   |
///   4   7---8  11
///   |           |
///   3---2  13--12
///       |   |
///   0---1  14--15
/// ```
///
/// Cells 0-3 fill the lower left quadrant, cells 4-7 the upper left, cells 8-11 the upper right and
/// cells 12-15 the lower right quadrant: the same order as on level 1, one level down. Repeating
/// this replacement gives the path at any deeper level. This numbering has the following
/// properties, which make it a good fit for a prefix tree:
///
/// - **The number of a cell is a path in a tree.** Written in base 4, it says which quadrant the
///   cell is in, then which quadrant of that quadrant, and so on: cell 13 above is `3 1`, that is
///   child 1 of quadrant 3. The id of a [S2CellId][org.apache.lucene.spatial.prefix.tree.S2CellId]
///   consists of three bits for the face, two bits for each level and a marker bit, which ends the
///   id and so gives the level of the cell.
/// - **A parent is a prefix.** Dropping the last base-4 digit gives the enclosing cell and all the
///   descendants of a cell are one contiguous range of numbers. The parent of a cell and the test
///   for one cell containing another are therefore a few bit operations, and the tokens that
///   [S2PrefixTree][org.apache.lucene.spatial.prefix.tree.S2PrefixTree] indexes for a cell have the
///   tokens of the ancestors of the cell as their prefixes.
/// - **Cells with close numbers are close in space.** Two consecutive cells always share an edge,
///   which is not the case when the four children of a cell are always visited in the same order
///   (the Z-order of a plain quadtree), where the path jumps across the grid.
///
/// Converting the coordinates of a cell in the grid of its face to the position on the path means
/// walking down the levels: at each level, the quadrant the coordinates fall in and the current
/// orientation of the path give the next two bits of the position and the orientation on the next
/// level. [S2CellId][org.apache.lucene.spatial.prefix.tree.S2CellId] does it with lookup tables,
/// four levels at a time, in both directions.
package org.apache.lucene.spatial.prefix.tree;
