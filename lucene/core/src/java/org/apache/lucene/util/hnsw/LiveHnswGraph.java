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
package org.apache.lucene.util.hnsw;

import static org.apache.lucene.search.DocIdSetIterator.NO_MORE_DOCS;

import java.io.IOException;
import java.util.Arrays;
import org.apache.lucene.util.ArrayUtil;

/**
 * A view of level 0 of a graph without the nodes that are deleted in the merged segment. Ordinals
 * are those of the graph, so they have gaps: {@link #size} is the number of live nodes and {@link
 * #maxNodeId} the largest ordinal of the graph.
 *
 * <p>A live node's deleted neighbor is replaced by that neighbor's live neighbors, up to {@code 2 *
 * maxConn}. This is best-effort, it does not guarantee that live nodes stay connected.
 */
final class LiveHnswGraph extends HnswGraph {

  private final HnswGraph in;
  private final int[] ordMap;
  private final int maxNeighbors;
  private final int liveCount;
  private int[] neighbors;
  private int[] deleted;
  private int size;
  private int upto;

  static HnswGraph unwrap(HnswGraph graph) {
    return graph instanceof LiveHnswGraph live ? live.in : graph;
  }

  LiveHnswGraph(HnswGraph in, int[] ordMap, int liveCount) {
    assert Arrays.stream(ordMap).filter(ord -> ord != -1).count() == liveCount
        : "liveCount doesn't match the live nodes of ordMap";
    this.in = in;
    this.ordMap = ordMap;
    this.liveCount = liveCount;
    this.maxNeighbors = 2 * in.maxConn();
    this.neighbors = new int[maxNeighbors];
    this.deleted = new int[maxNeighbors];
  }

  @Override
  public void seek(int level, int target) throws IOException {
    if (level != 0) {
      throw new UnsupportedOperationException("only level 0 is supported");
    }
    size = 0;
    upto = -1;
    if (ordMap[target] == -1) {
      return;
    }
    in.seek(0, target);
    int numDeleted = 0;
    for (int nbr = in.nextNeighbor(); nbr != NO_MORE_DOCS; nbr = in.nextNeighbor()) {
      if (ordMap[nbr] != -1) {
        add(nbr);
      } else {
        deleted = ArrayUtil.grow(deleted, numDeleted + 1);
        deleted[numDeleted++] = nbr;
      }
    }
    for (int d = 0; d < numDeleted && size < maxNeighbors; d++) {
      in.seek(0, deleted[d]);
      for (int nbr = in.nextNeighbor();
          nbr != NO_MORE_DOCS && size < maxNeighbors;
          nbr = in.nextNeighbor()) {
        if (nbr != target && ordMap[nbr] != -1 && contains(nbr) == false) {
          add(nbr);
        }
      }
    }
  }

  private void add(int node) {
    if (size == neighbors.length) {
      neighbors = ArrayUtil.grow(neighbors, size + 1);
    }
    neighbors[size++] = node;
  }

  private boolean contains(int node) {
    for (int i = 0; i < size; i++) {
      if (neighbors[i] == node) {
        return true;
      }
    }
    return false;
  }

  @Override
  public int nextNeighbor() {
    if (++upto < size) {
      return neighbors[upto];
    }
    return NO_MORE_DOCS;
  }

  @Override
  public int neighborCount() {
    return size;
  }

  @Override
  public int size() {
    return liveCount;
  }

  @Override
  public int maxNodeId() {
    return in.maxNodeId();
  }

  @Override
  public int numLevels() throws IOException {
    return in.numLevels();
  }

  @Override
  public int maxConn() {
    return in.maxConn();
  }

  @Override
  public int entryNode() throws IOException {
    return in.entryNode();
  }

  @Override
  public NodesIterator getNodesOnLevel(int level) throws IOException {
    if (level != 0) {
      throw new UnsupportedOperationException("only level 0 is supported");
    }
    int[] live = new int[liveCount];
    int count = 0;
    NodesIterator all = in.getNodesOnLevel(0);
    while (all.hasNext()) {
      int node = all.nextInt();
      if (ordMap[node] != -1) {
        live[count++] = node;
      }
    }
    assert count == liveCount;
    return new ArrayNodesIterator(live, count);
  }
}
