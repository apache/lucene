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
import org.apache.lucene.internal.hppc.IntHashSet;
import org.apache.lucene.util.TernaryLongHeap;

/**
 * Utility class for updating a big graph with smaller graphs. This is used during merging of
 * segments containing HNSW graphs.
 *
 * @lucene.internal
 */
public class UpdateGraphsUtils {

  /**
   * Find nodes in the graph that best cover the graph. This is reminiscent of an edge cover
   * problem. Here rather than choosing edges we pick nodes and increment a count at their
   * neighbours.
   *
   * @return a set of nodes that best cover the graph
   */
  public static IntHashSet computeJoinSet(HnswGraph graph) throws IOException {
    int k; // coverage for the current node
    int maxOrd = graph.maxNodeId() + 1;
    TernaryLongHeap heap = new TernaryLongHeap(graph.size());
    IntHashSet j = new IntHashSet();
    boolean[] stale = new boolean[maxOrd];
    short[] counts = new short[maxOrd];
    long gExit = 0L;
    HnswGraph.NodesIterator nodes = graph.getNodesOnLevel(0);
    while (nodes.hasNext()) {
      int v = nodes.nextInt();
      graph.seek(0, v);
      int degree = graph.neighborCount();
      k = coverage(degree);
      gExit += k;
      int gain = k + degree;
      heap.push(encode(gain, v));
    }

    long gTot = 0L;
    while (gTot < gExit && heap.size() > 0) {
      long el = heap.pop();
      int gain = decodeValue1(el);
      int v = decodeValue2(el);
      graph.seek(0, v);
      int degree = graph.neighborCount();
      int[] ns = new int[degree];
      int i = 0;
      for (int u = graph.nextNeighbor(); u != NO_MORE_DOCS; u = graph.nextNeighbor()) {
        ns[i++] = u;
      }
      k = coverage(degree);
      if (stale[v]) { // if stale, recalculate gain
        int newGain = Math.max(0, k - counts[v]);
        for (int u : ns) {
          if (counts[u] < k && j.contains(u) == false) {
            newGain += 1;
          }
        }
        if (newGain > 0) {
          heap.push(encode(newGain, v));
          stale[v] = false;
        }
      } else {
        j.add(v);
        gTot += gain;
        boolean markNeighboursStale = counts[v] < k;
        for (int u : ns) {
          if (markNeighboursStale) {
            stale[u] = true;
          }
          if (counts[u] < (k - 1)) {
            // make neighbours of u stale
            graph.seek(0, u);
            for (int uu = graph.nextNeighbor(); uu != NO_MORE_DOCS; uu = graph.nextNeighbor()) {
              stale[uu] = true;
            }
          }
          counts[u] += 1;
        }
      }
    }
    return j;
  }

  /**
   * How many times a node needs to be covered by the nodes of the join set before we consider it
   * covered.
   *
   * <p>A node's neighbours are the only nodes that can cover it, so a node can never be covered
   * more than {@code degree} times. Requesting a bigger coverage than that would make the coverage
   * unsatisfiable, and the node would be forced to join the join set itself. This happens on
   * degenerate graphs (e.g. hub-and-spoke shapes produced by highly duplicated or low dimensional
   * vectors) where most of the nodes have a degree of 1: without clamping, every leaf ends up in
   * the join set, and the join set degenerates to the whole graph.
   */
  private static int coverage(int degree) {
    int k = degree < 9 ? 2 : Math.ceilDiv(degree, 4);
    return Math.min(k, degree);
  }

  private static long encode(int value1, int value2) {
    return (((long) -value1) << 32) | (value2 & 0xFFFFFFFFL);
  }

  private static int decodeValue1(long encoded) {
    return (int) -(encoded >> 32);
  }

  private static int decodeValue2(long encoded) {
    return (int) (encoded & 0xFFFFFFFFL);
  }
}
