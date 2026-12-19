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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.lucene.tests.util.LuceneTestCase;

public class TestLiveHnswGraph extends LuceneTestCase {

  /** 0 - 1 - 2 - 3, plus 1 - 4 and 2 - 4; node 2 is deleted. */
  private static OnHeapHnswGraph graph() {
    OnHeapHnswGraph graph = new OnHeapHnswGraph(2, 5);
    for (int node = 0; node < 5; node++) {
      graph.addNode(0, node);
    }
    link(graph, 0, 1);
    link(graph, 1, 2);
    link(graph, 2, 3);
    link(graph, 1, 4);
    link(graph, 2, 4);
    return graph;
  }

  private static void link(OnHeapHnswGraph graph, int a, int b) {
    graph.getNeighbors(0, a).addOutOfOrder(b, Float.NaN);
    graph.getNeighbors(0, b).addOutOfOrder(a, Float.NaN);
  }

  private static Set<Integer> neighbors(HnswGraph graph, int node) throws IOException {
    graph.seek(0, node);
    List<Integer> neighbors = new ArrayList<>();
    for (int n = graph.nextNeighbor(); n != NO_MORE_DOCS; n = graph.nextNeighbor()) {
      neighbors.add(n);
    }
    Set<Integer> unique = new HashSet<>(neighbors);
    assertEquals("duplicate neighbors " + neighbors, neighbors.size(), unique.size());
    assertEquals(neighbors.size(), graph.neighborCount());
    return unique;
  }

  public void testUnwrap() {
    OnHeapHnswGraph graph = graph();
    assertSame(graph, LiveHnswGraph.unwrap(graph));
    assertSame(graph, LiveHnswGraph.unwrap(live(graph, new int[] {0, 1, -1, 2, 3})));
  }

  public void testDeletedNeighborIsReplacedByItsLiveNeighbors() throws IOException {
    OnHeapHnswGraph graph = graph();
    HnswGraph live = live(graph, new int[] {0, 1, -1, 2, 3});
    assertNotSame(graph, live);
    assertSame(graph, LiveHnswGraph.unwrap(live));
    assertEquals(Set.of(0, 4, 3), neighbors(live, 1));
    assertEquals(Set.of(1, 4), neighbors(live, 3));
    assertEquals(Set.of(1), neighbors(live, 0));
    assertEquals(Set.of(), neighbors(live, 2));
  }

  public void testNeighborsAreCapped() throws IOException {
    int maxConn = 16;
    int numNodes = 3 + 4 * maxConn;
    OnHeapHnswGraph graph = new OnHeapHnswGraph(maxConn, numNodes);
    for (int node = 0; node < numNodes; node++) {
      graph.addNode(0, node);
    }
    int[] ordMap = new int[numNodes];
    for (int node = 0; node < numNodes; node++) {
      ordMap[node] = node;
    }
    int hub1 = 1, hub2 = 2;
    ordMap[hub1] = ordMap[hub2] = -1;
    graph.getNeighbors(0, 0).addOutOfOrder(hub1, Float.NaN);
    graph.getNeighbors(0, 0).addOutOfOrder(hub2, Float.NaN);
    for (int node = 3; node < numNodes; node++) {
      graph.getNeighbors(0, node < 3 + 2 * maxConn ? hub1 : hub2).addOutOfOrder(node, Float.NaN);
    }
    Set<Integer> neighbors = neighbors(live(graph, ordMap), 0);
    assertEquals(2 * maxConn, neighbors.size());
    assertFalse(neighbors.contains(hub1));
    assertFalse(neighbors.contains(hub2));
  }

  public void testOnlyLiveNodesAreListed() throws IOException {
    OnHeapHnswGraph graph = graph();
    HnswGraph live = live(graph, new int[] {0, -1, 1, -1, 2});
    assertEquals(3, live.size());
    assertEquals(4, live.maxNodeId());
    HnswGraph.NodesIterator nodes = live.getNodesOnLevel(0);
    assertEquals(3, nodes.size());
    List<Integer> listed = new ArrayList<>();
    while (nodes.hasNext()) {
      listed.add(nodes.nextInt());
    }
    assertEquals(List.of(0, 2, 4), listed);
    expectThrows(UnsupportedOperationException.class, () -> live.getNodesOnLevel(1));
  }

  public void testConsecutiveDeletionsAreNotBridged() throws IOException {
    // 0 - 1 - 2 - 3 - 4 - 5, with 2 and 3 deleted
    OnHeapHnswGraph graph = new OnHeapHnswGraph(2, 6);
    for (int node = 0; node < 6; node++) {
      graph.addNode(0, node);
    }
    for (int node = 1; node < 6; node++) {
      link(graph, node - 1, node);
    }
    HnswGraph live = live(graph, new int[] {0, 1, -1, -1, 2, 3});
    assertEquals(Set.of(0), neighbors(live, 1));
    assertEquals(Set.of(5), neighbors(live, 4));
    assertEquals(Set.of(1), neighbors(live, 0));
    assertEquals(Set.of(4), neighbors(live, 5));

    // a single deleted node is bridged: 0 - 1 - 3 - 4 - 5 with 2 deleted
    live = live(graph, new int[] {0, 1, -1, 2, 3, 4});
    assertEquals(Set.of(0, 3), neighbors(live, 1));
    assertEquals(Set.of(1, 4), neighbors(live, 3));
  }

  public void testNodeCanBeLeftWithoutNeighbors() throws IOException {
    // 0 - 1 - 2 - 3, with 1 and 2 deleted: 0 and 3 are left alone
    OnHeapHnswGraph graph = new OnHeapHnswGraph(2, 4);
    for (int node = 0; node < 4; node++) {
      graph.addNode(0, node);
    }
    for (int node = 1; node < 4; node++) {
      link(graph, node - 1, node);
    }
    HnswGraph live = live(graph, new int[] {0, -1, -1, 1});
    assertEquals(Set.of(), neighbors(live, 0));
    assertEquals(Set.of(), neighbors(live, 3));
    assertEquals(0, live.neighborCount());
  }

  private static HnswGraph live(HnswGraph graph, int[] ordMap) {
    int liveCount = (int) Arrays.stream(ordMap).filter(ord -> ord != -1).count();
    return new LiveHnswGraph(graph, ordMap, liveCount);
  }
}
