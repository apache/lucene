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
import java.util.List;
import org.apache.lucene.internal.hppc.IntHashSet;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;

public class TestUpdateGraphsUtils extends LuceneTestCase {

  private static int coverage(int degree) {
    int k = degree < 9 ? 2 : Math.ceilDiv(degree, 4);
    return Math.min(k, degree);
  }

  private static OnHeapHnswGraph newGraph(int numNodes) {
    OnHeapHnswGraph graph = new OnHeapHnswGraph(64, numNodes);
    for (int node = 0; node < numNodes; node++) {
      graph.addNode(0, node);
    }
    return graph;
  }

  private static void link(OnHeapHnswGraph graph, int a, int b) {
    graph.getNeighbors(0, a).addOutOfOrder(b, Float.NaN);
    graph.getNeighbors(0, b).addOutOfOrder(a, Float.NaN);
  }

  private static List<Integer> uncoveredNodes(HnswGraph graph, IntHashSet j) throws IOException {
    int maxOrd = graph.maxNodeId() + 1;
    int[] counts = new int[maxOrd];
    int[] degrees = new int[maxOrd];
    HnswGraph.NodesIterator nodes = graph.getNodesOnLevel(0);
    while (nodes.hasNext()) {
      int node = nodes.nextInt();
      graph.seek(0, node);
      degrees[node] = graph.neighborCount();
      if (j.contains(node)) {
        for (int n = graph.nextNeighbor(); n != NO_MORE_DOCS; n = graph.nextNeighbor()) {
          counts[n]++;
        }
      }
    }
    List<Integer> uncovered = new ArrayList<>();
    nodes = graph.getNodesOnLevel(0);
    while (nodes.hasNext()) {
      int node = nodes.nextInt();
      if (j.contains(node) == false && counts[node] < coverage(degrees[node])) {
        uncovered.add(node);
      }
    }
    return uncovered;
  }

  private static void assertCovered(HnswGraph graph, IntHashSet j) throws IOException {
    List<Integer> uncovered = uncoveredNodes(graph, j);
    assertTrue("nodes that are not covered: " + uncovered, uncovered.isEmpty());
  }

  /** The greedy join set does not guarantee full coverage on irregular graphs. */
  private static void assertMostlyCovered(HnswGraph graph, IntHashSet j, double maxUncovered)
      throws IOException {
    List<Integer> uncovered = uncoveredNodes(graph, j);
    assertTrue(
        uncovered.size() + " of " + graph.size() + " nodes are not covered",
        uncovered.size() <= maxUncovered * graph.size());
  }

  public void testPath() throws IOException {
    int size = TestUtil.nextInt(random(), 3, 200);
    OnHeapHnswGraph graph = newGraph(size);
    for (int node = 1; node < size; node++) {
      link(graph, node - 1, node);
    }
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(graph);
    assertCovered(graph, j);
    assertTrue(j.size() < size);
  }

  public void testStar() throws IOException {
    int leaves = TestUtil.nextInt(random(), 2, 100);
    OnHeapHnswGraph graph = newGraph(leaves + 1);
    for (int leaf = 1; leaf <= leaves; leaf++) {
      link(graph, 0, leaf);
    }
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(graph);
    assertCovered(graph, j);
    assertTrue(j.contains(0));
    assertEquals(1, j.size());
  }

  public void testIsolatedNodes() throws IOException {
    int connected = TestUtil.nextInt(random(), 3, 50);
    int isolated = TestUtil.nextInt(random(), 1, 20);
    OnHeapHnswGraph graph = newGraph(connected + isolated);
    for (int node = 1; node < connected; node++) {
      link(graph, node - 1, node);
    }
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(graph);
    assertCovered(graph, j);
    for (int node = connected; node < connected + isolated; node++) {
      assertFalse("isolated node " + node + " is in the join set", j.contains(node));
    }
  }

  public void testRandomGraph() throws IOException {
    int size = TestUtil.nextInt(random(), 10, 300);
    OnHeapHnswGraph graph = newGraph(size);
    int edges = size * TestUtil.nextInt(random(), 1, 8);
    for (int i = 0; i < edges; i++) {
      int a = random().nextInt(size);
      int b = random().nextInt(size);
      if (a != b && contains(graph, a, b) == false) {
        link(graph, a, b);
      }
    }
    assertMostlyCovered(graph, UpdateGraphsUtils.computeJoinSet(graph), 0.4);
  }

  private static boolean contains(OnHeapHnswGraph graph, int a, int b) {
    NeighborArray neighbors = graph.getNeighbors(0, a);
    for (int i = 0; i < neighbors.size(); i++) {
      if (neighbors.nodes()[i] == b) {
        return true;
      }
    }
    return false;
  }

  public void testGraphWithDeletedNodes() throws IOException {
    int size = TestUtil.nextInt(random(), 20, 300);
    OnHeapHnswGraph graph = newGraph(size);
    for (int node = 1; node < size; node++) {
      link(graph, random().nextInt(node), node);
    }
    for (int i = 0; i < size; i++) {
      int a = random().nextInt(size);
      int b = random().nextInt(size);
      if (a != b && contains(graph, a, b) == false) {
        link(graph, a, b);
      }
    }
    int[] ordMap = new int[size];
    int live = 0;
    for (int node = 0; node < size; node++) {
      ordMap[node] = random().nextInt(100) < 30 ? -1 : live++;
    }
    HnswGraph liveGraph = live(graph, ordMap);
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(liveGraph);
    assertEquals(live, liveGraph.size());
    for (int node = 0; node < size; node++) {
      if (ordMap[node] == -1) {
        assertFalse("deleted node " + node + " is in the join set", j.contains(node));
      }
    }
    assertMostlyCovered(liveGraph, j, 0.4);
  }

  public void testSingleNode() throws IOException {
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(newGraph(1));
    assertEquals(0, j.size());
  }

  public void testTwoNodes() throws IOException {
    OnHeapHnswGraph graph = newGraph(2);
    link(graph, 0, 1);
    assertCovered(graph, UpdateGraphsUtils.computeJoinSet(graph));
  }

  public void testRing() throws IOException {
    int size = TestUtil.nextInt(random(), 3, 200);
    OnHeapHnswGraph graph = newGraph(size);
    for (int node = 0; node < size; node++) {
      int next = (node + 1) % size;
      if (size > 2 || node == 0) {
        link(graph, node, next);
      }
    }
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(graph);
    assertCovered(graph, j);
    assertTrue(j.size() < size);
  }

  public void testComplete() throws IOException {
    int size = TestUtil.nextInt(random(), 5, 30);
    OnHeapHnswGraph graph = newGraph(size);
    for (int a = 0; a < size; a++) {
      for (int b = a + 1; b < size; b++) {
        link(graph, a, b);
      }
    }
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(graph);
    assertCovered(graph, j);
    assertTrue("join set of " + j.size(), j.size() <= coverage(size - 1) + 1);
  }

  public void testGrid() throws IOException {
    int width = TestUtil.nextInt(random(), 2, 20);
    int height = TestUtil.nextInt(random(), 2, 20);
    OnHeapHnswGraph graph = newGraph(width * height);
    for (int y = 0; y < height; y++) {
      for (int x = 0; x < width; x++) {
        if (x + 1 < width) {
          link(graph, y * width + x, y * width + x + 1);
        }
        if (y + 1 < height) {
          link(graph, y * width + x, (y + 1) * width + x);
        }
      }
    }
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(graph);
    assertMostlyCovered(graph, j, 0.4);
    assertTrue(j.size() < width * height);
  }

  public void testHubsWithLeaves() throws IOException {
    int hubs = TestUtil.nextInt(random(), 2, 8);
    int leavesPerHub = TestUtil.nextInt(random(), 5, 40);
    OnHeapHnswGraph graph = newGraph(hubs * (1 + leavesPerHub));
    for (int h = 1; h < hubs; h++) {
      link(graph, h - 1, h);
    }
    int leaf = hubs;
    for (int h = 0; h < hubs; h++) {
      for (int l = 0; l < leavesPerHub; l++) {
        link(graph, h, leaf++);
      }
    }
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(graph);
    assertCovered(graph, j);
    assertTrue("join set of " + j.size() + " for " + graph.size(), j.size() <= 2 * hubs);
  }

  public void testDisconnectedComponents() throws IOException {
    int size = TestUtil.nextInt(random(), 5, 100);
    OnHeapHnswGraph graph = newGraph(size + 2);
    for (int node = 1; node < size; node++) {
      link(graph, node - 1, node);
    }
    link(graph, size, size + 1);
    assertCovered(graph, UpdateGraphsUtils.computeJoinSet(graph));
  }

  public void testIsDeterministic() throws IOException {
    int size = TestUtil.nextInt(random(), 10, 300);
    OnHeapHnswGraph graph = newGraph(size);
    for (int i = 0; i < size * 4; i++) {
      int a = random().nextInt(size);
      int b = random().nextInt(size);
      if (a != b && contains(graph, a, b) == false) {
        link(graph, a, b);
      }
    }
    assertEquals(UpdateGraphsUtils.computeJoinSet(graph), UpdateGraphsUtils.computeJoinSet(graph));
  }

  public void testViewWithoutDeletionsGivesTheSameJoinSet() throws IOException {
    int size = TestUtil.nextInt(random(), 10, 200);
    OnHeapHnswGraph graph = newGraph(size);
    for (int node = 1; node < size; node++) {
      link(graph, random().nextInt(node), node);
    }
    int[] ordMap = new int[size];
    for (int node = 0; node < size; node++) {
      ordMap[node] = node;
    }
    assertEquals(
        UpdateGraphsUtils.computeJoinSet(graph),
        UpdateGraphsUtils.computeJoinSet(live(graph, ordMap)));
  }

  public void testDeletedHub() throws IOException {
    int leaves = TestUtil.nextInt(random(), 2, 50);
    OnHeapHnswGraph graph = newGraph(leaves + 1);
    for (int leaf = 1; leaf <= leaves; leaf++) {
      link(graph, 0, leaf);
    }
    int[] ordMap = new int[leaves + 1];
    ordMap[0] = -1;
    for (int leaf = 1; leaf <= leaves; leaf++) {
      ordMap[leaf] = leaf - 1;
    }
    HnswGraph liveGraph = live(graph, ordMap);
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(liveGraph);
    assertFalse(j.contains(0));
    assertCovered(liveGraph, j);
  }

  public void testAlmostAllNodesDeleted() throws IOException {
    int size = TestUtil.nextInt(random(), 3, 50);
    OnHeapHnswGraph graph = newGraph(size);
    for (int node = 1; node < size; node++) {
      link(graph, node - 1, node);
    }
    int survivor = random().nextInt(size);
    int[] ordMap = new int[size];
    Arrays.fill(ordMap, -1);
    ordMap[survivor] = 0;
    HnswGraph liveGraph = live(graph, ordMap);
    IntHashSet j = UpdateGraphsUtils.computeJoinSet(liveGraph);
    assertEquals(1, liveGraph.size());
    assertCovered(liveGraph, j);
    for (int node = 0; node < size; node++) {
      if (node != survivor) {
        assertFalse(j.contains(node));
      }
    }
  }

  private static HnswGraph live(HnswGraph graph, int[] ordMap) {
    int liveCount = (int) Arrays.stream(ordMap).filter(ord -> ord != -1).count();
    return new LiveHnswGraph(graph, ordMap, liveCount);
  }
}
