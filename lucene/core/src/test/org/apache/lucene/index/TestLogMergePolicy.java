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
package org.apache.lucene.index;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.lucene.index.MergePolicy.MergeContext;
import org.apache.lucene.index.MergePolicy.MergeSpecification;
import org.apache.lucene.index.MergePolicy.OneMerge;
import org.apache.lucene.tests.index.BaseMergePolicyTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.Version;

@SuppressWarnings("UnnecessaryAsync")
public class TestLogMergePolicy extends BaseMergePolicyTestCase {

  @Override
  public LogMergePolicy mergePolicy() {
    return newLogMergePolicy(random());
  }

  public void testDefaultForcedMergeMB() {
    LogByteSizeMergePolicy mp = new LogByteSizeMergePolicy();
    assertTrue(mp.getMaxMergeMBForForcedMerge() > 0.0);
  }

  @Override
  protected void assertSegmentInfos(MergePolicy policy, SegmentInfos infos) throws IOException {
    LogMergePolicy mp = (LogMergePolicy) policy;

    MergeContext mockMergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    for (SegmentCommitInfo info : infos) {
      assertTrue(mp.size(info, mockMergeContext) / mp.getMergeFactor() < mp.maxMergeSize);
    }
    // TODO: what else can we check?
  }

  @Override
  protected void assertMerge(MergePolicy policy, MergeSpecification merge) throws IOException {
    LogMergePolicy lmp = (LogMergePolicy) policy;
    MergeContext mockMergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    for (OneMerge oneMerge : merge.merges) {
      long mergeSize = 0;
      for (SegmentCommitInfo info : oneMerge.segments) {
        mergeSize += lmp.size(info, mockMergeContext);
      }
      assertTrue(
          "mergeSize: "
              + mergeSize
              + " minMergeSize: "
              + lmp.minMergeSize
              + " segmentsCount: "
              + oneMerge.segments.size()
              + " mergeFactor: "
              + lmp.getMergeFactor(),
          mergeSize <= lmp.minMergeSize || oneMerge.segments.size() <= lmp.getMergeFactor());
    }
  }

  public void testIncreasingSegmentSizes() throws IOException {
    LogDocMergePolicy mergePolicy = new LogDocMergePolicy();
    IOStats stats = new IOStats();
    AtomicLong segNameGenerator = new AtomicLong();
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    // 11 segments of increasing sizes
    for (int i = 0; i < 11; ++i) {
      segmentInfos.add(
          makeSegmentCommitInfo(
              "_" + segNameGenerator.getAndIncrement(),
              (i + 1) * 1000,
              0,
              0,
              IndexWriter.SOURCE_MERGE));
    }
    MergeSpecification spec =
        mergePolicy.findMerges(MergeTrigger.EXPLICIT, segmentInfos, mergeContext);
    assertNotNull(spec);
    for (OneMerge oneMerge : spec.merges) {
      segmentInfos =
          applyMerge(segmentInfos, oneMerge, "_" + segNameGenerator.getAndIncrement(), stats);
    }
    assertEquals(2, segmentInfos.size());
    assertEquals(55_000, segmentInfos.info(0).info.maxDoc());
    assertEquals(11_000, segmentInfos.info(1).info.maxDoc());
  }

  public void testOneSmallMiddleSegment() throws IOException {
    LogDocMergePolicy mergePolicy = new LogDocMergePolicy();
    IOStats stats = new IOStats();
    AtomicLong segNameGenerator = new AtomicLong();
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    // 5 big segments
    for (int i = 0; i < 5; ++i) {
      segmentInfos.add(
          makeSegmentCommitInfo(
              "_" + segNameGenerator.getAndIncrement(), 10_000, 0, 0, IndexWriter.SOURCE_MERGE));
    }
    // 1 segment on a lower tier
    segmentInfos.add(
        makeSegmentCommitInfo(
            "_" + segNameGenerator.getAndIncrement(), 100, 0, 0, IndexWriter.SOURCE_MERGE));
    // 5 big segments again
    for (int i = 0; i < 5; ++i) {
      segmentInfos.add(
          makeSegmentCommitInfo(
              "_" + segNameGenerator.getAndIncrement(), 10_000, 0, 0, IndexWriter.SOURCE_MERGE));
    }
    // Ensure that having a small segment in the middle doesn't prevent merging
    MergeSpecification spec =
        mergePolicy.findMerges(MergeTrigger.EXPLICIT, segmentInfos, mergeContext);
    assertNotNull(spec);
    for (OneMerge oneMerge : spec.merges) {
      segmentInfos =
          applyMerge(segmentInfos, oneMerge, "_" + segNameGenerator.getAndIncrement(), stats);
    }
    assertEquals(2, segmentInfos.size());
    assertEquals(90_100, segmentInfos.info(0).info.maxDoc());
    assertEquals(10_000, segmentInfos.info(1).info.maxDoc());
  }

  public void testManySmallMiddleSegment() throws IOException {
    LogDocMergePolicy mergePolicy = new LogDocMergePolicy();
    IOStats stats = new IOStats();
    AtomicLong segNameGenerator = new AtomicLong();
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    // 1 big segment
    segmentInfos.add(
        makeSegmentCommitInfo(
            "_" + segNameGenerator.getAndIncrement(), 10_000, 0, 0, IndexWriter.SOURCE_MERGE));
    // 9 segment on a lower tier
    for (int i = 0; i < 9; ++i) {
      segmentInfos.add(
          makeSegmentCommitInfo(
              "_" + segNameGenerator.getAndIncrement(), 100, 0, 0, IndexWriter.SOURCE_MERGE));
    }
    // 1 big segment again
    segmentInfos.add(
        makeSegmentCommitInfo(
            "_" + segNameGenerator.getAndIncrement(), 10_000, 0, 0, IndexWriter.SOURCE_MERGE));
    // Ensure that having small segments in the middle doesn't prevent merging
    MergeSpecification spec =
        mergePolicy.findMerges(MergeTrigger.EXPLICIT, segmentInfos, mergeContext);
    assertNotNull(spec);
    for (OneMerge oneMerge : spec.merges) {
      segmentInfos =
          applyMerge(segmentInfos, oneMerge, "_" + segNameGenerator.getAndIncrement(), stats);
    }
    assertEquals(2, segmentInfos.size());
    assertEquals(10_900, segmentInfos.info(0).info.maxDoc());
    assertEquals(10_000, segmentInfos.info(1).info.maxDoc());
  }

  public void testRejectUnbalancedMerges() throws IOException {
    LogDocMergePolicy mergePolicy = new LogDocMergePolicy();
    mergePolicy.setMinMergeDocs(10_000);
    IOStats stats = new IOStats();
    AtomicLong segNameGenerator = new AtomicLong();
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    // 1 100-docs segment
    segmentInfos.add(
        makeSegmentCommitInfo(
            "_" + segNameGenerator.getAndIncrement(), 100, 0, 0, IndexWriter.SOURCE_MERGE));
    // 9 1-doc segments again
    for (int i = 0; i < 9; ++i) {
      segmentInfos.add(
          makeSegmentCommitInfo(
              "_" + segNameGenerator.getAndIncrement(), 1, 0, 0, IndexWriter.SOURCE_FLUSH));
    }
    // Ensure though we're below the floor size, the merge would be too unbalanced
    MergeSpecification spec =
        mergePolicy.findMerges(MergeTrigger.EXPLICIT, segmentInfos, mergeContext);
    assertNull(spec);

    // another 1-doc segment, now we can merge 10 1-doc segments
    segmentInfos.add(
        makeSegmentCommitInfo(
            "_" + segNameGenerator.getAndIncrement(), 1, 0, 0, IndexWriter.SOURCE_FLUSH));
    spec = mergePolicy.findMerges(MergeTrigger.EXPLICIT, segmentInfos, mergeContext);
    assertNotNull(spec);
    for (OneMerge oneMerge : spec.merges) {
      segmentInfos =
          applyMerge(segmentInfos, oneMerge, "_" + segNameGenerator.getAndIncrement(), stats);
    }
    assertEquals(2, segmentInfos.size());
    assertEquals(100, segmentInfos.info(0).info.maxDoc());
    assertEquals(10, segmentInfos.info(1).info.maxDoc());
  }

  public void testPackLargeSegments() throws IOException {
    LogDocMergePolicy mergePolicy = new LogDocMergePolicy();
    IOStats stats = new IOStats();
    mergePolicy.setMaxMergeDocs(10_000);
    AtomicLong segNameGenerator = new AtomicLong();
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    // 10 segments below the max segment size, but larger than maxMergeSize/mergeFactor
    for (int i = 0; i < 10; ++i) {
      segmentInfos.add(
          makeSegmentCommitInfo(
              "_" + segNameGenerator.getAndIncrement(), 3_000, 0, 0, IndexWriter.SOURCE_MERGE));
    }
    MergeSpecification spec =
        mergePolicy.findMerges(MergeTrigger.EXPLICIT, segmentInfos, mergeContext);
    assertNotNull(spec);
    for (OneMerge oneMerge : spec.merges) {
      segmentInfos =
          applyMerge(segmentInfos, oneMerge, "_" + segNameGenerator.getAndIncrement(), stats);
    }
    // LogMP packed 3 3k segments together
    assertEquals(9_000, segmentInfos.info(0).info.maxDoc());
  }

  public void testIgnoreLargeSegments() throws IOException {
    LogDocMergePolicy mergePolicy = new LogDocMergePolicy();
    IOStats stats = new IOStats();
    mergePolicy.setMaxMergeDocs(10_000);
    AtomicLong segNameGenerator = new AtomicLong();
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    // 1 segment that reached the maximum segment size
    segmentInfos.add(
        makeSegmentCommitInfo(
            "_" + segNameGenerator.getAndIncrement(), 11_000, 0, 0, IndexWriter.SOURCE_MERGE));
    // and 10 segments below the max segment size, but within the same level
    for (int i = 0; i < 10; ++i) {
      segmentInfos.add(
          makeSegmentCommitInfo(
              "_" + segNameGenerator.getAndIncrement(), 2_000, 0, 0, IndexWriter.SOURCE_MERGE));
    }
    // LogMergePolicy used to have a bug that would make it exclude the first mergeFactor segments
    // from merging if any of them was above the maximum merged size
    MergeSpecification spec =
        mergePolicy.findMerges(MergeTrigger.EXPLICIT, segmentInfos, mergeContext);
    assertNotNull(spec);
    for (OneMerge oneMerge : spec.merges) {
      segmentInfos =
          applyMerge(segmentInfos, oneMerge, "_" + segNameGenerator.getAndIncrement(), stats);
    }
    assertEquals(11_000, segmentInfos.info(0).info.maxDoc());
    assertEquals(10_000, segmentInfos.info(1).info.maxDoc());
  }

  public void testFullFlushMerges() throws IOException {
    AtomicLong segNameGenerator = new AtomicLong();
    IOStats stats = new IOStats();
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);

    LogMergePolicy mp = mergePolicy();
    // Number of segments guaranteed to trigger a merge.
    int numSegmentsForMerging = mp.getMergeFactor() + mp.getTargetSearchConcurrency();

    for (int i = 0; i < numSegmentsForMerging; ++i) {
      segmentInfos.add(
          makeSegmentCommitInfo(
              "_" + segNameGenerator.getAndIncrement(),
              1,
              0,
              Double.MIN_VALUE,
              IndexWriter.SOURCE_FLUSH));
    }
    MergeSpecification spec =
        mp.findFullFlushMerges(MergeTrigger.FULL_FLUSH, segmentInfos, mergeContext);
    assertNotNull(spec);
    for (OneMerge merge : spec.merges) {
      segmentInfos =
          applyMerge(segmentInfos, merge, "_" + segNameGenerator.getAndIncrement(), stats);
    }
    assertTrue(segmentInfos.size() < numSegmentsForMerging);
  }

  private static void assertMergeNames(MergeSpecification spec, List<List<String>> expected) {
    assertNotNull(spec);
    List<List<String>> actual = new ArrayList<>(spec.merges.size());
    for (OneMerge merge : spec.merges) {
      List<String> names = new ArrayList<>(merge.segments.size());
      for (SegmentCommitInfo info : merge.segments) {
        names.add(info.info.name);
      }
      actual.add(names);
    }
    assertEquals(expected, actual);
  }

  public void testFindForcedDeletesMergesRespectsMaxMergeMB() throws IOException {
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    for (int i = 0; i < 6; i++) {
      segmentInfos.add(makeSegmentCommitInfo("_" + i, 1000, 200, 500, IndexWriter.SOURCE_MERGE));
    }

    LogByteSizeMergePolicy mp = new LogByteSizeMergePolicy();
    mp.setMergeFactor(10);
    mp.setMaxMergeMB(900);
    mp.setCalibrateSizeByDeletes(true);
    // Live size per segment = 400 MB: pairs are 800 MB <= 900 MB, triples are 1200 MB > 900 MB.
    assertMergeNames(
        mp.findForcedDeletesMerges(segmentInfos, mergeContext),
        List.of(List.of("_0", "_1"), List.of("_2", "_3"), List.of("_4", "_5")));

    mp.setCalibrateSizeByDeletes(false);
    // On-disk size per segment = 500 MB: pairs are 1000 MB > 900 MB, so each becomes a singleton.
    assertMergeNames(
        mp.findForcedDeletesMerges(segmentInfos, mergeContext),
        List.of(
            List.of("_0"),
            List.of("_1"),
            List.of("_2"),
            List.of("_3"),
            List.of("_4"),
            List.of("_5")));

    // Regression control: when limit is above total size, all 6 merge in one OneMerge.
    mp.setMaxMergeMB(3000);
    mp.setCalibrateSizeByDeletes(true);
    assertMergeNames(
        mp.findForcedDeletesMerges(segmentInfos, mergeContext),
        List.of(List.of("_0", "_1", "_2", "_3", "_4", "_5")));
  }

  public void testFindForcedDeletesMergesOversizedSingleSegment() throws IOException {
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    segmentInfos.add(makeSegmentCommitInfo("_0", 1000, 200, 375, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_1", 1000, 200, 1875, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_2", 1000, 200, 1875, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_3", 1000, 200, 375, IndexWriter.SOURCE_MERGE));

    LogByteSizeMergePolicy mp = new LogByteSizeMergePolicy();
    mp.setMergeFactor(10);
    mp.setMaxMergeMB(1000);
    mp.setCalibrateSizeByDeletes(true);
    assertMergeNames(
        mp.findForcedDeletesMerges(segmentInfos, mergeContext),
        List.of(List.of("_0"), List.of("_1"), List.of("_2"), List.of("_3")));
  }

  public void testFindForcedDeletesMergesRespectsMaxMergeDocs() throws IOException {
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    segmentInfos.add(makeSegmentCommitInfo("_0", 500, 100, 10, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_1", 500, 100, 10, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_2", 500, 100, 10, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_3", 1500, 100, 10, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_4", 500, 100, 10, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_5", 500, 0, 10, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_6", 500, 100, 10, IndexWriter.SOURCE_MERGE));

    LogDocMergePolicy mp = new LogDocMergePolicy();
    mp.setMergeFactor(10);
    mp.setMaxMergeDocs(1000);
    mp.setCalibrateSizeByDeletes(true);
    assertMergeNames(
        mp.findForcedDeletesMerges(segmentInfos, mergeContext),
        List.of(List.of("_0", "_1"), List.of("_2"), List.of("_3"), List.of("_4"), List.of("_6")));
  }

  public void testFindForcedDeletesMergesFullyDeletedAndZeroDeleteSegments() throws IOException {
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    segmentInfos.add(makeSegmentCommitInfo("_0", 1000, 200, 750, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_1", 1000, 1000, 500, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_2", 1000, 200, 500, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_3", 1000, 0, 100, IndexWriter.SOURCE_MERGE));
    segmentInfos.add(makeSegmentCommitInfo("_4", 1000, 1000, 100, IndexWriter.SOURCE_MERGE));

    LogByteSizeMergePolicy mp = new LogByteSizeMergePolicy();
    mp.setMergeFactor(10);
    mp.setMaxMergeMB(1000);

    // Boundary regression control: calibrated live sizes sum to 600 + 0 + 400 = 1000 <= 1000.
    mp.setCalibrateSizeByDeletes(true);
    assertMergeNames(
        mp.findForcedDeletesMerges(segmentInfos, mergeContext),
        List.of(List.of("_0", "_1", "_2"), List.of("_4")));

    // Uncalibrated: 750 + 500 = 1250 > 1000, then 500 + 500 = 1000 <= 1000; _3 excluded.
    mp.setCalibrateSizeByDeletes(false);
    assertMergeNames(
        mp.findForcedDeletesMerges(segmentInfos, mergeContext),
        List.of(List.of("_0"), List.of("_1", "_2"), List.of("_4")));
  }

  public void testFindForcedDeletesMergesRespectsMergeFactor() throws IOException {
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
    for (int i = 0; i < 7; i++) {
      segmentInfos.add(makeSegmentCommitInfo("_" + i, 100, 10, 1, IndexWriter.SOURCE_MERGE));
    }

    LogDocMergePolicy mp = new LogDocMergePolicy();
    mp.setMergeFactor(3);
    mp.setMaxMergeDocs(Integer.MAX_VALUE);
    assertMergeNames(
        mp.findForcedDeletesMerges(segmentInfos, mergeContext),
        List.of(List.of("_0", "_1", "_2"), List.of("_3", "_4", "_5"), List.of("_6")));
  }

  public void testFindForcedDeletesMergesOverflowBoundaries() throws IOException {
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);

    SegmentInfos byteInfos = new SegmentInfos(Version.LATEST.major);
    byteInfos.add(
        makeSegmentCommitInfo(
            "_0", 100, 1, (double) (1L << 61) / (1024 * 1024), IndexWriter.SOURCE_MERGE));
    byteInfos.add(
        makeSegmentCommitInfo(
            "_1", 100, 1, (double) (1L << 61) / (1024 * 1024), IndexWriter.SOURCE_MERGE));
    byteInfos.add(
        makeSegmentCommitInfo(
            "_2", 100, 1, (double) (1L << 62) / (1024 * 1024), IndexWriter.SOURCE_MERGE));

    LogByteSizeMergePolicy byteMp = new LogByteSizeMergePolicy();
    byteMp.setMergeFactor(10);
    byteMp.setMaxMergeMB(Double.POSITIVE_INFINITY);
    byteMp.setCalibrateSizeByDeletes(false);
    assertMergeNames(
        byteMp.findForcedDeletesMerges(byteInfos, mergeContext),
        List.of(List.of("_0", "_1"), List.of("_2")));

    SegmentInfos docInfos = new SegmentInfos(Version.LATEST.major);
    docInfos.add(makeSegmentCommitInfo("_0", 1_000_000_000, 1, 1, IndexWriter.SOURCE_MERGE));
    docInfos.add(makeSegmentCommitInfo("_1", 1_100_000_000, 1, 1, IndexWriter.SOURCE_MERGE));
    docInfos.add(makeSegmentCommitInfo("_2", 100_000_000, 1, 1, IndexWriter.SOURCE_MERGE));

    LogDocMergePolicy docMp = new LogDocMergePolicy();
    docMp.setMergeFactor(10);
    assertMergeNames(
        docMp.findForcedDeletesMerges(docInfos, mergeContext),
        List.of(List.of("_0", "_1"), List.of("_2")));
  }

  public void testFindForcedDeletesMergesInvariantsRandom() throws IOException {
    MergeContext mergeContext = new MockMergeContext(SegmentCommitInfo::getDelCount);
    int iters = atLeast(20);
    for (int iter = 0; iter < iters; iter++) {
      final LogMergePolicy mp;
      if (random().nextBoolean()) {
        LogByteSizeMergePolicy byteMp = new LogByteSizeMergePolicy();
        byteMp.setMaxMergeMB(TestUtil.nextInt(random(), 1, 200));
        if (random().nextBoolean()) {
          byteMp.setMaxMergeDocs(TestUtil.nextInt(random(), 10, 500));
        }
        mp = byteMp;
      } else {
        LogDocMergePolicy docMp = new LogDocMergePolicy();
        docMp.setMaxMergeDocs(TestUtil.nextInt(random(), 10, 500));
        mp = docMp;
      }
      mp.setMergeFactor(TestUtil.nextInt(random(), 2, 10));
      mp.setCalibrateSizeByDeletes(random().nextBoolean());

      int numSegments = TestUtil.nextInt(random(), 0, 40);
      SegmentInfos segmentInfos = new SegmentInfos(Version.LATEST.major);
      Map<String, Integer> indexByName = new HashMap<>();
      for (int i = 0; i < numSegments; i++) {
        int maxDoc = TestUtil.nextInt(random(), 1, 800);
        int kind = random().nextInt(4);
        final int delCount;
        if (kind == 0) {
          delCount = 0;
        } else if (kind == 1) {
          delCount = maxDoc;
        } else {
          delCount = TestUtil.nextInt(random(), 1, maxDoc);
        }
        double sizeMB = TestUtil.nextInt(random(), 1, 300);
        String name = "_" + i;
        segmentInfos.add(
            makeSegmentCommitInfo(name, maxDoc, delCount, sizeMB, IndexWriter.SOURCE_MERGE));
        indexByName.put(name, i);
      }

      MergeSpecification spec = mp.findForcedDeletesMerges(segmentInfos, mergeContext);
      assertNotNull(spec);

      int[] seenCounts = new int[numSegments];
      for (OneMerge merge : spec.merges) {
        assertTrue(merge.segments.isEmpty() == false);
        int startIdx = indexByName.get(merge.segments.get(0).info.name);
        for (int j = 0; j < merge.segments.size(); j++) {
          SegmentCommitInfo seg = merge.segments.get(j);
          int idx = indexByName.get(seg.info.name);
          assertEquals("OneMerge must be contiguous", startIdx + j, idx);
          assertTrue("Zero-delete segment must not be merged", seg.getDelCount() > 0);
          seenCounts[idx]++;
        }

        if (merge.segments.size() > 1) {
          assertTrue(merge.segments.size() <= mp.getMergeFactor());
          long totalSize = 0;
          long totalDocs = 0;
          for (SegmentCommitInfo seg : merge.segments) {
            long segSize = mp.size(seg, mergeContext);
            long segDocs = mp.sizeDocs(seg, mergeContext);
            assertTrue(segSize <= mp.maxMergeSize - totalSize);
            assertTrue(segDocs <= mp.maxMergeDocs - totalDocs);
            totalSize += segSize;
            totalDocs += segDocs;
          }
        }
      }

      for (int i = 0; i < numSegments; i++) {
        int expectedCount = segmentInfos.info(i).getDelCount() > 0 ? 1 : 0;
        assertEquals("Segment " + i + " merge count mismatch", expectedCount, seenCounts[i]);
      }
    }
  }
}
