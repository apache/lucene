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
package org.apache.lucene.store;

import static java.util.stream.Collectors.toList;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.lucene.tests.store.BaseDirectoryTestCase;
import org.apache.lucene.util.Constants;
import org.apache.lucene.util.NamedThreadFactory;

/** Tests MMapDirectory */
// See: https://issues.apache.org/jira/browse/SOLR-12028 Tests cannot remove files on Windows
// machines occasionally
public class TestMMapDirectory extends BaseDirectoryTestCase {

  @Override
  protected Directory getDirectory(Path path) throws IOException {
    MMapDirectory m = new MMapDirectory(path);
    m.setPreload((_, _) -> random().nextBoolean());
    return m;
  }

  public void testAceWithThreads() throws Exception {
    final int nInts = 8 * 1024 * 1024;

    try (Directory dir = getDirectory(createTempDir("testAceWithThreads"))) {
      try (IndexOutput out = dir.createOutput("test", IOContext.DEFAULT)) {
        final Random random = nonAssertingRandom(random());
        for (int i = 0; i < nInts; i++) {
          out.writeInt(random.nextInt());
        }
      }

      final int iters = RANDOM_MULTIPLIER * (TEST_NIGHTLY ? 50 : 10);
      for (int iter = 0; iter < iters; iter++) {
        final IndexInput in = dir.openInput("test", IOContext.DEFAULT);
        final IndexInput clone = in.clone();
        final byte[] accum = new byte[nInts * Integer.BYTES];
        final CountDownLatch shotgun = new CountDownLatch(1);
        final Thread t1 =
            new Thread(() -> {
              try {
                shotgun.await();
                for (int i = 0; i < 10; i++) {
                  clone.seek(0);
                  clone.readBytes(accum, 0, accum.length);
                }
              } catch (AlreadyClosedException _) {
                // OK
              } catch (InterruptedException | IOException e) {
                throw new RuntimeException(e);
              }
            });
        t1.start();
        shotgun.countDown();
        // this triggers "bad behaviour": closing input while other threads are running
        in.close();
        t1.join();
      }
    }
  }

  public void testNullParamsIndexInput() throws Exception {
    try (Directory mmapDir = getDirectory(createTempDir("testNullParamsIndexInput"))) {
      try (IndexOutput out = mmapDir.createOutput("bytes", newIOContext(random()))) {
        out.alignFilePointer(16);
      }
      try (IndexInput in = mmapDir.openInput("bytes", IOContext.DEFAULT)) {
        assertThrows(NullPointerException.class, () -> in.readBytes(null, 0, 1));
        assertThrows(NullPointerException.class, () -> in.readFloats(null, 0, 1));
        assertThrows(NullPointerException.class, () -> in.readLongs(null, 0, 1));
      }
    }
  }

  public void testMadviseAvail() throws Exception {
    assertEquals(
        "madvise should be supported on Linux and Macos (64 bit)",
        Constants.JRE_IS_64BIT && (Constants.LINUX || Constants.MAC_OS_X),
        MMapDirectory.supportsMadvise());
  }

  // RANDOM is the default (see Constants.DEFAULT_READADVICE), so test with NORMAL too
  public void testWithNormal() throws Exception {
    final int size = 8 * 1024;
    byte[] bytes = new byte[size];
    random().nextBytes(bytes);

    try (MMapDirectory dir = new MMapDirectory(createTempDir("testWithRandom"))) {
      try (IndexOutput out = dir.createOutput("test", IOContext.DEFAULT)) {
        out.writeBytes(bytes, 0, bytes.length);
      }

      dir.setReadAdvice((_, _) -> Optional.of(ReadAdvice.NORMAL));
      try (final IndexInput in = dir.openInput("test", IOContext.DEFAULT)) {
        final byte[] readBytes = new byte[size];
        in.readBytes(readBytes, 0, readBytes.length);
        assertArrayEquals(bytes, readBytes);
      }
    }
  }

  public void testAdviseByContextFunc() throws IOException {
    var func = MMapDirectory.ADVISE_BY_CONTEXT;
    var flush = IOContext.flush(new FlushInfo(1, 2));
    var merge = IOContext.merge(new MergeInfo(1, 2, true, 4));
    var random = new DefaultIOContext(DataAccessHint.RANDOM);
    var randomNoReuse = new DefaultIOContext(DataAccessHint.RANDOM, NoReuseHint.INSTANCE);
    var sequential = new DefaultIOContext(DataAccessHint.SEQUENTIAL);
    var sequentialNoReuse = new DefaultIOContext(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE);
    assertEquals(ReadAdvice.SEQUENTIAL, func.apply("a", merge).get());
    assertEquals(ReadAdvice.SEQUENTIAL, func.apply("b", flush).get());
    assertEquals(ReadAdvice.SEQUENTIAL, func.apply("c", sequential).get());
    assertEquals(Constants.DEFAULT_READADVICE, func.apply("d", random).get());
    assertEquals(ReadAdvice.RANDOM, func.apply("d", randomNoReuse).get());
    assertEquals(ReadAdvice.SEQUENTIAL, func.apply("c", sequentialNoReuse).get());
    assertEquals(
        ReadAdvice.SEQUENTIAL,
        func.apply("a", merge.withHints(DataAccessHint.RANDOM, NoReuseHint.INSTANCE)).get());
    assertEquals(
        ReadAdvice.SEQUENTIAL,
        func.apply("b", flush.withHints(DataAccessHint.RANDOM, NoReuseHint.INSTANCE)).get());

    // hint types other than DataAccessHint
    List<IOContext.FileOpenHint> hints = new ArrayList<>();
    hints.addAll(Arrays.asList(FileDataHint.values()));
    hints.addAll(Arrays.asList(FileTypeHint.values()));
    hints.addAll(Arrays.asList(PreloadHint.values()));
    hints.addAll(Arrays.asList(ReadOnceHint.values()));
    hints.addAll(Arrays.asList(NoReuseHint.values()));
    for (var hint : hints) {
      var context = new DefaultIOContext(hint);
      assertEquals(Constants.DEFAULT_READADVICE, func.apply("e", context).get());
    }

    var l1 =
        List.of(
            flush,
            merge,
            random,
            randomNoReuse,
            sequential,
            sequentialNoReuse,
            IOContext.DEFAULT,
            IOContext.READONCE);
    var l2 = hints.stream().map(DefaultIOContext::new);
    testWithAdviseByContext(Stream.concat(l1.stream(), l2).toList());
  }

  // trivially exercises MMapDirectory.ADVISE_BY_CONTEXT with different contexts
  void testWithAdviseByContext(List<IOContext> contexts) throws IOException {
    final int size = 8 * 1024;
    byte[] bytes = new byte[size];
    random().nextBytes(bytes);

    try (MMapDirectory dir = new MMapDirectory(createTempDir("testWithAdviseByContext"))) {
      try (IndexOutput out = dir.createOutput("test", IOContext.DEFAULT)) {
        out.writeBytes(bytes, 0, bytes.length);
      }
      dir.setReadAdvice(MMapDirectory.ADVISE_BY_CONTEXT);

      for (var context : contexts) {
        try (final IndexInput in = dir.openInput("test", context)) {
          final byte[] readBytes = new byte[size];
          in.readBytes(readBytes, 0, readBytes.length);
          assertArrayEquals(bytes, readBytes);
        }
      }
    }
  }

  /** Only random and sequential reads get inputs of their own. */
  public void testIsEfficientFor() throws IOException {
    var random = new DefaultIOContext(DataAccessHint.RANDOM, NoReuseHint.INSTANCE);
    var randomWithReuse = new DefaultIOContext(DataAccessHint.RANDOM);
    var sequential = new DefaultIOContext(DataAccessHint.SEQUENTIAL);
    // larger than a page, so that slices get advised
    final int size = 1 << 17;
    try (MMapDirectory dir = new MMapDirectory(createTempDir("testIsEfficientFor"))) {
      try (IndexOutput out = dir.createOutput("test", IOContext.DEFAULT)) {
        out.writeBytes(new byte[size], 0, size);
      }
      try (IndexInput in = dir.openInput("test", random)) {
        assertTrue("one advice for every context", in.isEfficientFor(sequential));
      }

      dir.setReadAdvice(MMapDirectory.ADVISE_BY_CONTEXT);
      boolean advises = MMapDirectory.supportsMadvise();
      try (IndexInput in = dir.openInput("test", randomWithReuse)) {
        assertTrue(in.isEfficientFor(randomWithReuse));
        assertEquals(
            "randomly accessed data worth caching uses the default advice",
            advises == false || Constants.DEFAULT_READADVICE != ReadAdvice.RANDOM,
            in.isEfficientFor(sequential));
      }
      try (IndexInput in = dir.openInput("test", random)) {
        assertTrue(in.isEfficientFor(random));
        assertTrue("normal reads share a random input", in.isEfficientFor(IOContext.DEFAULT));
        assertEquals(advises == false, in.isEfficientFor(sequential));
        assertEquals(
            "a clone reads the same pages",
            advises == false,
            in.clone().isEfficientFor(sequential));
        assertEquals(
            "a slice reads the same pages",
            advises == false,
            in.slice("slice", 0, size).isEfficientFor(sequential));
        dir.setReadAdvice((_, _) -> Optional.of(ReadAdvice.NORMAL));
        assertEquals(
            "an input keeps the function it was opened with",
            advises == false,
            in.isEfficientFor(sequential));
        dir.setReadAdvice(MMapDirectory.ADVISE_BY_CONTEXT);

        IndexInput advised = in.slice("advised", 0, size, sequential);
        assertTrue(advised.isEfficientFor(sequential));
        assertEquals(advises == false, advised.isEfficientFor(random));
        assertTrue(
            "too small to be advised", in.slice("small", 0, 1, sequential).isEfficientFor(random));
      }

      try (IndexOutput out = dir.createOutput("small", IOContext.DEFAULT)) {
        out.writeByte((byte) 0);
      }
      try (IndexInput in = dir.openInput("small", random)) {
        assertTrue("a file within a page is not opened again", in.isEfficientFor(sequential));
      }

      dir.setPreload((_, _) -> true);
      try (IndexInput in = dir.openInput("test", random)) {
        assertTrue("preloaded pages are resident", in.isEfficientFor(sequential));
      }
    }
  }

  public void testPreload() throws Exception {
    assumeTrue("madvise for preloading only works on linux/mac", MMapDirectory.supportsMadvise());

    final int size = 8 * 1024;
    byte[] bytes = new byte[size];
    random().nextBytes(bytes);

    try (MMapDirectory dir = new MMapDirectory(createTempDir("testPreload"))) {
      dir.setPreload(MMapDirectory.PRELOAD_HINT);
      try (IndexOutput out =
          dir.createOutput("test", IOContext.DEFAULT.withHints(PreloadHint.INSTANCE))) {
        out.writeBytes(bytes, 0, bytes.length);
      }

      try (final IndexInput in =
          dir.openInput("test", IOContext.DEFAULT.withHints(PreloadHint.INSTANCE))) {
        // the data should be loaded in memory
        assertTrue(in.isLoaded().orElse(false));
        final byte[] readBytes = new byte[size];
        in.readBytes(readBytes, 0, readBytes.length);
        assertArrayEquals(bytes, readBytes);
      }
    }
  }

  // Opens the input with ReadAdvice.READONCE to ensure slice and clone are appropriately confined
  public void testConfined() throws Exception {
    final int size = 16;
    byte[] bytes = new byte[size];
    random().nextBytes(bytes);

    try (Directory dir = new MMapDirectory(createTempDir("testConfined"))) {
      try (IndexOutput out = dir.createOutput("test", IOContext.DEFAULT)) {
        out.writeBytes(bytes, 0, bytes.length);
      }

      try (var in = dir.openInput("test", IOContext.READONCE);
          var executor = Executors.newFixedThreadPool(1, new NamedThreadFactory("testConfined"))) {
        // ensure accessible
        assertEquals(16L, in.slice("test", 0, in.length()).length());
        assertEquals(15L, in.slice("test", 1, in.length() - 1).length());

        // ensure not accessible
        Callable<Object> task1 = () -> in.slice("test", 0, in.length());
        var x = expectThrows(ISE, () -> getAndUnwrap(executor.submit(task1)));
        assertTrue(x.getMessage().contains("confined"));

        int offset = random().nextInt((int) in.length());
        int length = (int) in.length() - offset;
        Callable<Object> task2 = () -> in.slice("test", offset, length);
        x = expectThrows(ISE, () -> getAndUnwrap(executor.submit(task2)));
        assertTrue(x.getMessage().contains("confined"));

        // slice.slice
        var slice = in.slice("test", 0, in.length());
        Callable<Object> task3 = () -> slice.slice("test", 0, in.length());
        x = expectThrows(ISE, () -> getAndUnwrap(executor.submit(task3)));
        assertTrue(x.getMessage().contains("confined"));
        // slice.clone
        x = expectThrows(ISE, () -> getAndUnwrap(executor.submit(slice::clone)));
        assertTrue(x.getMessage().contains("confined"));
      }
    }
  }

  static final Class<IllegalStateException> ISE = IllegalStateException.class;

  static Object getAndUnwrap(Future<Object> future) throws Throwable {
    try {
      return future.get();
    } catch (ExecutionException ee) {
      throw ee.getCause();
    }
  }

  public void testArenas() throws Exception {
    Supplier<String> randomGenerationOrNone =
        () -> random().nextBoolean() ? "_" + random().nextInt(5) : "";
    // First, create a number of segment specific file name lists to test with
    var exts =
        List.of(
            ".si", ".cfs", ".cfe", ".dvd", ".dvm", ".nvd", ".nvm", ".fdt", ".vec", ".vex", ".vemf");
    var names =
        IntStream.range(0, 50)
            .mapToObj(i -> "_" + i + randomGenerationOrNone.get())
            .flatMap(s -> exts.stream().map(ext -> s + ext))
            .collect(toList());
    // Second, create a number of non-segment file names
    IntStream.range(0, 50).mapToObj(i -> "foo" + i).forEach(names::add);
    Collections.shuffle(names, random());

    final int size = 6;
    byte[] bytes = new byte[size];
    random().nextBytes(bytes);

    try (var dir = new MMapDirectory(createTempDir("testArenas"))) {
      for (var name : names) {
        try (IndexOutput out = dir.createOutput(name, IOContext.DEFAULT)) {
          out.writeBytes(bytes, 0, bytes.length);
        }
      }

      int nThreads = 10;
      int perListSize = (names.size() + nThreads) / nThreads;
      List<List<String>> nameLists =
          IntStream.range(0, nThreads)
              .mapToObj(i ->
                  names.subList(
                      perListSize * i, Math.min(perListSize * i + perListSize, names.size())))
              .toList();

      var threadFactory = new NamedThreadFactory("testArenas");
      try (var executor = Executors.newFixedThreadPool(nThreads, threadFactory)) {
        var tasks = nameLists.stream().map(l -> new IndicesOpenTask(l, dir)).toList();
        var futures = tasks.stream().map(executor::submit).toList();
        for (var future : futures) {
          future.get();
        }
      }

      assertEquals(0, dir.arenas.size());
    }
  }

  static class IndicesOpenTask implements Callable<Void> {
    final List<String> names;
    final Directory dir;

    IndicesOpenTask(List<String> names, Directory dir) {
      this.names = names;
      this.dir = dir;
    }

    @Override
    public Void call() throws Exception {
      List<IndexInput> closeables = new ArrayList<>();
      for (var name : names) {
        closeables.add(dir.openInput(name, IOContext.DEFAULT));
      }
      for (IndexInput closeable : closeables) {
        closeable.close();
      }
      return null;
    }
  }

  // Opens more files in the same group than the ref counting limit.
  public void testArenasManySegmentFiles() throws Exception {
    var names = IntStream.range(0, 1024).mapToObj(i -> "_001.ext" + i).toList();

    final int size = 4;
    byte[] bytes = new byte[size];
    random().nextBytes(bytes);

    try (var dir = new MMapDirectory(createTempDir("testArenasManySegmentFiles"))) {
      for (var name : names) {
        try (IndexOutput out = dir.createOutput(name, IOContext.DEFAULT)) {
          out.writeBytes(bytes, 0, bytes.length);
        }
      }

      List<IndexInput> closeables = new ArrayList<>();
      for (var name : names) {
        closeables.add(dir.openInput(name, IOContext.DEFAULT));
      }
      for (IndexInput closeable : closeables) {
        closeable.close();
      }

      assertEquals(0, dir.arenas.size());
    }
  }

  // When the permits of a group's arena are exhausted, a newer arena replaces it in the arenas map
  // while the older one is still alive. Closing the older arena must not evict the newer one.
  public void testArenasOldArenaCloseKeepsNewerArena() throws Exception {
    final String name = "_1.dat";
    byte[] bytes = new byte[4];
    random().nextBytes(bytes);

    try (var dir = new MMapDirectory(createTempDir("testArenasOldArenaCloseKeepsNewerArena"))) {
      try (IndexOutput out = dir.createOutput(name, IOContext.DEFAULT)) {
        out.writeBytes(bytes, 0, bytes.length);
      }
      final String key = MMapDirectory.GROUP_BY_SEGMENT.apply(name).orElseThrow();

      // Open the same file until the permits of the first arena are exhausted, and the arenas map
      // holds a newer arena for the group. The number of permits is at most MAX_PERMITS, so the
      // loop is bounded by one more open than that.
      List<IndexInput> oldInputs = new ArrayList<>();
      oldInputs.add(dir.openInput(name, IOContext.DEFAULT));
      final RefCountedSharedArena oldArena = dir.arenas.get(key);
      assertNotNull(oldArena);

      IndexInput newInput = null;
      for (int i = 0; i <= RefCountedSharedArena.MAX_PERMITS && newInput == null; i++) {
        IndexInput in = dir.openInput(name, IOContext.DEFAULT);
        if (dir.arenas.get(key) == oldArena) {
          oldInputs.add(in);
        } else {
          newInput = in;
        }
      }
      assertNotNull("permits were never exhausted", newInput);
      final RefCountedSharedArena newArena = dir.arenas.get(key);
      assertNotNull(newArena);
      assertNotSame(oldArena, newArena);

      // Closing all inputs of the old arena closes it, but the newer arena is still live
      for (IndexInput in : oldInputs) {
        in.close();
      }
      assertSame("old arena's close evicted the newer arena", newArena, dir.arenas.get(key));

      // Further opens of the group still share the newer arena
      IndexInput another = dir.openInput(name, IOContext.DEFAULT);
      assertSame(newArena, dir.arenas.get(key));
      assertEquals(1, dir.arenas.size());
      another.close();

      newInput.close();
      assertEquals(0, dir.arenas.size());
    }
  }

  public void testGroupBySegmentFunc() {
    var func = MMapDirectory.GROUP_BY_SEGMENT;
    assertEquals("0", func.apply("_0.doc").orElseThrow());
    assertEquals("51", func.apply("_51.si").orElseThrow());
    assertEquals("51-g", func.apply("_51_1.si").orElseThrow());
    assertEquals("51-g", func.apply("_51_1_gg_ff.si").orElseThrow());
    assertEquals("51-g", func.apply("_51_2_gg_ff.si").orElseThrow());
    assertEquals("51-g", func.apply("_51_3_gg_ff.si").orElseThrow());
    assertEquals("5987654321", func.apply("_5987654321.si").orElseThrow());
    assertEquals("f", func.apply("_f.si").orElseThrow());
    assertEquals("ff", func.apply("_ff.si").orElseThrow());
    assertEquals("51a", func.apply("_51a.si").orElseThrow());
    assertEquals("f51a", func.apply("_f51a.si").orElseThrow());
    assertEquals("segment", func.apply("_segment.si").orElseThrow());

    // old style
    assertEquals("5", func.apply("_5_Lucene90FieldsIndex-doc_ids_0.tmp").orElseThrow());

    assertFalse(func.apply("").isPresent());
    assertFalse(func.apply("_").isPresent());
    assertFalse(func.apply("_.si").isPresent());
    assertFalse(func.apply("foo").isPresent());
    assertFalse(func.apply("_foo").isPresent());
    assertFalse(func.apply("__foo").isPresent());
    assertFalse(func.apply("_segment").isPresent());
    assertFalse(func.apply("segment.si").isPresent());
  }

  public void testNoGroupingFunc() {
    var func = MMapDirectory.NO_GROUPING;
    assertFalse(func.apply("_0.doc").isPresent());
    assertFalse(func.apply("_0.si").isPresent());
    assertFalse(func.apply("_54.si").isPresent());
    assertFalse(func.apply("_ff.si").isPresent());
    assertFalse(func.apply("_.si").isPresent());
    assertFalse(func.apply("foo").isPresent());
    assertFalse(func.apply("_foo").isPresent());
    assertFalse(func.apply("__foo").isPresent());
    assertFalse(func.apply("_segment").isPresent());
    assertFalse(func.apply("_segment.si").isPresent());
    assertFalse(func.apply("segment.si").isPresent());
    assertFalse(func.apply("_51a.si").isPresent());
  }

  // slice(String, long, long, IOContext) must apply the same bounds checks as the overload without
  // a context.
  public void testSliceWithContextBoundsCheck() throws IOException {
    try (Directory dir = new MMapDirectory(createTempDir("testSliceWithContextBoundsCheck"))) {
      try (IndexOutput out = dir.createOutput("test", IOContext.DEFAULT)) {
        out.writeBytes(new byte[64], 0, 64);
      }
      try (var in = dir.openInput("test", IOContext.DEFAULT)) {
        expectThrows(
            IllegalArgumentException.class, () -> in.slice("s", 1, in.length(), IOContext.DEFAULT));
        expectThrows(IllegalArgumentException.class, () -> in.slice("s", -1, 1, IOContext.DEFAULT));
        expectThrows(
            IllegalArgumentException.class,
            () -> in.slice("s", 0, in.length() + 1, IOContext.DEFAULT));
        in.slice("s", 0, in.length(), IOContext.DEFAULT).close();
      }
    }
  }

  // A new file starts at N - 1: the first call probes, a hit switches to sampling, and a
  // miss makes the file earn N hits again.
  public void testFirstProbeDecides() {
    PrefetchBackoff warm = new PrefetchBackoff();
    assertTrue(warm.shouldProbe(1));
    warm.onHit();
    int probes = 0;
    for (int i = 0; i < PrefetchBackoff.SKIP * 4; i++) {
      if (warm.shouldProbe(i + 1)) {
        probes++;
      }
    }
    assertEquals(4, probes);

    PrefetchBackoff cold = new PrefetchBackoff();
    assertTrue(cold.shouldProbe(1));
    cold.onMiss();
    for (int i = 0; i < PrefetchBackoff.N; i++) {
      assertTrue("call " + i, cold.shouldProbe(i + 1));
      cold.onHit();
    }
    assertFalse(cold.shouldProbe(1));
  }

  // Inputs start at well-spread phases, so among these SKIP clones of a warm input exactly one
  // samples on its first prefetch call.
  public void testClonesSampleAtDifferentOffsets() throws IOException {
    try (MMapDirectory dir =
        new MMapDirectory(createTempDir("testClonesSampleAtDifferentOffsets"))) {
      try (IndexOutput out = dir.createOutput("test", IOContext.DEFAULT)) {
        out.writeBytes(new byte[64], 0, 64);
      }
      try (var in = (MemorySegmentIndexInput) dir.openInput("test", IOContext.DEFAULT)) {
        in.backoff.onHit(); // the first probe hit, so the file is sampling
        int firstCallProbes = 0;
        for (int i = 0; i < PrefetchBackoff.SKIP; i++) {
          MemorySegmentIndexInput clone = in.clone();
          if (clone.backoff.shouldProbe(++clone.prefetchCalls)) {
            firstCallProbes++;
          }
        }
        assertEquals(1, firstCallProbes);
      }
    }
  }

  public void testPrefetchWithSingleSegment() throws IOException {
    testPrefetchWithSegments(64 * 1024);
  }

  public void testPrefetchWithMultiSegment() throws IOException {
    testPrefetchWithSegments(16 * 1024);
  }

  static final Class<IndexOutOfBoundsException> IOOBE = IndexOutOfBoundsException.class;

  // does not verify that the actual segment is prefetched, but rather exercises the code and bounds
  void testPrefetchWithSegments(int maxChunkSize) throws IOException {
    byte[] bytes = new byte[(maxChunkSize * 2) + 1];
    try (Directory dir =
        new MMapDirectory(createTempDir("testPrefetchWithSegments"), maxChunkSize)) {
      try (IndexOutput out = dir.createOutput("test", IOContext.DEFAULT)) {
        out.writeBytes(bytes, 0, bytes.length);
      }

      try (var in = dir.openInput("test", IOContext.READONCE)) {
        in.prefetch(0, in.length());
        expectThrows(IOOBE, () -> in.prefetch(1, in.length()));
        expectThrows(IOOBE, () -> in.prefetch(in.length(), 1));

        var slice1 = in.slice("slice-1", 1, in.length() - 1);
        slice1.prefetch(0, slice1.length());
        expectThrows(IOOBE, () -> slice1.prefetch(1, slice1.length()));
        expectThrows(IOOBE, () -> slice1.prefetch(slice1.length(), 1));

        // we sliced off all but one byte from the first complete memory segment
        var slice2 = in.slice("slice-2", maxChunkSize - 1, in.length() - maxChunkSize + 1);
        slice2.prefetch(0, slice2.length());
        expectThrows(IOOBE, () -> slice2.prefetch(1, slice2.length()));
        expectThrows(IOOBE, () -> slice2.prefetch(slice2.length(), 1));
      }
    }
  }
}
