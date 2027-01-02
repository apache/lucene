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
package org.apache.lucene.tests.mockfile;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Basic tests for HandleTrackingFS */
public class TestHandleTrackingFS extends MockFileSystemTestCase {

  @Override
  protected Path wrap(Path path) {
    LeakFS provider = new LeakFS(path.getFileSystem());
    return provider.wrapPath(path);
  }

  /** Test that the delegate gets closed on exception in HandleTrackingFS#onClose */
  public void testOnCloseThrowsException() throws IOException {
    Path path =
        wrap(createTempDir()); // we are using LeakFS under the hood if we don't get closed the test
    // fails
    HandleTrackingFS provider =
        new HandleTrackingFS("test://", path.getFileSystem()) {
          @Override
          protected void onClose(Path path, Object stream) throws IOException {
            throw new IOException("boom");
          }

          @Override
          protected void onOpen(Path path, Object stream) throws IOException {
            //
          }
        };
    Path dir = provider.wrapPath(path);

    OutputStream file = Files.newOutputStream(dir.resolve("somefile"));
    file.write(5);
    expectThrows(IOException.class, file::close);

    SeekableByteChannel channel = Files.newByteChannel(dir.resolve("somefile"));
    expectThrows(IOException.class, channel::close);

    InputStream stream = Files.newInputStream(dir.resolve("somefile"));
    expectThrows(IOException.class, stream::close);

    DirectoryStream<Path> dirStream = Files.newDirectoryStream(dir);
    expectThrows(IOException.class, dirStream::close);
  }

  /** Test that the delegate gets closed on exception in HandleTrackingFS#onOpen */
  public void testOnOpenThrowsException() throws IOException {
    Path path =
        wrap(createTempDir()); // we are using LeakFS under the hood if we don't get closed the test
    // fails
    HandleTrackingFS provider =
        new HandleTrackingFS("test://", path.getFileSystem()) {
          @Override
          protected void onClose(Path path, Object stream) throws IOException {}

          @Override
          protected void onOpen(Path path, Object stream) throws IOException {
            throw new IOException("boom");
          }
        };
    Path dir = provider.wrapPath(path);

    expectThrows(IOException.class, () -> Files.newOutputStream(dir.resolve("somefile")));

    expectThrows(IOException.class, () -> Files.newByteChannel(dir.resolve("somefile")));

    expectThrows(IOException.class, () -> Files.newInputStream(dir.resolve("somefile")));

    expectThrows(IOException.class, () -> Files.newDirectoryStream(dir));
  }

  /** onClose must never fire for a stream whose onOpen failed */
  public void testOnOpenFailureSkipsOnClose() throws IOException {
    Path path = wrap(createTempDir());
    AtomicInteger onCloseCount = new AtomicInteger();
    HandleTrackingFS provider =
        new HandleTrackingFS("test://", path.getFileSystem()) {
          @Override
          protected void onClose(Path path, Object stream) {
            onCloseCount.incrementAndGet();
          }

          @Override
          protected void onOpen(Path path, Object stream) throws IOException {
            throw new IOException("boom");
          }
        };
    Path dir = provider.wrapPath(path);

    expectThrows(IOException.class, () -> Files.newOutputStream(dir.resolve("somefile")));

    expectThrows(IOException.class, () -> Files.newByteChannel(dir.resolve("somefile")));

    expectThrows(IOException.class, () -> Files.newInputStream(dir.resolve("somefile")));

    expectThrows(IOException.class, () -> Files.newDirectoryStream(dir));

    assertEquals("onClose must not fire when onOpen failed", 0, onCloseCount.get());
  }

  /**
   * A failure while force-closing the stream after a failed onOpen must be attached as a suppressed
   */
  public void testOnOpenFailurePreservedWhenCleanupCloseAlsoFails() throws IOException {
    Path path = wrap(createTempDir());
    IOException openFailure = new IOException("simulated onOpen failure");
    // AssertionError because IOUtils.closeWhileHandlingException only ever re-throws an Error
    AssertionError closeFailure = new AssertionError("simulated cleanup-close failure");
    HandleTrackingFS flaky =
        new HandleTrackingFS("test://", path.getFileSystem()) {
          @Override
          protected void onClose(Path path, Object stream) {}

          @Override
          protected void onOpen(Path path, Object stream) throws IOException {
            throw openFailure;
          }
        };
    Closeable stream = () -> fail("stream must not be closed directly");
    Closeable delegateStream =
        () -> {
          throw closeFailure;
        };

    IOException thrown =
        expectThrows(IOException.class, () -> flaky.callOpenHook(path, stream, delegateStream));
    assertSame(
        "the original onOpen failure must be thrown, not masked by the cleanup-close failure",
        openFailure,
        thrown);
    assertEquals(1, thrown.getSuppressed().length);
    assertSame(closeFailure, thrown.getSuppressed()[0]);
  }

  /**
   * Test that a failed open does not run WindowsFS's close bookkeeping when the directory is
   * deleted while it is being opened and recreated before the handle is cleaned up
   */
  public void testOpenDirectoryDeletedAndRecreatedDuringOpen() throws IOException {
    final Path raw = Files.createDirectory(FilterPath.unwrap(createTempDir()).resolve("dir"));
    final AtomicBoolean deleteOnNextReadAttributes = new AtomicBoolean(true);
    // deletes the directory just before WindowsFS reads its file key on open, recreates it after
    FilterFileSystemProvider deleteAndRecreate =
        new FilterFileSystemProvider("deleterecreate://", raw.getFileSystem()) {
          @Override
          public <A extends BasicFileAttributes> A readAttributes(
              Path path, Class<A> type, LinkOption... options) throws IOException {
            if (deleteOnNextReadAttributes.compareAndSet(true, false)) {
              Files.delete(raw);
              try {
                return super.readAttributes(path, type, options);
              } finally {
                Files.createDirectory(raw);
              }
            }
            return super.readAttributes(path, type, options);
          }
        };
    Path path = deleteAndRecreate.wrapPath(raw);
    WindowsFS provider = new WindowsFS(path.getFileSystem());
    final Path dir = provider.wrapPath(path);
    expectThrows(NoSuchFileException.class, () -> Files.newDirectoryStream(dir));
    assertFalse("hook was not triggered", deleteOnNextReadAttributes.get());
    assertTrue(Files.isDirectory(dir));
    assertEquals(
        "File handle leaked - open failed but still registered",
        0,
        ((WindowsFS) dir.getFileSystem().provider()).openFiles.size());
  }
}
