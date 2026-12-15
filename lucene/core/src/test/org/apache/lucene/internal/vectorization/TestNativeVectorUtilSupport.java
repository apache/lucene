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
package org.apache.lucene.internal.vectorization;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Array;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Exercises native dispatch without loading a native library or creating downcall handles. */
public class TestNativeVectorUtilSupport extends TestVectorUtilSupport {

  private static final VectorUtilSupport REFERENCE = LUCENE_PROVIDER.getVectorUtilSupport();
  private final VectorUtilSupport support = createSupport(_ -> true);

  public TestNativeVectorUtilSupport(int size) {
    super(size);
  }

  @Override
  protected VectorUtilSupport vectorUtilSupport() {
    return support;
  }

  public void testMissingSymbols() {
    byte[] a = new byte[size];
    byte[] b = new byte[size];
    byte[] int4 = new byte[size * 4];
    random().nextBytes(a);
    random().nextBytes(b);
    random().nextBytes(int4);
    int[] values = random().ints(size).sorted().toArray();
    int target = values[random().nextInt(size)];
    // Check fallback both with no symbols and with a different symbol available.
    for (boolean hasDotProduct : new boolean[] {false, true}) {
      VectorUtilSupport partial = createSupport(name -> hasDotProduct && name.equals("dotProduct"));
      assertEquals(REFERENCE.dotProduct(a, b), partial.dotProduct(a, b));
      assertEquals(REFERENCE.squareDistance(a, b), partial.squareDistance(a, b));
      assertEquals(REFERENCE.cosine(a, b), partial.cosine(a, b), 0f);
      assertEquals(REFERENCE.int4BitDotProduct(int4, a), partial.int4BitDotProduct(int4, a));
      assertEquals(
          REFERENCE.findNextGEQ(values, target, 0, size),
          partial.findNextGEQ(values, target, 0, size));
      expectThrows(
          IllegalArgumentException.class, () -> partial.l2normalize(new float[size], true));
    }
  }

  public void testFindNextGEQ() {
    int[] values = random().ints(size, -size, size).sorted().toArray();
    int start = random().nextInt(size);
    for (int from : new int[] {0, start, size}) {
      for (int to : new int[] {from, random().nextInt(from, size + 1), size}) {
        for (int target :
            new int[] {
              values[0] - 1, values[start], random().nextInt(-size, size), values[size - 1] + 1
            }) {
          assertEquals(
              REFERENCE.findNextGEQ(values, target, from, to),
              support.findNextGEQ(values, target, from, to));
        }
      }
    }
  }

  public void testFilterByScore() {
    int[] docs = random().ints(size, 0, Integer.MAX_VALUE).toArray();
    double[] scores = random().doubles(size, -1, 1).toArray();
    for (int upTo : new int[] {0, random().nextInt(size), size}) {
      for (double threshold :
          new double[] {-1, scores[random().nextInt(size)], random().nextDouble(-1, 1), 1}) {
        int[] expectedDocs = docs.clone();
        double[] expectedScores = scores.clone();
        int[] actualDocs = docs.clone();
        double[] actualScores = scores.clone();
        int count = REFERENCE.filterByScore(expectedDocs, expectedScores, threshold, upTo);
        assertEquals(count, support.filterByScore(actualDocs, actualScores, threshold, upTo));
        for (int i = 0; i < count; i++) {
          assertEquals(expectedDocs[i], actualDocs[i]);
          assertEquals(expectedScores[i], actualScores[i], 0);
        }
        // Entries beyond upTo must not be modified.
        for (int i = upTo; i < docs.length; i++) {
          assertEquals(docs[i], actualDocs[i]);
          assertEquals(scores[i], actualScores[i], 0);
        }
      }
    }
  }

  private float[] randomNonZeroVector() {
    float[] input = new float[size];
    for (int i = 0; i < size; i++) {
      input[i] = random().nextFloat(-1, 1);
    }
    input[random().nextInt(size)] = random().nextFloat(0.5f, 1);
    return input;
  }

  public void testL2Normalize() {
    float[] input = randomNonZeroVector();
    for (boolean throwOnZero : new boolean[] {false, true}) {
      float[] actual = input.clone();
      float[] expected = input.clone();
      REFERENCE.l2normalize(expected, throwOnZero);
      assertSame(actual, support.l2normalize(actual, throwOnZero));
      assertArrayEquals(expected, actual, 1e-6f);
    }
    for (int length : new int[] {0, size}) {
      float[] zeros = new float[length];
      assertSame(zeros, support.l2normalize(zeros, false));
      assertArrayEquals(new float[length], zeros, 0f);
      expectThrows(IllegalArgumentException.class, () -> support.l2normalize(zeros, true));
      assertArrayEquals(new float[length], zeros, 0f);
    }
  }

  public void testByteCosineFractional() {
    // Two non-zero components with one in common guarantee a non-integral result.
    byte x = (byte) random().nextInt(1, 128);
    byte y = (byte) random().nextInt(1, 128);
    assertEquals(0.5f, support.cosine(new byte[] {x, 0, x}, new byte[] {y, y, 0}), 1e-6f);
  }

  public void testFloat16Fallback() {
    short[] a = new short[size];
    short[] b = new short[size];
    for (int i = 0; i < size; i++) {
      a[i] = Float.floatToFloat16(random().nextFloat());
      b[i] = Float.floatToFloat16(random().nextFloat());
    }
    assertEquals(REFERENCE.dotProduct(a, b), support.dotProduct(a, b), 1e-4f);
    assertEquals(REFERENCE.cosine(a, b), support.cosine(a, b), 1e-4f);
    assertEquals(REFERENCE.squareDistance(a, b), support.squareDistance(a, b), 1e-4f);
  }

  public void testInvocationFailures() {
    RuntimeException failure = new IllegalStateException("test native invocation failure");
    var functions =
        new NativeVectorUtilSupport.NativeFunctions(
            (_, descriptor) -> {
              MethodType type = descriptor.toMethodType();
              return MethodHandles.dropArguments(
                  MethodHandles.throwException(type.returnType(), RuntimeException.class)
                      .bindTo(failure),
                  0,
                  type.parameterList());
            });
    VectorUtilSupport delegate =
        proxy(
            (_, method, _) -> {
              throw new AssertionError("Unexpected fallback to " + method);
            });
    VectorUtilSupport failingSupport = new NativeVectorUtilSupport(delegate, functions);
    byte[] bytes = new byte[size];
    byte[] int4 = new byte[4 * size];
    random().nextBytes(bytes);
    random().nextBytes(int4);
    float[] floats = randomNonZeroVector();
    int[] values = random().ints(size).sorted().toArray();
    // Each invocation helper must propagate the original cause, never silently fall back.
    for (ThrowingRunnable call :
        List.<ThrowingRunnable>of(
            () -> failingSupport.dotProduct(bytes, bytes),
            () -> failingSupport.cosine(floats, floats),
            () -> failingSupport.int4BitDotProduct(int4, bytes),
            () -> failingSupport.findNextGEQ(values, random().nextInt(), 0, size),
            () -> failingSupport.l2normalize(floats, random().nextBoolean()),
            () -> failingSupport.expand8(random().ints(256).toArray()))) {
      assertSame(failure, expectThrows(AssertionError.class, call).getCause());
    }
  }

  // List equality checks array identity and scalar values, including the order of arguments.
  private record Call(Method method, List<Object> arguments) {
    Call(Method method, Object... arguments) {
      this(method, List.of(arguments));
    }
  }

  private static VectorUtilSupport proxy(InvocationHandler handler) {
    return (VectorUtilSupport)
        Proxy.newProxyInstance(
            VectorUtilSupport.class.getClassLoader(),
            new Class<?>[] {VectorUtilSupport.class},
            handler);
  }

  private static VectorUtilSupport createSupport(Predicate<String> available) {
    JavaNativeFunctions javaFunctions = new JavaNativeFunctions();
    var functions =
        new NativeVectorUtilSupport.NativeFunctions(
            (name, descriptor) ->
                available.test(name) ? javaFunctions.lookup(name, descriptor) : null);
    VectorUtilSupport delegate =
        proxy(
            (_, method, args) -> {
              javaFunctions.calls.add(new Call(method, args));
              if (hasNativeSymbol(method) && available.test(symbol(method))) {
                throw new AssertionError("Unexpected fallback to " + method);
              }
              return invoke(method, REFERENCE, args);
            });
    var nativeSupport = new NativeVectorUtilSupport(delegate, functions);
    // Catch wrong symbols and calls that bypass the injected handles, even on exceptions.
    return proxy(
        (_, method, args) -> {
          javaFunctions.calls.clear();
          try {
            return invoke(method, nativeSupport, args);
          } finally {
            assertEquals(List.of(new Call(method, args)), javaFunctions.calls);
          }
        });
  }

  private static Object invoke(Method method, VectorUtilSupport target, Object[] args)
      throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  private static boolean hasNativeSymbol(Method method) {
    return method.getParameterTypes()[0] != short[].class && !method.getName().equals("int4Unpack");
  }

  private static String symbol(Method method) {
    String name = method.getName();
    if (method.getParameterTypes()[0] == float[].class
        && (name.equals("dotProduct") || name.equals("cosine") || name.equals("squareDistance"))) {
      return name + "Float";
    }
    return name;
  }

  /** Adapts the scalar implementation to the signatures in dotProduct.h. */
  private static class JavaNativeFunctions {
    private static final Map<String, Method> METHODS =
        Arrays.stream(VectorUtilSupport.class.getMethods())
            .filter(TestNativeVectorUtilSupport::hasNativeSymbol)
            .collect(
                Collectors.toUnmodifiableMap(
                    TestNativeVectorUtilSupport::symbol, method -> method));
    private final List<Call> calls = new ArrayList<>();

    MethodHandle lookup(String name, FunctionDescriptor descriptor) {
      Method method = METHODS.get(name);
      assertNotNull(name, method);
      MethodType type = descriptor.toMethodType();
      try {
        if (name.equals("l2normalize")) {
          return MethodHandles.lookup()
              .findVirtual(JavaNativeFunctions.class, name, type)
              .bindTo(this);
        }
        // The C API adds the first array's element count, except for explicit search/filter bounds.
        Class<?>[] parameters = method.getParameterTypes();
        for (int i = 0; i < parameters.length; i++) {
          if (parameters[i].isArray()) {
            parameters[i] = MemorySegment.class;
          }
        }
        MethodType expected = MethodType.methodType(method.getReturnType(), parameters);
        if (!name.equals("findNextGEQ") && !name.equals("filterByScore")) {
          expected = expected.appendParameterTypes(int.class);
        }
        assertEquals(name, expected, type);
        return MethodHandles.lookup()
            .findVirtual(
                JavaNativeFunctions.class,
                "call",
                MethodType.methodType(Object.class, Method.class, Object[].class))
            .bindTo(this)
            .bindTo(method)
            .asCollector(Object[].class, type.parameterCount())
            .asType(type);
      } catch (ReflectiveOperationException e) {
        throw new LinkageError("Invalid native signature for " + name, e);
      }
    }

    // The instance methods always pass whole arrays. A slice would lose its offset in heapBase().
    private static Object array(MemorySegment segment) {
      assertEquals(0L, segment.address());
      return segment.heapBase().orElseThrow();
    }

    @SuppressWarnings("unused") // Bound by lookup.
    private Object call(Method method, Object[] args) throws Throwable {
      for (int i = 0; i < args.length; i++) {
        if (args[i] instanceof MemorySegment segment) {
          args[i] = array(segment);
        }
      }
      int count = method.getParameterCount();
      boolean hasLength = args.length > count;
      Object[] javaArgs = hasLength ? Arrays.copyOf(args, count) : args;
      calls.add(new Call(method, javaArgs));
      if (hasLength) {
        assertEquals(method.getName(), Array.getLength(args[0]), args[count]);
      }
      return invoke(method, REFERENCE, javaArgs);
    }

    @SuppressWarnings("unused") // Bound by lookup.
    private MemorySegment l2normalize(MemorySegment vector, byte throwOnZero, int length) {
      float[] values = (float[]) array(vector);
      assertTrue(throwOnZero == 0 || throwOnZero == 1);
      calls.add(new Call(METHODS.get("l2normalize"), values, throwOnZero == 1));
      assertEquals(values.length, length);
      if (REFERENCE.dotProduct(values, values) == 0f) {
        return MemorySegment.NULL;
      }
      REFERENCE.l2normalize(values, false);
      // Heap segments have address zero. Model success with a non-null pointer.
      return MemorySegment.ofAddress(1);
    }
  }
}
