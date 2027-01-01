<!--
    Licensed to the Apache Software Foundation (ASF) under one or more
    contributor license agreements.  See the NOTICE file distributed with
    this work for additional information regarding copyright ownership.
    The ASF licenses this file to You under the Apache License, Version 2.0
    the "License"); you may not use this file except in compliance with
    the License.  You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
-->

# Apache Lucene Migration Guide

## Migration from Lucene 11.x to Lucene 12.0

### HnswGraphSearcher takes a VisitedSet instead of a BitSet (GITHUB#16806)

The constructor `HnswGraphSearcher(NeighborQueue, BitSet)` is now
`HnswGraphSearcher(NeighborQueue, VisitedSet)`, and the protected field `visited` is a
`VisitedSet`. This interface has the `set`, `getAndSet` and `clear` methods of `BitSet`; create one
with `VisitedSet.create(expectedVisitedNodes, graphSize)`.

## Migration from Lucene 10.x to Lucene 11.0

### The spatial-extras module no longer depends on the s2-geometry library (GITHUB#17159)

`S2ShapeFactory#getS2CellShape` now takes `org.apache.lucene.spatial.prefix.tree.S2CellId` instead
of `com.google.common.geometry.S2CellId`. Implementations of `S2ShapeFactory` get the vertices of
the cell from `S2CellId#getVertexRaw(int)`, which returns the same coordinates as
`S2Cell#getVertexRaw(int)` of the s2-geometry library. The `io.sgr:s2-geometry-library-java`
dependency is gone: applications that use other classes of this library must declare the
dependency themselves. `S2PrefixTree` computes the same cells as before, so existing indexes
remain valid.

### Merges with several merge workers read vectors through copy() (GITHUB#16871)

With `numMergeWorkers > 1`, `Lucene104HnswScalarQuantizedVectorsFormat` now also computes the
centroid and quantizes the merged vectors on its merge workers. Each worker reads the vectors of
the merged segments through `KnnVectorValues#copy()`, so a reader that wraps vector values, such as
a `FilterCodecReader`, must implement `copy()`. Merges with one worker, the default, do not call it.

### IntervalsSource.maxExtent() is abstract (GITHUB#17084)

`IntervalsSource` has a new abstract method `maxExtent()`, the counterpart of `minExtent()`. It
returns the largest width of any interval the source can return. Disjunctions use it to combine
alternatives that always have the same width, which avoids expanding them into a cross product
when they sit under an unordered, ordered or `maxgaps` source.

Custom `IntervalsSource` subclasses must implement it. If the width of your intervals is not
bounded, or you are not sure, return `Integer.MAX_VALUE`, which is always safe. Only return a
value equal to `minExtent()` if every interval your source returns has exactly that width in
every document, including at the start and end of a field.

### IntervalsSource.pullUpDisjunctions() takes the maximum number of gaps (GITHUB#17148)

`IntervalsSource.pullUpDisjunctions()` has been replaced by the abstract method
`pullUpDisjunctions(int maxGaps)`. The argument is the maximum number of gaps accepted in an
interval of the source, or `Integer.MAX_VALUE` if there is no limit. `Intervals.maxgaps()` now
pushes the limit directly into minimizing ordered and unordered sources, rather than
filtering the minimal ones afterwards, so a minimal interval that has too many gaps can no longer
hide a wider interval that has too few. Queries that wrap ordered or unordered intervals in
`maxgaps` can therefore return correct matches that they used to miss.

Custom `IntervalsSource` subclasses must implement the new method in place of the old one:

- A source that has no disjunctions to pull up, such as a term, can ignore the argument and return
  `Collections.singleton(this)`, as before.
- A source that wraps another and returns its intervals unchanged, or only filters them, such as
  `extend` or `maxwidth`, should pass the argument on to the wrapped source and rebuild itself
  around each of the results.
- A source that combines several sources, or that looks at the extent of the intervals it wraps,
  such as `containing`, should pull them up with `Integer.MAX_VALUE`, because the gaps inside a
  sub-source count as part of its width. If it reports the gaps of a sub-source, it then pulls each
  result for that source up again with the limit, which applies the limit without expanding
  anything further.

Two other behaviours have changed. `notContainedBy` now excludes an interval that is contained by
any alternative of a disjunction in `big`. Before, if the alternatives had different widths, an
interval was only excluded if every alternative contained it. And if expanding the disjunctions of
a source would make more sources than `IndexSearcher.getMaxClauseCount()`, they are now left
grouped, which can miss matches, rather than failing with an `IllegalArgumentException`.

### Monitor's QueryTree subclasses implement collectTerms(TermCollector) (GITHUB#16997)

`QueryTree#collectTerms(TermCollector)` is now the abstract method, and
`collectTerms(BiConsumer)` is final. Subclasses, such as trees returned by a `CustomQueryHandler`,
must override `collectTerms(TermCollector)` instead; `TermCollector` extends
`BiConsumer<String, BytesRef>`, so the body usually stays the same.

### Deprecated TokenSources methods have been removed (GITHUB#16985)

The highlighter's `TokenSources` class now only has `getTokenStream(String field, Fields tvFields,
String text, Analyzer analyzer, int maxStartOffset)` and `getTermVectorTokenStreamOrNull(String
field, Fields tvFields, int maxStartOffset)`. The `getAnyTokenStream` and
`getTokenStreamWithOffsets` methods and all other `getTokenStream` overloads are removed.
Load the document's term vectors once with `reader.termVectors().get(docId)`, get the field value
from the stored fields, and pass both to `getTokenStream`. Use `-1` as `maxStartOffset` for no limit.

```java
// before
TokenStream ts = TokenSources.getAnyTokenStream(reader, docId, field, analyzer);
// after
Fields tvFields = reader.termVectors().get(docId);
String text = reader.storedFields().document(docId).get(field);
TokenStream ts = TokenSources.getTokenStream(field, tvFields, text, analyzer, -1);
```

### TruncateTokenFilter constructor replaced by static factory methods (GITHUB#16984)

The constructor `TruncateTokenFilter(TokenStream, int)` has been removed. To accomplish
the same functionality use the static factory methods `truncateAfterChars` or `truncateAfterCodePoints`.
`truncateAfterChars` keeps the old char-length behavior; `truncateAfterCodePoints` is the
Unicode-correct replacement.
The factory parameter `prefixLength` has also been removed. Replace it with `truncateAfterChars`
or `truncateAfterCodePoints` on `TruncateTokenFilterFactory`.

### UnifiedHighlighter must be created through its Builder (GITHUB#16975)

The deprecated `UnifiedHighlighter(IndexSearcher, Analyzer)` constructor, its setters and the
protected `shouldXxx` methods were removed. Use the Builder via
`UnifiedHighlighter.builder(searcher, analyzer).withXxx(...).build()` instead. Subclasses that
overrode the `shouldXxx` methods should override `getFlags(String)`.

### Explicit byte and float similarity vector search has been removed (GITHUB#16965)

The `Explicit` variants of `ByteVectorSimilarityQuery` and `FloatVectorSimilarityQuery`
have been removed. Use `Adaptive` instead. Drop `traversalSimilarity` and pass
`resultSimilarity` plus an optional `decay` (default `0.5`); the constructors are not
a drop-in rename.

### RegExp.ASCII_CASE_INSENSITIVE has been removed (GITHUB#16968)

The flag was deprecated in 10.x and already behaved the same as `RegExp.CASE_INSENSITIVE` (full
Unicode case folding). Replace it with `RegExp.CASE_INSENSITIVE`.

The flag's raw value `0x0100` is no longer accepted: calls like
`new RegExp(s, syntax_flags, 0x0100)` to `RegExp(String, int, int)` now throw an
`IllegalArgumentException` and must be changed to `new RegExp(s, syntax_flags, RegExp.CASE_INSENSITIVE)`.

### SpanishMinimalStemFilter has been removed (GITHUB#16969)

`SpanishMinimalStemFilter` and `SpanishMinimalStemFilterFactory` (SPI name `spanishMinimalStem`)
were deprecated in favor of `SpanishPluralStemFilter` and are now removed.
Use `SpanishPluralStemFilter` (SPI name `spanishPluralStem`) instead. Indexes analyzed with the old
filter may need reindexing, as the stemming results can differ.

### MatchAllDocsQuery and MatchNoDocsQuery no-args constructors (GITHUB#16962)

`MatchAllDocsQuery` and `MatchNoDocsQuery` no-args constructors visibility has been narrowed
from public to private. Use instead the singleton instances available in the `INSTANCE` field.
The direct no-args instantiation `new MatchAllDocsQuery()` has to be replaced by static field's
reference `MatchAllDocsQuery.INSTANCE` and `MatchNoDocsQuery.INSTANCE` for `new MatchNoDocsQuery()`.

### FixBrokenOffsetsFilter has been removed (GITHUB#16964)

The deprecated `FixBrokenOffsetsFilter` and its factory (SPI name `fixBrokenOffsets`) are gone.
Offsets that go backwards are rejected at index time; fix the upstream token filter or tokenizer
that produces them instead.

### MergePolicy.MergeSpecification#segString(Directory) has been removed (GITHUB#16963)

The deprecated `MergePolicy.MergeSpecification#segString(Directory)` method is gone. The `Directory`
argument was already ignored, so call `MergeSpecification#toString()` instead. Subclasses that
overrode `segString(Directory)` should override `toString()`.

### SortField#setOptimizeSortWithIndexedData has been removed (GITHUB#14399)

`SortField#setOptimizeSortWithIndexedData(false)` and `setOptimizeSortWithPoints(false)`, along with
their getters, are gone. Wrap the sort field instead: `SortField.withoutPruning(sortField)`. The
wrapper is immutable and never lets comparators skip documents using points, terms or doc values
skippers. Early termination for sorts that are a prefix of the index sort still applies. The
wrapper is for searching only: it cannot be used as an index sort, and `getIndexSorter()` throws
`UnsupportedOperationException`.

`FieldComparator#setSingleSort`, `FieldComparator#disableSkipping` and
`LeafFieldComparator#disableSkipping` were removed too. Custom comparators that relied on
`setSingleSort` can use the `Pruning` they are constructed with: a single sort field that is not
paging gets `Pruning.GREATER_THAN_OR_EQUAL_TO`, and has no top value set.

### Java 25 is the minimum required JDK (GITHUB#14229, GITHUB#15215)

Lucene 11 requires Java 25. Rebuild and run on JDK 25 or newer before upgrading
library versions.

### Security Manager support has been removed (GITHUB#14801)

All Security Manager and `java.security` related code has been removed. That machinery is
effectively dead on Java 24+. Drop any `java.security.manager` flags or policy
files that existed only for Lucene.

### JUnit5/jupiter support in the test-framework

Lucene 11 brings initial support for writing test cases
using JUnit Jupiter.

The test-framework module exports both junit4 and junit5/jupiter
modules. `LuceneTestCase` remains the parent abstract class for JUnit4 tests.
`LuceneTestCaseJupiter` is the parent class to extend from for JUnit5
support.

#### Key changes

These apply if you extend `LuceneTestCaseJupiter`. `LuceneTestCase` (JUnit4) is
unchanged.

- Methods must be annotated with `@Test`. Method prefix
`test*` is not sufficient. Methods that are named `test*` but are not tests
will cause validation errors.
- You can use parameterized tests, dynamic tests, etc. All these are supported.
- You *must not* call the static `random()` method on the parent
class, even though it is there. Add a `Random` parameter to your test methods
or callbacks - it will
be automatically injected by the test framework. See the `memory`
module tests for examples.
- Use `@BeforeEach`, `@AfterEach` and other junit5-specific callback
annotations instead of `setUp` and `tearDown` methods.
- Static utility methods have been pulled up to a parent class
called `LuceneTestCaseParent` but you should reference them either
without an explicit type or via the type of the parent class
for your test framework. The parent class may be removed in the future.

### TermGroupFacetCollector and GroupFacetCollector removed (GITHUB#16292, GITHUB#16779)

`TermGroupFacetCollector` and its base class `GroupFacetCollector` have been removed.
Use `TermGroupFacetCollectorManager` with `IndexSearcher#search(Query, CollectorManager)`
instead. `size`, `minCount`, and `orderByCount` are now constructor arguments; merging
happens in `reduce()`.

`GroupedFacetResult` and `FacetEntry` are now top-level types in
`org.apache.lucene.search.grouping`. `FacetEntry` is nested in `GroupedFacetResult`
(`GroupedFacetResult.FacetEntry`).

Before:

```java
TermGroupFacetCollector collector =
    TermGroupFacetCollector.createTermGroupFacetCollector(
        groupField, facetField, facetFieldMultivalued, facetPrefix, initialSize);
searcher.search(query, collector);
TermGroupFacetCollector.GroupedFacetResult result =
    collector.mergeSegmentResults(offset + limit, minCount, orderByCount);
List<TermGroupFacetCollector.FacetEntry> entries = result.getFacetEntries(offset, limit);
```

After:

```java
TermGroupFacetCollectorManager manager =
    new TermGroupFacetCollectorManager(
        groupField,
        facetField,
        facetFieldMultivalued,
        facetPrefix,
        offset + limit,
        minCount,
        orderByCount);
GroupedFacetResult result = searcher.search(query, manager);
List<GroupedFacetResult.FacetEntry> entries = result.getFacetEntries(offset, limit);
```

### VectorValueSource and MultiValueSource have been removed (GITHUB#16814)

`VectorValueSource` and its base class `MultiValueSource` have been removed without a replacement

### `supportsConcurrency` constructors have been removed (GITHUB#16833)

The `TopFieldCollectorManager` and `TopScoreDocCollectorManager` constructors that
took a `boolean supportsConcurrency` argument have been removed. The flag has been
a no-op since Lucene 10.1. Drop the last argument.

```java
// Before
new TopScoreDocCollectorManager(numHits, after, totalHitsThreshold, true);
new TopFieldCollectorManager(sort, numHits, after, totalHitsThreshold, false);

// After
new TopScoreDocCollectorManager(numHits, after, totalHitsThreshold);
new TopFieldCollectorManager(sort, numHits, after, totalHitsThreshold);
```

### Directory#copyFrom is now abstract (GITHUB#16530)

`Directory#copyFrom` no longer has a default implementation, so classes that extend
`Directory` directly must now implement it. Subclasses of `BaseDirectory` inherit the
standard implementation, which routes the copy through `createOutput`; it is also
available to subclasses as the protected final helper `Directory#copyThroughCreateOutput`.

`FilterDirectory#copyFrom` no longer delegates to the wrapped directory's `copyFrom`.
It instead routes through `createOutput`, so filter directories that override
`createOutput` for per-file bookkeeping now see copied files as well. Filter directories
that relied on the wrapped directory's optimized copy should override `copyFrom` and
delegate explicitly, as `HardlinkCopyDirectoryWrapper` does.

### Relaxed Index Upgrade Policy (GITHUB#13797, GITHUB#16741)

Starting with Lucene 11.0.0, the index upgrade policy has been relaxed to allow safe upgrades across multiple major version numbers without reindexing when no format breaks occur.

#### Key Changes

- `Version.MIN_SUPPORTED_MAJOR` is now manually maintained instead of auto-computed as `LATEST.major-1`
- Set to 9 for Lucene 11.0.0, so indexes created with Lucene 9.x remain fully supported (open and write)
- Will only be bumped when actual incompatible format changes are introduced
- The distinction between write and read-only compatibility is removed: all the built-in codecs provide full support

#### Upgrade Scenarios

##### Scenario 1: No format breaks (wider upgrade span)

- Index created with Lucene 9.x can be opened directly in Lucene 10.x, 11.x, 12.x, 13.x, 14.x (as long as MIN_SUPPORTED_MAJOR stays ≤ 9)
- Simply open the index with the new version; segments will be upgraded gradually through normal merging
- Optional: Call `forceMerge()` or use `UpgradeIndexMergePolicy` to upgrade segment formats immediately
- **Important**: You still only get one upgrade per index lifetime. Once MIN_SUPPORTED_MAJOR is bumped above 9, the index becomes unopenable and must be reindexed.

##### Scenario 2: Format breaks occur

- If a major version introduces incompatible format changes, `MIN_SUPPORTED_MAJOR` will be bumped
- Indexes created before the new minimum will throw `IndexFormatTooOldException`
- Full reindexing is required for such indexes

##### Scenario 3: After using your upgrade

- Index created with Lucene 9.x, successfully opened with Lucene 14.x
- The index's creation version is still 9 (this never changes)
- When Lucene 15+ bumps MIN_SUPPORTED_MAJOR above 9, this index becomes unopenable
- Must reindex to continue using newer Lucene versions

#### Upgrade Example

```java
// Opening an index created with Lucene 9.x or 10.x in Lucene 11.x+
try (Directory dir = FSDirectory.open(indexPath)) {
    try (DirectoryReader reader = DirectoryReader.open(dir)) {
        // Index can be read normally
    }
    // Optional: Upgrade segment formats
    try (IndexWriter writer = new IndexWriter(dir, config)) {
        writer.forceMerge(1); // Rewrites all segments to latest format
    }
}
```

#### Error Handling

Enhanced error messages will clearly indicate:

- Whether the index creation version is below `MIN_SUPPORTED_MAJOR` (reindex required)
- Whether segments are too old to read directly (sequential upgrade required)

### TieredMergePolicy#setMaxMergeAtOnce removed

This parameter has no replacement, TieredMergePolicy no longer bounds the
number of segments that may be merged together.

### Snowball dependency upgrade (GITHUB#15505)

Lucene 11 upgrades the bundled Snowball stemmers
([GITHUB#15505](https://github.com/apache/lucene/pull/15505)). Several
algorithms emit different stems than Lucene 10 (English, French, German,
Dutch, and others). Existing indexes that used Snowball stemming should
be reindexed so search-time analysis matches indexed tokens.

#### Dutch stemmer

Snowball replaced the "Dutch" stemmer with the "Kraaij-Pohlmann" stemmer
(previously called dutch-kp). Lucene now ships two Dutch stemmers:

- `DutchStemmer`, which is now the Kraaij-Pohlmann stemmer.
  `DutchAnalyzer` and `language="Dutch"` use this.
- `Dutch_porterStemmer`, which is the Dutch stemmer from Lucene 10 and
  earlier.

A pre-Lucene-11 index that used `DutchStemmer` can still be opened, but
search will not match until you reindex, or switch the query analyzer to
`Dutch_porterStemmer` / `language="Dutch_porter"` to keep the old stems.

#### New stemmers

- `PolishStemmer`, plus `PolishSnowballAnalyzer` in the stempel module
  (an alternative to the Stempel-based `PolishAnalyzer`).
- `EsperantoStemmer`

Select them with `SnowballFilter` / `SnowballPorterFilterFactory` using
`language="Polish"` or `language="Esperanto"`.

### Query caching is now disabled by default

Query caching is now disabled by default. To enable caching back, do something
like below in a static initialization block:

```java
int maxCachedQueries = 1_000;
long maxRamBytesUsed = 50 * 1024 * 1024; // 50MB
IndexSearcher.setDefaultQueryCache(new LRUQueryCache(maxCachedQueries, maxRamBytesUsed));
```

### Filtered HNSW search default threshold (GITHUB#14160)

Filter-optimized HNSW search now runs when 60% or fewer vectors pass the
pre-filter (`KnnSearchStrategy.DEFAULT_FILTERED_SEARCH_THRESHOLD`). Recall and
latency for filtered kNN can change with no API change. To pick a different
cutoff, pass `new KnnSearchStrategy.Hnsw(threshold)` to the vector query
constructor (`0` never uses the filtered path, `100` always does).

### Expressions compiler no longer depends on ASM (GITHUB#14597)

The expressions module compiles with the JDK Classfile API instead of ASM.
Do not rely on Lucene to put ASM on the classpath.

### Possibility to optimize `readGroupVInt()` in `DataInput` subclasses removed (GITHUB#15116)

Any subclass of `DataInput` that has implemented `readGroupVInt()` needs to remove that implementation.

Instead make sure that subclasses of `IndexInput` implement `RandomAccessInput`.
Pure `DataInput` subclasses cannot be optimized anymore as they cannot offer random access and seeking.

### SortField.setMissingValue() has been removed

Missing values should be configured in SortField constructor methods, as they are now final.
`SortedNumericSortField` and `SortedSetSortField` take the missing value after a
selector argument, not in the same position as `SortField`.

```java
// Before
SortField sf = new SortField("price", SortField.Type.LONG);
sf.setMissingValue(0L);

// After
SortField sf = new SortField("price", SortField.Type.LONG, false, 0L);

// SortedNumericSortField
new SortedNumericSortField(
    "price", SortField.Type.LONG, false, SortedNumericSelector.Type.MIN, 0L);
// SortedSetSortField
new SortedSetSortField(
    "category", false, SortedSetSelector.Type.MIN, SortField.STRING_LAST);
```

### MatchAllDocs and MatchNoDocs are singletons

MatchAllDocs and MatchNoDocs queries should use the INSTANCE final field instead of creating
new objects. The constructors will be removed in the future.

```java
Query all = MatchAllDocsQuery.INSTANCE; // not new MatchAllDocsQuery()
Query none = MatchNoDocsQuery.INSTANCE; // not new MatchNoDocsQuery()
```

### APIs for configuring compound file creation thresholds have been updated and moved

APIs for configuring compound file creation thresholds were part of merge policies before.
They are now part of `CompoundFormat`. Previously, the compound file creation depended upon the size of the merged
segment with respect to the total index size (determined by `CFSRatio` which was 10% by default). Lucene now uses fixed
thresholds to decide whether a merged segment should be written as a compound file, the default thresholds are:

- **64 MB** for size-based merge policies (e.g., `TieredMergePolicy`)
- **65,536 documents** for document-count based merge policies (e.g., `LogDocMergePolicy`)

These thresholds could be changed using `setCfsThresholdByteSize` and `setCfsThresholdDocSize` respectively.

#### Migration

If your code previously configured `getNoCFSRatio`, `getMaxCFSSegmentSizeMB`, `setMaxCFSSegmentSizeMB` and `setNoCFSRatio`
on merge policies, you should change it as follows:

##### Before

```java
TieredMergePolicy mp = new TieredMergePolicy();
mp.setNoCFSRatio(0.0);
mp.setMaxCFSSegmentSizeMB(512);
IndexWriterConfig iwc = new IndexWriterConfig(analyzer);
iwc.setMergePolicy(mp);
mp.getNoCFSRatio();
mp.getMaxCFSSegmentSizeMB();
```

##### After

```java
IndexWriterConfig iwc = new IndexWriterConfig(analyzer);
CompoundFormat cfs = iwc.getCodec().compoundFormat();
cfs.setShouldUseCompoundFile(false);
cfs.setMaxCFSSegmentSizeMB(512);
cfs.getShouldUseCompoundFile();
cfs.getMaxCFSSegmentSizeMB();
```

### Implicit determinization removed from RegexpQuery and WildcardQuery

Previously, RegexpQuery and WildcardQuery would use DFA execution by default, even if it might be inefficient.

RegexpQuery will now only [determinize as-needed](https://swtch.com/~rsc/regexp/regexp1.html). This might be
faster or slower depending upon your queries.

If you'd like to force the previous behavior, use `determinize()` and `AutomatonQuery`:

```java
String re = "a(b+|c+)d";
Automaton dfa = Operations.determinize(new RegExp(re).toAutomaton(), 10000);
Query query = new AutomatonQuery(new Term("myfield", re), dfa);
```

Similarly for WildcardQuery, the `determinizeWorkLimit` parameter has been removed from `WildcardQuery` constructors and from
`WildcardQuery.toAutomaton`. `QueryParserBase.setDeterminizeWorkLimit` and `getDeterminizeWorkLimit`
have also been removed.

To force the previous behavior, use:

```java
String pattern = "foo*bar";
Automaton dfa = Operations.determinize(WildcardQuery.toAutomaton(new Term("myfield", pattern)), 10000);
Query query = new AutomatonQuery(new Term("myfield", pattern), dfa);
```

### Implicit determinization removed from SimplePatternTokenizer and SimplePatternSplitTokenizer (GITHUB#16999)

`SimplePatternTokenizer` and `SimplePatternSplitTokenizer` now accept non-deterministic automata, and
only determinize as-needed while matching. The `(AttributeFactory, String, int determinizeWorkLimit)`
constructors have been removed; use `(AttributeFactory, new RegExp(regexp).toAutomaton())` instead.
The `determinizeWorkLimit` argument of `SimplePatternTokenizerFactory` and
`SimplePatternSplitTokenizerFactory` has also been removed.

If you'd like to force the previous behavior, determinize the automaton yourself and pass it to the
tokenizer:

```java
String re = "ab|ac";
Automaton dfa = Operations.determinize(new RegExp(re).toAutomaton(), 10000);
Tokenizer tokenizer = new SimplePatternTokenizer(dfa);
```

### `QueryVisitor.consumeTermsMatching` takes `Supplier<ByteRunnable>`

Because automata may now be a DFA or an NFA, `consumeTermsMatching` takes
`Supplier<ByteRunnable>` instead of `ByteRunAutomaton`. `ByteRunAutomaton` still
implements `ByteRunnable`. `QueryVisitor` implementers must update the override.

```java
// Before
@Override
public void consumeTermsMatching(Query query, String field, ByteRunAutomaton automaton) {
    // ...
}

// After
@Override
public void consumeTermsMatching(Query query, String field, Supplier<ByteRunnable> automaton) {
    ByteRunnable runnable = automaton.get();
    // ...
}
```

### CollectionStatistics and TermStatistics have been renamed to FieldStats and TermStats (GITHUB#15929)

Corresponding methods and parameters have been renamed accordingly:
`IndexSearcher.collectionStatistics` is now `fieldStats`,
`IndexSearcher.termStatistics` is now `termStats`.

```java
// Before (IndexSearcher)
@Override
public CollectionStatistics collectionStatistics(String field) throws IOException { ... }

@Override
public TermStatistics termStatistics(Term term, int docFreq, long totalTermFreq) throws IOException { ... }

// Before (Similarity)
public SimScorer scorer(float boost, CollectionStatistics collectionStats, TermStatistics... termStats) { ... }

// After (IndexSearcher)
@Override
public FieldStats fieldStats(String field) throws IOException { ... }

@Override
public TermStats termStats(Term term, int docFreq, long totalTermFreq) throws IOException { ... }

// After (Similarity)
public SimScorer scorer(float boost, FieldStats fieldStats, TermStats... termStats) { ... }
```

### RegExp optional complement syntax has been removed (GITHUB#15750)

The `~` complement syntax (`RegExp.DEPRECATED_COMPLEMENT` int flag and
`RegExp.Kind.REGEXP_DEPRECATED_COMPLEMENT` enum value) was deprecated in Lucene
10 and removed in 11. `RegExp.ALL` no longer includes that flag. Prefer
complement bracket expressions (`[^...]`) instead; for example, `[^fo]` matches
any character that is not an `f` or `o`.

### `PriorityQueue` now takes a `LessThan` (GITHUB#14873)

The one-arg constructor and overridable `lessThan` method were removed
([GITHUB#14871](https://github.com/apache/lucene/pull/14871),
[GITHUB#14873](https://github.com/apache/lucene/pull/14873)). Callers that do
not need a named subclass should use `PriorityQueue.usingLessThan` or
`usingComparator`. Named subclasses that still need heap access pass
`LessThan` into `super`.

```java
// Before
PriorityQueue<ScoreDoc> pq = new PriorityQueue<ScoreDoc>(numHits) {
    @Override
    protected boolean lessThan(ScoreDoc a, ScoreDoc b) {
        return a.score < b.score;
    }
};

// After: no subclass needed
PriorityQueue<ScoreDoc> pq = PriorityQueue.usingLessThan(numHits, (a, b) -> a.score < b.score);

// After: named subclass that still needs heap access
class HitQueue extends PriorityQueue<ScoreDoc> {
    HitQueue(int size) {
        super(size, (a, b) -> a.score < b.score);
    }
}
```

### `PriorityQueue.remove` has been removed (GITHUB#15493)

`remove` did a linear identity scan, not `equals`
([GITHUB#15309](https://github.com/apache/lucene/issues/15309),
[GITHUB#15493](https://github.com/apache/lucene/pull/15493)). Implement it on a
subclass if you still need it (`getHeapArray`, `size`, `upHeap`, and `downHeap`
stay protected).

### `CollectionUtil.newHashMap` / `newHashSet` have been removed (GITHUB#15517)

Use `HashMap.newHashMap` / `HashSet.newHashSet`.

```java
// Before
Map<String, Integer> map = CollectionUtil.newHashMap(expectedSize);
Set<String> set = CollectionUtil.newHashSet(expectedSize);

// After
Map<String, Integer> map = HashMap.newHashMap(expectedSize);
Set<String> set = HashSet.newHashSet(expectedSize);
```

### Two-arg `Operations.concatenate` / `union` have been removed (GITHUB#15762)

`Operations.concatenate(Automaton, Automaton)` and
`Operations.union(Automaton, Automaton)` were removed (deprecated in 10.2,
[GITHUB#14209](https://github.com/apache/lucene/pull/14209)). Use the
`List` / `Collection` overloads.

```java
// Before
Automaton u = Operations.union(a, b);
Automaton c = Operations.concatenate(a, b);

// After
Automaton u = Operations.union(List.of(a, b));
Automaton c = Operations.concatenate(List.of(a, b));
```

### `Operations.complement()` and `minus()` are deprecated (GITHUB#15763, GITHUB#15755)

These methods are slow and will be removed in Lucene 12. Prefer other automaton
operations in production. For tests, `minus` is available as
`AutomatonTestUtil.minus()`.

### Cheap reader getters no longer throw `IOException` (GITHUB#16057)

[GITHUB#16052](https://github.com/apache/lucene/issues/16052) /
[GITHUB#16057](https://github.com/apache/lucene/pull/16057) /
[GITHUB#16059](https://github.com/apache/lucene/pull/16059) /
[GITHUB#16060](https://github.com/apache/lucene/pull/16060): `LeafReader.terms`
/ `getPointValues` / `getDocValuesSkipper`, `Fields.terms`,
`Terms.getSumTotalTermFreq` / `getSumDocFreq` / `getDocCount`, and
`PointValues` min/max/dimension getters no longer throw. Overrides must drop
`throws IOException`. Remaining I/O inside those getters should be wrapped as
`UncheckedIOException`.

```java
// Before
@Override
public Terms terms(String field) throws IOException {
    return in.terms(field);
}

// After
@Override
public Terms terms(String field) {
    return in.terms(field);
}
```

### `LRUQueryCache` changes (GITHUB#15558, GITHUB#17056, GITHUB#17173, GITHUB#17187)

[GITHUB#15558](https://github.com/apache/lucene/pull/15558)
([GITHUB#14222](https://github.com/apache/lucene/issues/14222)) splits the
query cache into partitions to reduce lock contention. `clearCoreCacheKey` now
takes `IndexReader.CacheKey` instead of `Object`:

```java
cache.clearCoreCacheKey(reader.getCoreCacheHelper().getKey());
```

The constructor that takes `leavesToCache` and `skipCacheFactor` has been removed.
Use `LRUQueryCache.Config` instead
([GITHUB#17187](https://github.com/apache/lucene/pull/17187)):

```java
LRUQueryCache cache =
    new LRUQueryCache(
        LRUQueryCache.Config.builder(maxRamBytesUsed)
            .maxSize(maxSize)
            .leavesToCache(leavesToCache)
            .skipCacheFactor(skipCacheFactor)
            .build());
```

`maxSize` is optional in the builder and is not limited by default, so the cache
is bounded by `maxRamBytesUsed` alone. It now counts cache entries, one per
segment-query pair, rather than queries, so a value tuned for 10.x caches fewer
queries than before.

`maxSize` and `maxRamBytesUsed` must be positive
([GITHUB#17056](https://github.com/apache/lucene/pull/17056),
[GITHUB#17187](https://github.com/apache/lucene/pull/17187)). To turn caching
off, call `IndexSearcher#setQueryCache(null)` instead. When you set
`numberOfPartitions` yourself, it must be a power of two and no greater than
`maxSize` if you set it.

`clearCoreCacheKey` and `clearQuery` no longer remove entries right away. They
queue them, and the entries are removed when `cleanUp()` runs, or on a schedule
if you set `Config.Builder#cacheCleanUpParameters` with an executor.

The stats callbacks fire as often as in 10.x. `onQueryCache` and
`onQueryEviction` fire once per distinct query, and `onDocIdSetCache` and
`onDocIdSetEviction` fire once per `(segment, query)` entry. Clearing a segment
now fires `onDocIdSetEviction` once per entry instead of once per segment, and
the reported byte counts differ slightly from 10.x.

All of a query's entries live in one partition, so by default the query and its
entries can use at most 20% of its RAM ([GITHUB#17173](https://github.com/apache/lucene/pull/17173)).
Entries past that aren't cached. Change it with
`Config.Builder#maxRamFractionPerQuery`.

`get` and `putIfAbsent` are now public and final, since the cache relies on them for its
accounting. To customize caching, override `tryPopulateCache` or `cacheImpl`. To observe it, use
the `on*` callbacks.

### `checkIntegrity` now takes `MergePolicy.OneMerge` (GITHUB#16281)

Codec `checkIntegrity()` on `DocValuesProducer`, `FieldsProducer`,
`KnnVectorsReader` / `FlatVectorsReader`, `StoredFieldsReader`,
`PostingsReaderBase`, and `PointsReader` is now
`checkIntegrity(MergePolicy.OneMerge)` so checksums can abort with the merge.
Pass `null` when there is no merge. `LeafReader.checkIntegrity()` is still
no-arg.

```java
// During a merge, pass the merge so checksums can abort
producer.checkIntegrity(oneMerge);

// Outside a merge
producer.checkIntegrity(null);

// LeafReader is unchanged
leafReader.checkIntegrity();
```

### `PerFieldKnnVectorsFormat.FieldsReader` is hidden (GITHUB#15187)

`FieldsReader` is no longer a public type. Use
`KnnVectorsReader.unwrapReaderForField(String)` (default: `return this`)
instead of `instanceof FieldsReader` + `getFieldReader`.

```java
// Before
if (reader instanceof PerFieldKnnVectorsFormat.FieldsReader perField) {
    reader = perField.getFieldReader(field);
}

// After
reader = reader.unwrapReaderForField(field);
```

### `ScorerSupplier.cost()` throws `IOException` (GITHUB#16518)

Overrides that wrap another supplier must declare `throws IOException`.

### `ScorerSupplier.setTopLevelScoringClause` no longer throws (GITHUB#14291)

Drop `throws IOException` from overrides.

```java
@Override
public long cost() throws IOException {
    return in.cost();
}

@Override
public void setTopLevelScoringClause() {
    in.setTopLevelScoringClause();
}
```

### `IndexInput.prefetch` returns `boolean` (GITHUB#15627)

[GITHUB#15627](https://github.com/apache/lucene/pull/15627)
([GITHUB#15515](https://github.com/apache/lucene/issues/15515)):
`IndexInput.prefetch` / `RandomAccessInput.prefetch` return `true` when
something was actually prefetched (callers can defer the read). The default
implementation returns `false` (no-op). Overrides must return that flag.

```java
if (in.prefetch(offset, length)) {
    // the implementation actually prefetched; the read can be deferred
}
```

### `CheckedIntConsumer` renamed to `IOIntConsumer` (GITHUB#14973)

`org.apache.lucene.search.CheckedIntConsumer` is now
`org.apache.lucene.util.IOIntConsumer`.

```java
// Before
import org.apache.lucene.search.CheckedIntConsumer;
CheckedIntConsumer consumer = doc -> { ... };

// After
import org.apache.lucene.util.IOIntConsumer;
IOIntConsumer consumer = doc -> { ... };
```

### IEEE FLOAT16 vector APIs (GITHUB#16383)

Custom `LeafReader` / knn codec authors must implement the new `FLOAT16` APIs.
Typical application code is unaffected unless it switches on `VectorEncoding`.

`LeafReader.getFloat16VectorValues` is abstract (`FilterLeafReader` already
delegates). `KnnVectorsReader` / `FlatVectorsReader` /
`FlatVectorsScorer` gained `getFloat16VectorValues`, `search(short[])`, and
`getRandomVectorScorer(..., short[])`. Custom readers and exhaustive
`VectorEncoding` switches need a `FLOAT16` arm.

```java
switch (fieldInfo.getVectorEncoding()) {
    case BYTE -> reader.getByteVectorValues(field);
    case FLOAT32 -> reader.getFloatVectorValues(field);
    case FLOAT16 -> reader.getFloat16VectorValues(field);
}
```

### `DictionaryCompoundWordTokenFilter` deprecated constructor removed (GITHUB#14356)

The deprecated constructor that took both `onlyLongestMatch` and
`onlyLongestMatchIgnoreSubwords` has been removed. Lucene 10 already added the
replacement that takes only `onlyLongestMatchIgnoreSubwords`
([GITHUB#14278](https://github.com/apache/lucene/pull/14278),
[GITHUB#14311](https://github.com/apache/lucene/pull/14311)). Remaining
constructors are `(TokenStream, CharArraySet)` and
`(TokenStream, CharArraySet, minWordSize, minSubwordSize, maxSubwordSize,
onlyLongestMatchIgnoreSubwords)`.

```java
// Before (deprecated in 10.x)
new DictionaryCompoundWordTokenFilter(
    input, dictionary, minWordSize, minSubwordSize, maxSubwordSize,
    onlyLongestMatch, onlyLongestMatchIgnoreSubwords);

// After
new DictionaryCompoundWordTokenFilter(
    input, dictionary, minWordSize, minSubwordSize, maxSubwordSize,
    onlyLongestMatchIgnoreSubwords);
```

### `DocIdSet` API changes (GITHUB#14284, GITHUB#14288, GITHUB#14290, GITHUB#14297)

`DocIdSet.iterator()` no longer throws `IOException`. The unused
`DocIdSet.all()` factory was removed. `DocIdSet.bits()` and
`BitDocIdSet.bits()` were removed: wrapping a `BitSet` just to unwrap it was
redundant.

```java
// Before
@Override
public DocIdSetIterator iterator() throws IOException {
    return in.iterator();
}

BitSet bits = new BitDocIdSet(bitSet).bits();

// After
@Override
public DocIdSetIterator iterator() {
    return in.iterator();
}

BitSet bits = bitSet; // keep the BitSet you already have
// or, if you have a DocIdSetIterator and need a BitSet:
BitSet fromIterator = BitSet.of(iterator, maxDoc);
```

If you used `DocIdSet.all(maxDoc)`, iterate with `DocIdSetIterator.all(maxDoc)`
instead.

### `HnswConcurrentMergeBuilder` dropped `maxConn` (GITHUB#14097)

The constructor no longer takes `M` / `maxConn`; `OnHeapHnswGraph` already
has it.

```java
// Before
new HnswConcurrentMergeBuilder(
    taskExecutor, numWorkers, scorerSupplier, maxConn, beamWidth, hnsw, initializedNodes);

// After
new HnswConcurrentMergeBuilder(
    taskExecutor, numWorkers, scorerSupplier, beamWidth, hnsw, initializedNodes);
```

### `TopGroups.merge` now takes a `List` (GITHUB#15897)

```java
// Before
TopGroups<BytesRef> merged =
    TopGroups.merge(shardGroups, groupSort, docSort, docOffset, docTopN, scoreMergeMode);

// After (shardGroups is a TopGroups[])
TopGroups<BytesRef> merged =
    TopGroups.merge(Arrays.asList(shardGroups), groupSort, docSort, docOffset, docTopN, scoreMergeMode);
```

If you already have a `List`, pass it directly.

### `TopFieldCollectorManager.getCollectors()` has been removed (GITHUB#15605)

Internal collector tracking was removed. There is no replacement.
`IndexSearcher.search(query, manager)` is unchanged. Only code that called
`getCollectors()` needs to change.

### `long[]` GroupVInt APIs moved to backward-codecs (GITHUB#15113)

`int[]` group-varint encoding stays in core (`DataOutput.writeGroupVInts`,
`org.apache.lucene.util.GroupVIntUtil`). The legacy `long[]` APIs were removed
from core and now live in `org.apache.lucene.backward_codecs.store.GroupVIntUtil`.

```java
// Before (core)
org.apache.lucene.util.GroupVIntUtil.readGroupVInts(in, longDst, limit);

// After (backward-codecs only)
org.apache.lucene.backward_codecs.store.GroupVIntUtil.readGroupVInts(in, longDst, limit);
```

### Deprecated CheckIndex parameters have been removed (GITHUB#11023)

The `-fast` and `-slow` CLI flags have been removed. Use `-level` (`1`-`3`;
default `1`). Old `-fast` is the default (`1`); old `-slow` is `-level 3`.

### `IndexSearcher.search()` requires a `CollectorManager` (GITHUB#16085)

The search methods that accepted `Collector` have been removed. Collectors must be rewritten to be thread safe and provided by a wrapping `CollectorManager.newCollector()`. The manager will generally need to merge results from multiple Collectors in its `reduce()` method.

### BinaryDocValues#binaryValues has been removed (GITHUB#16286)

`BinaryDocValues#binaryValues`, added in 10.6.0 and deprecated in 10.6.2, has been removed. Read
values one by one with `advanceExact(doc)` and `binaryValue()` instead, and copy a value with
`BytesRef.deepCopyOf` if it must outlive the next call.

## Migration from Lucene 10.5 to Lucene 10.6

### Thai analysis: output of `ThaiAnalyzer`, its default stopwords and `ThaiTokenizer` changed

Lucene 10.6 improves Thai analysis (GITHUB#16717, GITHUB#16718, GITHUB#16720, GITHUB#16722,
GITHUB#16727). Most of it is additive: `ThaiCharFilter`, `ThaiNormalizationFilter`,
`ThaiRepeatFilter` (SPI names `thai`, `thaiNormalization`, `thaiRepeat`), a user dictionary and a
configurable buffer size for `ThaiTokenizer`. Three existing defaults also produce different terms
than in 10.5 for some input. An index built with 10.5 may therefore stop matching queries analyzed
with 10.6 until it is reindexed.

- `ThaiAnalyzer` applies `ThaiCharFilter` to the input and runs `ThaiNormalizationFilter` and
  `ThaiRepeatFilter` between `DecimalDigitFilter` and the stop filter. `normalize()` applies the
  char filter and `ThaiNormalizationFilter` too. Text with decomposed Sara Am (`น` + `ํ` + `้` + `า`),
  doubled Sara E (`เเ`), repeated or misordered vowel and tone marks, zero-width characters, or the
  repetition mark `ๆ` is analyzed differently.
- `ThaiAnalyzer.getDefaultStopSet()` returns a different list: 87 entries instead of 115. 30 words
  that are common content words (for example `ผล`, `เปิด`, `ส่ง`, `ทาง`) were removed and `ทำให้` and
  `สำหรับ` were added. Words that used to be dropped from the index are now indexed.
- `ThaiTokenizer` treats whitespace as a safe place to cut when its 1024-character buffer fills,
  in addition to line and paragraph separators. Only text with no sentence break for 1024 or more
  characters is affected: a word that used to be split at the end of the buffer is no longer split,
  and the cut points for the following text can move.

Example (10.5 behavior built by hand, compared with `new ThaiAnalyzer()` from 10.6):

| Input | 10.5 | 10.6 |
|---|---|---|
| `น` `ํ` `้` `า` + `ตาลทราย` | `นํ้าตาลทราย` | `น้ำตาล`, `ทราย` |
| `เเมวนอนหลับ` | `เเมวน`, `อ`, `น`, `หลับ` | `แมว`, `นอน`, `หลับ` |
| `ผลไม้และการเปิดตัวสินค้า` | `ผลไม้`, `ตัว`, `สินค้า` | `ผลไม้`, `เปิด`, `ตัว`, `สินค้า` |
| `สวัสดีๆ` | `สวัสดี`, `ๆ` | `สวัสดี`, `สวัสดี` |

To keep the 10.5 output (for example to search an existing index without reindexing), build the
analyzer from the previous components. `legacyStopSet` is the `stopwords.txt` shipped with 10.5:

```java
Analyzer legacyThai =
    new StopwordAnalyzerBase(legacyStopSet) {
      @Override
      protected TokenStreamComponents createComponents(String fieldName) {
        Tokenizer source = new ThaiTokenizer();
        TokenStream result = new LowerCaseFilter(source);
        result = new DecimalDigitFilter(result);
        result = new StopFilter(result, stopwords);
        return new TokenStreamComponents(source, result);
      }

      @Override
      protected TokenStream normalize(String fieldName, TokenStream in) {
        return new DecimalDigitFilter(new LowerCaseFilter(in));
      }
    };
```

To restore the 10.5 buffer cut points as well, subclass `ThaiTokenizer` and override `isSafeEnd(char)`
so that it only accepts U+000A, U+000D, U+0085, U+2028 and U+2029.

## Migration from Lucene 10.4 to Lucene 10.5

### `[Byte|Float]VectorSimilarityQuery` now performs adaptive HNSW graph traversal

GITHUB#12679 added `[Byte|Float]VectorSimilarityQuery` to perform similarity-based vector searches, which match all
(approximate) vectors above a similarity score to the query vector (specified by `resultSimilarity`). For Euclidean
distance, this can be visualized as matching all vectors within a radius of the query vector.

This query traversed and collected results from existing HNSW graphs. In Lucene 10.4, graph traversal was controlled by
an explicit parameter (specified by `traversalSimilarity`), where all nodes scoring above this value were traversed, and
all traversed nodes scoring above `resultSimilarity` were collected as results. To protect against adversarial cases of
the entry node being far away from the query vector, traversal continued as long as better scoring nodes were available.
Picking the right value for traversal could be a challenge, and search was susceptible to being stuck in a local maxima,
terminating before reaching the vicinity of the query vector.

GITHUB#15784: With Lucene 10.5, graph traversal is now adaptive: starts with a high buffer, which decays towards scores
of nodes traversed but not collected, with a provided factor. The decay factor should lie in `[0, 1]`; with higher
values producing better recall using more graph exploration. This gives a better recall v/s latency tradeoff than before
in most cases, while still providing a knob for advanced users to tune quality and performance if needed (using the
`decay` factor).

For Lucene 10.4 behavior, use `[Byte|Float]VectorSimilarityQuery.Explicit` (deprecated, and will be removed in a future
release). For Lucene 10.5 behavior, use `[Byte|Float]VectorSimilarityQuery.Adaptive`.

## Migration from Lucene 9.x to Lucene 10.0

### DataInput#readVLong() may now read negative vlongs

LUCENE-10376 started allowing `DataInput#readVLong()` to read negative vlongs.
In particular, this feature is used by the `DataInput#readZLong()` method. A
practical implication is that `DataInput#readVLong()` may now read up to 10
bytes, while it would never read more than 9 bytes in Lucene 9.x.

### Changes to DataInput.readGroupVInt and readGroupVInts methods

As part of GITHUB#13820, GITHUB#13825, GITHUB#13830, this issue corrects DataInput.readGroupVInts
to be public and not-final, allowing subclasses to override it. This change also removes the protected
DataInput.readGroupVInt method: subclasses should delegate or reimplement it entirely.

### Scoring and ranking across major versions

Lucene does not guarantee identical scoring or document ranking behavior across
major version upgrades. Changes may occur due to improvements or modifications
in Similarity implementations, query execution, or related internals.

Applications that require stable ranking behavior across upgrades should
explicitly configure the Similarity used for indexing and searching rather than
relying on defaults. Reviewing `CHANGES.txt` for intervening major versions is
recommended when upgrading.

### OpenNLP dependency upgrade

[Apache OpenNLP](https://opennlp.apache.org) 2.x opens the door to accessing various models via the ONNX runtime. To migrate you will need to update any deprecated OpenNLP methods that you may be using.

### Snowball dependency upgrade

Snowball has folded the "German2" stemmer into their "German" stemmer, so there's no "German2" anymore. For Lucene APIs (TokenFilter, TokenFilterFactory) that accept String, "German2" will be mapped to "German" to avoid breaking users. If you were previously creating German2Stemmer instances, you'll need to change your code to create GermanStemmer instances instead. For more information see <https://snowballstem.org/algorithms/german2/stemmer.html>

### Romanian analysis

RomanianAnalyzer now works with Romanian in its modern unicode form, and normalizes cedilla forms to forms with commas. Both forms are still in use in "the wild": you should reindex Romanian documents.

### IndexWriter requires a parent document field in order to use index sorting with document blocks (GITHUB#12829)

For indices newly created as of 10.0.0 onwards, IndexWriter preserves document blocks indexed via
IndexWriter#addDocuments or IndexWriter#updateDocuments when index sorting is configured. Document blocks are maintained
alongside their parent documents during sort and merge. The internally used parent field must be configured in
IndexWriterConfig only if index sorting is used together with documents blocks. See `IndexWriterConfig#setParendField`
for reference.

### Minor API changes in MatchHighlighter and MatchRegionRetriever. (GITHUB#12881)

The API of interfaces for accepting highlights has changed to allow performance improvements. Look at the issue and the PR diff to get
a sense of what's changed (changes are minor).

### Removed deprecated IndexSearcher.doc, IndexReader.document, IndexReader.getTermVectors (GITHUB#11998)

The deprecated Stored Fields and Term Vectors apis relied upon threadlocal storage and have been removed.

Instead, call storedFields()/termVectors() to return an instance which can fetch data for multiple documents,
and will be garbage-collected as usual.

For example:

```java
TopDocs hits = searcher.search(query, 10);
StoredFields storedFields = reader.storedFields();
for (ScoreDoc hit : hits.scoreDocs) {
    Document doc = storedFields.document(hit.doc);
}
```

Note that these StoredFields and TermVectors instances should only be consumed in the thread where
they were acquired. For instance, it is illegal to share them across threads.

### Field can no longer configure a TokenStream independently from a value

Lucene 9.x and earlier versions allowed to set a TokenStream on Field instances
independently from a string, binary or numeric value. This is no longer allowed
on the base Field class. If you need to replicate this behavior, you need to
either provide two fields, one with a TokenStream and another one with a value,
or create a sub-class of Field that overrides `TokenStream
tokenStream(Analyzer, TokenStream)` to return a custom TokenStream.

### PersianStemFilter is added to PersianAnalyzer (LUCENE-10312)

PersianAnalyzer now includes PersianStemFilter, that would change analysis results. If you need the exactly same analysis
behaviour as 9.x, clone `PersianAnalyzer` in 9.x or create custom analyzer by using `CustomAnalyzer` on your own.

### AutomatonQuery/CompiledAutomaton/RunAutomaton/RegExp no longer determinize (LUCENE-10010)

These classes no longer take a `determinizeWorkLimit` and no longer determinize
behind the scenes. It is the responsibility of the caller to call
`Operations.determinize()` for DFA execution.

### RegExp optional complement syntax has been deprecated

The optional complement syntax (`~`) is deprecated. Prefer complement bracket
expressions (`[^...]`) instead. For example, `[^fo]` matches any character that
is not an `f` or `o`.

### DocValuesFieldExistsQuery, NormsFieldExistsQuery and KnnVectorFieldExistsQuery removed in favor of FieldExistsQuery (LUCENE-10436)

These classes have been removed and consolidated into `FieldExistsQuery`. To migrate, caller simply replace those classes
with the new one during object instantiation.

### Normalizer and stemmer classes are now package private (LUCENE-10561)

Except for a few exceptions, almost all normalizer and stemmer classes are now package private. If your code depends on
constants defined in them, copy the constant values and re-define them in your code.

### LongRangeFacetCounts / DoubleRangeFacetCounts #getTopChildren behavior change (LUCENE-10614)

The behavior of `LongRangeFacetCounts`/`DoubleRangeFacetCounts` `#getTopChildren` actually returns
the top-n ranges ordered by count from 10.0 onwards (as described in the `Facets` API) instead
of returning all ranges ordered by constructor-specified range order. The pre-existing behavior in
9.x and earlier can be retained by migrating to the new `Facets#getAllChildren` API (LUCENE-10550).

### SortedSetDocValues#NO_MORE_ORDS removed (LUCENE-10603)

`SortedSetDocValues#nextOrd()` no longer returns `NO_MORE_ORDS` when ordinals are exhausted for the
currently-positioned document. Callers should instead use `SortedSetDocValues#docValueCount()` to
determine the number of valid ordinals for the currently-positioned document up-front. It is now
illegal to call `SortedSetDocValues#nextOrd()` more than `SortedSetDocValues#docValueCount()` times
for the currently-positioned document (doing so will result in undefined behavior).

### IOContext removed from Directory#openChecksumInput (GITHUB#12027)

`Directory#openChecksumInput` no longer takes in `IOContext` as a parameter, and will always use value
`IOContext.READONCE` for opening internally, as that's the only valid usage pattern for checksum input.
Callers should remove the parameter when calling this method.

### DaciukMihovAutomatonBuilder is renamed to StringsToAutomaton and made package-private

The former `DaciukMihovAutomatonBuilder#build` functionality is exposed through `Automata#makeStringUnion`.
Users should be able to directly migrate to the `Automata` static method as a 1:1 replacement.

### Remove deprecated IndexSearcher#getExecutor (GITHUB#12580)

The deprecated getter for the `Executor` that was optionally provided to the `IndexSearcher` constructors
has been removed. Users that want to execute concurrent tasks should rely instead on the `TaskExecutor`
that the searcher holds, retrieved via `IndexSearcher#getTaskExecutor`.

### CheckIndex params -slow and -fast are deprecated, replaced by -level X (GITHUB#11023)

The `CheckIndex` former `-fast` behaviour of performing checksum checks only, is now the default.
Added a new parameter: `-level X`, to set the detail level of the index check. The higher the value, the more checks are performed.
Sample `-level` usage: `1` (Default) - Checksum checks only, `2` - all level 1 checks as well as logical integrity checks, `3` - all
level 2 checks as well as slow checks.

### Expressions module now uses `MethodHandle` and hidden classes (GITHUB#12873)

Custom functions in the expressions module must now be passed in a `Map` using `MethodHandle` as values.
To convert legacy code using maps of reflective `java.lang.reflect.Method`, use the converter method
`JavascriptCompiler#convertLegacyFunctions`. This should make the mapping mostly compatible.
The use of `MethodHandle` and [Dynamic Class-File Constants (JEP 309)](https://openjdk.org/jeps/309)
now also allows to pass private methods or methods from different classloaders. It is also possible
to adapt guards or filters using the `MethodHandles` class.

The new implementation of the Javascript expressions compiler no longer supports use of custom
`ClassLoader`, because it uses the new JDK 15 feature [hidden classes (JEP 371)](https://openjdk.org/jeps/371).
Due to the use of `MethodHandle`, classloader isolation is no longer needed, because JS code can only call
MHs that were resolved by the application before using the expressions module.

### `Expression#evaluate()` declares to throw IOException (GITHUB#12878)

The expressions module has changed the `Expression#evaluate()` method signature:
It now declares that it may throw `IOException`. This was an oversight because
compiled expressions call `DoubleValues#doubleValue` behind the scenes, which
may throw `IOException` on index problems, bubbling up unexpectedly to the caller.

### PathHierarchyTokenizer and ReversePathHierarchyTokenizer do not produce overlapping tokens

`(Reverse)PathHierarchyTokenizer` now produces sequential (instead of overlapping) tokens with accurate
offsets, making positional queries and highlighters possible for fields tokenized with this tokenizer.

### Removed Scorable#docID() (GITHUB#12407)

This method has been removed in order to enable more search-time optimizations.
Use the doc ID passed to `LeafCollector#collect` to know which doc ID is being
collected.

### ScoreCachingWrappingScorer now wraps a LeafCollector instead of a Scorable (GITHUB#12407)

In order to adapt to the removal of `Scorable#docID()`,
`ScoreCachingWrappingScorer` now wraps a `LeafCollector` rather than a
`Scorable`.

### Some classes converted to records classes (GITHUB#13207)

Some classes with only final fields and no programming logic were converted to `record` classes.
Those changes are mostly compatible with Lucene 9.x code (constructors, accessor methods), but
record's fields are only available with accessor methods. Some code may need to be refactored to
access the members using method calls instead of field accesses. Affected classes:

- `IOContext`, `MergeInfo`, and `FlushInfo` (GITHUB#13205)
- `BooleanClause` (GITHUB#13261)
- `TotalHits` (GITHUB#13762)
- `TermAndVector` (GITHUB#13772)
- Many basic Lucene classes, including `CollectionStatistics`, `TermStatistics` and `LeafMetadata` (GITHUB#13328)

### Boolean flags on IOContext replaced with a new ReadAdvice enum

The `readOnce`, `load` and `random` flags on `IOContext` have been replaced with a new `ReadAdvice`
enum.

### IOContext.LOAD and IOContext.READ removed

`IOContext#LOAD` has been removed, it should be replaced with
`ioContext.withReadAdvice(ReadAdvice.NORMAL)`.

`IOContext.READ` has been removed, it should be replaced with `IOContext.DEFAULT`.

### TimeLimitingCollector removed (GITHUB#13243)

`TimeLimitingCollector` has been removed, use `IndexSearcher#setTimeout(QueryTimeout)` to time out queries instead.

### IndexSearch#search(Query, Collector) being deprecated in favor of IndexSearcher#search(Query, CollectorManager) (LUCENE-10002)

`IndexSearch#search(Query, Collector)` is now being deprecated in favor of `IndexSearcher#search(Query, CollectorManager)`,
as `CollectorManager` implementation would allow taking advantage of intra-query concurrency via its map-reduce API design.
To migrate, use a provided `CollectorManager` implementation that suits your use cases, or change your `Collector` implementation
to follow the new API pattern. The straight forward approach would be to instantiate the single-threaded `Collector` in a wrapper `CollectorManager`.

For example

```java
public class CustomCollectorManager implements CollectorManager<CustomCollector, List<Object>> {
    @Override
    public CustomCollector newCollector() throws IOException {
        return new CustomCollector();
    }

    @Override
    public List<Object> reduce(Collection<CustomCollector> collectors) throws IOException {
        List<Object> all = new ArrayList<>();
        for (CustomCollector c : collectors) {
            all.addAll(c.getResult());
        }

        return all;
    }
}

List<Object> results = searcher.search(query, new CustomCollectorManager());
```

### Accountable interface removed from KnnVectorsReader (GITHUB#13255)

`KnnVectorsReader` objects use small heap memory, so it's not worth maintaining heap usage for them hence removed
`Accountable` interface from `KnnVectorsReader`.

### Deprecated code removal (GITHUB#13262)

1. `IntField(String name, int value)`. Use `IntField(String, int, Field.Store)` with `Field.Store#NO` instead.
2. `DoubleField(String name, double value)`. Use `DoubleField(String, double, Field.Store)` with `Field.Store#NO` instead.
3. `FloatField(String name, float value)`. Use `FloatField(String, float, Field.Store)` with `Field.Store#NO` instead.
4. `LongField(String name, long value)`. Use `LongField(String, long, Field.Store)` with `Field.Store#NO` instead.
5. `LongPoint#newDistanceFeatureQuery(String field, float weight, long origin, long pivotDistance)`. Use `LongField#newDistanceFeatureQuery` instead
6. `BooleanQuery#TooManyClauses`, `BooleanQuery#getMaxClauseCount()`, `BooleanQuery#setMaxClauseCount()`. Use `IndexSearcher#TooManyClauses`, `IndexSearcher#getMaxClauseCount()`, `IndexSearcher#setMaxClauseCount()` instead
7. `ByteBuffersDataInput#size()`. Use `ByteBuffersDataInput#length()` instead
8. `SortedSetDocValuesFacetField#label`. `FacetsConfig#pathToString(String[])` can be applied to path as a replacement if string path is desired.

### Auto I/O throttling disabled by default in ConcurrentMergeScheduler (GITHUB#13293)

ConcurrentMergeScheduler now disables auto I/O throttling by default. There is still some throttling
happening at the CPU level, since ConcurrentMergeScheduler has a maximum number of threads it can
use, which is only a fraction of the total number of threads of the host by default.

### FieldInfos#hasVectors and FieldInfo#hasVectors renamed to hasTermVectors

To reduce confusion between term vectors and numeric vectors, `hasVectors` has been renamed to
`hasTermVectors`.

## Migration from Lucene 9.0 to Lucene 9.1

### Test framework package migration and module (LUCENE-10301)

The test framework is now a Java module. All the classes have been moved from
`org.apache.lucene.*` to `org.apache.lucene.tests.*` to avoid package name conflicts
with the core module. If you were using the Lucene test framework, the migration should be
fairly automatic (package prefix).

### Minor syntactical changes in StandardQueryParser (LUCENE-10223)

Added interval functions and min-should-match support to `StandardQueryParser`. This
means that interval function prefixes (`fn:`) and the `@` character after parentheses will
parse differently than before. If you need the exact previous behavior, clone the
`StandardSyntaxParser` from the previous version of Lucene and create a custom query parser
with that parser.

### Lucene Core now depends on java.logging (JUL) module (LUCENE-10342)

Lucene Core now logs certain warnings and errors using Java Util Logging (JUL).
It is therefore recommended to install wrapper libraries with JUL logging handlers to
feed the log events into your app's own logging system.

Under normal circumstances Lucene won't log anything, but in the case of a problem
users should find the logged information in the usual log files.

Lucene also provides a `JavaLoggingInfoStream` implementation that logs `IndexWriter`
events using JUL.

To feed Lucene's log events into the well-known Log4J system, we refer to
the [Log4j JDK Logging Adapter](https://logging.apache.org/log4j/2.x/log4j-jul/index.html)
in combination with the corresponding system property:
`java.util.logging.manager=org.apache.logging.log4j.jul.LogManager`.

### Kuromoji and Nori analysis component constructors for custom dictionaries

The Kuromoji and Nori analysis modules had some way to customize the backing dictionaries
by passing a path to file or classpath resources using some inconsistently implemented
APIs. This was buggy from the beginning, but some users made use of it. Due to move to Java
module system, especially the resource lookup on classpath stopped to work correctly.
The Lucene team therefore implemented new APIs to create dictionary implementations
with custom data files. Unfortunately there were some shortcomings in the 9.1 version,
also when using the now deprecated ctors, so users are advised to upgrade to
Lucene 9.2 or stay with 9.0.

See LUCENE-10558 for more details and workarounds.

## Migration from Lucene 8.x to Lucene 9.0

### Rename of binary artifacts from '**-analyzers-**' to '**-analysis-**' (LUCENE-9562)

All binary analysis packages (and corresponding Maven artifacts) have been renamed and are
now consistent with repository module `analysis`. You will need to adjust build dependencies
to the new coordinates:

|         Old Artifact Coordinates            |        New Artifact Coordinates            |
|---------------------------------------------|--------------------------------------------|
|org.apache.lucene:lucene-analyzers-common    |org.apache.lucene:lucene-analysis-common    |
|org.apache.lucene:lucene-analyzers-icu       |org.apache.lucene:lucene-analysis-icu       |
|org.apache.lucene:lucene-analyzers-kuromoji  |org.apache.lucene:lucene-analysis-kuromoji  |
|org.apache.lucene:lucene-analyzers-morfologik|org.apache.lucene:lucene-analysis-morfologik|
|org.apache.lucene:lucene-analyzers-nori      |org.apache.lucene:lucene-analysis-nori      |
|org.apache.lucene:lucene-analyzers-opennlp   |org.apache.lucene:lucene-analysis-opennlp   |
|org.apache.lucene:lucene-analyzers-phonetic  |org.apache.lucene:lucene-analysis-phonetic  |
|org.apache.lucene:lucene-analyzers-smartcn   |org.apache.lucene:lucene-analysis-smartcn   |
|org.apache.lucene:lucene-analyzers-stempel   |org.apache.lucene:lucene-analysis-stempel   |

### LucenePackage class removed (LUCENE-10260)

`LucenePackage` class has been removed. The implementation string can be
retrieved from `Version.getPackageImplementationVersion()`.

### Directory API is now little-endian (LUCENE-9047)

`DataOutput`'s `writeShort()`, `writeInt()`, and `writeLong()` methods now encode with
little-endian byte order. If you have custom subclasses of `DataInput`/`DataOutput`, you
will need to adjust them from big-endian byte order to little-endian byte order.

### NativeUnixDirectory removed and replaced by DirectIODirectory (LUCENE-8982)

Java 11 supports to use Direct IO without native wrappers from Java code.
`NativeUnixDirectory` in the misc module was therefore removed and replaced
by `DirectIODirectory`. To use it, you need a JVM and operating system that
supports Direct IO.

### BM25Similarity.setDiscountOverlaps and LegacyBM25Similarity.setDiscountOverlaps methods removed (LUCENE-9646)

The `discountOverlaps()` parameter for both `BM25Similarity` and `LegacyBM25Similarity`
is now set by the constructor of those classes.

### Packages in misc module are renamed (LUCENE-9600)

These packages in the `lucene-misc` module are renamed:

|    Old Package Name      |       New Package Name        |
|--------------------------|-------------------------------|
|org.apache.lucene.document|org.apache.lucene.misc.document|
|org.apache.lucene.index   |org.apache.lucene.misc.index   |
|org.apache.lucene.search  |org.apache.lucene.misc.search  |
|org.apache.lucene.store   |org.apache.lucene.misc.store   |
|org.apache.lucene.util    |org.apache.lucene.misc.util    |

The following classes were moved to the `lucene-core` module:

- org.apache.lucene.document.InetAddressPoint
- org.apache.lucene.document.InetAddressRange

### Packages in sandbox module are renamed (LUCENE-9319)

These packages in the `lucene-sandbox` module are renamed:

|    Old Package Name      |       New Package Name           |
|--------------------------|----------------------------------|
|org.apache.lucene.codecs  |org.apache.lucene.sandbox.codecs  |
|org.apache.lucene.document|org.apache.lucene.sandbox.document|
|org.apache.lucene.search  |org.apache.lucene.sandbox.search  |

### Backward codecs are renamed (LUCENE-9318)

These packages in the `lucene-backwards-codecs` module are renamed:

|    Old Package Name    |       New Package Name          |
|------------------------|---------------------------------|
|org.apache.lucene.codecs|org.apache.lucene.backward_codecs|

### JapanesePartOfSpeechStopFilterFactory loads default stop tags if "tags" argument not specified (LUCENE-9567)

Previously, `JapanesePartOfSpeechStopFilterFactory` added no filter if `args` didn't include "tags". Now, it will load
the default stop tags returned by `JapaneseAnalyzer.getDefaultStopTags()` (i.e. the tags from`stoptags.txt` in the
`lucene-analyzers-kuromoji` jar.)

### ICUCollationKeyAnalyzer is renamed (LUCENE-9558)

These packages in the `lucene-analysis-icu` module are renamed:

|    Old Package Name       |       New Package Name       |
|---------------------------|------------------------------|
|org.apache.lucene.collation|org.apache.lucene.analysis.icu|

### Base and concrete analysis factories are moved / package renamed (LUCENE-9317)

Base analysis factories are moved to `lucene-core`, also their package names are renamed.

|                Old Class Name                    |               New Class Name               |
|--------------------------------------------------|--------------------------------------------|
|org.apache.lucene.analysis.util.TokenizerFactory  |org.apache.lucene.analysis.TokenizerFactory |
|org.apache.lucene.analysis.util.CharFilterFactory |org.apache.lucene.analysis.CharFilterFactory|
|org.apache.lucene.analysis.util.TokenFilterFactory|org.apache.lucene.analysis.TokenizerFactory |

The service provider files placed in `META-INF/services` for custom analysis factories should be renamed as follows:

- META-INF/services/org.apache.lucene.analysis.TokenizerFactory
- META-INF/services/org.apache.lucene.analysis.CharFilterFactory
- META-INF/services/org.apache.lucene.analysis.TokenFilterFactory

`StandardTokenizerFactory` is moved to `lucene-core` module.

The `org.apache.lucene.analysis.standard` package in `lucene-analysis-common` module
is split into `org.apache.lucene.analysis.classic` and `org.apache.lucene.analysis.email`.

### RegExpQuery now rejects invalid backslashes (LUCENE-9370)

We now follow the [Java rules](https://docs.oracle.com/javase/8/docs/api/java/util/regex/Pattern.html#bs) for accepting backslashes.
Alphabetic characters other than s, S, w, W, d or D that are preceded by a backslash are considered illegal syntax and will throw an exception.

### RegExp certain regular expressions now match differently (LUCENE-9336)

The commonly used regular expressions \w \W \d \D \s and \S now work the same way [Java Pattern](https://docs.oracle.com/javase/tutorial/essential/regex/pre_char_classes.html#CHART) matching works. Previously these expressions were (mis)interpreted as searches for the literal characters w, d, s etc.

### NGramFilterFactory "keepShortTerm" option was fixed to "preserveOriginal" (LUCENE-9259)

The factory option name to output the original term was corrected in accordance with its Javadoc.

### IndexMergeTool defaults changes (LUCENE-9206)

This command-line tool no longer forceMerges to a single segment. Instead, by
default it just follows (configurable) merge policy. If you really want to merge
to a single segment, you can pass `-max-segments 1`.

### FST Builder is renamed FSTCompiler with fluent-style Builder (LUCENE-9089)

Simply use `FSTCompiler` instead of the previous `Builder`. Use either the simple constructor with default settings, or
the `FSTCompiler.Builder` to tune and tweak any parameter.

### Kuromoji user dictionary now forbids illegal segmentation (LUCENE-8933)

User dictionary now strictly validates if the (concatenated) segment is the same as the surface form. This change avoids
unexpected runtime exceptions or behaviours.
For example, these entries are not allowed at all and an exception is thrown when loading the dictionary file.

```text
# concatenated "日本経済新聞" does not match the surface form "日経新聞"
日経新聞,日本 経済 新聞,ニホン ケイザイ シンブン,カスタム名詞

# concatenated "日経新聞" does not match the surface form "日本経済新聞"
日本経済新聞,日経 新聞,ニッケイ シンブン,カスタム名詞
```

### JapaneseTokenizer no longer emits original (compound) tokens by default when the mode is not NORMAL (LUCENE-9123)

`JapaneseTokenizer` and `JapaneseAnalyzer` no longer emits original tokens when `discardCompoundToken` option is not specified.
The constructor option has been introduced since Lucene 8.5.0, and the default value is changed to `true`.

When given the text "株式会社", JapaneseTokenizer (mode != NORMAL) emits decompounded tokens "株式" and "会社" only and no
longer outputs the original token "株式会社" by default. To output original tokens, `discardCompoundToken` option should be
explicitly set to `false`. Be aware that if this option is set to `false`, `SynonymFilter` or `SynonymGraphFilter` does not work
correctly (see LUCENE-9173).

### Analysis factories now have customizable symbolic names (LUCENE-8778) and need additional no-arg constructor (LUCENE-9281)

The SPI names for concrete subclasses of `TokenizerFactory`, `TokenFilterFactory`, and `CharfilterFactory` are no longer
derived from their class name. Instead, each factory must have a static "NAME" field like this:

```java
    /** o.a.l.a.standard.StandardTokenizerFactory's SPI name */
    public static final String NAME = "standard";
```

A factory can be resolved/instantiated with its `NAME` by using methods such as `TokenizerFactory.lookupClass(String)`
or `TokenizerFactory.forName(String, Map<String,String>)`.

If there are any user-defined factory classes that don't have proper `NAME` field, an exception will be thrown
when (re)loading factories. e.g., when calling `TokenizerFactory.reloadTokenizers(ClassLoader)`.

In addition starting all factories need to implement a public no-arg constructor, too. The reason for this
change comes from the fact that Lucene now uses `java.util.ServiceLoader` instead its own implementation to
load the factory classes to be compatible with Java Module System changes (e.g., load factories from modules).
In the future, extensions to Lucene developed on the Java Module System may expose the factories from their
`module-info.java` file instead of `META-INF/services`.

This constructor is never called by Lucene, so by default it throws an `UnsupportedOperationException`. User-defined
factory classes should implement it in the following way:

```java
    /** Default ctor for compatibility with SPI */
    public StandardTokenizerFactory() {
        throw defaultCtorException();
    }
```

(`defaultCtorException()` is a protected static helper method)

### TermsEnum is now fully abstract (LUCENE-8292, LUCENE-8662)

`TermsEnum` has been changed to be fully abstract, so non-abstract subclasses must implement all its methods.
Non-Performance critical `TermsEnum`s can use `BaseTermsEnum` as a base class instead. The change was motivated
by several performance issues with `FilterTermsEnum` that caused significant slowdowns and massive memory consumption due
to not delegating all method from `TermsEnum`.

### RAMDirectory, RAMFile, RAMInputStream, RAMOutputStream removed (LUCENE-8474)

RAM-based directory implementation have been removed.
`ByteBuffersDirectory` can be used as a RAM-resident replacement, although it
is discouraged in favor of the default `MMapDirectory`.

### Similarity.SimScorer.computeXXXFactor methods removed (LUCENE-8014)

`SpanQuery` and `PhraseQuery` now always calculate their slops as
`(1.0 / (1.0 + distance))`. Payload factor calculation is performed by
`PayloadDecoder` in the `lucene-queries` module.

### Scorer must produce positive scores (LUCENE-7996)

`Scorer`s are no longer allowed to produce negative scores. If you have custom
query implementations, you should make sure their score formula may never produce
negative scores.

As a side-effect of this change, negative boosts are now rejected and
`FunctionScoreQuery` maps negative values to 0.

### CustomScoreQuery, BoostedQuery and BoostingQuery removed (LUCENE-8099)

Instead use `FunctionScoreQuery` and a `DoubleValuesSource` implementation. `BoostedQuery`
and `BoostingQuery` may be replaced by calls to `FunctionScoreQuery.boostByValue()` and
`FunctionScoreQuery.boostByQuery()`. To replace more complex calculations in
`CustomScoreQuery`, use the `lucene-expressions` module:

```java
SimpleBindings bindings = new SimpleBindings();
bindings.add("score", DoubleValuesSource.SCORES);
bindings.add("boost1", DoubleValuesSource.fromIntField("myboostfield"));
bindings.add("boost2", DoubleValuesSource.fromIntField("myotherboostfield"));
Expression expr = JavascriptCompiler.compile("score * (boost1 + ln(boost2))");
FunctionScoreQuery q = new FunctionScoreQuery(inputQuery, expr.getDoubleValuesSource(bindings));
```

### IndexOptions can no longer be changed dynamically (LUCENE-8134)

Changing `IndexOptions` for a field on the fly will now result into an
`IllegalArgumentException`. If a field is indexed
(`FieldType.indexOptions() != IndexOptions.NONE`) then all documents must have
the same index options for that field.

### IndexSearcher.createNormalizedWeight() removed (LUCENE-8242)

Instead use `IndexSearcher.createWeight()`, rewriting the query first, and using
a boost of `1f`.

### Memory codecs removed (LUCENE-8267)

Memory codecs (`MemoryPostingsFormat`, `MemoryDocValuesFormat`) have been removed from the codebase.

### Direct doc-value format removed (LUCENE-8917)

The `Direct` doc-value format has been removed from the codebase.

### QueryCachingPolicy.ALWAYS_CACHE removed (LUCENE-8144)

Caching everything is discouraged as it disables the ability to skip non-interesting documents.
`ALWAYS_CACHE` can be replaced by a `UsageTrackingQueryCachingPolicy` with an appropriate config.

### English stopwords are no longer removed by default in StandardAnalyzer (LUCENE-7444)

To retain the old behaviour, pass `EnglishAnalyzer.ENGLISH_STOP_WORDS_SET` as an argument
to the constructor

### StandardAnalyzer.ENGLISH_STOP_WORDS_SET has been moved

English stop words are now defined in `EnglishAnalyzer.ENGLISH_STOP_WORDS_SET` in the
`analysis-common` module.

### TopDocs.maxScore removed

`TopDocs.maxScore` is removed. `IndexSearcher` and `TopFieldCollector` no longer have
an option to compute the maximum score when sorting by field. If you need to
know the maximum score for a query, the recommended approach is to run a
separate query:

```java
TopDocs topHits = searcher.search(query, 1);
float maxScore = topHits.scoreDocs.length == 0 ? Float.NaN : topHits.scoreDocs[0].score;
```

Thanks to other optimizations that were added to Lucene 8, this query will be
able to efficiently select the top-scoring document without having to visit
all matches.

### TopFieldCollector always assumes fillFields=true

Because filling sort values doesn't have a significant overhead, the `fillFields`
option has been removed from `TopFieldCollector` factory methods. Everything
behaves as if it was previously set to `true`.

### TopFieldCollector no longer takes a trackDocScores option

Computing scores at collection time is less efficient than running a second
request in order to only compute scores for documents that made it to the top
hits. As a consequence, the `trackDocScores` option has been removed and can be
replaced with the new `TopFieldCollector.populateScores()` helper method.

### IndexSearcher.search(After) may return lower bounds of the hit count and TopDocs.totalHits is no longer a long

Lucene 8 received optimizations for collection of top-k matches by not visiting
all matches. However these optimizations won't help if all matches still need
to be visited in order to compute the total number of hits. As a consequence,
`IndexSearcher`'s `search()` and `searchAfter()` methods were changed to only count hits
accurately up to 1,000, and `Topdocs.totalHits` was changed from a `long` to an
object that says whether the hit count is accurate or a lower bound of the
actual hit count.

### RAMDirectory, RAMFile, RAMInputStream, RAMOutputStream are deprecated (LUCENE-8467, LUCENE-8438)

This RAM-based directory implementation is an old piece of code that uses inefficient
thread synchronization primitives and can be confused as "faster" than the NIO-based
`MMapDirectory`. It is deprecated and scheduled for removal in future versions of
Lucene.

### LeafCollector.setScorer() now takes a Scorable rather than a Scorer (LUCENE-6228)

`Scorer` has a number of methods that should never be called from `Collector`s, for example
those that advance the underlying iterators. To hide these, `LeafCollector.setScorer()`
now takes a `Scorable`, an abstract class that scorers can extend, with methods
`docId()` and `score()`.

### Scorers must have non-null Weights

If a custom `Scorer` implementation does not have an associated `Weight`, it can probably
be replaced with a `Scorable` instead.

### Suggesters now return Long instead of long for weight() during indexing, and double instead of long at suggest time

Most code should just require recompilation, though possibly requiring some added casts.

### TokenStreamComponents is now final

Instead of overriding `TokenStreamComponents.setReader()` to customise analyzer
initialisation, you should now pass a `Consumer<Reader>` instance to the
`TokenStreamComponents` constructor.

### LowerCaseTokenizer and LowerCaseTokenizerFactory have been removed

`LowerCaseTokenizer` combined tokenization and filtering in a way that broke token
normalization, so they have been removed. Instead, use a `LetterTokenizer` followed by
a `LowerCaseFilter`.

### CharTokenizer no longer takes a normalizer function

`CharTokenizer` now only performs tokenization. To perform any type of filtering
use a `TokenFilter` chain as you would with any other `Tokenizer`.

### Highlighter and FastVectorHighlighter no longer support ToParent/ToChildBlockJoinQuery

Both `Highlighter` and `FastVectorHighlighter` need a custom `WeightedSpanTermExtractor` or `FieldQuery`, respectively,
in order to support `ToParentBlockJoinQuery`/`ToChildBlockJoinQuery`.

### MultiTermAwareComponent replaced by CharFilterFactory.normalize() and TokenFilterFactory.normalize()

Normalization is now type-safe, with `CharFilterFactory.normalize()` returning a `Reader` and
`TokenFilterFactory.normalize()` returning a `TokenFilter`.

### k1+1 constant factor removed from BM25 similarity numerator (LUCENE-8563)

Scores computed by the `BM25Similarity` are lower than previously as the `k1+1`
constant factor was removed from the numerator of the scoring formula.
Ordering of results is preserved unless scores are computed from multiple
fields using different similarities. The previous behaviour is now exposed
by the `LegacyBM25Similarity` class which can be found in the lucene-misc jar.

### IndexWriter.maxDoc()/numDocs() removed in favor of IndexWriter.getDocStats()

`IndexWriter.getDocStats()` should be used instead of `maxDoc()` / `numDocs()` which offers a consistent
view on document stats. Previously calling two methods in order to get point in time stats was subject
to concurrent changes.

### maxClausesCount moved from BooleanQuery To IndexSearcher (LUCENE-8811)

`IndexSearcher` now performs max clause count checks on all types of queries (including BooleanQueries).
This led to a logical move of the clauses count from `BooleanQuery` to `IndexSearcher`.

### TopDocs.merge shall no longer allow setting of shard indices

`TopDocs.merge()`'s API has been changed to stop allowing passing in a parameter to indicate if it should
set shard indices for hits as they are seen during the merge process. This is done to simplify the API
to be more dynamic in terms of passing in custom tie breakers.
If shard indices are to be used for tie breaking docs with equal scores during `TopDocs.merge()`, then it is
mandatory that the input `ScoreDocs` have their shard indices set to valid values prior to calling `merge()`

### TopDocsCollector Shall Throw IllegalArgumentException For Malformed Arguments

`TopDocsCollector` shall no longer return an empty `TopDocs` for malformed arguments.
Rather, an `IllegalArgumentException` shall be thrown. This is introduced for better
defence and to ensure that there is no bubbling up of errors when Lucene is
used in multi level applications

### Assumption of data consistency between different data-structures sharing the same field name

Sorting on a numeric field that is indexed with both doc values and points may use an
optimization to skip non-competitive documents. This optimization relies on the assumption
that the same data is stored in these points and doc values.

### Require consistency between data-structures on a per-field basis

The per field data-structures are implicitly defined by the first document
indexed that contains a certain field. Once defined, the per field
data-structures are not changeable for the whole index. For example, if you
first index a document where a certain field is indexed with doc values and
points, all subsequent documents containing this field must also have this
field indexed with only doc values and points.

This also means that an index created in the previous version that doesn't
satisfy this requirement can not be updated.

### Doc values updates are allowed only for doc values only fields

Previously IndexWriter could update doc values for a binary or numeric docValue
field that was also indexed with other data structures (e.g. postings, vectors
etc). This is not allowed anymore. A field must be indexed with only doc values
to be allowed for doc values updates in `IndexWriter`.

### SortedDocValues no longer extends BinaryDocValues (LUCENE-9796)

`SortedDocValues` no longer extends `BinaryDocValues`: `SortedDocValues` do not have a per-document
binary value, they have a per-document numeric `ordValue()`. The ordinal can then be dereferenced
to its binary form with `lookupOrd()`, but it was a performance trap to implement a `binaryValue()`
on the SortedDocValues api that does this behind-the-scenes on every document.

You can replace calls of `binaryValue()` with `lookupOrd(ordValue())` as a "quick fix", but it is
better to use the ordinal alone (integer-based datastructures) for per-document access, and only
call `lookupOrd()` a few times at the end (e.g. for the hits you want to display). Otherwise, if you
really don't want per-document ordinals, but instead a per-document `byte[]`, use a `BinaryDocValues`
field.

### Removed CodecReader.ramBytesUsed() (LUCENE-9387)

Lucene index readers are now using so little memory with the default codec that
it was decided to remove the ability to estimate their RAM usage.

### LongValueFacetCounts no longer accepts multiValued param in constructors (LUCENE-9948)

`LongValueFacetCounts` will now automatically detect whether-or-not an indexed field is single- or
multi-valued. The user no longer needs to provide this information to the ctors. Migrating should
be as simple as no longer providing this boolean.

### SpanQuery and subclasses have moved from core/ to the queries module

They can now be found in the `org.apache.lucene.queries.spans` package.

### SpanBoostQuery has been removed (LUCENE-8143)

`SpanBoostQuery` was a no-op unless used at the top level of a `SpanQuery` nested
structure. Use a standard `BoostQuery` here instead.

### Sort is immutable (LUCENE-9325)

Rather than using `setSort()` to change sort values, you should instead create
a new `Sort` instance with the new values.

### Taxonomy-based faceting uses more modern encodings (LUCENE-9450, LUCENE-10062, LUCENE-10122)

The side-car taxonomy index now uses doc values for ord-to-path lookup (LUCENE-9450) and parent
lookup (LUCENE-10122) instead of stored fields and positions (respectively). Document ordinals
are now encoded with `SortedNumericDocValues` instead of using a custom (v-int) binary format.
Performance gains have been observed with these encoding changes. These changes were introduced
in 9.0, and 9.x releases remain backwards-compatible with 8.x indexes, but starting with 10.0,
only the newer formats are supported. Users will need to create a new index with all their
documents using 9.0 or later to pick up the new format and remain compatible with 10.x releases.
Just re-adding documents to an existing index is not enough to pick up the changes as the
format will "stick" to whatever version was used to initially create the index.

Additionally, `OrdinalsReader` (and sub-classes) are fully removed starting with 10.0. These
classes were `@Deprecated` starting with 9.0. Users are encouraged to rely on the default
taxonomy facet encodings where possible. If custom formats are needed, users will need
to manage the indexed data on their own and create new `Facet` implementations to use it.

### `Weight#scorerSupplier` is declared abstract, and `Weight#scorer` method is marked final

The `Weight#scorerSupplier` method is now declared abstract, compelling child classes to implement the ScorerSupplier
interface. Additionally, `Weight#scorer` is now declared final, with its implementation being delegated to
`Weight#scorerSupplier` for the scorer.

### Reference to `weight` is removed from Scorer (GITHUB#13410)

The `weight` has been removed from the Scorer class. Consequently, the constructor, `Scorer(Weight)`,and a getter,
`Scorer#getWeight`, has also been eliminated. References to weight have also been removed from nearly all the subclasses
of Scorer, including ConstantScoreScorer, TermScorer, and others.

Additionally, several APIs have been modified to remove the weight reference, as it is no longer necessary.
Specifically, the method `FunctionValues#getScorer(Weight weight, LeafReaderContext readerContext)` has been updated to
`FunctionValues#getScorer(LeafReaderContext readerContext)`.

Callers must now keep track of the Weight instance that created the Scorer if they need it, instead of relying on
Scorer.

### `FacetsCollector#search` utility methods moved and updated

The static `search` methods exposed by `FacetsCollector` have been moved to `FacetsCollectorManager`.
Furthermore, they take a `FacetsCollectorManager` last argument in place of a `Collector` so that they support
intra query concurrency. The return type has also be updated to `FacetsCollectorManager.FacetsResult` which includes
both `TopDocs` as well as facets results included in a reduced `FacetsCollector` instance.

### `SearchWithCollectorTask` no longer supports the `collector.class` config parameter

`collector.class` used to allow users to load a custom collector implementation. `collector.manager.class`
replaces it by allowing users to load a custom collector manager instead.

### BulkScorer#score(LeafCollector collector, Bits acceptDocs) removed

Use `BulkScorer#score(LeafCollector collector, Bits acceptDocs, int min, int max)` instead. In order to score the
entire leaf, provide `0` as min and `DocIdSetIterator.NO_MORE_DOCS` as max. `BulkScorer` subclasses that override
such method need to instead override the method variant that takes the range of doc ids as well as arguments.

### CollectorManager#newCollector and Collector#getLeafCollector contract

With the introduction of intra-segment query concurrency support, multiple `LeafCollector`s may be requested for the
same `LeafReaderContext` via `Collector#getLeafCollector(LeafReaderContext)` across the different `Collector` instances
returned by multiple `CollectorManager#newCollector` calls. Any logic or computation that needs to happen
once per segment requires specific handling in the collector manager implementation. See `TotalHitCountCollectorManager`
as an example. Individual collectors don't need to be adapted as a specific `Collector` instance will still see a given
`LeafReaderContext` once, given that it is not possible to add more than one partition of the same segment to the same
leaf slice.

### Weight#scorer, Weight#bulkScorer and Weight#scorerSupplier contract

With the introduction of intra-segment query concurrency support, multiple `Scorer`s, `ScorerSupplier`s or `BulkScorer`s
may be requested for the same `LeafReaderContext` instance as part of a single search call. That may happen concurrently
from separate threads each searching a specific doc id range of the segment. `Weight` implementations that rely on the
assumption that a scorer, bulk scorer or scorer supplier for a given `LeafReaderContext` is requested once per search
need updating.

### Signature of IndexSearcher#searchLeaf changed

With the introduction of intra-segment query concurrency support, the `IndexSearcher#searchLeaf(LeafReaderContext ctx, Weight weight, Collector collector)`
method now accepts two additional int arguments to identify the min/max range of doc ids that will be searched in this
leaf partition`: IndexSearcher#searchLeaf(LeafReaderContext ctx, int minDocId, int maxDocId, Weight weight, Collector collector)`.
Subclasses of `IndexSearcher` that call or override the `searchLeaf` method need to be updated accordingly.

### Signature of static IndexSearch#slices method changed

The static `IndexSearcher#slices(List<LeafReaderContext> leaves, int maxDocsPerSlice, int maxSegmentsPerSlice)`
method now supports an additional 4th and last argument to optionally enable creating segment partitions:
`IndexSearcher#slices(List<LeafReaderContext> leaves, int maxDocsPerSlice, int maxSegmentsPerSlice, boolean allowSegmentPartitions)`

### TotalHitCountCollectorManager constructor

`TotalHitCountCollectorManager` now requires that an array of `LeafSlice`s, retrieved via `IndexSearcher#getSlices`,
is provided to its constructor. Depending on whether segment partitions are present among slices, the manager can
optimize the type of collectors it creates and exposes via `newCollector`.

### `IndexSearcher#search(List<LeafReaderContext>, Weight, Collector)` removed

The protected `IndexSearcher#search(List<LeafReaderContext> leaves, Weight weight, Collector collector)` method has been
removed in favour of the newly introduced `search(LeafReaderContextPartition[] partitions, Weight weight, Collector collector)`.
`IndexSearcher` subclasses that override this method need to instead override the new method.

### Indexing vectors with 8 bit scalar quantization is no longer supported but 7 and 4 bit quantization still work (GITHUB#13519)

8 bit scalar vector quantization is no longer supported: it was buggy
starting in 9.11 (GITHUB#13197). 4 and 7 bit quantization are still
supported. Existing (9.11) Lucene indices that previously used 8 bit
quantization can still be read/searched but the results from
`KNN*VectorQuery` are silently buggy. Further 8 bit quantized vector
indexing into such (9.11) indices is not permitted, so your path
forward if you wish to continue using the same 9.11 index is to index
additional vectors into the same field with either 4 or 7 bit
quantization (or no quantization), and ensure all older (9.x written)
segments are rewritten either via `IndexWriter.forceMerge` or
`IndexWriter.addIndexes(CodecReader...)`, or reindexing entirely.

### Vector values APIs switched to primarily random-access

`{Byte/Float}VectorValues` no longer inherit from `DocIdSetIterator`. Rather they extend a common class, `KnnVectorValues`, that provides a random access API (previously provided by `RandomAccessVectorValues`, now removed), and an `iterator()` method for retrieving `DocIndexIterator`: an iterator which is a DISI that also provides an `index()` method. Therefore, any iteration over vector values must now be performed using the values' `iterator()`. Random access works as before, but does not require casting to `RandomAccessVectorValues`.
