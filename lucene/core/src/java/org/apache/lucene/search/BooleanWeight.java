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
package org.apache.lucene.search;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.similarities.Similarity;

/** Expert: the Weight for BooleanQuery, used to normalize, score and explain these queries. */
final class BooleanWeight extends Weight {
  /** The Similarity implementation. */
  final Similarity similarity;

  final BooleanQuery query;

  protected static class WeightedBooleanClause {
    final BooleanClause clause;
    final Weight weight;

    WeightedBooleanClause(BooleanClause clause, Weight weight) {
      this.clause = clause;
      this.weight = weight;
    }
  }

  final ArrayList<WeightedBooleanClause> weightedClauses;
  final ScoreMode scoreMode;

  /**
   * The maximum number of terms of a disjunction of {@link TermQuery} that {@link #scorerSupplier}
   * creates before the other clauses, like a {@link TermQuery}. A multi-term query uses the same
   * limit to run as a disjunction, see {@link
   * AbstractMultiTermQueryConstantScoreWrapper#BOOLEAN_REWRITE_TERM_COUNT_THRESHOLD}.
   */
  private static final int MAX_CHEAP_DISJUNCTION_TERMS = 16;

  /**
   * Whether each clause is required and cheap to create: a {@link TermQuery}, or a disjunction of
   * at most {@link #MAX_CHEAP_DISJUNCTION_TERMS} {@link TermQuery}.
   */
  private final boolean[] cheapRequiredClauses;

  /**
   * Whether each clause is required and on the fixed list of {@link #isPrioritized}. {@link
   * #scorerSupplier} creates these clauses first. Null if there is no check.
   */
  private final boolean[] prioritizedRequiredClauses;

  /**
   * Whether this query has a cheap required clause and a clause that is not cheap. If so, {@link
   * #scorerSupplier} creates the prioritized required clauses, then creates and checks the cheap
   * required clauses, then creates the other clauses in their order.
   */
  private final boolean checkCheapRequiredClausesFirst;

  BooleanWeight(BooleanQuery query, IndexSearcher searcher, ScoreMode scoreMode, float boost)
      throws IOException {
    super(query);
    this.query = query;
    this.scoreMode = scoreMode;
    this.similarity = searcher.getSimilarity();
    weightedClauses = new ArrayList<>();
    for (BooleanClause c : query) {
      Weight w =
          searcher.createWeight(
              c.query(), c.isScoring() ? scoreMode : ScoreMode.COMPLETE_NO_SCORES, boost);
      weightedClauses.add(new WeightedBooleanClause(c, w));
    }
    cheapRequiredClauses = new boolean[weightedClauses.size()];
    boolean hasCheapRequiredClause = false;
    boolean hasOtherClause = false;
    for (int i = 0; i < weightedClauses.size(); ++i) {
      BooleanClause c = weightedClauses.get(i).clause;
      if (isCheap(c.query())) {
        cheapRequiredClauses[i] = c.isRequired();
        hasCheapRequiredClause |= c.isRequired();
      } else {
        hasOtherClause = true;
      }
    }
    checkCheapRequiredClausesFirst = hasCheapRequiredClause && hasOtherClause;
    prioritizedRequiredClauses =
        checkCheapRequiredClausesFirst ? new boolean[weightedClauses.size()] : null;
    if (prioritizedRequiredClauses != null) {
      for (int i = 0; i < weightedClauses.size(); ++i) {
        BooleanClause c = weightedClauses.get(i).clause;
        prioritizedRequiredClauses[i] = c.isRequired() && isPrioritized(c.query());
      }
    }
  }

  private static boolean isCheap(Query query) {
    if (query instanceof TermQuery) {
      return true;
    }
    if (query instanceof BooleanQuery bq
        && bq.clauses().isEmpty() == false
        && bq.clauses().size() <= MAX_CHEAP_DISJUNCTION_TERMS) {
      for (BooleanClause c : bq) {
        if (c.occur() != Occur.SHOULD || c.query() instanceof TermQuery == false) {
          return false;
        }
      }
      return true;
    }
    return false;
  }

  /**
   * Whether {@link #scorerSupplier} creates this query before the cheap clauses if it is a required
   * clause. This is a fixed list: a {@link PointRangeQuery}, an {@link IndexOrDocValuesQuery} over
   * a {@link PointRangeQuery}, or a disjunction of at most {@link #MAX_CHEAP_DISJUNCTION_TERMS} of
   * them. Such a query looks up no term, and it returns null at little cost if its range does not
   * intersect the values of the segment. We do not know the cost of a query that is not on this
   * list, so such a query keeps its place among the other clauses.
   */
  private static boolean isPrioritized(Query query) {
    if (isPointRange(query)) {
      return true;
    }
    if (query instanceof BooleanQuery bq
        && bq.clauses().isEmpty() == false
        && bq.clauses().size() <= MAX_CHEAP_DISJUNCTION_TERMS) {
      for (BooleanClause c : bq) {
        if (c.occur() != Occur.SHOULD || isPointRange(c.query()) == false) {
          return false;
        }
      }
      return true;
    }
    return false;
  }

  private static boolean isPointRange(Query query) {
    return query instanceof PointRangeQuery
        || (query instanceof IndexOrDocValuesQuery q
            && q.getIndexQuery() instanceof PointRangeQuery);
  }

  @Override
  public Explanation explain(LeafReaderContext context, int doc) throws IOException {
    final int minShouldMatch = query.getMinimumNumberShouldMatch();
    List<Explanation> subs = new ArrayList<>();
    List<Explanation> failingOptionals = new ArrayList<>();
    boolean fail = false;
    int matchCount = 0;
    int shouldMatchCount = 0;
    for (WeightedBooleanClause wc : weightedClauses) {
      Weight w = wc.weight;
      BooleanClause c = wc.clause;
      Explanation e = w.explain(context, doc);
      if (e.isMatch()) {
        if (c.isScoring()) {
          subs.add(e);
        } else if (c.isRequired()) {
          subs.add(
              Explanation.match(
                  0f,
                  "match on required clause, product of:",
                  Explanation.match(0f, Occur.FILTER + " clause"),
                  e));
        } else if (c.isProhibited()) {
          subs.add(
              Explanation.noMatch("match on prohibited clause (" + c.query().toString() + ")", e));
          fail = true;
        }
        if (!c.isProhibited()) {
          matchCount++;
        }
        if (c.occur() == Occur.SHOULD) {
          shouldMatchCount++;
        }
      } else if (c.isRequired()) {
        subs.add(
            Explanation.noMatch("no match on required clause (" + c.query().toString() + ")", e));
        fail = true;
      } else if (c.occur() == Occur.SHOULD) {
        failingOptionals.add(
            Explanation.noMatch("no match on optional clause (" + c.query().toString() + ")", e));
      }
    }
    if (fail) {
      return Explanation.noMatch(
          "Failure to meet condition(s) of required/prohibited clause(s)", subs);
    } else if (matchCount == 0) {
      subs.addAll(failingOptionals);
      return Explanation.noMatch("No matching clauses", subs);
    } else if (shouldMatchCount < minShouldMatch) {
      subs.addAll(failingOptionals);
      return Explanation.noMatch(
          "Failure to match minimum number of optional clauses: "
              + minShouldMatch
              + ", matched: "
              + shouldMatchCount,
          subs);
    } else {
      // Replicating the same floating-point errors as the scorer does is quite
      // complex (essentially because of how ReqOptSumScorer casts intermediate
      // contributions to the score to floats), so in order to make sure that
      // explanations have the same value as the score, we pull a scorer and
      // use it to compute the score.
      Scorer scorer = scorer(context);
      int advanced = scorer.iterator().advance(doc);
      assert advanced == doc;
      return Explanation.match(scorer.score(), "sum of:", subs);
    }
  }

  @Override
  public Matches matches(LeafReaderContext context, int doc) throws IOException {
    final int minShouldMatch = query.getMinimumNumberShouldMatch();
    List<Matches> matches = new ArrayList<>();
    int shouldMatchCount = 0;
    for (WeightedBooleanClause wc : weightedClauses) {
      Weight w = wc.weight;
      BooleanClause bc = wc.clause;
      Matches m = w.matches(context, doc);
      if (bc.isProhibited()) {
        if (m != null) {
          return null;
        }
      }
      if (bc.isRequired()) {
        if (m == null) {
          return null;
        }
        matches.add(m);
      }
      if (bc.occur() == Occur.SHOULD) {
        if (m != null) {
          matches.add(m);
          shouldMatchCount++;
        }
      }
    }
    if (shouldMatchCount < minShouldMatch) {
      return null;
    }
    return MatchesUtils.fromSubMatches(matches);
  }

  @Override
  public int count(LeafReaderContext context) throws IOException {
    final int numDocs = context.reader().numDocs();
    int positiveCount;
    if (query.isPureDisjunction()) {
      return optCount(context, Occur.SHOULD);
    }
    if ((query.getClauses(Occur.FILTER).isEmpty() == false
            || query.getClauses(Occur.MUST).isEmpty() == false)
        && query.getMinimumNumberShouldMatch() == 0) {
      positiveCount = reqCount(context);
    } else {
      // The query has a non-zero min-should match. We could handles some cases, e.g.
      // minShouldMatch=N and we can find N SHOULD clauses that match all docs, but are there
      // real-world queries that would benefit from Lucene handling this case?
      positiveCount = -1;
    }

    if (positiveCount == 0) {
      return 0;
    }

    int prohibitedCount = optCount(context, Occur.MUST_NOT);
    if (prohibitedCount == -1) {
      return -1;
    } else if (prohibitedCount == 0) {
      return positiveCount;
    } else if (prohibitedCount == numDocs) {
      return 0;
    } else if (positiveCount == numDocs) {
      return numDocs - prohibitedCount;
    } else {
      return -1;
    }
  }

  /**
   * Return the number of matches of required clauses, or -1 if unknown, or numDocs if there are no
   * required clauses.
   */
  private int reqCount(LeafReaderContext context) throws IOException {
    final int numDocs = context.reader().numDocs();
    int reqCount = numDocs;
    for (WeightedBooleanClause weightedClause : weightedClauses) {
      if (weightedClause.clause.isRequired() == false) {
        continue;
      }
      int count = weightedClause.weight.count(context);
      if (count == -1 || count == 0) {
        // If the count of one clause is unknown, then the count of the conjunction is unknown too.
        // If one clause doesn't match any docs then the conjunction doesn't match any docs either.
        return count;
      } else if (count == numDocs) {
        // the query matches all docs, it can be safely ignored
      } else if (reqCount == numDocs) {
        // all clauses seen so far match all docs, so the count of the new clause is also the count
        // of the conjunction
        reqCount = count;
      } else {
        // We have two clauses whose count is in [1, numDocs), we can't figure out the number of
        // docs that match the conjunction without running the query.
        return -1;
      }
    }
    return reqCount;
  }

  /**
   * Return the number of matches of optional clauses, or -1 if unknown, or 0 if there are no
   * optional clauses.
   */
  private int optCount(LeafReaderContext context, Occur occur) throws IOException {
    final int numDocs = context.reader().numDocs();
    int optCount = 0;
    boolean unknownCount = false;
    for (WeightedBooleanClause weightedClause : weightedClauses) {
      if (weightedClause.clause.occur() != occur) {
        continue;
      }
      int count = weightedClause.weight.count(context);
      if (count == -1) {
        // If one clause has a number of matches that is unknown, let's be more aggressive to check
        // whether remain clauses could match all docs.
        unknownCount = true;
        continue;
      } else if (count == numDocs) {
        // If either clause matches all docs, then the disjunction matches all docs.
        return count;
      } else if (count == 0) {
        // We can safely ignore this clause, it doesn't affect the count.
      } else if (optCount == 0) {
        // This is the first clause we see that has a non-zero count, it becomes the count of the
        // disjunction.
        optCount = count;
      } else {
        // We have two clauses whose count is in [1, numDocs), we can't figure out the number of
        // docs that match the disjunction without running the query.
        unknownCount = true;
      }
    }
    // If at least one of clauses has a number of matches that is unknown and no clause matches all
    // docs, then the number of matches of
    // the disjunction is unknown
    return unknownCount ? -1 : optCount;
  }

  @Override
  public boolean isCacheable(LeafReaderContext ctx) {
    if (query.clauses().size()
        > AbstractMultiTermQueryConstantScoreWrapper.BOOLEAN_REWRITE_TERM_COUNT_THRESHOLD) {
      // Disallow caching large boolean queries to not encourage users
      // to build large boolean queries as a workaround to the fact that
      // we disallow caching large TermInSetQueries.
      return false;
    }
    for (WeightedBooleanClause wc : weightedClauses) {
      Weight w = wc.weight;
      if (w.isCacheable(ctx) == false) return false;
    }
    return true;
  }

  @Override
  public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
    int minShouldMatch = query.getMinimumNumberShouldMatch();

    final Map<Occur, Collection<ScorerSupplier>> scorers = new EnumMap<>(Occur.class);
    for (Occur occur : Occur.values()) {
      scorers.put(occur, new ArrayList<>());
    }

    // A TermQuery may defer its terms dictionary lookup to ScorerSupplier#cost or #get, see
    // TermStates#get. Then a required term that does not exist in this segment still gives a
    // non-null ScorerSupplier, and the other clauses get created although the segment cannot
    // match. This can be costly, for example for a large disjunction or a multi-term query. So we
    // create the clauses in three steps, and we return early if a required clause matches no
    // document:
    // 1. The required clauses of a fixed list, see isPrioritized. Such a clause looks up no term,
    //    and it returns null at little cost if its range does not intersect the values of this
    //    segment.
    // 2. The cheap required clauses. We create all of them before we check the first one, so that
    //    their lookups can still run in parallel.
    // 3. All other clauses, in their order. We do not know the cost of such a clause, so the caller
    //    chooses its position with the clause order.
    final ScorerSupplier[] earlyScorers =
        checkCheapRequiredClausesFirst ? new ScorerSupplier[weightedClauses.size()] : null;
    if (earlyScorers != null) {
      for (int i = 0; i < earlyScorers.length; ++i) {
        if (prioritizedRequiredClauses[i]) {
          earlyScorers[i] = weightedClauses.get(i).weight.scorerSupplier(context);
          if (earlyScorers[i] == null) {
            return null;
          }
        }
      }
      for (int i = 0; i < earlyScorers.length; ++i) {
        if (cheapRequiredClauses[i]) {
          earlyScorers[i] = weightedClauses.get(i).weight.scorerSupplier(context);
          if (earlyScorers[i] == null) {
            return null;
          }
        }
      }
      for (int i = 0; i < earlyScorers.length; ++i) {
        // The cost of a TermQuery is its doc freq, and the cost of a disjunction of TermQuery is 0
        // if none of its terms exists. But a cost is only an estimate in general, for example a
        // QueryCache may wrap the supplier. So we return early only if the iterator confirms that
        // there is no match.
        if (cheapRequiredClauses[i] && earlyScorers[i].cost() == 0) {
          DocIdSetIterator iterator = earlyScorers[i].get(Long.MAX_VALUE).iterator();
          if (iterator.nextDoc() == DocIdSetIterator.NO_MORE_DOCS) {
            return null;
          }
          // The estimate was wrong. A ScorerSupplier gives its Scorer only once, so we create the
          // ScorerSupplier of this clause again.
          earlyScorers[i] = weightedClauses.get(i).weight.scorerSupplier(context);
          if (earlyScorers[i] == null) {
            return null;
          }
        }
      }
    }

    for (int i = 0; i < weightedClauses.size(); ++i) {
      WeightedBooleanClause wc = weightedClauses.get(i);
      Weight w = wc.weight;
      BooleanClause c = wc.clause;
      ScorerSupplier subScorer =
          earlyScorers != null && earlyScorers[i] != null
              ? earlyScorers[i]
              : w.scorerSupplier(context);
      if (subScorer == null) {
        if (c.isRequired()) {
          return null;
        }
      } else {
        scorers.get(c.occur()).add(subScorer);
      }
    }

    // scorer simplifications:

    if (scorers.get(Occur.SHOULD).size() == minShouldMatch) {
      // any optional clauses are in fact required
      scorers.get(Occur.MUST).addAll(scorers.get(Occur.SHOULD));
      scorers.get(Occur.SHOULD).clear();
      minShouldMatch = 0;
    }

    if (scorers.get(Occur.FILTER).isEmpty()
        && scorers.get(Occur.MUST).isEmpty()
        && scorers.get(Occur.SHOULD).isEmpty()) {
      // no required and optional clauses.
      return null;
    } else if (scorers.get(Occur.SHOULD).size() < minShouldMatch) {
      // either >1 req scorer, or there are 0 req scorers and at least 1
      // optional scorer. Therefore if there are not enough optional scorers
      // no documents will be matched by the query
      return null;
    }

    if (scoreMode.needsScores() == false
        && minShouldMatch == 0
        && scorers.get(Occur.MUST).size() + scorers.get(Occur.FILTER).size() > 0) {
      // Purely optional clauses are useless without scoring.
      scorers.get(Occur.SHOULD).clear();
    }

    return new BooleanScorerSupplier(
        this, scorers, scoreMode, minShouldMatch, context.reader().maxDoc());
  }
}
