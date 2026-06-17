/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.streaming;

import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.search.aggregations.AbstractAggregationBuilder;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.aggregations.AggregatorFactory;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.CardinalityAggregationBuilder;
import org.opensearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.Map;

/**
 * Tests for FlushModeResolver settings, decideFlushMode, and isStreamable logic.
 */
public class FlushModeResolverTests extends OpenSearchTestCase {

    public void testSettingsDefaults() {
        assertEquals(100_000L, FlushModeResolver.STREAMING_MAX_ESTIMATED_BUCKET_COUNT.getDefault(Settings.EMPTY).longValue());
        assertEquals(0.01, FlushModeResolver.STREAMING_MIN_CARDINALITY_RATIO.getDefault(Settings.EMPTY).doubleValue(), 0.001);
        assertEquals(1000L, FlushModeResolver.STREAMING_MIN_ESTIMATED_BUCKET_COUNT.getDefault(Settings.EMPTY).longValue());
        assertEquals(1000, FlushModeResolver.STREAMING_AGGREGATION_MIN_SEGMENT_SIZE_SETTING.getDefault(Settings.EMPTY).intValue());
    }

    public void testDecideFlushModeNonStreamable() {
        StreamingCostMetrics nonStreamable = StreamingCostMetrics.nonStreamable();
        FlushMode result = FlushModeResolver.decideFlushMode(nonStreamable, FlushMode.PER_SHARD, 100_000);
        assertEquals(FlushMode.PER_SHARD, result);
    }

    public void testDecideFlushModeStreamable() {
        // topN=10 <= maxBucketCount=100_000, should stream
        StreamingCostMetrics streamable = new StreamingCostMetrics(true, 10);
        FlushMode result = FlushModeResolver.decideFlushMode(streamable, FlushMode.PER_SHARD, 100_000);
        assertEquals(FlushMode.PER_SEGMENT, result);
    }

    public void testDecideFlushModeTopNExceedsMax() {
        // topN=200_000 > maxBucketCount=100_000, should not stream
        StreamingCostMetrics highTopN = new StreamingCostMetrics(true, 200_000);
        FlushMode result = FlushModeResolver.decideFlushMode(highTopN, FlushMode.PER_SHARD, 100_000);
        assertEquals(FlushMode.PER_SHARD, result);
    }

    public void testDecideFlushModeTopNExactlyAtMax() {
        // topN=100_000 == maxBucketCount=100_000, should stream (<=)
        StreamingCostMetrics exactMatch = new StreamingCostMetrics(true, 100_000);
        FlushMode result = FlushModeResolver.decideFlushMode(exactMatch, FlushMode.PER_SHARD, 100_000);
        assertEquals(FlushMode.PER_SEGMENT, result);
    }

    public void testDecideFlushModeNeutralMetrics() {
        // Neutral metrics have topN=1, which is <= any reasonable max, so should stream
        StreamingCostMetrics neutral = StreamingCostMetrics.neutral();
        FlushMode result = FlushModeResolver.decideFlushMode(neutral, FlushMode.PER_SHARD, 100_000);
        assertEquals(FlushMode.PER_SEGMENT, result);
    }

    public void testDecideFlushModeSmallTopN() {
        // Very small topN (cardinality case), should stream
        StreamingCostMetrics smallTopN = new StreamingCostMetrics(true, 1);
        FlushMode result = FlushModeResolver.decideFlushMode(smallTopN, FlushMode.PER_SHARD, 100_000);
        assertEquals(FlushMode.PER_SEGMENT, result);
    }

    // --- isStreamable tests ---

    public void testIsStreamableWithTermsAggregation() {
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder().addAggregator(
            new TermsAggregationBuilder("terms").field("category")
        );
        assertTrue(FlushModeResolver.isStreamable(builder));
    }

    public void testIsStreamableWithTermsAndMetricSubAggs() {
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder().addAggregator(
            new TermsAggregationBuilder("terms").field("category")
                .subAggregation(new CardinalityAggregationBuilder("card").field("value"))
                .subAggregation(new MaxAggregationBuilder("max").field("value"))
        );
        assertTrue(FlushModeResolver.isStreamable(builder));
    }

    public void testIsStreamableWithNullAggregations() {
        assertFalse(FlushModeResolver.isStreamable(null));
    }

    public void testIsStreamableWithEmptyAggregations() {
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder();
        assertFalse(FlushModeResolver.isStreamable(builder));
    }

    public void testIsStreamableWithNonTermsNonStreamableAgg() {
        // A plain non-terms, non-StreamableAggregationBuilder should not be streamable
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder().addAggregator(new StubAggregationBuilder("stub", false));
        assertFalse(FlushModeResolver.isStreamable(builder));
    }

    public void testIsStreamableWithStreamableAggregationBuilder() {
        // StreamableAggregationBuilder that returns supportsStreaming=true should be streamable
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder().addAggregator(
            new StubStreamableAggregationBuilder("streamable", true)
        );
        assertTrue(FlushModeResolver.isStreamable(builder));
    }

    public void testIsStreamableWithStreamableAggregationBuilderReturnsFalse() {
        // StreamableAggregationBuilder that returns supportsStreaming=false should not be streamable
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder().addAggregator(
            new StubStreamableAggregationBuilder("streamable", false)
        );
        assertFalse(FlushModeResolver.isStreamable(builder));
    }

    public void testIsStreamableWithStreamableBuilderAndMetricSubAggs() {
        // StreamableAggregationBuilder with allowed metric sub-aggs should be streamable
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder().addAggregator(
            new StubStreamableAggregationBuilder("streamable", true).subAggregation(new MaxAggregationBuilder("max").field("value"))
        );
        assertTrue(FlushModeResolver.isStreamable(builder));
    }

    public void testIsStreamableWithStreamableBuilderAndDisallowedSubAggs() {
        // StreamableAggregationBuilder with a non-streamable, non-metric sub-agg should fail
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder().addAggregator(
            new StubStreamableAggregationBuilder("streamable", true).subAggregation(new StubAggregationBuilder("bad_sub", false))
        );
        assertFalse(FlushModeResolver.isStreamable(builder));
    }

    public void testIsStreamableWithStreamableBuilderAndStreamableSubAgg() {
        // StreamableAggregationBuilder with a StreamableAggregationBuilder sub-agg should pass
        AggregatorFactories.Builder builder = new AggregatorFactories.Builder().addAggregator(
            new StubStreamableAggregationBuilder("parent", true).subAggregation(new StubStreamableAggregationBuilder("child", true))
        );
        assertTrue(FlushModeResolver.isStreamable(builder));
    }

    // --- Stub AggregationBuilder for testing (not streamable) ---

    private static class StubAggregationBuilder extends AbstractAggregationBuilder<StubAggregationBuilder> {
        private final boolean unused;

        StubAggregationBuilder(String name, boolean unused) {
            super(name);
            this.unused = unused;
        }

        @Override
        protected AggregatorFactory doBuild(
            QueryShardContext queryShardContext,
            AggregatorFactory parent,
            AggregatorFactories.Builder subfactoriesBuilder
        ) throws IOException {
            throw new UnsupportedOperationException("stub");
        }

        @Override
        protected XContentBuilder internalXContent(XContentBuilder builder, Params params) throws IOException {
            return builder;
        }

        @Override
        public StubAggregationBuilder shallowCopy(AggregatorFactories.Builder factoriesBuilder, Map<String, Object> metadata) {
            return new StubAggregationBuilder(getName(), unused).setMetadata(metadata).subAggregations(factoriesBuilder);
        }

        @Override
        public String getType() {
            return "stub";
        }

        @Override
        public BucketCardinality bucketCardinality() {
            return BucketCardinality.NONE;
        }

        @Override
        protected void doWriteTo(StreamOutput out) throws IOException {}
    }

    // --- Stub AggregationBuilder that implements StreamableAggregationBuilder ---

    private static class StubStreamableAggregationBuilder extends AbstractAggregationBuilder<StubStreamableAggregationBuilder>
        implements
            StreamableAggregationBuilder {

        private final boolean streamable;

        StubStreamableAggregationBuilder(String name, boolean streamable) {
            super(name);
            this.streamable = streamable;
        }

        @Override
        public boolean supportsStreaming() {
            return streamable;
        }

        @Override
        protected AggregatorFactory doBuild(
            QueryShardContext queryShardContext,
            AggregatorFactory parent,
            AggregatorFactories.Builder subfactoriesBuilder
        ) throws IOException {
            throw new UnsupportedOperationException("stub");
        }

        @Override
        protected XContentBuilder internalXContent(XContentBuilder builder, Params params) throws IOException {
            return builder;
        }

        @Override
        public StubStreamableAggregationBuilder shallowCopy(AggregatorFactories.Builder factoriesBuilder, Map<String, Object> metadata) {
            return new StubStreamableAggregationBuilder(getName(), streamable).setMetadata(metadata).subAggregations(factoriesBuilder);
        }

        @Override
        public String getType() {
            return "stub_streamable";
        }

        @Override
        public BucketCardinality bucketCardinality() {
            return BucketCardinality.NONE;
        }

        @Override
        protected void doWriteTo(StreamOutput out) throws IOException {}
    }
}
