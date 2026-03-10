/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.streaming;

import org.opensearch.common.annotation.ExperimentalApi;

/**
 * Interface for {@link org.opensearch.search.aggregations.AggregationBuilder} implementations
 * that support streaming aggregation via Arrow Flight.
 *
 * <p>Implementing this interface allows an aggregation builder to participate in
 * stream-search eligibility checks in {@link FlushModeResolver#isStreamable}.
 * The corresponding {@link org.opensearch.search.aggregations.AggregatorFactory} should
 * also implement {@link StreamingCostEstimable} for cost-based flush mode decisions.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public interface StreamableAggregationBuilder {

    /**
     * Returns whether this aggregation builder's current configuration supports
     * streaming execution. Implementations should return {@code false} if any
     * configured option would be unsafe under per-segment flushing.
     *
     * @return true if this builder's configuration is safe for streaming
     */
    boolean supportsStreaming();
}
