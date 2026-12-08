/*
 * Copyright © 2023-2026 Dr. Andreas Oberhoff (All rights reserved)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.oberhoff.distributedcaffeine.adapter.redis;

import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeedContractTest;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.RecordingListener;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.Awaiting;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The change feed contract on Redis or Valkey, on the server of the enclosing image: the cache's stream read by the
 * shared reader; a gap induced as a skipped number, a loss by closing the reader's connection under it.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
abstract class RedisChangeFeedContractTest extends ChangeFeedContractTest {

    // the tests' own commands on the server or cluster of the enclosing image
    protected abstract RedisClusterCommands<String, String> admin();

    // the binding under test: a driver of the server's client of its library
    protected abstract RedisDriver driver();

    // a client of the library under test of its own, whose commands time out after the given time; null where the
    // enclosing topology offers none
    @SuppressWarnings("java:S1172") // a hook: the overrides use the timeout, this default has no client to give it to
    protected RedisOutage.@Nullable Client clientTimingOutAfter(Duration timeout) {
        return null;
    }

    @Override
    protected Fixture createFixture() {
        return RedisStoreContractTest.fixture(admin(), driver());
    }

    // the reader shared per driver ends with its last subscription: no thread or connection left behind
    @Test
    void the_shared_reader_ends_with_its_last_subscription() {
        int before = RedisFeed.openReaders();
        Store store = open();
        ChangeSubscription first = subscribe(store, new RecordingListener());
        ChangeSubscription second = subscribe(store, new RecordingListener());
        assertThat(RedisFeed.openReaders()).as("one reader for both").isEqualTo(before + 1);

        first.close();
        assertThat(RedisFeed.openReaders()).as("still reading for the other").isEqualTo(before + 1);
        second.close();
        assertThat(RedisFeed.openReaders()).isEqualTo(before);
    }

    // a client whose own command timeout is no longer than the feed's block time (a second): a read finding nothing for
    // that long failed as a timeout, the delivery reported lost while nothing was written (found 2026-12-07 with
    // Lettuce: the tests' clients of Sentinel and of a cluster, at a second, lost it every few seconds; at half a
    // second every read does)
    @Test
    void a_client_timing_out_within_the_block_time_reads_a_quiet_stream_without_a_loss() throws Exception {
        RedisOutage.Client client = clientTimingOutAfter(Duration.ofMillis(500));
        assumeTrue(client != null, "no client of its own here");
        try (AutoCloseable ignoredClient = client.client(); Store store = RedisAdapter.newBuilder(client.driver(), RedisTestServer.freshName())
                .build().createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY))) {
            RecordingListener listener = new RecordingListener();
            try (ChangeSubscription ignored = ((ChangeFeed) store).subscribe(listener)) {
                // several block times without a write
                Awaiting.pause(5_000);
                assertThat(listener.losses()).as("losses while nothing was written").isZero();

                long version = written(store, entry("h1", "v1"));
                assertThat(listener.await(m -> !m.isEmpty(), TIMEOUT)).as("still delivering")
                        .allMatch(m -> m.version() == version);
                assertThat(listener.losses()).isZero();
            }
        }
    }
}
