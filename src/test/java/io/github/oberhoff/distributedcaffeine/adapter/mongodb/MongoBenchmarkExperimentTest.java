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
package io.github.oberhoff.distributedcaffeine.adapter.mongodb;

import io.github.oberhoff.distributedcaffeine.EndToEndBenchmark;
import io.github.oberhoff.distributedcaffeine.GapBenchmark;
import io.github.oberhoff.distributedcaffeine.MissBenchmark;
import io.github.oberhoff.distributedcaffeine.RefillBenchmark;
import io.github.oberhoff.distributedcaffeine.StoreDeadlineBenchmark;
import io.github.oberhoff.distributedcaffeine.experiments.ManyCachesExperiment;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import org.bson.Document;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The end-to-end benchmark (see {@link EndToEndBenchmark}) on MongoDB 9, a single-node replica set in a container.
 * Run with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(1_800)
@SuppressWarnings("java:S2699") // an experiment reports what it measures, it asserts nothing
class MongoBenchmarkExperimentTest {

    @Test
    void measures_the_operations_end_to_end() throws Exception {
        try (MongoTestDatabase ignored = MongoTestDatabase.start("mongo:9", MongoTopology.SINGLE_NODE_REPLICA_SET);
             MongoCacheBackend backend = new MongoCacheBackend()) {
            EndToEndBenchmark.run("MongoDB 9 (single-node replica set, local container)", backend);
        }
    }

    @Test
    void measures_a_deadline_for_store_calls() throws Exception {
        try (MongoTestDatabase ignored = MongoTestDatabase.start("mongo:9", MongoTopology.SINGLE_NODE_REPLICA_SET)) {
            StoreDeadlineBenchmark.run("MongoDB 9 (single-node replica set, local container)", MongoCacheBackend::new);
        }
    }

    @Test
    void measures_a_refill_while_serving() throws Exception {
        try (MongoTestDatabase ignored = MongoTestDatabase.start("mongo:9", MongoTopology.SINGLE_NODE_REPLICA_SET);
             MongoCacheBackend backend = new MongoCacheBackend()) {
            RefillBenchmark.run("MongoDB 9 (single-node replica set, local container)", backend, 3, 10_000,
                    100_000);
            RefillBenchmark.run("MongoDB 9 (single-node replica set, local container)", backend, 1_024, 10_000,
                    100_000);
        }
    }

    @Test
    void measures_catching_up_after_a_gap() {
        try (MongoTestDatabase ignored = MongoTestDatabase.start("mongo:9", MongoTopology.SINGLE_NODE_REPLICA_SET);
             MongoCacheBackend backend = new MongoCacheBackend()) {
            GapBenchmark.run("MongoDB 9 (single-node replica set, local container)", backend, 1_024, 10_000,
                    100_000);
        }
    }

    @Test
    void measures_a_miss_split_into_its_parts() {
        try (MongoTestDatabase ignored = MongoTestDatabase.start("mongo:9", MongoTopology.SINGLE_NODE_REPLICA_SET);
             MongoCacheBackend backend = new MongoCacheBackend()) {
            MissBenchmark.run("MongoDB 9 (single-node replica set, local container)", backend);
        }
    }

    // the server's operations (opcounters: the change stream's getMores among them), the experiment's own included
    @Test
    @Tag(ManyCachesExperiment.TAG)
    void measures_many_caches_on_one_store() throws Exception {
        try (MongoTestDatabase database = MongoTestDatabase.start("mongo:9", MongoTopology.SINGLE_NODE_REPLICA_SET)) {
            String collection = MongoTestDatabase.freshCollection();
            ManyCachesExperiment.run("MongoDB 9 (single-node replica set, local container)",
                    new ManyCachesExperiment.Backend() {
                        @Override
                        public Adapter<String, String> adapter(String discriminator) {
                            return MongoAdapter.newBuilder(database.client, "suite", collection)
                                    .withDiscriminator(discriminator).build();
                        }

                        @Override
                        public long serverOperations() {
                            Document counters = database.client.getDatabase("admin")
                                    .runCommand(new Document("serverStatus", 1)).get("opcounters", Document.class);
                            long sum = 0;
                            for (Object value : counters.values()) {
                                sum += ((Number) value).longValue();
                            }
                            return sum;
                        }
                    }, 1, 50, 100, 200);
        }
    }
}
