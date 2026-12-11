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
package io.github.oberhoff.distributedcaffeine.interop;

import com.mongodb.client.MongoClient;
import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.DistributedPolicy;
import io.github.oberhoff.distributedcaffeine.DistributionMode;
import io.github.oberhoff.distributedcaffeine.StoreConfigurer;
import io.github.oberhoff.distributedcaffeine.adapter.jdbc.MariaDbAdapter;
import io.github.oberhoff.distributedcaffeine.adapter.jdbc.MySqlAdapter;
import io.github.oberhoff.distributedcaffeine.adapter.mongodb.MongoAdapter;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresAdapter;
import io.github.oberhoff.distributedcaffeine.adapter.redis.LettuceRedis;
import io.github.oberhoff.distributedcaffeine.adapter.redis.RedisAdapter;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.lettuce.core.RedisClient;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import javax.sql.DataSource;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.BiFunction;

/**
 * One cache instance of whichever library version its class loader finds: the test loads this class twice, once with
 * the current classes and once with a released jar ({@link InteropLoader}), and talks to both through the JDK's
 * {@link BiFunction} (a command and its arguments), as no library type is the same class in both. It uses only what
 * both versions have under the same name; what was renamed since is looked up ({@link #withMaximumAge}).
 *
 * @author Andreas Oberhoff
 */
@NullMarked
public final class InteropPeer implements BiFunction<String, Object[], @Nullable Object> {

    private final DistributedCache<String, String> cache;

    /**
     * Builds the cache instance.
     *
     * @param store      the store: PostgreSQL, MariaDB, MySQL, MongoDB or Redis
     * @param connection the third-party client both versions share: a data source, a MongoDB or a Lettuce client
     * @param name       the cache's table, collection or keyspace
     * @param mode       the distribution mode's name
     * @param age        the maximum age
     * @param size       the maximum size in the store
     * @param beat       the heartbeat interval
     */
    public InteropPeer(String store, Object connection, String name, String mode, Duration age, long size,
                       Duration beat) {
        Adapter<String, String> adapter = switch (store) {
            case "PostgreSQL" -> PostgresAdapter.newBuilder((DataSource) connection, "interop", name).build();
            case "MariaDB" -> MariaDbAdapter.newBuilder((DataSource) connection, name).build();
            case "MySQL" -> MySqlAdapter.newBuilder((DataSource) connection, name).build();
            case "MongoDB" -> MongoAdapter.newBuilder((MongoClient) connection, "interop", name).build();
            case "Redis" -> RedisAdapter.newBuilder(LettuceRedis.of((RedisClient) connection), name).build();
            default -> throw new IllegalArgumentException(store);
        };
        this.cache = DistributedCaffeine.newBuilder(adapter)
                .withDistributionMode(DistributionMode.valueOf(mode))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(configurer -> withMaximumAge(configurer, age).withMaximumSize(size)
                        .withMaintenanceInterval(Duration.ofMillis(200)).withHeartbeatInterval(beat)
                        .withPollInterval(Duration.ofMillis(50)))
                .build();
    }

    // renamed after 0.10.0
    private static StoreConfigurer<String, String> withMaximumAge(StoreConfigurer<String, String> store,
                                                                  Duration age) {
        for (String name : new String[] {"expireEverywhereAfterWrite", "withMaximumAge"}) {
            try {
                Method method = StoreConfigurer.class.getMethod(name, Duration.class);
                method.invoke(store, age);
                return store;
            } catch (NoSuchMethodException e) {
                // the other version's name
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
        throw new IllegalStateException("neither name of the maximum age found");
    }

    @Override
    public @Nullable Object apply(String command, Object[] arguments) {
        return switch (command) {
            case "put" -> {
                cache.put((String) arguments[0], (String) arguments[1]);
                yield null;
            }
            case "putAll" -> {
                @SuppressWarnings("unchecked")
                Map<String, String> entries = (Map<String, String>) arguments[0];
                cache.putAll(entries);
                yield null;
            }
            case "get" -> cache.getIfPresent((String) arguments[0]);
            case "held" -> cache.policy().getIfPresentQuietly((String) arguments[0]);
            case "append" -> cache.asMap().merge((String) arguments[0], (String) arguments[1], String::concat);
            case "invalidate" -> {
                cache.invalidate((String) arguments[0]);
                yield null;
            }
            case "invalidateAll" -> {
                cache.invalidateAll();
                yield null;
            }
            case "stored" -> cache.distributedPolicy().store().get((String) arguments[0]) != null;
            case "storeSize" -> storeSize();
            case "state" -> cache.distributedPolicy().synchronizationState().name();
            case "gaps" -> cache.distributedStats().gapCount();
            case "source" -> DistributedCaffeine.class.getProtectionDomain().getCodeSource().getLocation().toString();
            case "close" -> {
                cache.close();
                yield null;
            }
            default -> throw new IllegalArgumentException(command);
        };
    }

    // the store's size shared through its reserved row, which 0.10.0 does not have: null there, or while not known yet
    private @Nullable Object storeSize() {
        try {
            OptionalLong size = (OptionalLong) DistributedPolicy.Store.class.getMethod("estimatedSize")
                    .invoke(cache.distributedPolicy().store());
            return size.isPresent() ? size.getAsLong() : null;
        } catch (NoSuchMethodException e) {
            return null;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
