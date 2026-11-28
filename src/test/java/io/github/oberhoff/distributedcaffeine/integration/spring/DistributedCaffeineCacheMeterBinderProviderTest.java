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
package io.github.oberhoff.distributedcaffeine.integration.spring;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.search.Search;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.cache.autoconfigure.metrics.CacheMetricsAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The provider under Spring Boot's cache metrics auto-configuration: the distributed caches bound with all their
 * metrics, before Spring Boot's own provider for Caffeine, which keeps every other cache.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
class DistributedCaffeineCacheMeterBinderProviderTest {

    private static final InMemoryDatabase DATABASE = new InMemoryDatabase();

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(CacheMetricsAutoConfiguration.class))
            .withUserConfiguration(Caches.class);

    @Configuration(proxyBeanMethods = false)
    static class Caches {

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        DistributedCaffeineCacheManager cacheManager() {
            DistributedCaffeineCacheManager manager = new DistributedCaffeineCacheManager(name -> DistributedCaffeine
                    .newBuilder(settings -> DATABASE.openStore(name))
                    .withCaffeine(CaffeineConfigurer::recordStats));
            manager.setCacheNames(List.of("orders"));
            manager.registerCustomCache("plain", Caffeine.newBuilder().recordStats().build());
            return manager;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class Provider {

        @Bean
        DistributedCaffeineCacheMeterBinderProvider distributedCaffeineMetrics() {
            return new DistributedCaffeineCacheMeterBinderProvider();
        }
    }

    private static Search search(MeterRegistry registry, String name, String cache) {
        // the tags Spring Boot gives, and the cache's name as Micrometer's Caffeine metrics tag it
        return registry.find(name).tags("cache", cache, "name", cache, "cache.manager", "cacheManager");
    }

    @Test
    void binds_the_local_and_the_distributed_metrics_of_the_distributed_caches() {
        runner.withUserConfiguration(Provider.class).run(context -> {
            MeterRegistry registry = context.getBean(MeterRegistry.class);

            assertThat(search(registry, "cache.gets", "orders").functionCounters()).hasSize(2);
            assertThat(search(registry, "cache.store.reads", "orders").functionTimer()).isNotNull();
            assertThat(search(registry, "cache.synchronization.state", "orders").tag("state", "synchronized")
                    .gauge()).isNotNull().satisfies(gauge -> assertThat(gauge.value()).isEqualTo(1));
            // a plain Caffeine cache left to Spring Boot's own provider
            assertThat(search(registry, "cache.gets", "plain").functionCounters()).hasSize(2);
            assertThat(search(registry, "cache.synchronization.state", "plain").gauges()).isEmpty();
        });
    }

    @Test
    void without_it_spring_boot_binds_the_local_metrics_only() {
        runner.run(context -> {
            MeterRegistry registry = context.getBean(MeterRegistry.class);

            assertThat(search(registry, "cache.gets", "orders").functionCounters()).hasSize(2);
            assertThat(search(registry, "cache.store.reads", "orders").functionTimer()).isNull();
            assertThat(search(registry, "cache.synchronization.state", "orders").gauges()).isEmpty();
        });
    }
}
