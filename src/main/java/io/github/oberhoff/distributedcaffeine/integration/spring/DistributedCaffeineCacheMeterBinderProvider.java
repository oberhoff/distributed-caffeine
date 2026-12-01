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

import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.integration.micrometer.DistributedCaffeineMetrics;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.cache.metrics.CacheMeterBinderProvider;
import org.springframework.cache.caffeine.CaffeineCache;
import org.springframework.core.Ordered;

/**
 * Binds the metrics of the caches a {@link DistributedCaffeineCacheManager} built, through Spring Boot's cache metrics:
 * each cache's local and distributed metrics, as {@link DistributedCaffeineMetrics} binds them, under the tags Spring
 * Boot gives. Declared as a bean beside the manager:
 * <pre>{@code
 * @Bean
 * DistributedCaffeineCacheMeterBinderProvider distributedCaffeineMetrics() {
 *     return new DistributedCaffeineCacheMeterBinderProvider();
 * }
 * }</pre>
 * Without it, Spring Boot binds the local metrics only. It comes before Spring Boot's own provider for Caffeine, and
 * leaves every cache that is not distributed to it. The meters carry the tag {@code cache} with the cache's name, and
 * Spring Boot's tags: {@code name}, the cache's name again, and {@code cache.manager}, the manager's bean name. As with
 * Caffeine, the counts need {@code recordStats()} on the builders. Spring Boot binds the caches known at startup, so
 * the caches to monitor are best fixed with {@code setCacheNames(...)}. Requires
 * {@code org.springframework.boot:spring-boot-cache} (Spring Boot 4) and {@code io.micrometer:micrometer-core}.
 *
 * @author Andreas Oberhoff
 */
public class DistributedCaffeineCacheMeterBinderProvider implements CacheMeterBinderProvider<CaffeineCache>, Ordered {

    /**
     * Constructs the provider.
     */
    public DistributedCaffeineCacheMeterBinderProvider() {
        // nothing to set up: a binder is made for each cache Spring Boot asks about
    }

    @Override
    public @Nullable MeterBinder getMeterBinder(CaffeineCache cache, Iterable<Tag> tags) {
        // the synchronous view in async mode as well (CaffeineCache's native cache); null hands any other cache on
        // to the next provider, Spring Boot's own for Caffeine
        if (cache.getNativeCache() instanceof DistributedCache<?, ?> distributed) {
            return new DistributedCaffeineMetrics(distributed, cache.getName(), tags);
        }
        return null;
    }

    // Spring Boot asks the providers in order and binds the first binder returned: before its own, which would bind
    // the local metrics alone
    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }
}
