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

/**
 * The Spring integration: {@link DistributedCaffeineCacheManager} in place of Spring's {@code CaffeineCacheManager}.
 * Requires {@code org.springframework:spring-context-support}. {@link DistributedCaffeineCacheMeterBinderProvider}
 * binds the caches' metrics through Spring Boot's cache metrics, and requires
 * {@code org.springframework.boot:spring-boot-cache} and {@code io.micrometer:micrometer-core} as well.
 *
 * @author Andreas Oberhoff
 * @see <a href="https://github.com/oberhoff/distributed-caffeine">Distributed Caffeine on GitHub</a>
 */
@NullMarked
package io.github.oberhoff.distributedcaffeine.integration.spring;

import org.jspecify.annotations.NullMarked;
