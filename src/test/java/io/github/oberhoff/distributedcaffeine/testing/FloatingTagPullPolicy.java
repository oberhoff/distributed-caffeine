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
package io.github.oberhoff.distributedcaffeine.testing;
import org.testcontainers.images.AbstractImagePullPolicy;
import org.testcontainers.images.ImageData;
import org.testcontainers.utility.DockerImageName;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Pulls a cached image again where its tag floats ({@code mongo:9}, {@code redis:8}, {@code valkey/valkey:7.2},
 * {@code latest}): once per test JVM, so that a local run tests the image the tag names today, as a CI runner without a
 * cache does. A pull of an image that is current transfers no layers, only its manifest's digest is compared. Pinned
 * tags ({@code mongo:4.4.0}, {@code dragonfly:v2.0.2}) never change and are taken from the cache. Missing images are
 * pulled anyway ({@link AbstractImagePullPolicy}). Found 2026-11-24: {@code redis:8} became 8.12.0, which refuses
 * cluster mode without an option, while the local cache still held 8.10.3, so the local matrix passed and the nightly
 * failed. Set as Testcontainers' {@code pull.policy} in {@code testcontainers.properties}.
 *
 * @author Andreas Oberhoff
 */
public final class FloatingTagPullPolicy extends AbstractImagePullPolicy {

    private static final Set<String> PULLED = ConcurrentHashMap.newKeySet();

    @Override
    protected boolean shouldPullCached(DockerImageName imageName, ImageData localImageData) {
        return floating(imageName.getVersionPart()) && PULLED.add(imageName.asCanonicalNameString());
    }

    // a tag floats unless it names a version to its patch: three numeric parts, a "v" before them allowed, anything
    // after the third (a suffix such as "-alpine") ignored
    static boolean floating(String tag) {
        String version = tag.startsWith("v") ? tag.substring(1) : tag;
        String[] parts = version.split("\\.", 4);
        if (parts.length < 3) {
            return true;
        }
        return !(numeric(parts[0]) && numeric(parts[1]) && numeric(parts[2].split("\\D", 2)[0]));
    }

    private static boolean numeric(String part) {
        return !part.isEmpty() && part.chars().allMatch(Character::isDigit);
    }
}
