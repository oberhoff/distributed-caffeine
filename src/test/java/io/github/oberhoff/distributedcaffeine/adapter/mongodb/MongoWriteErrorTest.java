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

import com.mongodb.MongoBulkWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How a failed write of a batch is told to the cache, without a server: the errors a batch reports per write.
 *
 * @author Andreas Oberhoff
 */
class MongoWriteErrorTest {

    // a write failing per write as the primary steps down is the store not answering for a moment, retried, not a
    // refusal (the fresh audit, 2026-12-23); any other failure stays a refusal, mixed ones too
    @Test
    void a_write_failing_as_the_primary_steps_down_is_retried_not_refused() {
        StoreException stepDown = failure(11602, 189);
        assertThat(stepDown.isRefusal()).isFalse();
        assertThat(stepDown.isRetryable()).isTrue();
        assertThat(stepDown.isOutcomeUnknown()).isFalse();

        assertThat(failure(10107).isRefusal()).as("not the primary").isFalse();
        assertThat(failure(121).isRefusal()).as("a document failing validation").isTrue();
        assertThat(failure(121, 11602).isRefusal()).as("mixed").isTrue();
    }

    private static StoreException failure(int... codes) {
        List<BulkWriteError> errors = new java.util.ArrayList<>();
        for (int index = 0; index < codes.length; index++) {
            errors.add(new BulkWriteError(codes[index], "failed", new BsonDocument(), index));
        }
        MongoBulkWriteException e = new MongoBulkWriteException(BulkWriteResult.acknowledged(0, 0, 0, 0, List.of(),
                List.of()), errors, null, new ServerAddress(), Set.of());
        return MongoStore.failure("db.cache", e, errors);
    }
}
