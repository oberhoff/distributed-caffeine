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

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoSocketWriteException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteError;
import com.mongodb.client.MongoClient;
import io.github.oberhoff.distributedcaffeine.spi.DriverErrorContractTest;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;

import java.io.IOException;
import java.time.Duration;
import java.util.Set;

/**
 * The errors of MongoDB, as its driver reports them.
 *
 * @author Andreas Oberhoff
 */
class MongoDriverErrorTest extends DriverErrorContractTest {

    private static final ServerAddress SERVER = new ServerAddress();

    @Override
    protected void errors() {
        MongoException conflict = command(112, "WriteConflict");
        conflict.addLabel("TransientTransactionError");
        reported(Situation.ROLLED_BACK, conflict);
        MongoException notPrimary = new MongoNotPrimaryException(response(10107, "not primary"), SERVER);
        notPrimary.addLabel("NoWritesPerformed");
        reported(Situation.DEMOTED, notPrimary);
        reported(Situation.RESTARTING, new MongoNodeIsRecoveringException(response(91, "shutdown in progress"), SERVER),
                write(11600, "interrupted at shutdown"), write(11602, "interrupted due to a step down"));
        reported(Situation.CONNECTION_LOST, new MongoSocketReadException("Prematurely reached end of stream", SERVER),
                new MongoSocketWriteException("Exception sending message", SERVER, new IOException("Broken pipe")));
        reported(Situation.NOT_CONNECTED, new MongoSocketOpenException("Exception opening socket", SERVER,
                new IOException("Connection refused")));
        never(Situation.POOL_EXHAUSTED, "told as a MongoTimeoutException, as no answer is (NO_ANSWER)");
        reported(Situation.NO_ANSWER, new MongoTimeoutException("Timed out while waiting for a server"));
        reported(Situation.VALUE_REFUSED, write(121, "Document failed validation"), command(10334, "BSONObj size"));
        reported(Situation.NO_ROOM, command(14031, "OutOfDiskSpace"));
        reported(Situation.CREDENTIALS_REFUSED, command(13, "not authorized"), command(18, "Authentication failed"));
        reported(Situation.UNUSABLE, command(40324, "Unrecognized pipeline stage name"));
        reported(Situation.DRIVER_FAILS, new IllegalStateException("a bug of the driver"));
    }

    private static BsonDocument response(int code, String message) {
        return new BsonDocument("ok", new BsonInt32(0)).append("code", new BsonInt32(code))
                .append("errmsg", new BsonString(message));
    }

    private static MongoException command(int code, String message) {
        return new MongoCommandException(response(code, message), SERVER);
    }

    private static MongoException write(int code, String message) {
        return new MongoWriteException(new WriteError(code, message, new BsonDocument()), SERVER, Set.of());
    }

    @Override
    protected Store failing(Situation situation, Exception error) {
        return new MongoStore(client(error), location(), Duration.ofSeconds(5));
    }

    @Override
    protected Runnable opening(Situation situation, Exception error) {
        return () -> MongoSchema.ensure(client(error), location(), false, Duration.ofSeconds(5));
    }

    private static MongoLocation location() {
        return new MongoLocation("db", "cache", "d", Format.TEXT, Format.TEXT);
    }

    private static MongoClient client(Exception error) {
        return fake(MongoClient.class, (method, arguments) -> {
            // what reaches the server: the writes, a command, and a find once it is read
            if (Set.of("findOneAndUpdate", "bulkWrite", "updateOne", "iterator", "cursor", "forEach", "into", "first",
                    "runCommand").contains(method)) {
                throw error;
            }
            return null;
        });
    }
}
