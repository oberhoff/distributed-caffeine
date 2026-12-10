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
package io.github.oberhoff.distributedcaffeine.adapter.postgresql;

import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Whether a session that has just LISTENed receives every notification committed after its LISTEN returned, when the
 * session it replaces was terminated a moment before (what the listener's reconnect does): the nightly of 2026-12-10
 * lost one such write on PostgreSQL 12 only (VISION.md, the ledger). Raw pgjdbc, no cache; prints the notifications
 * missed per round. An experiment ({@code -Dexperiments=true}, the image by {@code -Dexperiment.image}, default
 * {@code postgres:12}).
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
// an experiment reports what it measures, over a fixed time per round
@SuppressWarnings({"SqlNoDataSourceInspection", "SqlSourceToSinkFlow", "java:S2699", "java:S2925"})
class PostgresListenRaceExperimentTest {

    private static final String CHANNEL = "race";
    private static final String APPLICATION = "race-listener";

    @Test
    void notifications_committed_after_a_listen_reach_it() throws Exception {
        String image = System.getProperty("experiment.image", "postgres:12");
        try (PostgresTestDatabase database = PostgresTestDatabase.start(image, PostgresTopology.SINGLE_SERVER)) {
            String url = database.jdbcUrl();
            // seq -> nanoTime the notifying statement started
            Map<Long, Long> started = new ConcurrentHashMap<>();
            AtomicLong next = new AtomicLong();
            AtomicBoolean running = new AtomicBoolean(true);
            Thread notifier = new Thread(() -> {
                try (Connection connection = DriverManager.getConnection(url, PostgresTestDatabase.USER,
                        PostgresTestDatabase.PASSWORD);
                     PreparedStatement statement = connection.prepareStatement("SELECT pg_notify(?, ?)")) {
                    while (running.get()) {
                        long seq = next.getAndIncrement();
                        started.put(seq, System.nanoTime());
                        statement.setString(1, CHANNEL);
                        statement.setString(2, Long.toString(seq));
                        statement.executeQuery().close();
                    }
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            });
            notifier.start();
            int rounds = Integer.getInteger("experiment.rounds", 300);
            int missedRounds = 0;
            long missedTotal = 0;
            Connection previous = null;
            try {
                for (int round = 0; round < rounds; round++) {
                    if (previous != null) {
                        database.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE "
                                + "application_name = '" + APPLICATION + "'");
                    }
                    Connection listening = DriverManager.getConnection(url + (url.contains("?") ? "&" : "?")
                            + "ApplicationName=" + APPLICATION, PostgresTestDatabase.USER,
                            PostgresTestDatabase.PASSWORD);
                    listening.setAutoCommit(true);
                    try (Statement statement = listening.createStatement()) {
                        statement.execute("LISTEN " + CHANNEL);
                    }
                    long listened = System.nanoTime();
                    long upTo = next.get();
                    Thread.sleep(150);
                    long until = next.get() - 50; // the last ones may still be on their way
                    Set<Long> received = new HashSet<>();
                    // the notifier never stops: read until everything up to 'until' had time to arrive
                    long deadline = System.nanoTime() + 300_000_000L;
                    while (System.nanoTime() < deadline) {
                        PGNotification[] notifications =
                                listening.unwrap(PGConnection.class).getNotifications(50);
                        if (notifications != null) {
                            for (PGNotification notification : notifications) {
                                received.add(Long.parseLong(notification.getParameter()));
                            }
                        }
                    }
                    long missed = 0;
                    long firstMissed = -1;
                    for (long seq = upTo; seq < until; seq++) {
                        Long at = started.get(seq);
                        if (at != null && at > listened && !received.contains(seq)) {
                            missed++;
                            if (firstMissed < 0) {
                                firstMissed = seq;
                            }
                        }
                    }
                    if (missed > 0) {
                        missedRounds++;
                        missedTotal += missed;
                        System.out.printf("ROUND %d: missed %d of %d committed after LISTEN, the first %d (%d after"
                                + " the LISTEN's first)%n", round, missed, until - upTo, firstMissed,
                                firstMissed - upTo);
                    }
                    if (previous != null) {
                        try {
                            previous.close();
                        } catch (SQLException ignored) {
                            // terminated
                        }
                    }
                    previous = listening;
                    started.keySet().removeIf(seq -> seq < upTo);
                }
            } finally {
                running.set(false);
                notifier.join();
                if (previous != null) {
                    previous.close();
                }
            }
            System.out.printf("RESULT %s: %d of %d rounds missed notifications committed after LISTEN, %d in all%n",
                    image, missedRounds, rounds, missedTotal);
        }
    }
}
