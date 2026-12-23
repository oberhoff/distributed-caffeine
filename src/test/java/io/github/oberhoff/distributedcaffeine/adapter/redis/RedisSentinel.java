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

import com.github.dockerjava.api.command.ConnectToNetworkCmd;
import com.github.dockerjava.api.command.DisconnectFromNetworkCmd;
import com.github.dockerjava.api.command.InspectContainerCmd;
import com.github.dockerjava.api.command.KillContainerCmd;
import com.github.dockerjava.api.command.StartContainerCmd;
import com.github.dockerjava.api.model.ContainerNetwork;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ulimit;
import io.github.oberhoff.distributedcaffeine.testing.Ports;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;
import io.lettuce.core.internal.HostAndPort;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.MappingSocketAddressResolver;
import io.lettuce.core.sentinel.api.StatefulRedisSentinelConnection;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.RedisSentinelClient;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;

/**
 * A primary, a replica and a Sentinel watching them ({@code primary}, quorum 1, a primary down after 1 s), on a
 * network of their own, each listening on a free host port published as the same port, so that an address Sentinel
 * reports (a container's IP and its port) reaches the node from here once mapped to {@code 127.0.0.1}, which the
 * client's resources do. A failover can be forced.
 *
 * @author Andreas Oberhoff
 */
final class RedisSentinel implements RedisTopology, AutoCloseable {

    static final String PRIMARY = "primary";
    private static final Duration FAILOVER = Duration.ofSeconds(60);
    // longer than Sentinel's down-after time (a second here), so that a failover a pause set off has started
    private static final Duration SETTLED = Duration.ofSeconds(2);

    final String image;
    final ClientResources resources = ClientResources.builder()
            .socketAddressResolver(MappingSocketAddressResolver.create(
                    (Function<HostAndPort, HostAndPort>) address -> HostAndPort.of("127.0.0.1", address.getPort())))
            .build();
    // through Sentinel, as a user's would be: Lettuce's, Jedis's and Redisson's, each mapping the addresses Sentinel
    // reports
    final RedisClient client;
    final RedisSentinelClient jedis;
    final RedissonClient redisson;
    // the tests' own, to each node directly
    private final RedisClient admin = RedisClient.create();
    private final Network network = Network.newNetwork();
    // node 0 is on this one too, which nothing else is on: cut off from the network of the others, it is still reached
    // from here (split). Docker publishes a container's ports through the first of its networks by name, hence the name
    private final Network outside = Network.builder().createNetworkCmdModifier(cmd ->
            cmd.withName("0-outside-" + UUID.randomUUID())).build();
    private final List<GenericContainer<?>> nodes = new ArrayList<>();
    private final List<Integer> ports;
    // the tests' own connections to each data node, opened on first use (primaryCommands)
    private final Map<Integer, StatefulRedisConnection<String, String>> directs = new ConcurrentHashMap<>();
    // the node kill() killed, until revived
    private int killed = -1;

    RedisSentinel(String image) {
        this.image = image;
        this.ports = Ports.startOnFree(3, this::start);
        // a Kvrocks or Dragonfly replica logs nothing when it caught up, so its start is not waited for that
        if (kvrocks() || dragonfly()) {
            awaitInSync();
        }
        this.client = RedisClient.create(resources, RedisURI.Builder.sentinel("127.0.0.1", ports.get(2), PRIMARY)
                .build());
        this.jedis = jedisClient();
        Config config = new Config();
        config.useSentinelServers()
                .setMasterName(PRIMARY)
                .addSentinelAddress("redis://127.0.0.1:" + ports.get(2))
                .setCheckSentinelsList(false)
                .setSentinelsDiscovery(false)
                .setNatMapper(address -> new org.redisson.misc.RedisURI(address.getScheme(), "127.0.0.1",
                        address.getPort()));
        this.redisson = Redisson.create(config);
    }

    // a node's IP on the topology's network
    private String ip(GenericContainer<?> node) {
        try (InspectContainerCmd inspect = node.getDockerClient().inspectContainerCmd(node.getContainerId())) {
            return inspect.exec().getNetworkSettings().getNetworks().values().stream()
                    .filter(on -> network.getId().equals(on.getNetworkID())).findFirst()
                    .map(on -> String.valueOf(on.getIpAddress())).orElse("none");
        }
    }

    // Redis 6.2.0's Sentinel never registers the old primary as a replica after the failover (no "+slave" line for it),
    // so never converts it when it returns; under load the topology then stayed broken for every later test (found:
    // Sentinel naming a replica as the primary). Fixed in later 6.2 releases, which kill and revive
    @Override
    public boolean revives() {
        return !image.equals("redis:6.2.0");
    }

    // the host port of the node Sentinel names the replica now
    int replicaPort() {
        return ports.get(1 - primary());
    }

    // Jedis asks Sentinel for the primary while being built, and fails at once where Sentinel does not name one yet
    // (found: "All sentinels down" right after Sentinel logged its monitor): built once Sentinel does
    private RedisSentinelClient jedisClient() {
        require(() -> {
            try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
                return sentinel.sync().getMasterAddrByName(PRIMARY) != null;
            } catch (RuntimeException e) {
                return false;
            }
        }, "Sentinel naming the primary");
        return RedisSentinelClient.builder()
                .masterName(PRIMARY)
                .sentinels(Set.of(new redis.clients.jedis.HostAndPort("127.0.0.1", ports.get(2))))
                .clientConfig(DefaultJedisClientConfig.builder()
                        .hostAndPortMapper(address -> new redis.clients.jedis.HostAndPort("127.0.0.1",
                                address.getPort()))
                        .build())
                .build();
    }

    // node 0 the primary, node 1 its replica, node 2 Sentinel; on failure, what was started is stopped again
    private void start(List<Integer> chosen) {
        nodes.clear();
        boolean foreign = kvrocks() || dragonfly();
        String server = image.startsWith("valkey") ? "valkey-server" : "redis-server";
        String ready = "(?is).*ready to accept connections.*";
        int primary = chosen.get(0);
        int replica = chosen.get(1);
        try {
            // the primary first: Kvrocks and Dragonfly follow their primary by address only, so the replica needs its
            // IP
            GenericContainer<?> first = foreign
                    ? node(image, "node0", primary, ready, "--port", String.valueOf(primary))
                    : node(image, "node0", primary, ready, server, "--port", String.valueOf(primary));
            nodes.add(first);
            first.start();
            if (!foreign) {
                join(first);
            }
            String primaryAddress = foreign ? ip(first) : "node0";
            if (kvrocks()) {
                // Kvrocks takes the primary as one option value
                nodes.add(node(image, "node1", replica, ready, "--port", String.valueOf(replica), "--slaveof",
                        primaryAddress + " " + primary));
            } else if (dragonfly()) {
                nodes.add(node(image, "node1", replica, ready, "--port", String.valueOf(replica),
                        "--replicaof=" + primaryAddress + ":" + primary));
            } else {
                nodes.add(node(image, "node1", replica, "(?is).*sync: Finished with success.*", server, "--port",
                        String.valueOf(replica), "--replicaof", "node0", String.valueOf(primary)));
            }
            // Sentinel is Redis's own, also over Kvrocks and Dragonfly
            String sentinelImage = foreign ? "redis:8" : image;
            String sentinelServer = foreign ? "redis-server" : server;
            String configuration = String.join("\\n", "port " + chosen.get(2), "sentinel resolve-hostnames yes",
                    "sentinel monitor " + PRIMARY + " " + primaryAddress + " " + primary + " 1",
                    "sentinel down-after-milliseconds " + PRIMARY + " 1000",
                    "sentinel failover-timeout " + PRIMARY + " 5000");
            nodes.add(node(sentinelImage, "node2", chosen.get(2), "(?is).*\\+monitor master.*", "sh", "-c",
                    "printf '" + configuration + "\\n' > /tmp/sentinel.conf && exec " + sentinelServer
                            + " /tmp/sentinel.conf --sentinel"));
            for (GenericContainer<?> node : nodes.subList(1, nodes.size())) {
                node.start();
            }
        } catch (RuntimeException e) {
            nodes.forEach(GenericContainer::stop);
            throw e;
        }
    }

    private boolean kvrocks() {
        return image.contains("kvrocks");
    }

    private boolean dragonfly() {
        return image.contains("dragonfly");
    }

    // Dragonfly (logging to a file) waited for by its port, with the locked memory its docs ask for; the others by
    // their log
    @SuppressWarnings("resource") // the nodes are stopped with the topology
    private GenericContainer<?> node(String nodeImage, String alias, int port, String ready, String... command) {
        boolean dragonflyNode = nodeImage.contains("dragonfly");
        return new GenericContainer<>(nodeImage)
                // node 0 starts on the network reached from outside and joins the others' then
                .withNetwork(alias.equals("node0") && !kvrocks() && !dragonfly() ? outside : network)
                .withNetworkAliases(alias)
                .withCommand(command)
                .withExposedPorts(port)
                .withCreateContainerCmdModifier(cmd -> {
                    HostConfig host = Objects.requireNonNull(cmd.getHostConfig()).withPortBindings(new PortBinding(
                            com.github.dockerjava.api.model.Ports.Binding.bindPort(port), ExposedPort.tcp(port)));
                    if (dragonflyNode) {
                        host.withUlimits(List.of(new Ulimit("memlock", -1L, -1L)));
                    }
                    cmd.withHostConfig(host);
                })
                .waitingFor(dragonflyNode ? Wait.forListeningPort() : Wait.forLogMessage(ready, 1));
    }

    // Kvrocks's and Dragonfly's Lua have no redis.set_repl, so a write cannot be kept from the replica on demand
    @Override
    public boolean losesWritesOnDemand() {
        return !kvrocks() && !dragonfly();
    }

    // a connection to one data node directly, whatever its role
    StatefulRedisConnection<String, String> direct(int node) {
        return admin.connect(RedisURI.create("redis://127.0.0.1:" + ports.get(node)));
    }

    // the tests' own commands on the node Sentinel names as the primary now, over a connection kept until close
    @SuppressWarnings("resource") // kept in directs for the topology's lifetime and closed by close()
    RedisClusterCommands<String, String> primaryCommands() {
        return directs.computeIfAbsent(primary(), this::direct).sync();
    }

    private StatefulRedisSentinelConnection<String, String> sentinel() {
        return admin.connectSentinel(RedisURI.create("redis://127.0.0.1:" + ports.get(2)));
    }

    // the node Sentinel names as the primary now (0 or 1), whatever the key
    @Override
    public int primary(String key) {
        return primary();
    }

    private int primary() {
        try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
            SocketAddress address = sentinel.sync().getMasterAddrByName(PRIMARY);
            return ports.indexOf(((InetSocketAddress) address).getPort());
        }
    }

    // right after a failover the new replica resynchronises for a while, its link down; a write meanwhile reaches it
    // only later, and a failover before that loses the write (found: a test relying on replication lost its own value)
    @Override
    public void awaitInSync(String key) {
        awaitInSync();
    }

    private void awaitInSync() {
        require(() -> inSync(primary()), "the replica in sync with the primary");
    }

    private boolean inSync(int primary) {
        Map<String, String> leading = replication(primary);
        Map<String, String> following = replication(1 - primary);
        if (!"up".equals(following.get("master_link_status"))) {
            return false;
        }
        // Dragonfly reports no offsets, but its replicas' state and lag on the primary
        if (leading.get("master_repl_offset") == null) {
            String described = String.valueOf(leading.get("slave0"));
            return described.contains("state=online") && described.contains("lag=0");
        }
        return Long.parseLong(following.getOrDefault("master_repl_offset", "-1"))
                >= Long.parseLong(leading.get("master_repl_offset"));
    }

    // after a pause of every node: the primary Sentinel names the only one, the other its replica in sync, and so for
    // longer than Sentinel's down-after time, as a failover the pause set off starts only once Sentinel runs again.
    // Until Sentinel turns the old primary into the new one's replica, both take writes, and the old one's are lost
    @Override
    public void awaitSettled() {
        long[] since = {0};
        require(() -> {
            boolean settled;
            try {
                int primary = primary();
                settled = "master".equals(role(primary)) && "slave".equals(role(1 - primary)) && inSync(primary);
            } catch (RuntimeException e) {
                settled = false;
            }
            if (!settled) {
                since[0] = 0;
                return false;
            }
            long now = System.nanoTime();
            if (since[0] == 0) {
                since[0] = now;
            }
            return now - since[0] >= SETTLED.toNanos();
        }, "one primary, as Sentinel names it, its replica in sync, for " + SETTLED.toSeconds() + " s on end");
    }

    private Map<String, String> replication(int node) {
        try (StatefulRedisConnection<String, String> direct = direct(node)) {
            Map<String, String> fields = new java.util.LinkedHashMap<>();
            direct.sync().info("replication").lines().filter(line -> line.contains(":")).forEach(line ->
                    fields.put(line.substring(0, line.indexOf(':')), line.substring(line.indexOf(':') + 1).trim()));
            // unmodifiable, as the answer where the node does not answer (Map.of)
            return Collections.unmodifiableMap(fields);
        } catch (RuntimeException e) {
            return Map.of();
        }
    }

    @Override
    public void failover(String key) {
        awaitInSync();
        int before = primary();
        // Sentinel refuses while its view of the replica is stale (NOGOODSLAVE: right after a failover it has not yet
        // seen the old primary serve as a replica) or another failover runs (INPROG): asked again until it accepts
        require(() -> {
            try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
                sentinel.sync().failover(PRIMARY);
                return true;
            } catch (RedisCommandExecutionException e) {
                String error = String.valueOf(e.getMessage());
                if (error.startsWith("NOGOODSLAVE") || error.startsWith("INPROG")) {
                    return false;
                }
                throw e;
            }
        }, "Sentinel accepting a failover");
        try {
            require(() -> primary() != before && role(before).equals("slave"), "a failover away from node " + before);
        } catch (IllegalStateException e) {
            throw new IllegalStateException(e.getMessage() + "; " + sentinelView(), e);
        }
    }

    // Sentinel's view and its log's end, for a failover that did not happen
    private String sentinelView() {
        StringBuilder view = new StringBuilder();
        try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
            view.append("primary ").append(sentinel.sync().master(PRIMARY)).append("; replicas ")
                    .append(sentinel.sync().replicas(PRIMARY));
        } catch (RuntimeException e) {
            view.append("Sentinel: ").append(e.getMessage());
        }
        String log = nodes.get(2).getLogs();
        view.append("; Sentinel's log: ").append(log.substring(Math.max(0, log.length() - 3_000)));
        for (int node = 0; node < 2; node++) {
            String nodeLog = nodes.get(node).getLogs();
            view.append("; node ").append(node).append("'s log: ")
                    .append(nodeLog.substring(Math.max(0, nodeLog.length() - 2_500)));
        }
        return view.toString();
    }

    // Sentinel notices the primary down after a second, then promotes the replica
    @Override
    public void kill(String key) {
        awaitInSync();
        int before = primary();
        GenericContainer<?> node = nodes.get(before);
        try (KillContainerCmd kill = node.getDockerClient().killContainerCmd(node.getContainerId())) {
            kill.exec();
        }
        killed = before;
        require(() -> primary() == 1 - before, "Sentinel promoting node " + (1 - before));
    }

    // node 0 onto the network of the others, under the name they know
    private void join(GenericContainer<?> first) {
        try (ConnectToNetworkCmd connect = first.getDockerClient().connectToNetworkCmd()) {
            connect.withContainerId(first.getContainerId()).withNetworkId(network.getId())
                    .withContainerNetwork(new ContainerNetwork().withAliases("node0")).exec();
        }
    }

    // cuts node 0, the primary of a topology just started, off from the others, clients still reaching it, and waits
    // until its replica took over: two nodes take writes. Only node 0 is reached from outside the others' network, and
    // only in a topology no node of which was killed before. Not for Kvrocks and Dragonfly, which follow by address
    void split() {
        awaitInSync();
        try (DisconnectFromNetworkCmd cut = nodes.get(0).getDockerClient().disconnectFromNetworkCmd()) {
            cut.withContainerId(nodes.get(0).getContainerId()).withNetworkId(network.getId()).withForce(true).exec();
        }
        require(() -> primary() == 1 && "master".equals(role(1)) && "master".equals(role(0)), "two primaries");
    }

    // node 0 joined to the others again: Sentinel makes it the replica (or is helped, see tellToFollow), and what it
    // took meanwhile is lost
    void heal() {
        join(nodes.get(0));
        tellToFollow(0);
        require(() -> role(0).equals("slave"), "node 0 back as the replica");
        awaitInSync();
    }

    // Sentinel turns the old primary into a replica of the new one once it is back
    @Override
    public void revive() {
        revive(false);
    }

    // tells a returned node to follow the new primary (REPLICAOF), as an operator does, unless Sentinel did so within
    // 15 s: after a failover from a primary dead or cut off before Sentinel took it for down, Redis 6.2.0's Sentinel
    // lists no replica for the old primary (no +slave after +switch-master, unlike Redis 8's) and leaves it a primary
    // of its own for good
    private void tellToFollow(int node) {
        if (!awaitUpTo(() -> role(node).equals("slave"), Duration.ofSeconds(15), Duration.ofMillis(200))) {
            try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel();
                 StatefulRedisConnection<String, String> direct = direct(node)) {
                InetSocketAddress primary = (InetSocketAddress) sentinel.sync().getMasterAddrByName(PRIMARY);
                direct.sync().replicaof(primary.getHostString(), primary.getPort());
            }
        }
    }

    // told: helped where Sentinel does not turn it into the replica (tellToFollow)
    private void revive(boolean told) {
        if (killed < 0) {
            return;
        }
        GenericContainer<?> node = nodes.get(killed);
        String before = ip(node);
        try (StartContainerCmd start = node.getDockerClient().startContainerCmd(node.getContainerId())) {
            start.exec();
        }
        int revived = killed;
        killed = -1;
        if (told) {
            tellToFollow(revived);
        }
        // Sentinel turns a returning old primary into a replica of the new one
        try {
            require(() -> role(revived).equals("slave"), "node " + revived + " back as the replica");
        } catch (IllegalStateException e) {
            String log = node.getLogs();
            throw new IllegalStateException(e.getMessage() + "; its log's end: "
                    + log.substring(Math.max(0, log.length() - 1_500)) + "; its IP " + before + " before, " + ip(node)
                    + " after; role " + role(revived) + "; " + sentinelView(), e);
        }
        awaitInSync();
        // Sentinel keeps a stale entry of the revived node besides its new one (named ":<port>", without an address),
        // which a later failover may pick and then wait on until it times out (found: the next failovers ended for
        // timeout or failed back). A reset makes it forget its replicas and find them anew from the primary, as
        // Sentinel's docs advise after a topology change
        try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
            sentinel.sync().reset(PRIMARY);
        }
        // Sentinel's own view too: until it sees the replica up again (flags no longer s_down or disconnected), it
        // promotes no one
        require(() -> {
            try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
                return sentinel.sync().replicas(PRIMARY).stream().anyMatch(replica ->
                        String.valueOf(ports.get(revived)).equals(replica.get("port"))
                                && "slave".equals(replica.get("flags")));
            }
        }, "Sentinel seeing node " + revived + " as a healthy replica");
    }

    @Override
    public String describe(String key) {
        StringBuilder described = new StringBuilder();
        for (int node = 0; node < 2; node++) {
            try (StatefulRedisConnection<String, String> direct = direct(node)) {
                Map<String, String> replication = replication(node);
                described.append("node ").append(node).append(": ").append(replication.get("role"))
                        .append(", link ").append(replication.getOrDefault("master_link_status", "-"))
                        .append(", offset ").append(replication.get("master_repl_offset"))
                        .append(", ").append(key).append(' ').append(direct.sync().hgetall(key)).append("; ");
            } catch (RuntimeException e) {
                described.append("node ").append(node).append(": ").append(e.getMessage()).append("; ");
            }
        }
        // Sentinel's own view, which may differ from the nodes' (a node it demoted still taking writes as a primary)
        try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
            String info = sentinel.sync().info("sentinel");
            described.append("Sentinel: primary node ").append(primary()).append(", ")
                    .append(info.lines().filter(line -> line.startsWith("sentinel_tilt:")).findFirst()
                            .orElse("sentinel_tilt unknown").trim());
        } catch (RuntimeException e) {
            described.append("Sentinel: ").append(e.getMessage());
        }
        // who was primary when, from the logs (VISION.md, "Open work": a row lost on both nodes after a pause, the
        // nodes in sync, Sentinel without TILT)
        described.append("; Sentinel's events: ").append(events(nodes.get(2).getLogs(), "[+-](switch-master|sdown|odown"
                + "|tilt|convert-to-slave|failover|try-failover|elected|promoted|reboot|role)"));
        for (int node = 0; node < 2; node++) {
            described.append("; node ").append(node).append("'s events: ").append(events(nodes.get(node).getLogs(),
                    "(?i)(MASTER MODE|replicaof|Connecting to MASTER|MASTER <-> REPLICA sync: (Finished|Flushing)"
                            + "|Full resync|PSYNC|Setting secondary replication ID|Discarding previously cached)"));
        }
        return described.toString();
    }

    // a log's lines matching the pattern, the last 25
    private static String events(String log, String pattern) {
        java.util.regex.Pattern matching = java.util.regex.Pattern.compile(pattern);
        List<String> lines = log.lines().filter(line -> matching.matcher(line).find()).toList();
        return String.join(" | ", lines.subList(Math.max(0, lines.size() - 25), lines.size()));
    }

    private static void require(BooleanSupplier condition, String what) {
        if (!awaitUpTo(condition, FAILOVER, Duration.ofMillis(200))) {
            throw new IllegalStateException("not within " + FAILOVER + ": " + what);
        }
    }

    // by INFO replication, as the adapter asks, not ROLE: Kvrocks 2.17.0 crashed answering ROLE while it resynchronised
    // as a replica (found 2026-11-02: a segmentation fault in Storage::LatestSeqNumber, the node gone)
    private String role(int node) {
        return replication(node).getOrDefault("role", "unreachable");
    }

    // every running node (the primary, the replica, the sentinel), for pausing them all (PausedContainers)
    List<GenericContainer<?>> containers() {
        return nodes.stream().filter(GenericContainer::isRunning).toList();
    }

    // a client of its own through the sentinel, of the given library, waiting at most a second to connect and per
    // command, mapping the addresses Sentinel reports as the shared ones do (Lettuce's through their resources, which
    // its shutdown leaves running); Redisson's connecting on first use, so that it can be created while the servers
    // are out
    RedisOutage.Client ownClient(RedisOutage.Library library) {
        return ownClient(library, Duration.ofSeconds(1));
    }

    // the same, its commands timing out after the given time
    RedisOutage.Client ownClient(RedisOutage.Library library, Duration timeout) {
        return switch (library) {
            case LETTUCE -> {
                RedisClient own = RedisClient.create(resources, RedisURI.Builder.sentinel("127.0.0.1", ports.get(2),
                        PRIMARY).withTimeout(timeout).build());
                own.setOptions(ClientOptions.builder().socketOptions(SocketOptions.builder()
                        .connectTimeout(Duration.ofSeconds(1)).build()).build());
                yield new RedisOutage.Client(LettuceRedis.of(own), own::shutdown);
            }
            case JEDIS -> {
                RedisSentinelClient own = RedisSentinelClient.builder()
                        .masterName(PRIMARY)
                        .sentinels(Set.of(new redis.clients.jedis.HostAndPort("127.0.0.1", ports.get(2))))
                        .clientConfig(DefaultJedisClientConfig.builder()
                                .connectionTimeoutMillis(1_000).socketTimeoutMillis((int) timeout.toMillis())
                                .hostAndPortMapper(address -> new redis.clients.jedis.HostAndPort("127.0.0.1",
                                        address.getPort()))
                                .build())
                        .build();
                yield new RedisOutage.Client(JedisRedis.of(own), own);
            }
            case REDISSON -> {
                Config config = new Config().setLazyInitialization(true);
                config.useSentinelServers()
                        .setMasterName(PRIMARY)
                        .addSentinelAddress("redis://127.0.0.1:" + ports.get(2))
                        .setCheckSentinelsList(false)
                        .setSentinelsDiscovery(false)
                        .setConnectTimeout(1_000)
                        .setTimeout((int) timeout.toMillis())
                        .setNatMapper(address -> new org.redisson.misc.RedisURI(address.getScheme(), "127.0.0.1",
                                address.getPort()));
                RedissonClient own = Redisson.create(config);
                yield new RedisOutage.Client(RedissonRedis.of(own), own::shutdown);
            }
        };
    }

    // the primary killed while Sentinel waits a minute before taking it for down, so that a cache built meanwhile
    // finds no primary to write to; closing has Sentinel take it for down after a second again and fail over on its
    // own, as after kill, and the old primary come back as the replica. Not SENTINEL FAILOVER: Redis 6.2's Sentinel
    // promoted no one on it within a minute while the dead primary was not yet down in its view, and Redis 8's, with
    // down-after lowered right after, took the new primary for down and failed back to the old one restarting
    io.github.oberhoff.distributedcaffeine.AdapterOutageTest.Interruption withoutPrimary() {
        awaitInSync();
        // a Sentinel paused by a test before (PausedContainers) stays in TILT mode for 30 s and fails over no one, and
        // Redis 6.2.0's, just started, enters it again and again for over a minute
        if (!awaitUpTo(() -> {
            try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
                return sentinel.sync().info("sentinel").contains("sentinel_tilt:0");
            } catch (RuntimeException e) {
                return false;
            }
        }, Duration.ofMinutes(3), Duration.ofMillis(500))) {
            throw new IllegalStateException("Sentinel still in TILT mode after 3 minutes; " + sentinelView());
        }
        int before = primary();
        downAfter(60_000);
        GenericContainer<?> node = nodes.get(before);
        try (KillContainerCmd kill = node.getDockerClient().killContainerCmd(node.getContainerId())) {
            kill.exec();
        }
        killed = before;
        return () -> {
            downAfter(1_000);
            require(() -> primary() == 1 - before, "Sentinel promoting node " + (1 - before));
            revive(true);
        };
    }

    private void downAfter(long millis) {
        try (StatefulRedisSentinelConnection<String, String> sentinel = sentinel()) {
            sentinel.sync().set(PRIMARY, "down-after-milliseconds", String.valueOf(millis));
        }
    }

    @Override
    public void close() {
        redisson.shutdown();
        jedis.close();
        client.shutdown();
        directs.values().forEach(StatefulRedisConnection::close);
        admin.shutdown();
        try {
            resources.shutdown().get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Lettuce's resources did not shut down", e);
        }
        nodes.forEach(GenericContainer::stop);
        network.close();
        outside.close();
    }
}
