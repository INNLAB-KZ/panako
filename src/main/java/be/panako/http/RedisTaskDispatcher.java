package be.panako.http;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XAutoClaimParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Serial admission for fresh and reclaimed messages within one Redis worker.
 * With multiple regular streams, poll each in turn without blocking so an empty
 * stream cannot delay ready work. If all are idle, share one timeout across
 * short round-robin waits so arrivals on any stream are picked up promptly.
 */
final class RedisTaskDispatcher {
    private static final Logger LOG = Logger.getLogger(RedisTaskDispatcher.class.getName());
    private static final long IDLE_SLICE_MS = 250;
    // Checking ownership and refreshing idle time must be atomic. Never steal a
    // message back from another consumer after a pause or connection outage.
    private static final String RENEW =
            "local p=redis.call('XPENDING',KEYS[1],ARGV[1],ARGV[3],ARGV[3],1) " +
            "if #p==0 or p[1][2]~=ARGV[2] then return 0 end " +
            "local ids=redis.call('XCLAIM',KEYS[1],ARGV[1],ARGV[2],0,ARGV[3],'IDLE',0,'JUSTID') " +
            "return #ids";
    private static final String RELEASE =
            "local p=redis.call('XPENDING',KEYS[1],ARGV[1],ARGV[3],ARGV[3],1) " +
            "if #p==0 or p[1][2]~=ARGV[2] then return 0 end " +
            "local ids=redis.call('XCLAIM',KEYS[1],ARGV[1],ARGV[2],0,ARGV[3],'IDLE',ARGV[4],'JUSTID') " +
            "return #ids";
    private static final String ACK =
            "local p=redis.call('XPENDING',KEYS[1],ARGV[1],ARGV[3],ARGV[3],1) " +
            "if #p==0 or p[1][2]~=ARGV[2] then return 0 end " +
            "return redis.call('XACK',KEYS[1],ARGV[1],ARGV[3])";

    interface Handler {
        void process(Jedis jedis, String stream, StreamEntry entry);
    }

    private final JedisPool pool;
    private final String group;
    private final String consumer;
    private final List<String> streams;
    private final String priorityStream;
    private long lastPriorityErrorLogMs;
    private final long claimIdleMs;
    private final long blockMs;
    private final Map<String, StreamEntryID> cursors = new HashMap<>();
    private int streamIndex;
    private final Map<String, Boolean> reclaimFirstByStream = new HashMap<>();
    private volatile boolean stopRequested;
    // The dispatcher monitor is held throughout the handler. Use a separate lock
    // to serialize heartbeat, release and ACK without waiting for the handler.
    private final Object finished = new Object();
    private ActiveTask activeTask;

    private static final class ActiveTask {
        final String stream;
        final StreamEntryID id;

        ActiveTask(String stream, StreamEntryID id) {
            this.stream = stream;
            this.id = id;
        }
    }

    RedisTaskDispatcher(JedisPool pool, String group, String consumer,
                        List<String> streams, long claimIdleMs, long blockMs) {
        this(pool, group, consumer, streams, null, claimIdleMs, blockMs);
    }

    /**
     * @param priorityStream optional stream polled first on every call, without BLOCK
     *                       (stale entries via XAUTOCLAIM, then fresh). {@code null} or empty
     *                       disables it; the stream is then never touched.
     */
    RedisTaskDispatcher(JedisPool pool, String group, String consumer,
                        List<String> streams, String priorityStream, long claimIdleMs, long blockMs) {
        if (claimIdleMs <= 0 || blockMs <= 0 || streams.isEmpty()) {
            throw new IllegalArgumentException("Positive idle/block times and at least one stream are required");
        }
        this.pool = pool;
        this.group = group;
        this.consumer = consumer;
        this.streams = List.copyOf(streams);
        this.priorityStream = priorityStream == null || priorityStream.isEmpty() ? null : priorityStream;
        this.claimIdleMs = claimIdleMs;
        this.blockMs = blockMs;
    }

    void requestStop() {
        stopRequested = true;
    }

    /** Make the current entry reclaimable without interrupting its handler. */
    String releaseActive() {
        synchronized (finished) {
            ActiveTask task = activeTask;
            if (task == null) return null;
            try (Jedis jedis = pool.getResource()) {
                activeTask = null;
                return release(jedis, task.stream, task.id) ? task.stream + ":" + task.id : null;
            }
        }
    }

    /** Do not prefetch: waiting tasks would age in the PEL without a heartbeat. */
    synchronized boolean processNext(Handler handler) {
        if (stopRequested) return false;
        try (Jedis jedis = pool.getResource()) {
            String picked = null;
            StreamEntry entry = null;
            if (priorityStream != null) {
                // Priority never blocks: BLOCK stays on the regular queue only.
                // A broken priority stream (NOGROUP, ACL denial) must not stall the regular queue.
                try {
                    entry = fetch(jedis, priorityStream, 0);
                } catch (RuntimeException e) {
                    if (e.getMessage() != null && e.getMessage().contains("NOGROUP")) {
                        recreatePriorityGroup(jedis);
                    }
                    long now = System.currentTimeMillis();
                    if (now - lastPriorityErrorLogMs >= 60_000L) {
                        lastPriorityErrorLogMs = now;
                        LOG.log(Level.WARNING, "Priority stream " + priorityStream
                                + " unavailable; continuing with regular queue", e);
                    }
                    entry = null;
                }
                if (entry != null) picked = priorityStream;
            }
            if (entry == null && streams.size() == 1) {
                picked = streams.get(0);
                entry = fetch(jedis, picked, blockMs);
            } else if (entry == null) {
                for (int i = 0; i < streams.size() && entry == null && !stopRequested; i++) {
                    picked = nextStream();
                    entry = fetch(jedis, picked, 0);
                }
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(blockMs);
                while (entry == null && !stopRequested) {
                    long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                    if (remainingMs <= 0) return false;
                    picked = nextStream();
                    entry = fetch(jedis, picked, Math.min(remainingMs, IDLE_SLICE_MS));
                }
            }
            if (entry == null) return false;
            final String stream = picked;
            if (stopRequested) {
                // A blocking read can still deliver an entry after the stop request.
                release(jedis, stream, entry.getID());
                return false;
            }

            final StreamEntry active = entry;
            // Refresh immediately before starting and keep the lease alive even
            // when audio processing takes longer than the reclaim idle threshold.
            if (!renew(jedis, stream, active.getID())) return false;
            ActiveTask task = new ActiveTask(stream, active.getID());
            ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "panako-redis-heartbeat");
                t.setDaemon(true);
                return t;
            });
            long interval = Math.max(1, Math.min(30_000, claimIdleMs / 3));
            heartbeat.scheduleWithFixedDelay(() -> {
                synchronized (finished) {
                    // A late heartbeat must never renew a released or completed task.
                    if (activeTask != task) return;
                    try (Jedis leaseConnection = pool.getResource()) {
                        if (!renew(leaseConnection, stream, active.getID())) {
                            LOG.warning("Redis task ownership lost for " + stream + ":" + active.getID());
                        }
                    } catch (Exception e) {
                        LOG.log(Level.WARNING, "Redis task heartbeat failed", e);
                    }
                }
            }, interval, interval, TimeUnit.MILLISECONDS);
            try {
                synchronized (finished) {
                    // Stop may also arrive during the initial renewal or heartbeat setup.
                    if (stopRequested) {
                        release(jedis, stream, active.getID());
                        return false;
                    }
                    activeTask = task;
                }
                handler.process(jedis, stream, active);
                // Errors (including OOM) must leave the message pending.
                synchronized (finished) {
                    // Even after release, ACK if nobody else has claimed the entry.
                    activeTask = null;
                    acknowledge(jedis, stream, active.getID());
                }
            } finally {
                synchronized (finished) {
                    activeTask = null;
                }
                heartbeat.shutdownNow();
            }
            return true;
        }
    }

    private String nextStream() {
        String stream = streams.get(streamIndex);
        streamIndex = (streamIndex + 1) % streams.size();
        return stream;
    }

    private void recreatePriorityGroup(Jedis jedis) {
        try {
            jedis.xgroupCreate(priorityStream, group, new StreamEntryID(0, 0), true);
            LOG.info("Recreated Redis consumer group '" + group + "' on priority stream '" + priorityStream + "'");
        } catch (RuntimeException e) {
            if (e.getMessage() == null || !e.getMessage().contains("BUSYGROUP")) {
                LOG.log(Level.FINE, "Could not recreate priority consumer group", e);
            }
        }
    }

    /** One reclaim/read attempt on a stream; reclaim and fresh reads alternate in priority per stream. */
    private StreamEntry fetch(Jedis jedis, String stream, long block) {
        if (stopRequested) return null;
        boolean reclaimFirst = reclaimFirstByStream.getOrDefault(stream, true);
        reclaimFirstByStream.put(stream, !reclaimFirst);
        StreamEntry entry = reclaimFirst ? reclaim(jedis, stream) : null;
        if (entry == null && !stopRequested) {
            XReadGroupParams params = XReadGroupParams.xReadGroupParams().count(1);
            if (block > 0) params.block((int) block);
            List<Map.Entry<String, List<StreamEntry>>> response = jedis.xreadGroup(
                    group, consumer, params, Map.of(stream, StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY));
            if (response != null && !response.isEmpty() && !response.get(0).getValue().isEmpty()) {
                entry = response.get(0).getValue().get(0);
            }
        }
        if (entry == null && !reclaimFirst) entry = reclaim(jedis, stream);
        return entry;
    }

    private StreamEntry reclaim(Jedis jedis, String stream) {
        if (stopRequested) return null;
        Map.Entry<StreamEntryID, List<StreamEntry>> result = jedis.xautoclaim(
                stream, group, consumer, claimIdleMs,
                cursors.getOrDefault(stream, new StreamEntryID(0, 0)),
                XAutoClaimParams.xAutoClaimParams().count(1));
        if (result == null) return null;
        cursors.put(stream, result.getKey());
        return result.getValue().isEmpty() ? null : result.getValue().get(0);
    }

    private boolean renew(Jedis jedis, String stream, StreamEntryID id) {
        return Long.valueOf(1).equals(jedis.eval(RENEW, List.of(stream),
                List.of(group, consumer, id.toString())));
    }

    private boolean release(Jedis jedis, String stream, StreamEntryID id) {
        return Long.valueOf(1).equals(jedis.eval(RELEASE, List.of(stream),
                List.of(group, consumer, id.toString(), Long.toString(claimIdleMs))));
    }

    private void acknowledge(Jedis jedis, String stream, StreamEntryID id) {
        if (!Long.valueOf(1).equals(jedis.eval(ACK, List.of(stream),
                List.of(group, consumer, id.toString())))) {
            LOG.warning("Redis task not acknowledged: ownership lost for " + stream + ":" + id);
        }
    }
}
