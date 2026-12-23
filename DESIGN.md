# Queueweft design

A folder move locks two logical resources. Rebuilding either folder must wait. A third folder should stay available. Workers need recoverable dispatch and support staff need to explain delays without changing state.

```mermaid
flowchart LR
Client --> Leader
Leader --> Disk
Leader --> Follower1
Leader --> Follower2
Leader --> Queue
Queue --> Worker
Worker --> Destination
```

```mermaid
sequenceDiagram
Worker->>Leader: Claim with request ID
Leader->>Leader: Append and sync
Leader->>Peer: Replicate log
Peer-->>Leader: Synced
Leader->>Leader: Commit and apply
Leader-->>Worker: Job and token
Worker->>Destination: Conditional effect
Worker->>Leader: Complete with token
```

## Decisions

1. **Resource order.** Global FIFO delays unrelated work. Index the last unfinished job for each key. Append each job once, deduplicate predecessors and keep reverse edges. Ready jobs have no remaining parents. Completion and explicit audited resolution release immediate children. Failure holds the chain. This costs space for history and edges. Revisit when retention dominates memory.
2. **Coordination.** A single disk cannot survive loss of its owner. Use Go and three fixed local processes with HTTP JSON and a small Raft implementation. Persist term, vote, snapshot, suffix and commit index before positive responses. Elect with two votes comparing last term then index. Commit through a current-term entry on two disks. Replicate the full image for simple prefix repair instead of maintaining per-peer cursors. A new leader appends a barrier. This trades bandwidth for simple restart. Revisit with incremental replication before larger workloads.
3. **Durability.** A torn in-place append risks losing a vote. Checksum each replacement image, sync, rename within the same directory and sync the directory. Ignore uninstalled temporary images. Refuse corruption. Compact committed log entries into a queue snapshot. Each write still costs O(retained state). Never reuse an empty directory for a lost member in a running group.
4. **Delivery.** A timed-out client cannot know whether a write committed. Cache successful and rejected results by request ID and reject reuse with different arguments. Lease time comes from the proposing leader. Clock skew may cause early retries. Monotonic attempt tokens fence acknowledgments. External writes need their own atomic guard. Revisit for multi-host clocks and independent effect storage.

## Contracts and limits

POST /command accepts submit, claim, complete, retry, fail and resolve. The result includes a code and any job, token or deadline. Retry an uncertain request with the same ID. GET /status and /explain are local observations that can lag. Keep the cluster on trusted loopback only. Peer RPCs have no authentication. Never use customer information. Use one directory per member. Fixed membership, no hostile peers, no multi-region target.

Build and verify the scheduler first, then persistence, elections and recovery, then operator commands and packaging. Compare legal histories with a scan of unfinished jobs. Interrupt storage and processes, lose quorum, replay requests and check snapshots. Require zero accepted superseded tokens, no minority success and unchanged committed state after restart. Measure dispatch percentiles, throughput, blocking and recovery against a global key with the same disk protocol. Target recovery under five seconds in the local drill. Review limits and hosted Linux results before tagging.

## Initial measurement

On an Apple M3, Go 1.26.12, a 100-job snapshot with 20 additional claims took 953,080 ns and 211,426 bytes per replay. The CPU profile attributed 300 ms cumulative of 970 ms sampled to JSON object decoding. Reproduce the measurement with the Replay benchmark. Compare a direct copy while testing that replay leaves the snapshot unchanged.

The direct copy at the same fixture size took 31,136 ns and 73,570 bytes per replay. It copies mutable slices, indexes and jobs. Receipt results, parent lists and keys stay immutable. This microbenchmark excludes disk and networking. A regression test checks the original snapshot digest after applying new commands. Followers preserve their committed index when a new leader has the same committed prefix but has yet to learn its status.

## API and cost

Use unique request IDs. Identifiers and keys take 1 to 64 ASCII letters, digits, underscores, dots or hyphens. At most 16 keys per job. The ID refers to application work outside the queue. The CLI takes one JSON object per send.

| Op | Additional fields | Meaning |
|---|---|---|
| submit | ID, Keys | Append a unique job |
| claim | Lease | Grant the next ready job for 10 to 600000 ms or return empty |
| complete, retry, fail | ID, Token | Finish, requeue or hold the active attempt |
| resolve | ID, Note | Record an explanation up to 160 bytes and release a failed job |

A claim scans all jobs for expiration before granting a token. Expiry alone never performs work. Successful submit and resolve replies describe a job and must not be used as grants. Pass only a claim to the example destination. A replayed claim returns the original deadline even if expired. Reusing a request ID with different arguments returns request-conflict. Reusing a job ID returns duplicate. CLI status 2 covers rejected commands and empty claims. Status 3 indicates degraded health or an uncertain response. Startup and syntax errors can exit 1.

Sorting k keys costs O(k log k). Deduplicating parents adds at most O(k²). Release visits direct children and affected keys. Explanation walks reachable unfinished ancestors once. The queue retains O(jobs + edges + receipts) state plus key data. Every replication round sends the full snapshot and suffix, even when idle. A leader waits for both responses or the peer timeout before counting votes. Snapshots fold in the suffix at 32 committed entries. They do not bound retained state.

## Measurements

Apple M3, eight logical CPUs, macOS 27.4 arm64, Go 1.26.12, three processes with separate local directories on the same host. Revision 6f49f6b. Run make bench. One synthetic batch per row, 48 submits followed by 48 sequential claim and complete pairs. Elapsed time includes all 144 confirmed client operations after election. Blocked counts are measured just after submission. Dispatch measures a claim round trip, including local HTTP and disk sync. Median and nearest-rank p95 and p99 are in milliseconds. With 48 observations p99 is the maximum.

| Key assignment | Waiting | Jobs/s | Median | p95 | p99 | Timeouts |
|---|---:|---:|---:|---:|---:|---:|
| Single global key | 47 | 11.50 | 27.584 | 41.099 | 44.009 | 0 |
| Eight keys, round robin | 40 | 11.73 | 28.249 | 38.508 | 43.432 | 0 |
| Three of four submissions forced to key 0 | 46 | 11.26 | 28.912 | 40.056 | 45.985 | 0 |

The serial client shows headroom for concurrent dispatch through ready counts. These timings cannot establish a throughput advantage. The script stops on unexpected timeouts. In a separate drill, leader termination to the first confirmed completion took 743.96 ms. One stale acknowledgment was attempted and rejected, the pre-restart digest matched all three restarted replicas and the deliberately isolated member returned unavailable. The transport partition test separately checks repair of an unconfirmed divergent suffix.

## Operations

Use one group per trusted OS account. Each member binds 127.0.0.1 at base port plus member ID. Do not expose the ports or trust other local processes. A malicious peer can replace state. CRC detects accidental damage only. There is no membership replacement, backup service or authenticated admin identity. If a checksum fails, preserve all directories and escalate. Never initialize a replacement under an existing identity. A bad disk write stops that member. Use original directories and an intact majority to resume service.

For small development workloads only. Peer bodies have a 64 MiB ceiling and command bodies a 4 KiB ceiling. Timeouts can prevent a large image from replicating well before that limit. Keep runs short. Larger deployments would need bounded receipt retention, incremental replication, authenticated transport and streaming snapshots. Shared host tests give no evidence about independent machine failure or power loss.

**Contributing**  Add a small failing test with synthetic IDs. For order changes compare against the scan model. For storage changes exercise both sync interruption points. Run make check and report timing changes with the workload. Report potential security issues privately to the repository owner without attaching state files.

**v0.1.0-rc.1**  First candidate with fixed membership, snapshot recovery, attempt tokens, blocker diagnosis and a local incident drill. The destination example loses its state when its process exits.
