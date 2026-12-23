# Queueweft

A three-node Go queue for jobs that touch multiple resources. A move from A to B holds back later work on either folder. A rebuild of C can still run. If the move fails, an operator can trace the delay and preview which jobs a resolution would release.

## Run a failure drill

Use macOS or Linux, Go 1.26.12, Python 3.11 or newer and Make. The race detector also needs a C compiler. No external packages or service credentials are required.

```sh
make demo
```

The [drill](lab.py) starts three local processes in temporary directories. It kills the leader, retries a claim, rejects the previous token, resolves a failed move and checks restart recovery. It then tests six simultaneous workers. [Recorded run](demo.cast)

```text
leader 2 -> 1 progress_ms 743.96
stale rejected, blockers ['transfer', 'rebuild', 'move'] would release ['rebuild']
snapshot installed, restart digest d80b27e1 minority refused
six concurrent claims, six unique grants, six identical retries
```

Election results, timings and digests vary. The digest covers the queue, including timestamps.

## Inspect a running group

Build with `make build`. In three terminals in the checkout, run one line each. Use fresh directories. Set QW_PORT consistently to change the base port from 9400.

```sh
./qw init 1 member1
./qw init 2 member2
./qw init 3 member3
```

After the election, use a fourth terminal.

```sh
./qw status
./qw send '{"Request":"s1","Op":"submit","ID":"move","Keys":["A","B"]}'
./qw send '{"Request":"s2","Op":"submit","ID":"rebuild","Keys":["B"]}'
./qw explain rebuild
./qw send '{"Request":"w1","Op":"claim","Lease":30000}'
```

The explanation lists move as a blocker. A claim returns the job, keys, attempt token and deadline. Use the returned token for completion. Stop each foreground process with Ctrl+C. To restart an existing member use its original directory, for example `./qw start 1 member1`.

| Symptom | Check first |
|---|---|
| Unreachable member | Compare the process, port offset and member directory. Restart only the affected process. |
| No recent majority | Check connectivity and election progress. Treat a timed-out write as uncertain. Retry with the same request ID. |
| A job stays waiting | Run `explain` on the job and its blockers. Check the destination before authorizing resolution. |
| A worker reports stale | Drop the old attempt. Check whether another worker already applied its effect. |

Support reports should include the affected operation, timestamp, member IDs, terms and commit positions. Keep keys, notes and customer data out of tickets. Status is a local sample and can lag.

## How it works

```mermaid
flowchart LR
    Submit --> Tails[Last job per key]
    Tails --> Dependencies
    Dependencies --> Ready
    Ready --> Lease
    Lease --> Complete
    Lease --> Failure
    Failure --> Resolution
    Resolution --> Dependencies
    Complete --> Dependencies
```

Three fixed members replicate queue commands. Only a majority can confirm a write. Delivery is at least once. A superseded worker can still contact an external system. The [sample destination](queue.go) illustrates fencing and idempotency in memory.

With 48 queued jobs, eight independent keys left eight immediately eligible, compared with one under global FIFO. The same sequential client completed 11.73 and 11.50 jobs per second respectively on an Apple M3. [Measurements and design](DESIGN.md)

This is a small trusted-host lab. Membership is fixed, HTTP is unauthenticated and loopback-only, and snapshots retain all jobs and request receipts. Keep the data synthetic. Use `make check` for vet, race checks and the process drill. Use `make bench` for matched workloads.

[MIT license](LICENSE) · [Contributing, operational limits and release notes](DESIGN.md#operations)
