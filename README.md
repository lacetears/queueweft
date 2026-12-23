# Queueweft

Queueweft is a three-node job queue written in Go. Each job names the resources it touches. Jobs that share a resource run in order, while unrelated jobs can run at the same time.

Suppose a worker fails halfway through moving a file from folder A to folder B. A rebuild of B has to wait. A rebuild of C can finish. Another move from B to D puts later work on D behind the original failure, even though that work never touches A or B.

```mermaid
flowchart LR
    M["Move A to B (failed)"] --> B["Rebuild B"]
    B --> T["Move B to D"]
    T --> D["Rebuild D"]
    C["Rebuild C (independent)"]
```

## Run a failure drill

From the checkout, run the following on macOS or Linux with Go 1.26.12, Python 3.11+ and Make.

```sh
make demo
```

The [drill](lab.py) starts three local processes, gives a worker a lease and kills the leader. After the election, a new worker takes the job. The first worker comes back and tries to mark it complete.

Here's the line to look for in the [recording](demo.cast).

```text
stale rejected, blockers ['transfer', 'rebuild', 'move'] would release ['rebuild']
```

The old token was rejected. The blocker list walks backward from the job on D to the failed move. Resolving that move would release **only the rebuild of B**. The transfer still has to wait for the rebuild.

The drill also restarts all three members, compares their queue state and checks that a lone member can't confirm a write. It cleans up its temporary directories on exit.

## Inspect a running group

Run `make build`. Open three terminals in the checkout and run one line in each. Each member needs its own new directory. The default ports are 9401 through 9403.

```sh
./qw init 1 member1
./qw init 2 member2
./qw init 3 member3
```

After the election, use a fourth terminal to submit two jobs and inspect the second one.

```sh
./qw status
./qw send '{"Request":"s1","Op":"submit","ID":"move","Keys":["A","B"]}'
./qw send '{"Request":"s2","Op":"submit","ID":"rebuild","Keys":["B"]}'
./qw explain rebuild
./qw send '{"Request":"w1","Op":"claim","Lease":30000}'
```

`explain` should list `move` as the blocker. The claim grants a 30-second lease on that job. If you lose the reply, repeat the request with the same ID. A new ID asks for another job.

Stop each process with Ctrl+C. To bring a member back, use `start` with its original directory, for example `./qw start 1 member1`. If a member is unreachable, check its process and port before touching its data directory.

## Delivery guarantees

Two members must confirm a write. A worker can still reach an external service after its lease expires, so delivery is at least once. The [in-memory destination](queue.go) shows how a service can reject an older token and avoid repeating an effect.

This lab uses unauthenticated HTTP on loopback. Use synthetic jobs on a trusted machine. The queue retains completed jobs and request receipts, and each replication round sends the full state.

Run `make check` with a C compiler available for Go's race detector. Run `make bench` to compare scheduling policies. In the [48-job benchmark](DESIGN.md#measurements), eight independent keys left eight jobs ready immediately. A single global key left one. The benchmark uses one client, so it measures eligibility and serial dispatch time.

[Protocol and recovery](DESIGN.md) · [Operational limits](DESIGN.md#operations) · [MIT license](LICENSE)
