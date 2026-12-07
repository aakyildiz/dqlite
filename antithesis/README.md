# dqlite on Antithesis

Two workloads: `dqlite/`, a 5-voter dqlite cluster, each node embedded in a Go
process the way real applications embed it (go-dqlite's `app` package), and a
driver that exercises it through each node's own go-dqlite client while
Antithesis injects faults.

and `repros/`, minimal reproductions of the bugs in `findings/`.

## Findings

Six bugs, each written up in `findings/` with the steps, evidence and a suggested fix.
All six reproduce with stock libraries at the pinned versions below.

| Priority | Finding | Library | Harm |
| --- | --- | --- | --- |
| P0 | [03](findings/03-stale-reads-after-failed-rollback.md) a refused ROLLBACK/COMMIT leaves the transaction open on a pooled connection | go-dqlite `driver` (triggered by dqlite refusing it during a checkpoint) | acknowledged writes lost, stale reads |
| P0 | [01](findings/01-go-dqlite-retry-after-leadership-lost.md) a write is retried after "leadership lost" | go-dqlite `driver` | writes applied twice |
| P1 | [02](findings/02-go-dqlite-panics-on-peer-connection-errors.md) panic on peer connection errors (and #425) | go-dqlite `app` | healthy node crashes |
| P1 | [06](findings/06-dqlite-snapshot-error-path-use-after-close.md) a failed snapshot uses a closed connection | dqlite `src/fsm.c` | node aborts (rare) |
| P2 | [05](findings/05-dqlite-stale-reads-from-paused-leader.md) a paused leader serves stale reads after it resumes | dqlite `src/leader.c`, `src/raft/tick.c` | reads tens of seconds stale |
| P2 | [04](findings/04-go-dqlite-commit-ignores-context.md) `Tx.Commit`/`Rollback` ignore the caller's context | go-dqlite `driver` | COMMIT hangs ~15 min |

Raft safety held throughout: no run violated any of the Raft properties listed below.

Pinned versions (in `dqlite/node/Dockerfile` and `repros/Dockerfile`): dqlite `ab62a0d`
(`main`, 2026-12-04), go-dqlite `24e5a16` (`v3`, 2026-12-03). Runs before 2026-12-07 used
dqlite `861b3c7` / go-dqlite `bf67055`.

## Layout

```text
dqlite/
  config/        docker-compose.yaml (the --config dir), docker-compose.coverage.yaml (local loop only)
  node/          dqnode (Go: dqlite node + JSON-RPC server), Dockerfile, patch/ (libdqlite patch)
  logforward/    log-forward + forward-logs wrapper (forwards "dqlite-at" lines to the driver)
  driver/        hegel driver (Go), Dockerfile, test commands
  scripts/       local-run.sh, check-assertions.sh, launch.sh
```

## How it works

- **Nodes** `node1..node5`: `dqnode` runs a dqlite node with `app.WithVoters(5)`, small
  snapshot thresholds (64/128) so snapshots and snapshot installs happen often, and
  go-dqlite's external-connection mode (TCP + HTTP upgrade, as LXD does), so peers
  are dialled by hostname and a restarted container may change IP. On SIGTERM it
  hands over leadership, then closes. It serves the driver over a Unix socket,
  `/clients/<node>.sock` (JSON-RPC, never faulted), running every operation through
  the real go-dqlite `database/sql` driver in the faulted container.
- **libdqlite patch** (`node/patch/dqlite-antithesis.patch`, applied only in this
  build): Antithesis coverage instrumentation, node-local Raft assertions (fallback
  JSONL SDK, `src/antithesis.c`), and `dqlite-at` log lines for term changes, votes,
  elections, applied entries and snapshot installs.
- **Driver**: a hegel concurrent state machine. Rules: `kv_put`/`kv_get` on 8 registers,
  `incr`/`counter_get` on 3 counters, bank `transfer` (transaction) and `bank_read` /
  `bank_read_tx` over 5 accounts. Each rule picks a node; outcomes arrive whenever the
  node answers (`clients.go`) and are checked against the model (`model.go`).
  A log thread (`logs.go`) receives every node's `dqlite-at` lines.
- **Eventually** (rare rule): stops faults, waits for recovery, checks durability and
  replica convergence, then ends the timeline.

## Properties

From raft-tla (`raft.tla`) and dqlite's own guarantees.

| Guarantee | Where | Assertion |
| --- | --- | --- |
| ElectionSafety | driver, logs | at most one leader is elected per term |
| one leadership per node per term (dqlite#928) | driver, logs | a node never becomes leader twice in the same term |
| one vote per term (durably) | driver, logs | a node votes for at most one candidate per term; a node remembers its vote across restarts |
| currentTerm monotonic (durably) | driver, logs / libdqlite | a node's term never goes backwards across restarts; raft: a node's term only increases |
| LogMatching / StateMachineSafety | driver, logs | every node applies the same entry at each log index |
| LeaderCompleteness | libdqlite | raft: a follower receives an entry that conflicts with its committed log (unreachable) |
| ElectionSafety (local view) | libdqlite | raft: a leader receives AppendEntries from another leader of its term (unreachable) |
| commitIndex monotonic | libdqlite | raft: a node's commit index never decreases; applied index never decreases / passes commit |
| no internal assertion fails | libdqlite | dqlite: an internal assertion fails (unreachable) |
| linearizable reads/writes | driver | a read returns the latest acknowledged write or one that overlapped it |
| exactly-once application | driver | a counter read reflects every increment acknowledged before it started; an increment is applied at most once |
| transaction atomicity/isolation | driver | account balances always sum to the initial total; no account balance is ever negative |
| recovery & durability | eventually | every node serves requests / acknowledged writes, increments survive / every node applies the latest entries once faults stop |

Exploration assertions mark leader step-downs, truncation of uncommitted entries,
snapshot installs, leadership transfer, leadership lost mid-write, two concurrent
leaders (different terms), a lagging node, unknown write outcomes, and more.

## Run locally

```sh
antithesis/dqlite/scripts/local-run.sh 300                   # 5 min, eventually off
EVENTUALLY_AFTER=120 antithesis/dqlite/scripts/local-run.sh 200
```

Results (logs, sdk*.jsonl, coverage) go to `antithesis/runs-local/<timestamp>/`; the script
ends by listing every assertion that would fail in a run (faults-only ones are
expected to be unmet locally).

## Launch

```sh
antithesis/dqlite/scripts/launch.sh 12     # max compute hours
```

Uses `basic_test`, `--fault-tolerance high_availability`, `--fault-exclusions '^driver$'`.

Needs [snouty](https://github.com/antithesishq/snouty) configured for your Antithesis
tenant (tenant, registry, and `ANTITHESIS_API_KEY`).

To test other sources (for example a fix on a branch), set the build args in
`dqlite/node/Dockerfile` and `repros/Dockerfile`: `DQLITE_REPO` / `DQLITE_COMMIT` and
`GO_DQLITE_REPO` / `GO_DQLITE_COMMIT`. `WORKAROUND_KNOWN_BUGS=1` on the nodes (set in
`dqlite/config/docker-compose.yaml`) works around findings 01, 03, 04 and 05 in the
workload so other bugs can surface; set it to `0` to check fixes for them.

## Minimal reproductions (`repros/`)

One container: `dqrepro` (Go, stock upstream libdqlite, no workload patch, no workarounds)
starts its own dqlite nodes as child processes on 127.0.0.1 and drives one scenario per finding,
reporting `REPRODUCED` / `NOT REPRODUCED` and Antithesis assertions.

| Repro | Scenario | Local result on upstream HEAD |
| --- | --- | --- |
| 01 | inserts with unique call ids while the leader is stopped for 8 s, repeatedly | a call applied twice, one success seen (~2 min) |
| 02 | external-conn node; clients send the upgrade request then reset (`REPRO_MODE=burst`: 512-connection bursts) | `panic` at `app.go:304` (seconds); burst: `app.go:311` (#425) |
| 03 | WAL checkpoints under load; short transactions on a one-connection pool | refused ROLLBACK → stale read on the reused connection (seconds) |
| 04 | COMMIT through a proxy that stops forwarding, 5 s context | Commit still blocked after 35 s |
| 05 | hold messages to the leader, SIGSTOP it, write via the others, queue a read, SIGCONT | 19 of 20 reads stale |
| 06 | one node, snapshots every 64 entries, 4 databases under blob writes and short transactions on constantly reopened connections | node aborts in `VfsReleaseSnapshot` from `fsm__snapshot`'s error path (under a minute) |

On Antithesis (one 12-compute-hour run, current upstream, each timeline runs one repro) all six
reproduced: 01 in 86 of 311 timelines, 02 in 295/295, 03 in 407/464, 04 in 331/331, 05 in 439 of
911 rounds, 06 in 412/412.

```sh
antithesis/repros/run-local.sh 01          # any of 01..06; prints the verdict
antithesis/repros/launch.sh 12             # Antithesis: one run, one singleton driver per repro
```
