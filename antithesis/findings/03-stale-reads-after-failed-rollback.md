# dqlite/go-dqlite: a ROLLBACK refused with "checkpoint in progress" leaves the transaction open on a pooled connection: stale reads and lost acknowledged writes

a read returns the latest acknowledged write or one that overlapped it /
a counter read reflects every increment acknowledged before it started /
acknowledged increments survive once faults stop / acknowledged writes survive once faults stop

Reads through `database/sql` returned values older than writes acknowledged before the
read started — e.g. key 6 read 1069 although 1070, 1082 and 1087 had been acknowledged
(the last 0.5 ms before the read); counter 0 read 102 with 107 increments acknowledged.
There was a single leader (node1, term 1) throughout, no partitions and no clock faults.

Mechanism:

1. dqlite's gateway rejects every EXEC/QUERY(_SQL) request with `SQLITE_BUSY "checkpoint in
   progress"` *before running it* while the checkpoint lock is held (`FAIL_IF_CHECKPOINTING`,
   `src/gateway.c:173`, used at :609, :692, :859, :946) — including a client's `ROLLBACK`
   and `COMMIT`.
2. go-dqlite's `Tx.Commit`/`Tx.Rollback` (`driver/driver.go:544`, `:555`) surface that as a
   plain `driver.Error` (not `driver.ErrBadConn`), and `Conn` implements neither
   `driver.SessionResetter` nor `driver.Validator`.
3. `database/sql` therefore treats the transaction as finished and returns the connection to
   the pool, while the leader-side SQLite connection is still inside the transaction.
4. The next autocommit statement on that connection runs inside the old transaction: the
   leader skips the read barrier because a transaction is open (`src/leader.c:41-53`) and
   the SELECT sees the old snapshot. Writes on it fail with "database is locked" or, worse,
   are acknowledged inside a transaction that never commits; `BEGIN` fails with "cannot start
   a transaction within a transaction".

Confirmed in run `b3187eeb6d7a99fe64a3970e402cda69-68-0` (the node logs every failed
COMMIT/ROLLBACK): input hash `8776930634367392157`, single leader node1 since term 1 —

```
45.84828 node1 tx-end-failed: rollback: checkpoint in progress
46.01311 node1 read of key 0 returns 1631: stale (Always fails)
```

The durability failures in that run have the same shape: e.g. input hash
`2466994972611190292`: `rollback: checkpoint in progress` on node1/3/4/5 at 121.0–121.1,
then after faults stop (157.6) counter 0 reads 1063 although 1064 increments were
acknowledged — an increment acknowledged inside the leaked transaction never committed.
(Also input hash `-1956662011233909582` @269.0, kv key 0.)

Earlier run evidence: right after the first "checkpoint in progress" errors (vtime ~106) the stale
reads begin, and the timeline then shows `begin: cannot start a transaction within a
transaction` (38), `kv_put/unknown: database is locked` (47), none of which occur earlier.
Of 21 failing reads, 12 timelines' first unknown write was "checkpoint in progress".

Suggested fix: in go-dqlite, mark the connection bad (return `driver.ErrBadConn` / implement
`ResetSession` that checks for an open transaction) when COMMIT/ROLLBACK fails; and/or in
dqlite, don't apply `FAIL_IF_CHECKPOINTING` to ROLLBACK.

## Minimal reproduction

`antithesis/repros/run-local.sh 03` (dqlite ab62a0d, go-dqlite 24e5a16). One node; a loader
writes 8 KiB blobs so the WAL reaches the checkpoint threshold often; a worker with a one-connection
pool runs short transactions (`BEGIN; SELECT …; ROLLBACK`). When a `ROLLBACK` is refused with
"checkpoint in progress", the repro commits a new value through another pool and reads it back
through the worker's pool. Reproduced in seconds:

```
03: ROLLBACK refused on a read transaction; probe acked=1, read through the pool=0 err=<nil>
REPRODUCED 03
```

The same run shows the other effect: a write on the reused connection fails with
"database is locked" (the leaked transaction's snapshot is stale), and keeps failing until the
connection is closed. The lost-acknowledged-write variant (when the snapshot is still current)
needs tighter timing; it was seen in the Antithesis run above but not in the local repro.

## Details

* Antithesis run: `634506988e561697797f030d056cb4ba-68-0`
* Input hash: `8174990382300253657` (kv), `5958357960318982297` (counter)
* vtime: `107.78902600472793`, `110.48958270554431`
* Version: go-dqlite bf6705574b412e4d99773300e70a7e53a902b94c, dqlite 861b3c7f30c1622be034b34e3a1450d950b19250
