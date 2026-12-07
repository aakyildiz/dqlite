# go-dqlite: a write that hits "leadership lost" is retried by database/sql and can be applied twice

an increment is applied at most once

`driverError` (`driver/driver.go:836`) maps `SQLITE_IOERR_LEADERSHIP_LOST`
(`ErrIoErrLeadershipLost` and the legacy code, lines 848–854) — and also EOF / `*net.OpError`
after a request was sent — to `driver.ErrBadConn`. For `Conn.ExecContext` (line 424) and
`Stmt.ExecContext` (line 626), `database/sql` treats `ErrBadConn` as "the statement did not
run" and transparently re-executes it on a new connection (up to 3 attempts in total).

But leadership lost does not mean the statement didn't run: the entry is already in the old
leader's Raft log and may be on a majority. When the next leader commits it (as Raft
requires once it commits an entry of its own term), and the retry is also committed, a
single successful `Exec` is applied twice. The TODO above `driverError` (lines 830–835)
already notes that `ErrBadConn` must not be returned when the query may have executed.

Representative occurrence (`UPDATE counters SET n = n + 1 WHERE k = ?`, via `app.App.Open`
and `database/sql`, from a non-leader node):

1. node1 (leader, term 1) appends the UPDATE at index 9602; a partition slows its links,
   it never commits 9602 in term 1, and steps down with the request pending: the gateway
   returns `SQLITE_IOERR_LEADERSHIP_LOST`.
2. go-dqlite returns `driver.ErrBadConn`; database/sql reconnects (`attempt 1..5 ... no known
   leader`) and re-executes the UPDATE.
3. node1 wins term 2 with `last_index=9602 commit=9601`, commits its term-2 barrier at 9603 —
   which commits the orphaned 9602 — then applies the retried UPDATE at 9604.
4. `Exec` returns success once; the counter went up by 2. Every increment the client sent had
   returned success, none was outstanding or failed, yet `SELECT n` returns acked+1.

Nine such cases in a 12-compute-hour run, each off by exactly one.

Fix direction: only return `ErrBadConn` when the request was certainly not executed
(`NOT_LEADER`, failure before the request was written). For `LEADERSHIP_LOST`, and for
EOF/network errors after the request was sent, return an error that callers can recognize
as "outcome unknown" instead, so database/sql doesn't retry and the application can decide.

## Minimal reproduction

`antithesis/repros/run-local.sh 01` (dqlite ab62a0d, go-dqlite 24e5a16; needs Docker). Three
nodes as child processes; one writer calls `db.ExecContext("INSERT INTO calls(call_id) VALUES (?)")`
with a unique id per call, while the leader's process is stopped for 8 s (SIGSTOP/SIGCONT) every
second or so. Reproduced locally in about 2 minutes: call 1259 was inserted twice, although the
application made one `ExecContext` call and saw one success and no errors:

```
01: map[acked:1536 calls:1536 duplicated_calls:1 errors:map[] example_call_id:1259 example_count:2 leader_pauses:14 rows:1537]
REPRODUCED 01
```

With several concurrent writers, the retry usually hits "database is locked" instead, and the
application gets an error for a write that was applied (seen as `rows` > `acked`).

## Details

* Antithesis run: `989a2e4a5df8c7c401d9fbe5218f637f-68-0`
* Input hash: `-7203360373707878963`
* vtime: `36.659691244596615`
* Version: go-dqlite bf6705574b412e4d99773300e70a7e53a902b94c, dqlite 861b3c7f30c1622be034b34e3a1450d950b19250

<details><summary>Evidence</summary>

Assertion details: `{key: 1, node: node3, got: 1162, acked_before_start: 1161, sent_before_end: 1161}`.

```
28.087  fault: partition [node1] | [node2..node5], Slowed, 2.9 s
28.081  node1 dqlite-at applied index=9601 term=1     (last entry committed in term 1)
31.203  node1 "raft: a leader loses leadership with requests still pending" {term: 1}
31.203  node1 "dqlite: a write fails with leadership lost"
31.61–34.69 node2/node4 go-dqlite WARN: attempt 1..5: server node1:9001: no known leader
34.704  node1 dqlite-at leader id=1 term=2 last_index=9602 commit=9601
34.704  node1 dqlite-at applied index=9603 term=2 type=2   (barrier; commits 9602)
35.072  node1 dqlite-at applied index=9604 term=2 type=1   (the retried UPDATE)
36.660  counter read on node3: 1162 > 1161 increments ever sent
```

Same pattern in other timelines (e.g. input hash `-4005526359818267806`: leadership lost at
34.21, new leader term 2 with `last_index=33 commit=32`, barrier at 34 commits 33; the
driver's counters show `incr/ok` only, no unknown outcomes).

No existing issue found in canonical/go-dqlite (searched ErrBadConn / leadership lost /
retry); related closed changes: #186, #270, #95 (which added these ErrBadConn mappings).
</details>
