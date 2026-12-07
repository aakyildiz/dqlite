# dqlite: a failed snapshot of a busy database aborts the node (use of a closed connection in fsm__snapshot's error path)

No unexpected crashes (dqrepro, SIGABRT)

When Raft takes a snapshot, `fsm__snapshot` (`src/fsm.c`) calls `snapshotDatabase` for each
database. `snapshotDatabase` opens a connection into `snapshot->conn`, then calls
`VfsAcquireSnapshot`, which takes a shared `READ_LOCK(0)` and fails with `SQLITE_BUSY` when another
connection holds that lock exclusively. On that failure it closes the connection but leaves
the pointer set:

```c
rv = VfsAcquireSnapshot(snapshot->conn, &snapshot->content);
/* I think this can be an assert. */
if (rv != SQLITE_OK) {
        sqlite3_close(snapshot->conn);      /* snapshot->conn is now dangling */
        ...
        return RAFT_ERROR;
}
```

`fsm__snapshot` then jumps to `err:`, which releases and closes every database whose `conn` is
non-NULL, including the one just closed:

```c
err:
	for (i = 0; i < database_count; i++) {
		if (databases[i].conn != NULL) {
			raft_free(databases[i].header.base);
			VfsReleaseSnapshot(databases[i].conn, &databases[i].content);   /* fsm.c:497 */
			sqlite3_close(databases[i].conn);
		}
	}
```

`VfsReleaseSnapshot` calls `sqlite3_file_control` on the freed connection, which fails, and
`dqlite_assert(rv == SQLITE_OK)` (`src/vfs.c:3104`) aborts the process, taking down the node
and the application that embeds it. Without the assertion, it would release a lock that was never
taken and close the connection twice (use after free). The `raft_malloc` failure path in
`snapshotDatabase` has the same shape (it releases and closes, then leaves `conn` set).

Observed with the stock upstream library (dqlite `ab62a0d`, no workload patch) in the minimal
repro workload, during repro 03 (WAL checkpoints under write load, frequent snapshots): 0.5 s into
the scenario the node process aborted:

```
10.64247 /usr/local/lib/libdqlite.so.1(dqlite_fail+0x20)
         VfsReleaseSnapshot   src/vfs.c:3104
         fsm__snapshot        src/fsm.c:497
         replicationApply     src/raft/replication.c:1833
         appendLeaderCb       src/raft/replication.c:572
         append_done          src/raft/uv_append.c:112
10.64788 { "executable": "dqrepro", "signal": 6, "container": "driver" }
```

(symbolized with `addr2line` against the image's `libdqlite.so.1`). It is rare: 1 of about 450
timelines of that scenario. A snapshot only needs a busy database at the wrong moment, and any node
that takes snapshots can hit it.

Suggested fix: in `snapshotDatabase`, set `snapshot->conn = NULL` after each `sqlite3_close` on
a failure path (or let the caller do all the cleanup); and treat a busy database as "skip this
snapshot" rather than an error.

## Minimal reproduction

`antithesis/repros/run-local.sh 06` (dqlite ab62a0d, go-dqlite 24e5a16, stock libraries). One node
with snapshots every 64 entries (`SnapshotParams{Threshold: 64, Trailing: 128}`), four databases,
each with two writers of 8 KiB blobs (frequent WAL checkpoints) and two workers running short
transactions on connections that are opened and closed all the time. The node aborts within about
a minute (2 of 2 local runs):

```
/usr/local/lib/libdqlite.so.1(dqlite_fail+0x20)
         VfsReleaseSnapshot   src/vfs.c:3107
         fsm__snapshot        src/fsm.c:499
         replicationApply     src/raft/replication.c:1834
         append_done          src/raft/uv_append.c:113
REPRODUCED 06
```

## Details

* Antithesis run: `0aa28a9007fb5363076c10593cb64352-68-1`
* Input hash: `2982218983100580575`
* vtime: `10.647889361483976`
* Version: dqlite ab62a0d8a7aef089c518fc860ca663afd4c31ea3 (stock), go-dqlite 24e5a1631ec875e02d2b113cd108f2559efb4761

No matching dqlite issue (searched VfsReleaseSnapshot, fsm__snapshot, snapshotDatabase, "snapshot abort"; #586 and #669 are unrelated crashes).
