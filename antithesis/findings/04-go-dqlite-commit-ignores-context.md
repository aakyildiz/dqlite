# go-dqlite: Tx.Commit/Tx.Rollback ignore the transaction's context and can hang for ~15 minutes

every node's client answers its outstanding requests once faults stop

`driver.(*Tx).Commit` and `Rollback` (`driver/driver.go:544-562`) send `COMMIT`/`ROLLBACK` with
`context.Background()`, and `protocol.Call` (`internal/protocol/protocol.go:47-52`) only sets a
socket deadline when the context has one. So the deadline the application gave `BeginTx`
(which `database/sql` documents as bounding the transaction) does not apply to the final,
most important round trip. If the reply never comes, `Commit` blocks — and database/sql
can't interrupt it: its context watcher sees the transaction already done.

When this happens: the leader that the client's connection points at disappears without
sending a RST (here, its container restarted and came back with a new IP). The client's
COMMIT then sits unacknowledged in the socket's send queue; TCP keepalive doesn't apply while
data is outstanding, so the read only fails once TCP gives up retransmitting
(`tcp_retries2` = 15, about 15 minutes). Meanwhile the request's caller, with a 10 s
context, is stuck.

Representative occurrence: after faults stopped at vtime 113.6 the cluster was healthy, but a
`transfer` on node2 never returned. At vtime 293.8 (4 minutes into the hang):

```
goroutine 122 [IO wait, 4 minutes]:
  internal/protocol.(*Protocol).recv            protocol.go:181
  internal/protocol.(*Protocol).Call            protocol.go:62
  driver.(*Conn).ExecContext(ctx=Background, "COMMIT")   driver.go:419
  driver.(*Tx).Commit                           driver.go:547
  database/sql.(*Tx).Commit
  main.transfer                                 main.go:560

node2$ ss -tnoi state established
0 24 10.89.0.4:44224 10.89.0.3:9001 timer:(on,5.146sec,11)   <- 24 unacked bytes, 11 retransmits;
                                                                 10.89.0.3 is no longer any node's IP
```

Suggested fix: keep the context passed to `BeginTx` on the `Tx` (driver.ConnBeginTx receives
it) and use it for COMMIT/ROLLBACK, or at least apply a default timeout; consider
`TCP_USER_TIMEOUT` on client connections. Workaround used by the workload: the node's dial
function sets `TCP_USER_TIMEOUT` (15 s).

## Minimal reproduction

`antithesis/repros/run-local.sh 04` (dqlite ab62a0d, go-dqlite 24e5a16). Three nodes; the client
reaches them through an in-process proxy. It begins a transaction with a 5 s context, inserts a
row, makes the proxy stop forwarding (as a vanished host does), and calls `tx.Commit()`:

```
04: Commit still blocked 35s after it was called (context deadline was 5s)
REPRODUCED 04
```

## Details

* Antithesis run: `09c4673a089b9840025fe00b28423e5e-68-0`
  (goroutine dump and `ss` from debugging session `c13026095a33ed4a9c378cc1e14b9f12-68-0`)
* Input hash: `3281263165689002719`
* vtime: `293.80506748496555`
* Version: go-dqlite bf6705574b412e4d99773300e70a7e53a902b94c, dqlite 861b3c7f30c1622be034b34e3a1450d950b19250

Related (not the same): https://github.com/canonical/go-dqlite/issues/235 (open; default
timeout for Connector.Connect).
