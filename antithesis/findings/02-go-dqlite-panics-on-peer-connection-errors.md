# go-dqlite: a peer connection that breaks during the upgrade crashes the node (panic in the WithExternalConn accept goroutine)

No unexpected container exits (node exits with code 2)

With `app.WithExternalConn`, the goroutine started at `app/app.go:290` handles each connection
from `acceptCh`. For a `*net.TCPConn` it writes the `HTTP/1.1 101 Switching Protocols` header
itself and, if that write fails, calls `panic` (`app/app.go:302-304`), killing the whole
process. A write fails whenever the peer has already gone away — its dial timed out during a
network delay, or it was restarted — which a flaky network does routinely. So one peer's
broken connection takes down a healthy node, and with it a cluster voter.

Representative occurrence: during a burst of network faults, node4 got an upgrade request
whose peer had already reset the connection, and died:

```
178.1984 node4 panic: failed to write connection header: write tcp 10.89.0.4:9001->10.89.0.7:44466: write: broken pipe
           goroutine 22 [running]:
           github.com/canonical/go-dqlite/v3/app.New.func9()   app/app.go:304
           created by github.com/canonical/go-dqlite/v3/app.New in goroutine 1   app/app.go:291
```

The same goroutine also panics when dialing the local bind socket fails (`app/app.go:309-311`),
which is open issue https://github.com/canonical/go-dqlite/issues/425 (EAGAIN on connection
storms). We also hit that dial panic when a connection arrives after `App.Close()`:
`Close` doesn't stop this goroutine, which only exits when the caller closes `acceptCh`.

Suggested fix: in that goroutine, on either error, log, close `remote` (and `local`), and
`continue`; also exit on `app.ctx.Done()` so connections after `Close` are dropped.

Workaround used by the workload (`node/main.go`): write the 101 response before handing the
connection over, and pass it wrapped in a type that isn't `*net.TCPConn`, so go-dqlite skips
the write; close `acceptCh` before `App.Close()`.

## Minimal reproduction

`antithesis/repros/run-local.sh 02` (dqlite ab62a0d, go-dqlite 24e5a16). One node in
`WithExternalConn` mode, with an accept loop that reads the HTTP upgrade request and passes the
`*net.TCPConn` to go-dqlite (as LXD does). Clients send the upgrade request and reset the
connection. The node dies within seconds:

```
panic: failed to write connection header: write tcp 127.0.0.1:9201->127.0.0.1:53608: write: connection reset by peer
	app/app.go:304
REPRODUCED 02
```

`REPRO_MODE=burst antithesis/repros/run-local.sh 02` reproduces the #425 variant instead: bursts of
512 concurrent upgraded connections fill the bind socket's backlog:

```
panic: failed to connect to bind address "@7453a": dial unix @7453a: connect: resource temporarily unavailable
	app/app.go:311
```

## Details

* Antithesis run: `634506988e561697797f030d056cb4ba-68-0`
* Input hash: `7309803377657940084` (node4); also node1 `9200440540072588631` @450.5, node2 `7914202594874909547` @280.0, node3 `3481414357571759321` @366.5
* vtime: `178.45402771770023`
* Version: go-dqlite bf6705574b412e4d99773300e70a7e53a902b94c, dqlite 861b3c7f30c1622be034b34e3a1450d950b19250

Related: https://github.com/canonical/go-dqlite/issues/425 (open; same goroutine, dial panic).

The dial panic (#425) also happens with the header-write workaround in place. In run
`c670fb5d31efca831599161bf9eca745-68-0`
(hash `4691986055436095413`, vtime 328.80), during a network-latency burst, node3 died with:

```
panic: failed to connect to bind address "@c131c": dial unix @c131c: connect: resource temporarily unavailable
github.com/canonical/go-dqlite/v3/app.New.func9()   app/app.go:311
```

i.e. the abstract Unix socket's accept backlog was full (EAGAIN), the case #425 describes. The
workload has no workaround for this one. It recurred three times in run
`d988db38c683a540a875c680f07cf1c9-68-0`
(node1 `3837327298766849625` @101.43, node3 `6933968904873952598` @177.81, node2
`4172971983000448052` @439.32), the only failures in that run.
