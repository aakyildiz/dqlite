# dqlite: a paused leader serves reads that are tens of seconds stale after it resumes

a read returns the latest acknowledged write or one that overlapped it (and: a counter read reflects every increment acknowledged before it started)

dqlite serves a read on the leader from its local SQLite state, without confirming that it is
still leader (no ReadIndex/quorum round, no lease). `exec_needs_barrier` (`src/leader.c:41-53`)
only submits a barrier when the leader's own last log index is ahead of its applied index, which
is never the case for a deposed leader that simply stopped hearing about new entries.

The consistency-model docs accept this, but bound it: "A disconnected leader will take at most an
election timeout to realise it's not leader anymore, therefore the data it serves can be at most
a few hundred milliseconds old". That bound doesn't hold when the leader *process* stalls (VM
pause, SIGSTOP, long GC/swap/IO stall in the embedding app): while it's paused, the rest of the
cluster elects a new leader and commits writes; when it resumes, it still thinks it is leader and
answers reads with data as old as the pause.

The step-down check doesn't save it either: `tickLeader` (`src/raft/tick.c:132-141`) decides via
`checkContactQuorum`, which consumes each follower's `recent_recv` flag. Those flags were set by
heartbeat replies received *before* the pause, so the first tick after resuming passes the check
and the node stays leader for up to another election timeout, serving reads all along. In both
failing examples the old leader only stepped down when a message from the new term arrived.

Example 1 (stale by ~46 s): node2 became leader of term 4 at 114.9, was paused at 147.3 (46 s
pause). node1 was elected for term 5 at 180.7 and the cluster kept writing (key 4 went
6172 → 6179, acknowledged at T+42.4 s). Five seconds after that acknowledgement, a read of key 4
sent to node2 returned **6172**, the value acknowledged ~47 s earlier; 15 ms later node2 saw term
5 and stepped down:

```
193.186 node2 HIT "raft: a leader steps down after seeing a higher term" {"term":4,"new_term":5}
193.203 driver FAIL "a read returns the latest acknowledged write or one that overlapped it"
        {"key":4,"node":"node2","got":6172,
         "history":[{"value":6172,"acked":…730449},{"value":6179,"sent":…755874,"acked":…772842}],
         "start":…777167, "end":…780351}
```

Example 2 (stale by ~15 s): node1, leader of term 1, paused at 23.5 for ~27 s; node3 won term 2
at 35.5 and acknowledged increments; on resume node1 answered a counter read with 2 when 3
increments had been acknowledged before the read started, then stepped down at 50.94.

The read property failed in 11 timelines of the run.

Suggested fix: confirm leadership before serving a read when it isn't known to be current (a
ReadIndex-style heartbeat round, or a barrier whenever the last quorum contact is older than some
bound measured with a monotonic clock), and make `checkContactQuorum` time-based (last-contact
timestamps) rather than flag-based so a resumed leader steps down on its first tick. At minimum,
the docs' "a few hundred milliseconds" bound should be qualified.

Workaround used by the workload (`node/main.go`, `confirmedRead`, under
`WORKAROUND_KNOWN_BUGS=1`): run each read in a transaction that also writes a row, and only
report the read if the COMMIT succeeds through Raft.

## Minimal reproduction

`antithesis/repros/run-local.sh 05` (dqlite ab62a0d, go-dqlite 24e5a16). Three nodes as child
processes. Each round: hold back messages to the leader L (as a clogged link does), stop L
(SIGSTOP), commit a new value through the other two, queue a read on an already-open connection to
L, resume L (SIGCONT). L still believes it leads and answers the read from its local copy:

```
05: round 1: STALE read from resumed leader 127.0.0.1:9501: got 0, 1 was acknowledged before the read
...
05: 19 stale reads in 20 rounds
REPRODUCED 05
```

Without holding back the new leader's messages, the resumed node usually processes them first and
steps down before serving the read (0 stale reads in 20 rounds).

## Details

* Antithesis run: `c670fb5d31efca831599161bf9eca745-68-0`
* Input hash: `7694345030708370836` (example 1); `-5079103114759066086` (example 2)
* vtime: `193.20264825574122` (example 1); `50.96462686336599` (example 2)
* Version: dqlite 861b3c7f30c1622be034b34e3a1450d950b19250, go-dqlite bf6705574b412e4d99773300e70a7e53a902b94c

Related: https://github.com/canonical/dqlite/issues/258 (closed; Jepsen linearizability question,
answered with the consistency model), https://github.com/canonical/dqlite/pull/821 (quotes the
documented stale-read bound).
