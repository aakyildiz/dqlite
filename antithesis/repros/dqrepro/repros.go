package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
)

// ---------- 01: retry after "leadership lost" applies a write twice ----------

// repro01: each ExecContext call inserts one row tagged with a unique call
// id, while leadership is moved around. go-dqlite turns LEADERSHIP_LOST into
// driver.ErrBadConn, so database/sql re-runs a statement that may already
// have committed. A call id that appears twice was applied twice.
func repro01() bool {
	nodes, addrs := startCluster("01", 3, 9101)
	byAddr := map[string]*child{}
	for _, n := range nodes {
		byAddr[n.addr] = n
	}
	db := openDB(addrs)
	defer db.Close()
	must(retry(30*time.Second, func() error {
		_, err := db.Exec("CREATE TABLE IF NOT EXISTS calls (call_id INTEGER NOT NULL)")
		return err
	}))

	dur := envDuration("REPRO_DURATION", 90*time.Second)
	stop := time.Now().Add(dur)
	var calls, acked atomic.Int64
	var errMu sync.Mutex
	errs := map[string]int{}
	var wg sync.WaitGroup
	failedErr := map[int64]string{} // call id -> error returned
	for range envInt("REPRO_WRITERS", 1) {
		wg.Go(func() {
			for time.Now().Before(stop) {
				id := calls.Add(1)
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				_, err := db.ExecContext(ctx, "INSERT INTO calls(call_id) VALUES (?)", id)
				cancel()
				if err == nil {
					acked.Add(1)
					continue
				}
				msg := err.Error()
				if len(msg) > 60 {
					msg = msg[:60]
				}
				errMu.Lock()
				errs[msg]++
				failedErr[id] = msg
				errMu.Unlock()
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
	// Cut the leader off mid-write: stop its process for longer than an
	// election timeout, then resume it. Entries it already replicated are
	// committed by the new leader; it then fails them with LEADERSHIP_LOST.
	var transfers atomic.Int64 // leader pauses
	wg.Go(func() {
		for time.Now().Before(stop) {
			time.Sleep(time.Duration(500+rand.IntN(500)) * time.Millisecond)
			leader, _, err := leaderAddr(addrs)
			if err != nil {
				continue
			}
			p := byAddr[leader].cmd.Process
			time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
			_ = p.Signal(syscall.SIGSTOP)
			time.Sleep(envDuration("REPRO_PAUSE", 8*time.Second))
			_ = p.Signal(syscall.SIGCONT)
			transfers.Add(1)
		}
	})
	wg.Wait()

	var dupID, dupCount int64
	var rows int64
	must(retry(60*time.Second, func() error {
		if err := db.QueryRow("SELECT count(*) FROM calls").Scan(&rows); err != nil {
			return err
		}
		err := db.QueryRow("SELECT call_id, count(*) FROM calls GROUP BY call_id HAVING count(*) > 1 LIMIT 1").Scan(&dupID, &dupCount)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}))
	// Calls that returned an error but whose row exists.
	appliedAfterError := map[string]int{}
	for id, msg := range failedErr {
		var n int
		if db.QueryRow("SELECT count(*) FROM calls WHERE call_id = ?", id).Scan(&n) == nil && n > 0 {
			appliedAfterError[msg]++
		}
	}
	var dups int64
	_ = db.QueryRow("SELECT count(*) FROM (SELECT call_id FROM calls GROUP BY call_id HAVING count(*) > 1)").Scan(&dups)
	details := map[string]any{"calls": calls.Load(), "acked": acked.Load(), "rows": rows, "leader_pauses": transfers.Load(),
		"duplicated_calls": dups, "applied_despite_error": appliedAfterError, "example_call_id": dupID, "example_count": dupCount, "errors": errs}
	log.Printf("01: %v", details)
	assert.Reachable("repro01: leadership moves during writes", details)
	assert.Always(dups == 0, "repro01: each ExecContext call is applied at most once", details)
	if dups > 0 {
		log.Printf("01: %d ExecContext calls were applied more than once (e.g. call %d applied %d times)", dups, dupID, dupCount)
	}
	return dups > 0
}

// ---------- 02: go-dqlite panics on a broken peer connection ----------

// repro02: one node in external-connection mode (as LXD runs it). Clients
// send the HTTP upgrade request and reset the connection right away, and
// many connect at once. go-dqlite panics when writing the 101 response to a
// reset connection (app.go:304) or when dialing its own bind socket fails
// with EAGAIN (app.go:311, #425), killing the node.
func repro02() bool {
	dialFunc = upgradeDial
	nodes, addrs := startCluster("02", 1, 9201, "-external")
	node := nodes[0]
	dur := envDuration("REPRO_DURATION", 60*time.Second)
	stop := time.Now().Add(dur)
	var resets, held atomic.Int64
	var wg sync.WaitGroup
	// REPRO_MODE: "reset" (a only), "burst" (b only, #425), default both.
	mode := os.Getenv("REPRO_MODE")
	resetters := 32
	if mode == "burst" {
		resetters = 0
	}
	// (a) upgrade request, then RST after a short random delay.
	for range resetters {
		wg.Go(func() {
			for time.Now().Before(stop) && !node.exited.Load() {
				c, err := net.Dial("tcp", addrs[0])
				if err != nil {
					continue
				}
				_, _ = io.WriteString(c, upgradeRequest(addrs[0]))
				time.Sleep(time.Duration(rand.IntN(300)) * time.Microsecond)
				_ = c.(*net.TCPConn).SetLinger(0)
				_ = c.Close()
				resets.Add(1)
			}
		})
	}
	// (b) bursts of upgraded connections held open.
	wg.Go(func() {
		for mode != "reset" && time.Now().Before(stop) && !node.exited.Load() {
			var conns []net.Conn
			var mu sync.Mutex
			var bwg sync.WaitGroup
			for range 512 {
				bwg.Go(func() {
					c, err := net.DialTimeout("tcp", addrs[0], time.Second)
					if err != nil {
						return
					}
					_, _ = io.WriteString(c, upgradeRequest(addrs[0]))
					mu.Lock()
					conns = append(conns, c)
					mu.Unlock()
				})
			}
			bwg.Wait()
			held.Add(int64(len(conns)))
			time.Sleep(500 * time.Millisecond)
			for _, c := range conns {
				c.Close()
			}
		}
	})
	wg.Wait()
	select {
	case <-node.done:
	case <-time.After(2 * time.Second):
	}
	out := node.out.String()
	crashed := node.exited.Load()
	details := map[string]any{"resets": resets.Load(), "held": held.Load(), "crashed": crashed}
	if i := strings.Index(out, "panic: "); i >= 0 {
		line := out[i:]
		if j := strings.IndexByte(line, '\n'); j >= 0 {
			line = line[:j]
		}
		details["panic"] = line
	}
	log.Printf("02: %v", details)
	assert.Reachable("repro02: broken and concurrent peer connections reach the node", details)
	assert.Always(!crashed, "repro02: a node survives broken peer connections", details)
	return crashed
}

// ---------- 03: a refused ROLLBACK leaves the transaction open ----------

// repro03: while a Raft snapshot holds the checkpoint lock, dqlite refuses
// ROLLBACK with "checkpoint in progress". database/sql puts the connection
// back in the pool with the server-side transaction still open, so:
//   - if the transaction had written, the next write on that connection is
//     acknowledged inside a transaction that never commits (lost write);
//   - if it had only read, the next read on that connection is served from
//     the transaction's old snapshot (stale read).
func repro03() bool {
	_, addrs := startCluster("03", 1, 9301, "-snapshots")
	setup := openDB(addrs)
	defer setup.Close()
	must(retry(30*time.Second, func() error {
		_, err := setup.Exec(`CREATE TABLE IF NOT EXISTS blob (id INTEGER PRIMARY KEY, data BLOB);
			CREATE TABLE IF NOT EXISTS marker (id INTEGER PRIMARY KEY);
			CREATE TABLE IF NOT EXISTS acked (id INTEGER PRIMARY KEY);
			CREATE TABLE IF NOT EXISTS probe (id INTEGER PRIMARY KEY, v INTEGER NOT NULL);
			INSERT OR IGNORE INTO probe VALUES (0, 0)`)
		return err
	}))

	dur := envDuration("REPRO_DURATION", 180*time.Second)
	stop := time.Now().Add(dur)
	var found atomic.Bool
	var refused, writeLeaks, readLeaks atomic.Int64
	var wg sync.WaitGroup
	// Load: frequent writes of 8 KiB blobs, so the WAL often reaches the
	// checkpoint threshold (1000 pages). It goes quiet while a worker
	// examines a leaked transaction, so that transaction's snapshot stays
	// current.
	var quiet atomic.Bool
	loader := openDB(addrs)
	defer loader.Close()
	for w := range 2 {
		wg.Go(func() {
			buf := make([]byte, 8192)
			for i := 0; time.Now().Before(stop) && !found.Load(); i++ {
				for quiet.Load() {
					time.Sleep(5 * time.Millisecond)
				}
				_, _ = loader.Exec("INSERT OR REPLACE INTO blob(id, data) VALUES (?, ?)", w*1000+i%1000, buf)
			}
		})
	}
	var evMu sync.Mutex
	var evidence []map[string]any
	record := func(ev map[string]any) {
		evMu.Lock()
		evidence = append(evidence, ev)
		evMu.Unlock()
		log.Printf("03: %v", ev)
		found.Store(true)
	}
	for w := range envInt("REPRO_WORKERS", 1) {
		wg.Go(func() {
			for i := 0; time.Now().Before(stop) && !found.Load(); i++ {
				// A pool of one connection, so the request after the
				// failed ROLLBACK reuses it, as a busy pool would.
				db := openDB(addrs)
				db.SetMaxOpenConns(1)
				leaked := false
				for j := 0; j < 1000 && time.Now().Before(stop) && !found.Load(); j++ {
					tx, err := db.Begin()
					if err != nil {
						continue
					}
					// Alternate write and read transactions; the gap is the
					// application's work inside the transaction.
					var merr error
					if txKind := os.Getenv("REPRO_TX"); txKind == "write" || (txKind != "read" && j%2 == 0) {
						_, merr = tx.Exec("INSERT OR REPLACE INTO marker(id) VALUES (?)", w)
					} else {
						var v int64
						merr = tx.QueryRow("SELECT v FROM probe WHERE id = 0").Scan(&v)
						if merr == nil {
							merr = errors.New("read-only transaction")
						}
					}
					time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
					err = tx.Rollback()
					if err == nil || !strings.Contains(err.Error(), "checkpoint in progress") {
						continue
					}
					refused.Add(1)
					leaked = true
					quiet.Store(true)
					if merr == nil {
						// The leaked transaction holds the write lock.
						writeLeaks.Add(1)
						id := w*1_000_000 + i*1000 + j
						_, ierr := db.Exec("INSERT INTO acked(id) VALUES (?)", id)
						log.Printf("03: ROLLBACK refused after a write; next INSERT on the pool: err=%v", ierr)
						if ierr != nil {
							break
						}
						db.Close() // ends the server-side transaction
						var n int
						_ = retry(10*time.Second, func() error {
							return setup.QueryRow("SELECT count(*) FROM acked WHERE id = ?", id).Scan(&n)
						})
						if n == 0 {
							record(map[string]any{"kind": "lost acknowledged write", "acked_id": id})
						}
					} else if merr.Error() == "read-only transaction" {
						// The leaked transaction is read-only, on an old
						// snapshot. Commit a newer value elsewhere, then
						// read it through the pool.
						readLeaks.Add(1)
						// First, a write through the pool. If nothing has
						// written since the leaked snapshot (the load is
						// paused), it runs inside the leaked transaction
						// and is acknowledged but never committed; if the
						// snapshot is stale, it fails with "database is
						// locked", and so does every later write on this
						// connection.
						id := w*1_000_000 + i*1000 + j
						var ierr error
						for range 100 {
							// "checkpoint in progress" is refused before
							// running, so retrying it is safe.
							if _, ierr = db.Exec("INSERT INTO acked(id) VALUES (?)", id); ierr == nil || !strings.Contains(ierr.Error(), "checkpoint in progress") {
								break
							}
							time.Sleep(20 * time.Millisecond)
						}
						log.Printf("03: ROLLBACK refused on a read transaction; next INSERT on the pool: err=%v", ierr)
						if ierr == nil {
							db.Close() // ends the server-side transaction
							var n int
							_ = retry(10*time.Second, func() error {
								return setup.QueryRow("SELECT count(*) FROM acked WHERE id = ?", id).Scan(&n)
							})
							if n == 0 {
								record(map[string]any{"kind": "lost acknowledged write", "acked_id": id})
							}
							break
						}
						var want int64
						if err := retry(10*time.Second, func() error {
							return setup.QueryRow("UPDATE probe SET v = v + 1 WHERE id = 0 RETURNING v").Scan(&want)
						}); err != nil {
							break
						}
						var got int64
						rerr := db.QueryRow("SELECT v FROM probe WHERE id = 0").Scan(&got)
						log.Printf("03: ROLLBACK refused on a read transaction; probe acked=%d, read through the pool=%d err=%v", want, got, rerr)
						if rerr == nil && got < want {
							record(map[string]any{"kind": "stale read", "acked_value": want, "read_value": got})
						}
					}
					break
				}
				db.Close()
				if leaked {
					quiet.Store(false)
				}
			}
		})
	}
	wg.Wait()
	details := map[string]any{"rollbacks_refused": refused.Load(), "write_tx_leaked": writeLeaks.Load(), "read_tx_leaked": readLeaks.Load(), "evidence": evidence}
	log.Printf("03: %v", details)
	assert.Reachable("repro03: a ROLLBACK is refused with checkpoint in progress", details)
	assert.Always(!found.Load(), "repro03: after a failed ROLLBACK, acknowledged writes are durable and reads are current", details)
	return found.Load()
}

// ---------- 04: Tx.Commit ignores the caller's context ----------

// repro04: the client reaches the leader through an in-process proxy. After
// a write in a transaction whose context has a 5 s deadline, the proxy
// stops forwarding (as a vanished host does) and the client calls Commit.
// go-dqlite sends COMMIT with context.Background and no deadline, so Commit
// blocks far past the deadline.
func repro04() bool {
	_, addrs := startCluster("04", 3, 9401)
	var blackhole atomic.Bool
	proxied := func(ctx context.Context, address string) (net.Conn, error) {
		var d net.Dialer
		up, err := d.DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		a, b := net.Pipe()
		pump := func(dst, src net.Conn) {
			buf := make([]byte, 32*1024)
			for {
				n, err := src.Read(buf)
				if err != nil {
					return
				}
				for blackhole.Load() {
					time.Sleep(10 * time.Millisecond) // hold the bytes, as a dead link does
				}
				if _, err := dst.Write(buf[:n]); err != nil {
					return
				}
			}
		}
		go pump(up, b)
		go pump(b, up)
		return a, nil
	}
	dialFunc = proxied
	db := openDB(addrs)
	defer db.Close()
	must(retry(30*time.Second, func() error {
		_, err := db.Exec("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY)")
		return err
	}))

	deadline := 5 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	must(err)
	_, err = tx.ExecContext(ctx, "INSERT INTO t(id) VALUES (1)")
	must(err)
	blackhole.Store(true)
	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- tx.Commit() }()
	limit := deadline + 30*time.Second
	var hung bool
	select {
	case err := <-done:
		log.Printf("04: Commit returned after %v: %v", time.Since(start), err)
	case <-time.After(limit):
		hung = true
		log.Printf("04: Commit still blocked %v after it was called (context deadline was %v)", limit, deadline)
	}
	blackhole.Store(false)
	details := map[string]any{"context_deadline": deadline.String(), "waited": time.Since(start).String(), "hung": hung}
	assert.Reachable("repro04: COMMIT is sent to an unresponsive leader", details)
	assert.Always(!hung, "repro04: Commit returns soon after its context deadline", details)
	return hung
}

// ---------- 05: a paused leader serves a stale read ----------

// repro05: stop the leader's process (SIGSTOP), let the other two elect a
// new leader and commit a write, queue a read on a connection to the old
// leader, then resume it (SIGCONT). If the old leader answers before it
// learns of the new term, the read returns the old value.
func repro05() bool {
	// Nodes dial each other through holdingDial: while /tmp/dqrepro-hold/<addr>
	// exists, messages to that node are held back (as a clogged link does).
	// The repro's own client connections are not held.
	holdDir := "/tmp/dqrepro-hold"
	_ = os.MkdirAll(holdDir, 0o755)
	dialFunc = upgradeDial
	nodes, addrs := startCluster("05", 3, 9501, "-external", "-safe-accept", "-hold-dir", holdDir)
	byAddr := map[string]*child{}
	for _, n := range nodes {
		byAddr[n.addr] = n
	}
	all := openDB(addrs)
	defer all.Close()
	must(retry(30*time.Second, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := all.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS kv (k INTEGER PRIMARY KEY, v INTEGER NOT NULL); INSERT OR IGNORE INTO kv VALUES (1, 0)")
		return err
	}))

	rounds := 20
	stale := 0
	tried := 0
	for r := 1; r <= rounds; r++ {
		var leader string
		if err := retry(30*time.Second, func() (err error) { leader, _, err = leaderAddr(addrs); return }); err != nil {
			log.Printf("05: round %d: no leader: %v", r, err)
			continue
		}
		var others []string
		for _, a := range addrs {
			if a != leader {
				others = append(others, a)
			}
		}
		// A connection to the leader only, opened and warmed up.
		pinned := openDB([]string{leader})
		pinned.SetMaxOpenConns(1)
		var before int64
		wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := pinned.QueryRowContext(wctx, "SELECT v FROM kv WHERE k = 1").Scan(&before)
		wcancel()
		if err != nil {
			pinned.Close()
			continue
		}
		proc := byAddr[leader].cmd.Process
		hold := holdDir + "/" + leader
		_ = os.WriteFile(hold, nil, 0o644)
		_ = proc.Signal(syscall.SIGSTOP)
		// The others elect a leader and commit v = before + 1.
		writer := openDB(others)
		want := before + 1
		err = retry(30*time.Second, func() error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := writer.ExecContext(ctx, "UPDATE kv SET v = ? WHERE k = 1", want)
			return err
		})
		writer.Close()
		if err != nil {
			_ = proc.Signal(syscall.SIGCONT)
			_ = os.Remove(hold)
			pinned.Close()
			log.Printf("05: round %d: write via %v failed: %v", r, others, err)
			continue
		}
		// Queue the read on the stopped leader, then resume it.
		res := make(chan error, 1)
		var got int64
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			res <- pinned.QueryRowContext(ctx, "SELECT v FROM kv WHERE k = 1").Scan(&got)
		}()
		time.Sleep(200 * time.Millisecond)
		_ = proc.Signal(syscall.SIGCONT)
		err = <-res
		// Let the old leader hear from the others again.
		_ = os.Remove(hold)
		pinned.Close()
		tried++
		details := map[string]any{"round": r, "old_leader": leader, "acked_value": want, "read_value": got, "read_error": errString(err)}
		assert.Reachable("repro05: a read is served after the leader resumes", details)
		if err == nil && got < want {
			stale++
			log.Printf("05: round %d: STALE read from resumed leader %s: got %d, %d was acknowledged before the read", r, leader, got, want)
		} else {
			log.Printf("05: round %d: read via resumed leader %s: value=%d err=%v", r, leader, got, err)
		}
		assert.Always(!(err == nil && got < want), "repro05: a read returns the latest acknowledged write", details)
	}
	log.Printf("05: %d stale reads in %d rounds", stale, tried)
	return stale > 0
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func must(err error) {
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		log.Fatal(fmt.Errorf("setup: %w", err))
	}
}

// ---------- 06: a failed snapshot aborts the node ----------

// repro06: one node with very frequent snapshots (dqlite takes a snapshot
// of every database each time the Raft log grows past the threshold),
// several databases under heavy write load (so WAL checkpoints are
// frequent), and many short transactions on constantly reopened
// connections, as repro 03 runs. When a snapshot finds a database busy,
// snapshotDatabase closes its connection but leaves the pointer set, and
// fsm__snapshot's error path releases and closes it again: dqlite_assert
// fires in VfsReleaseSnapshot (vfs.c) and the node aborts.
func repro06() bool {
	nodes, addrs := startCluster("06", 1, 9601, "-snapshots")
	node := nodes[0]
	dur := envDuration("REPRO_DURATION", 180*time.Second)
	stop := time.Now().Add(dur)
	running := func() bool { return time.Now().Before(stop) && !node.exited.Load() }
	nDBs := envInt("REPRO_DBS", 4)
	var wg sync.WaitGroup
	var writes, txs, refused atomic.Int64
	for d := range nDBs {
		name := fmt.Sprintf("snap%d.db", d)
		setup := openNamedDB(name, addrs)
		must(retry(30*time.Second, func() error {
			_, err := setup.Exec(`CREATE TABLE IF NOT EXISTS blob (id INTEGER PRIMARY KEY, data BLOB);
				CREATE TABLE IF NOT EXISTS marker (id INTEGER PRIMARY KEY)`)
			return err
		}))
		setup.Close()
		// Writers: 8 KiB blobs, so the WAL often reaches the checkpoint
		// threshold, and every write grows the Raft log toward the next
		// snapshot.
		for w := range 2 {
			wg.Go(func() {
				db := openNamedDB(name, addrs)
				defer db.Close()
				buf := make([]byte, 8192)
				for i := 0; running(); i++ {
					if _, err := db.Exec("INSERT OR REPLACE INTO blob(id, data) VALUES (?, ?)", w*1000+i%500, buf); err == nil {
						writes.Add(1)
					}
				}
			})
		}
		// Short transactions on connections that are opened and closed
		// all the time, some left open by a refused ROLLBACK (finding 03).
		for range 2 {
			wg.Go(func() {
				for running() {
					db := openNamedDB(name, addrs)
					db.SetMaxOpenConns(1)
					for j := 0; j < 20 && running(); j++ {
						tx, err := db.Begin()
						if err != nil {
							continue
						}
						if j%2 == 0 {
							_, _ = tx.Exec("INSERT OR REPLACE INTO marker(id) VALUES (?)", j)
						} else {
							var n int
							_ = tx.QueryRow("SELECT count(*) FROM marker").Scan(&n)
						}
						time.Sleep(time.Duration(rand.IntN(10)) * time.Millisecond)
						txs.Add(1)
						if err := tx.Rollback(); err != nil && strings.Contains(err.Error(), "checkpoint in progress") {
							refused.Add(1)
						}
					}
					db.Close()
				}
			})
		}
	}
	for running() {
		time.Sleep(100 * time.Millisecond)
	}
	crashed := node.exited.Load()
	if !crashed {
		// Let in-flight work finish before the verdict.
		time.Sleep(2 * time.Second)
		crashed = node.exited.Load()
	}
	killChildren()
	wg.Wait()
	out := node.out.String()
	abort := ""
	for _, l := range strings.Split(out, "\n") {
		if strings.Contains(l, "dqlite_fail") || strings.Contains(l, "VfsReleaseSnapshot") || strings.Contains(l, "fsm__snapshot") || strings.Contains(l, "Assertion") || strings.Contains(l, "SIGABRT") || strings.Contains(l, "signal: aborted") {
			abort += l + "\n"
		}
	}
	exit := ""
	if crashed && node.err != nil {
		exit = node.err.Error()
	}
	details := map[string]any{"writes": writes.Load(), "transactions": txs.Load(), "rollbacks_refused": refused.Load(),
		"crashed": crashed, "exit": exit, "abort_lines": abort}
	log.Printf("06: %v", details)
	assert.Reachable("repro06: the node takes snapshots under write load", details)
	assert.Always(!crashed, "repro06: a node survives taking a snapshot of a busy database", details)
	return crashed
}
