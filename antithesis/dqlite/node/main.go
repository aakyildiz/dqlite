// dqnode runs one dqlite node, embedded the way real applications embed it
// (go-dqlite's app package), and serves the workload's requests on a Unix
// socket in /clients. Every request runs through the real go-dqlite driver
// (database/sql), so its leader discovery, retries and transactions run in
// this faulted container.
//
// Protocol: JSON-RPC 2.0, one object per line. Every result carries an
// "outcome": ok, failed (the operation certainly had no effect) or unknown.
package main

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	dqlite "github.com/canonical/go-dqlite/v3"
	"github.com/canonical/go-dqlite/v3/app"
	"github.com/canonical/go-dqlite/v3/client"
)

const (
	dbName    = "test"
	opTimeout = 10 * time.Second // what a production caller might use
	// Workload schema. Bank accounts start with bankInitial each.
	bankAccounts = 5
	bankInitial  = 100
	kvKeys       = 8
	counterKeys  = 3
)

type node struct {
	name string

	mu  sync.Mutex
	app *app.App
	db  *sql.DB
}

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	name := mustEnv("NODE_NAME")
	addr := mustEnv("NODE_ADDR")
	dataDir := envOr("DATA_DIR", "/data")
	sockDir := envOr("CLIENT_SOCKET_DIR", "/clients")
	var join []string
	if j := os.Getenv("NODE_JOIN"); j != "" {
		join = strings.Split(j, ",")
	}

	n := &node{name: name}

	// Bind the socket first, so the driver can reach us before the node
	// is ready.
	sock := filepath.Join(sockDir, name+".sock")
	_ = os.Remove(sock)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		log.Fatalf("listen %s: %v", sock, err)
	}
	_ = os.Chmod(sock, 0o777)
	go n.serve(ln)

	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		log.Fatalf("mkdir: %v", err)
	}
	// dqlite binds only to IP addresses, while containers may come back
	// with a new IP. So, as LXD does, accept the TCP connections here and
	// hand them to dqlite, and dial peers by hostname.
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		log.Fatalf("NODE_ADDR %q: %v", addr, err)
	}
	tcp, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("listen tcp: %v", err)
	}
	// go-dqlite's external-connection goroutine panics if it gets a
	// connection after App.Close, and exits only when acceptCh is closed. So
	// at shutdown we stop accepting, wait for the in-flight handoffs, and
	// close acceptCh before closing the app.
	acceptCh := make(chan net.Conn)
	stopAccept := make(chan struct{})
	var handoffs sync.WaitGroup
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			c, err := tcp.Accept()
			if err != nil {
				select {
				case <-stopAccept:
					return
				default:
				}
				log.Printf("tcp accept: %v", err)
				time.Sleep(100 * time.Millisecond)
				continue
			}
			handoffs.Add(1)
			go func(c net.Conn) {
				defer handoffs.Done()
				// Consume the HTTP upgrade request and answer it here.
				// go-dqlite would write the 101 itself for a *net.TCPConn,
				// but it panics (crashing the node) when that write fails,
				// e.g. the peer already gave up. So we hand it a wrapped
				// conn, which it doesn't recognize as TCP. See
				// findings/02-go-dqlite-panics-on-peer-connection-errors.md.
				_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil || req.Header.Get("Upgrade") != "dqlite" || br.Buffered() != 0 {
					c.Close()
					return
				}
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				if _, err := c.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nUpgrade: dqlite\r\n\r\n")); err != nil {
					c.Close()
					return
				}
				_ = c.SetDeadline(time.Time{})
				if tc, ok := c.(*net.TCPConn); ok {
					_ = tc.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true, Idle: 30 * time.Second, Interval: 5 * time.Second, Count: 3})
				}
				select {
				case acceptCh <- upgradedConn{c}:
				case <-stopAccept:
					c.Close()
				}
			}(c)
		}
	}()
	dial := func(ctx context.Context, address string) (net.Conn, error) {
		var d net.Dialer
		if workaroundKnownBugs {
			// go-dqlite's Tx.Commit/Rollback ignore the caller's context
			// (findings/04): a COMMIT sent to a peer whose address has
			// vanished would wait for TCP to give up (~15 min). Bound
			// how long unacknowledged data may stay unacknowledged.
			d.Control = func(_, _ string, rc syscall.RawConn) error {
				var serr error
				err := rc.Control(func(fd uintptr) {
					serr = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, 15000)
				})
				if err != nil {
					return err
				}
				return serr
			}
		}
		c, err := d.DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		if dl, ok := ctx.Deadline(); ok {
			_ = c.SetDeadline(dl)
		} else {
			_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		}
		req := "GET /dqlite HTTP/1.1\r\nHost: " + address + "\r\nUpgrade: dqlite\r\nConnection: Upgrade\r\n\r\n"
		if _, err := c.Write([]byte(req)); err != nil {
			c.Close()
			return nil, err
		}
		// Read the response byte by byte up to the blank line, so no
		// protocol bytes are buffered away from the connection.
		var hdr []byte
		one := make([]byte, 1)
		for !strings.HasSuffix(string(hdr), "\r\n\r\n") {
			if len(hdr) > 4096 {
				c.Close()
				return nil, errors.New("upgrade response too long")
			}
			if _, err := c.Read(one); err != nil {
				c.Close()
				return nil, fmt.Errorf("read upgrade response: %w", err)
			}
			hdr = append(hdr, one[0])
		}
		if !strings.HasPrefix(string(hdr), "HTTP/1.1 101") {
			c.Close()
			return nil, fmt.Errorf("unexpected upgrade response %q", string(hdr))
		}
		_ = c.SetDeadline(time.Time{})
		return c, nil
	}
	opts := []app.Option{
		app.WithAddress(addr),
		app.WithExternalConn(dial, acceptCh),
		app.WithVoters(5),
		app.WithStandBys(0),
		app.WithBusyTimeout(5 * time.Second),
		// Small snapshot thresholds so snapshots, log compaction and
		// snapshot installs on lagging followers happen often.
		app.WithSnapshotParams(dqlite.SnapshotParams{Threshold: 64, Trailing: 128}),
		app.WithLogFunc(func(l client.LogLevel, format string, a ...interface{}) {
			if l >= client.LogWarn {
				log.Printf("go-dqlite %s: %s", l, fmt.Sprintf(format, a...))
			}
		}),
	}
	if len(join) > 0 {
		opts = append(opts, app.WithCluster(join))
	}
	a, err := app.New(dataDir, opts...)
	if err != nil {
		log.Fatalf("app.New: %v", err)
	}
	log.Printf("node %s started: id=%d addr=%s", name, a.ID(), addr)
	n.mu.Lock()
	n.app = a
	n.mu.Unlock()

	go func() {
		// Opening the database waits for a leader; retry forever.
		for {
			ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
			err := a.Ready(ctx)
			cancel()
			if err == nil {
				break
			}
			log.Printf("waiting for node to be ready: %v", err)
		}
		var db *sql.DB
		var err error
		for {
			// Open can fail transiently (e.g. "bad connection" while the
			// leader changes); keep trying, as an application would.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			db, err = a.Open(ctx, dbName)
			if err == nil {
				err = db.PingContext(ctx)
			}
			cancel()
			if err == nil {
				break
			}
			log.Printf("open: %v (retrying)", err)
			if db != nil {
				db.Close()
			}
			time.Sleep(time.Second)
		}
		n.mu.Lock()
		n.db = db
		n.mu.Unlock()
		log.Printf("node %s ready", name)
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	s := <-sig
	log.Printf("received %v: handing over and closing", s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := a.Handover(ctx); err != nil {
		log.Printf("handover: %v", err)
	} else {
		assert.Reachable("a node hands over its roles before shutting down", map[string]any{"node": name})
	}
	cancel()
	close(stopAccept)
	_ = tcp.Close()
	<-acceptDone
	handoffs.Wait()
	close(acceptCh)
	_ = a.Close()
	os.Exit(0)
}

// querier is what both *sql.DB and *sql.Conn offer.
type querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// reader is what a read needs; *sql.DB, *sql.Conn and *sql.Tx implement it.
type reader interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// workaroundKnownBugs (WORKAROUND_KNOWN_BUGS=1) makes the node avoid the
// known bugs in findings/01, 03, 04 and 05 the way a careful application
// would, so that runs can look for other bugs.
var workaroundKnownBugs = os.Getenv("WORKAROUND_KNOWN_BUGS") == "1"

// TCP_USER_TIMEOUT (linux/tcp.h).
const tcpUserTimeout = 0x12

// upgradedConn hides the concrete *net.TCPConn from go-dqlite, so that it
// doesn't write the HTTP 101 response itself (we already did).
type upgradedConn struct{ net.Conn }

// ---------- JSON-RPC ----------

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type result struct {
	Outcome string `json:"outcome"`
	Value   any    `json:"value,omitempty"`
	Error   string `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type response struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      int64     `json:"id"`
	Result  *result   `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

func (n *node) serve(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		go n.handleConn(c)
	}
}

func (n *node) handleConn(c net.Conn) {
	var inflight sync.WaitGroup
	defer func() {
		// Answer every request already read before closing.
		inflight.Wait()
		c.Close()
	}()
	var wmu sync.Mutex
	write := func(r response) {
		b, err := json.Marshal(r)
		if err != nil {
			b, _ = json.Marshal(response{JSONRPC: "2.0", ID: r.ID, Error: &rpcError{Code: -32603, Message: err.Error()}})
		}
		b = append(b, '\n')
		wmu.Lock()
		_, _ = c.Write(b)
		wmu.Unlock()
	}
	sc := bufio.NewScanner(c)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	for sc.Scan() {
		var req request
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil || req.ID == nil {
			log.Printf("bad request line: %q", sc.Text())
			continue
		}
		inflight.Add(1)
		go func(req request) {
			defer inflight.Done()
			res, rerr := n.dispatch(req.Method, req.Params)
			if rerr != nil {
				write(response{JSONRPC: "2.0", ID: *req.ID, Error: rerr})
				return
			}
			write(response{JSONRPC: "2.0", ID: *req.ID, Result: res})
		}(req)
	}
}

type params struct {
	Key    *int   `json:"key"`
	Value  *int64 `json:"value"`
	From   *int   `json:"from"`
	To     *int   `json:"to"`
	Amount *int64 `json:"amount"`
}

func (n *node) getDB() *sql.DB {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.db
}

func (n *node) dispatch(method string, raw json.RawMessage) (*result, *rpcError) {
	var p params
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &rpcError{Code: -32602, Message: err.Error()}
		}
	}
	missing := func(names ...string) *rpcError {
		return &rpcError{Code: -32602, Message: "missing params: " + strings.Join(names, ",")}
	}
	if method == "health" {
		return &result{Outcome: "ok"}, nil
	}
	db := n.getDB()
	if db == nil {
		// Not ready yet: nothing was sent to the cluster.
		return &result{Outcome: "failed", Error: "node not ready"}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	var q querier = db
	bad := false
	if workaroundKnownBugs {
		// Run the request on a dedicated connection: sql.Conn doesn't
		// retry a statement on driver.ErrBadConn (findings/01), and the
		// connection is discarded if COMMIT/ROLLBACK failed (findings/03).
		c, err := db.Conn(ctx)
		if err != nil {
			return &result{Outcome: "failed", Error: "conn: " + err.Error()}, nil
		}
		defer func() {
			if bad {
				_ = c.Raw(func(any) error { return driver.ErrBadConn })
			}
			c.Close()
		}()
		q = c
	}
	switch method {
	case "setup":
		return n.setup(ctx, q, &bad), nil
	case "kv_put":
		if p.Key == nil || p.Value == nil {
			return nil, missing("key", "value")
		}
		_, err := q.ExecContext(ctx,
			"INSERT INTO kv(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
			*p.Key, *p.Value)
		return writeResult(err), nil
	case "kv_get":
		if p.Key == nil {
			return nil, missing("key")
		}
		return confirmedRead(ctx, q, &bad, func(r reader) *result {
			var v sql.NullInt64
			err := r.QueryRowContext(ctx, "SELECT v FROM kv WHERE k = ?", *p.Key).Scan(&v)
			if errors.Is(err, sql.ErrNoRows) {
				return &result{Outcome: "ok", Value: nil}
			}
			if err != nil {
				return readFailure(err)
			}
			return &result{Outcome: "ok", Value: v.Int64}
		}), nil
	case "incr":
		if p.Key == nil {
			return nil, missing("key")
		}
		res, err := q.ExecContext(ctx, "UPDATE counters SET n = n + 1 WHERE k = ?", *p.Key)
		if err != nil {
			return writeResult(err), nil
		}
		rows, _ := res.RowsAffected()
		return &result{Outcome: "ok", Value: rows}, nil
	case "counter_get":
		if p.Key == nil {
			return nil, missing("key")
		}
		return confirmedRead(ctx, q, &bad, func(r reader) *result {
			var v int64
			if err := r.QueryRowContext(ctx, "SELECT n FROM counters WHERE k = ?", *p.Key).Scan(&v); err != nil {
				return readFailure(err)
			}
			return &result{Outcome: "ok", Value: v}
		}), nil
	case "transfer":
		if p.From == nil || p.To == nil || p.Amount == nil {
			return nil, missing("from", "to", "amount")
		}
		return transfer(ctx, q, &bad, *p.From, *p.To, *p.Amount), nil
	case "bank_read":
		return confirmedRead(ctx, q, &bad, func(r reader) *result { return bankRead(ctx, r) }), nil
	case "bank_read_tx":
		return bankReadTx(ctx, q, &bad), nil
	default:
		return nil, &rpcError{Code: -32601, Message: "unknown method " + method}
	}
}

// A write's error never proves it had no effect: go-dqlite may have sent it,
// and database/sql may retry it.
func writeResult(err error) *result {
	if err == nil {
		return &result{Outcome: "ok"}
	}
	return &result{Outcome: "unknown", Error: err.Error()}
}

func readFailure(err error) *result {
	return &result{Outcome: "failed", Error: err.Error()}
}

func (n *node) setup(ctx context.Context, db querier, bad *bool) *result {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return &result{Outcome: "failed", Error: err.Error()}
	}
	defer func() { endTxFailed(bad, "rollback", tx.Rollback()) }()
	stmts := []string{
		"CREATE TABLE IF NOT EXISTS kv (k INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
		"CREATE TABLE IF NOT EXISTS counters (k INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
		"CREATE TABLE IF NOT EXISTS accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)",
		"CREATE TABLE IF NOT EXISTS read_barrier (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
		"INSERT OR IGNORE INTO read_barrier(id, n) VALUES(0, 0)",
	}
	for _, s := range stmts {
		if _, err := tx.ExecContext(ctx, s); err != nil {
			return &result{Outcome: "failed", Error: err.Error()}
		}
	}
	for k := 0; k < counterKeys; k++ {
		if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO counters(k, n) VALUES(?, 0)", k); err != nil {
			return &result{Outcome: "failed", Error: err.Error()}
		}
	}
	for a := 0; a < bankAccounts; a++ {
		if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO accounts(id, balance) VALUES(?, ?)", a, bankInitial); err != nil {
			return &result{Outcome: "failed", Error: err.Error()}
		}
	}
	if err := tx.Commit(); err != nil {
		return &result{Outcome: "unknown", Error: err.Error()}
	}
	return &result{Outcome: "ok"}
}

const readBarrierSQL = "UPDATE read_barrier SET n = n + 1 WHERE id = 0"

// confirmedRead runs read directly, or, under workaroundKnownBugs, inside a
// transaction that first writes a row and must commit through Raft. dqlite
// serves reads from the leader's local state without confirming it is still
// leader, so a leader that was paused and deposed answers with stale data
// (findings/05). If the COMMIT succeeds, the node was still leader with an
// up-to-date log, so what the read saw was current. If it fails, the read
// is reported as failed.
func confirmedRead(ctx context.Context, q querier, bad *bool, read func(reader) *result) *result {
	if !workaroundKnownBugs {
		return read(q)
	}
	tx, err := q.BeginTx(ctx, nil)
	if err != nil {
		return readFailure(fmt.Errorf("begin: %w", err))
	}
	committed := false
	defer func() {
		if !committed {
			endTxFailed(bad, "rollback", tx.Rollback())
		}
	}()
	if _, err := tx.ExecContext(ctx, readBarrierSQL); err != nil {
		return readFailure(fmt.Errorf("read barrier: %w", err))
	}
	res := read(tx)
	if res.Outcome != "ok" {
		return res
	}
	committed = true
	if err := tx.Commit(); err != nil {
		endTxFailed(bad, "commit", err)
		return readFailure(fmt.Errorf("read barrier commit: %w", err))
	}
	return res
}

// endTxFailed records a failed COMMIT or ROLLBACK. database/sql returns the
// connection to the pool regardless; if the server-side transaction is still
// open (e.g. dqlite refused the statement with "checkpoint in progress"),
// later statements on that connection run inside it. See
// findings/03-*.md.
func endTxFailed(bad *bool, op string, err error) {
	if err == nil || errors.Is(err, sql.ErrTxDone) {
		return
	}
	*bad = true
	log.Printf("tx-end-failed: %s: %v", op, err)
	assert.Reachable("a transaction's COMMIT or ROLLBACK fails", map[string]any{"op": op, "error": err.Error()})
}

// transfer moves amount between two accounts in one transaction, if the
// source has enough. Value: true if it moved the money, false if the balance
// was too low. Errors before COMMIT mean the transaction never committed.
func transfer(ctx context.Context, db querier, bad *bool, from, to int, amount int64) *result {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return &result{Outcome: "failed", Error: "begin: " + err.Error()}
	}
	committed := false
	defer func() {
		if !committed {
			endTxFailed(bad, "rollback", tx.Rollback())
		}
	}()
	var bal int64
	if err := tx.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = ?", from).Scan(&bal); err != nil {
		return &result{Outcome: "failed", Error: "select: " + err.Error()}
	}
	if bal < amount {
		return &result{Outcome: "ok", Value: false}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE accounts SET balance = balance - ? WHERE id = ?", amount, from); err != nil {
		return &result{Outcome: "failed", Error: "debit: " + err.Error()}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE accounts SET balance = balance + ? WHERE id = ?", amount, to); err != nil {
		return &result{Outcome: "failed", Error: "credit: " + err.Error()}
	}
	committed = true
	if err := tx.Commit(); err != nil {
		endTxFailed(bad, "commit", err)
		return &result{Outcome: "unknown", Error: "commit: " + err.Error()}
	}
	return &result{Outcome: "ok", Value: true}
}

// bankRead reads all balances in one statement.
func bankRead(ctx context.Context, db reader) *result {
	rows, err := db.QueryContext(ctx, "SELECT id, balance FROM accounts ORDER BY id")
	if err != nil {
		return readFailure(err)
	}
	defer rows.Close()
	out := []int64{}
	for rows.Next() {
		var id, b int64
		if err := rows.Scan(&id, &b); err != nil {
			return readFailure(err)
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return readFailure(err)
	}
	return &result{Outcome: "ok", Value: out}
}

// bankReadTx reads each balance with its own statement, inside one
// transaction, so the reads must see one snapshot.
func bankReadTx(ctx context.Context, db querier, bad *bool) *result {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return readFailure(err)
	}
	defer func() { endTxFailed(bad, "rollback", tx.Rollback()) }()
	if workaroundKnownBugs {
		if _, err := tx.ExecContext(ctx, readBarrierSQL); err != nil {
			return readFailure(fmt.Errorf("read barrier: %w", err))
		}
	}
	out := make([]int64, 0, bankAccounts)
	for a := 0; a < bankAccounts; a++ {
		var b int64
		if err := tx.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = ?", a).Scan(&b); err != nil {
			return readFailure(err)
		}
		out = append(out, b)
	}
	if err := tx.Commit(); err != nil {
		endTxFailed(bad, "commit", err)
		return readFailure(err)
	}
	return &result{Outcome: "ok", Value: out}
}

func mustEnv(k string) string {
	v := os.Getenv(k)
	if v == "" {
		log.Fatalf("%s must be set", k)
	}
	return v
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
