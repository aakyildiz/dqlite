package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	dqlite "github.com/canonical/go-dqlite/v3"
	"github.com/canonical/go-dqlite/v3/app"
	"github.com/canonical/go-dqlite/v3/client"
	"github.com/canonical/go-dqlite/v3/driver"
)

// ---------- node (child process) ----------

func runNode(args []string) {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	addr := fs.String("addr", "", "address")
	dir := fs.String("dir", "", "data dir")
	join := fs.String("join", "", "comma-separated peers")
	external := fs.Bool("external", false, "accept TCP ourselves and hand conns to go-dqlite (as LXD does)")
	snapshots := fs.Bool("snapshots", false, "small snapshot thresholds (frequent snapshots)")
	holdDir := fs.String("hold-dir", "", "external mode: hold writes to a peer while <hold-dir>/<peer address> exists")
	safeAccept := fs.Bool("safe-accept", false, "external mode: write the 101 response ourselves (avoids findings/02)")
	_ = fs.Parse(args)
	log.SetPrefix(fmt.Sprintf("[%s] ", *addr))
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		log.Fatal(err)
	}
	opts := []app.Option{
		app.WithAddress(*addr),
		app.WithRolesAdjustmentFrequency(time.Second),
		app.WithLogFunc(func(l client.LogLevel, format string, a ...any) {
			if l >= client.LogWarn {
				log.Printf("go-dqlite %s: %s", l, fmt.Sprintf(format, a...))
			}
		}),
	}
	if *join != "" {
		opts = append(opts, app.WithCluster(strings.Split(*join, ",")))
	}
	if *snapshots {
		opts = append(opts, app.WithSnapshotParams(dqlite.SnapshotParams{Threshold: 64, Trailing: 128}))
	}
	if *external {
		dial := upgradeDial
		if *holdDir != "" {
			dial = holdingDial(*holdDir, upgradeDial)
		}
		opts = append(opts, app.WithExternalConn(dial, externalAccept(*addr, *safeAccept)))
	}
	a, err := app.New(*dir, opts...)
	if err != nil {
		log.Fatalf("app.New: %v", err)
	}
	log.Printf("node started id=%d pid=%d", a.ID(), os.Getpid())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	_ = a.Close()
}

// externalAccept listens on addr and, like LXD, reads each connection's
// HTTP upgrade request and hands the *net.TCPConn to go-dqlite, which
// writes the 101 response itself.
func externalAccept(addr string, safe bool) chan net.Conn {
	ch := make(chan net.Conn)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				continue
			}
			go func() {
				_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
				req, err := http.ReadRequest(bufio.NewReaderSize(c, 16))
				if err != nil || req.Header.Get("Upgrade") != "dqlite" {
					c.Close()
					return
				}
				_ = c.SetReadDeadline(time.Time{})
				if safe {
					if _, err := io.WriteString(c, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: dqlite\r\n\r\n"); err != nil {
						c.Close()
						return
					}
					ch <- wrappedConn{c} // not a *net.TCPConn: go-dqlite won't write the 101 again
					return
				}
				ch <- c
			}()
		}
	}()
	return ch
}

func upgradeRequest(address string) string {
	return "GET /dqlite HTTP/1.1\r\nHost: " + address + "\r\nUpgrade: dqlite\r\nConnection: Upgrade\r\n\r\n"
}

// upgradeDial dials a node in external mode: HTTP upgrade, then raw.
func upgradeDial(ctx context.Context, address string) (net.Conn, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(c, upgradeRequest(address)); err != nil {
		c.Close()
		return nil, err
	}
	var hdr []byte
	one := make([]byte, 1)
	for !bytes.HasSuffix(hdr, []byte("\r\n\r\n")) {
		if _, err := c.Read(one); err != nil {
			c.Close()
			return nil, err
		}
		hdr = append(hdr, one[0])
	}
	if !bytes.HasPrefix(hdr, []byte("HTTP/1.1 101")) {
		c.Close()
		return nil, fmt.Errorf("bad upgrade response %q", hdr)
	}
	_ = c.SetDeadline(time.Time{})
	return c, nil
}

// ---------- children (parent side) ----------

type child struct {
	addr   string
	cmd    *exec.Cmd
	out    *syncBuf
	exited atomic.Bool
	done   chan struct{}
	err    error
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

var (
	childrenMu sync.Mutex
	children   []*child
)

func startNode(addr, dir string, join []string, extra ...string) *child {
	args := []string{"node", "-addr", addr, "-dir", dir}
	if len(join) > 0 {
		args = append(args, "-join", strings.Join(join, ","))
	}
	args = append(args, extra...)
	c := &child{addr: addr, out: &syncBuf{}, done: make(chan struct{})}
	c.cmd = exec.Command(os.Args[0], args...)
	c.cmd.Stdout = io.MultiWriter(os.Stdout, c.out)
	c.cmd.Stderr = io.MultiWriter(os.Stderr, c.out)
	if err := c.cmd.Start(); err != nil {
		log.Fatalf("start node %s: %v", addr, err)
	}
	go func() {
		c.err = c.cmd.Wait()
		c.exited.Store(true)
		close(c.done)
	}()
	childrenMu.Lock()
	children = append(children, c)
	childrenMu.Unlock()
	return c
}

func killChildren() {
	childrenMu.Lock()
	defer childrenMu.Unlock()
	for _, c := range children {
		if !c.exited.Load() {
			_ = c.cmd.Process.Signal(syscall.SIGCONT)
			_ = c.cmd.Process.Kill()
		}
	}
}

// startCluster starts n nodes on 127.0.0.1:port.. and waits until all are
// voters with a leader. Returns the nodes and their addresses.
func startCluster(name string, n, port int, extra ...string) ([]*child, []string) {
	base := "/tmp/dqrepro-" + name
	_ = os.RemoveAll(base)
	addrs := make([]string, n)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("127.0.0.1:%d", port+i)
	}
	nodes := make([]*child, n)
	nodes[0] = startNode(addrs[0], fmt.Sprintf("%s/n1", base), nil, extra...)
	waitVoters(addrs[:1], 1)
	for i := 1; i < n; i++ {
		nodes[i] = startNode(addrs[i], fmt.Sprintf("%s/n%d", base, i+1), addrs[:i], extra...)
	}
	waitVoters(addrs, n)
	return nodes, addrs
}

func store(addrs ...string) client.NodeStore {
	s := client.NewInmemNodeStore()
	infos := make([]client.NodeInfo, len(addrs))
	for i, a := range addrs {
		infos[i] = client.NodeInfo{Address: a}
	}
	_ = s.Set(context.Background(), infos)
	return s
}

func waitVoters(addrs []string, want int) {
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		cli, err := client.FindLeader(ctx, store(addrs...), client.WithDialFunc(dialFunc))
		if err == nil {
			nodes, err := cli.Cluster(ctx)
			cli.Close()
			if err == nil {
				voters := 0
				for _, n := range nodes {
					if n.Role == client.Voter {
						voters++
					}
				}
				if voters >= want {
					cancel()
					return
				}
			}
		}
		cancel()
		time.Sleep(300 * time.Millisecond)
	}
	log.Fatalf("cluster %v never reached %d voters", addrs, want)
}

// dialFunc is the dial function clients use; repro 02 switches it to the
// HTTP-upgrade dial for its external-mode node.
var dialFunc client.DialFunc = client.DefaultDialFunc

var driverSeq atomic.Int64

// openDB registers a go-dqlite driver over addrs and opens a database.
func openDB(addrs []string, opts ...driver.Option) *sql.DB {
	return openNamedDB("repro.db", addrs, opts...)
}

// openNamedDB is openDB for the database called name.
func openNamedDB(name string, addrs []string, opts ...driver.Option) *sql.DB {
	// A connection timeout: go-dqlite's connect handshake otherwise has no
	// deadline, and hangs on a stopped node.
	opts = append([]driver.Option{driver.WithDialFunc(dialFunc), driver.WithConnectionTimeout(5 * time.Second)}, opts...)
	drv, err := driver.New(store(addrs...), opts...)
	if err != nil {
		log.Fatal(err)
	}
	drvName := fmt.Sprintf("dqlite-%d", driverSeq.Add(1))
	sql.Register(drvName, drv)
	db, err := sql.Open(drvName, name)
	if err != nil {
		log.Fatal(err)
	}
	return db
}

// retry runs f until it succeeds or the deadline passes.
func retry(d time.Duration, f func() error) error {
	deadline := time.Now().Add(d)
	for {
		err := f()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func leaderAddr(addrs []string) (string, uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cli, err := client.FindLeader(ctx, store(addrs...), client.WithDialFunc(dialFunc))
	if err != nil {
		return "", 0, err
	}
	defer cli.Close()
	info, err := cli.Leader(ctx)
	if err != nil {
		return "", 0, err
	}
	if info == nil {
		return "", 0, errors.New("no leader")
	}
	return info.Address, info.ID, nil
}

func envDuration(k string, d time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if p, err := time.ParseDuration(v); err == nil {
			return p
		}
	}
	return d
}

func envInt(k string, d int) int {
	if v := os.Getenv(k); v != "" {
		var n int
		if _, err := fmt.Sscan(v, &n); err == nil {
			return n
		}
	}
	return d
}

type wrappedConn struct{ net.Conn }

// holdingDial wraps dial so that writes to address block while the file
// dir/<address> exists: messages to that node are held back, as a
// clogged network does, without closing anything.
func holdingDial(dir string, dial client.DialFunc) client.DialFunc {
	return func(ctx context.Context, address string) (net.Conn, error) {
		c, err := dial(ctx, address)
		if err != nil {
			return nil, err
		}
		return &holdConn{Conn: c, flag: dir + "/" + address}, nil
	}
}

type holdConn struct {
	net.Conn
	flag string
}

func (h *holdConn) Write(p []byte) (int, error) {
	for {
		if _, err := os.Stat(h.flag); err != nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	return h.Conn.Write(p)
}
