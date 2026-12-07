package main

// The driver's side of the stateful-clients pattern: one JSON-RPC connection
// per node socket (/clients/<node>.sock), never closed by the driver. A rule
// never blocks on a node for longer than callTimeout; a late outcome still
// reaches the model through the operation's completion callback.

import (
	"bufio"
	"encoding/json"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
)

const (
	callTimeout = 2 * time.Second
	maxInFlight = 16
)

// Result is a node's answer to one operation.
type Result struct {
	Outcome string          `json:"outcome"` // ok | failed | unknown
	Value   json.RawMessage `json:"value,omitempty"`
	Error   string          `json:"error,omitempty"`
	// Lost is set when the node's process exited before answering.
	Lost bool `json:"-"`
}

type CallStatus int

const (
	NotSent CallStatus = iota // nothing was sent; the model must forget the op
	Done                      // the outcome arrived within callTimeout
	Pending                   // still outstanding; complete() runs when it arrives
	Lost                      // the node restarted; complete() ran with unknown
)

// completeFn records an outcome in the model. It runs exactly once for every
// operation that was sent, on the connection's reader goroutine or on the
// goroutine that sees the connection close.
type completeFn func(r Result, end time.Time)

type op struct {
	complete completeFn
	done     chan Result
}

type conn struct {
	node string
	gen  uint64
	c    net.Conn
	wq   chan []byte

	mu          sync.Mutex
	outstanding map[int64]*op
	closed      bool
}

type Clients struct {
	dir    string
	active *atomic.Bool

	statsMu sync.Mutex
	stats   map[string]int // "method/outcome" -> count

	mu      sync.Mutex
	conns   map[string]*conn
	nextGen uint64
	nextID  atomic.Int64
}

func NewClients(dir string, active *atomic.Bool) *Clients {
	return &Clients{dir: dir, active: active, conns: map[string]*conn{}, stats: map[string]int{}}
}

func (cs *Clients) get(node string) *conn {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if c, ok := cs.conns[node]; ok {
		return c
	}
	nc, err := net.DialTimeout("unix", filepath.Join(cs.dir, node+".sock"), time.Second)
	if err != nil {
		return nil
	}
	cs.nextGen++
	c := &conn{node: node, gen: cs.nextGen, c: nc, wq: make(chan []byte, maxInFlight+4), outstanding: map[int64]*op{}}
	cs.conns[node] = c
	go c.writer()
	go cs.reader(c)
	return c
}

// Generation returns the node's current connection generation, connecting
// if needed, or 0 if the node can't be reached.
func (cs *Clients) Generation(node string) uint64 {
	if c := cs.get(node); c != nil {
		return c.gen
	}
	return 0
}

// Outstanding returns how many operations each node still owes an answer.
func (cs *Clients) Outstanding() map[string]int {
	cs.mu.Lock()
	conns := make([]*conn, 0, len(cs.conns))
	for _, c := range cs.conns {
		conns = append(conns, c)
	}
	cs.mu.Unlock()
	out := map[string]int{}
	for _, c := range conns {
		c.mu.Lock()
		out[c.node] = len(c.outstanding)
		c.mu.Unlock()
	}
	return out
}

func (c *conn) writer() {
	for b := range c.wq {
		if _, err := c.c.Write(b); err != nil {
			// The reader sees the close and fails what's outstanding.
			return
		}
	}
}

type rpcResponse struct {
	ID     *int64          `json:"id"`
	Method string          `json:"method"`
	Result *Result         `json:"result"`
	Error  json.RawMessage `json:"error"`
}

func (cs *Clients) reader(c *conn) {
	sc := bufio.NewScanner(c.c)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	for sc.Scan() {
		var resp rpcResponse
		if err := json.Unmarshal(sc.Bytes(), &resp); err != nil || resp.ID == nil {
			continue
		}
		var res Result
		if resp.Error != nil || resp.Result == nil {
			assert.Unreachable("a node can't run a request", map[string]any{
				"node": c.node, "response": sc.Text(),
			})
			res = Result{Outcome: "unknown", Error: "protocol error: " + string(resp.Error)}
		} else {
			res = *resp.Result
		}
		end := time.Now()
		c.mu.Lock()
		o := c.outstanding[*resp.ID]
		delete(c.outstanding, *resp.ID)
		c.mu.Unlock()
		if o == nil {
			continue
		}
		o.complete(res, end)
		o.done <- res
	}
	// Connection closed: the node's process exited.
	cs.mu.Lock()
	if cs.conns[c.node] == c {
		delete(cs.conns, c.node)
	}
	cs.mu.Unlock()
	c.mu.Lock()
	c.closed = true
	lost := c.outstanding
	c.outstanding = map[int64]*op{}
	c.mu.Unlock()
	close(c.wq)
	c.c.Close()
	if cs.active.Load() {
		assert.Reachable("a node's client process restarts", map[string]any{"node": c.node, "outstanding": len(lost)})
	}
	now := time.Now()
	for _, o := range lost {
		r := Result{Outcome: "unknown", Error: "node restarted", Lost: true}
		o.complete(r, now)
		o.done <- r
	}
}

// Call sends one operation to node. gen, if non-zero, must match the
// connection's generation. complete is called exactly once if the operation
// was sent (status Done, Pending or Lost), never if NotSent.
func (cs *Clients) Call(node string, gen uint64, method string, params any, complete completeFn) (CallStatus, Result) {
	c := cs.get(node)
	if c == nil || (gen != 0 && c.gen != gen) {
		return NotSent, Result{}
	}
	id := cs.nextID.Add(1)
	req := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		req["params"] = params
	}
	b, err := json.Marshal(req)
	if err != nil {
		panic(err)
	}
	b = append(b, '\n')
	wrapped := complete
	complete = func(r Result, end time.Time) {
		k := method + "/" + r.Outcome
		if r.Error != "" {
			e := r.Error
			if len(e) > 48 {
				e = e[:48]
			}
			k += ": " + e
		}
		cs.count(k)
		wrapped(r, end)
	}
	o := &op{complete: complete, done: make(chan Result, 1)}
	c.mu.Lock()
	if c.closed || len(c.outstanding) >= maxInFlight {
		c.mu.Unlock()
		cs.count(method + "/notsent")
		return NotSent, Result{}
	}
	c.outstanding[id] = o
	// Queue under the lock so a concurrent close can't race the send on
	// a closed channel; the queue has room for maxInFlight lines.
	c.wq <- b
	c.mu.Unlock()

	t := time.NewTimer(callTimeout)
	defer t.Stop()
	select {
	case r := <-o.done:
		if r.Lost {
			return Lost, r
		}
		return Done, r
	case <-t.C:
		return Pending, Result{}
	}
}

// CallWait is Call for startup and eventually checks: it waits up to d.
func (cs *Clients) CallWait(node, method string, params any, d time.Duration) (Result, bool) {
	ch := make(chan Result, 1)
	st, _ := cs.Call(node, 0, method, params, func(r Result, _ time.Time) { ch <- r })
	if st == NotSent {
		return Result{}, false
	}
	select {
	case r := <-ch:
		return r, !r.Lost
	case <-time.After(d):
		return Result{}, false
	}
}

func (cs *Clients) count(k string) {
	cs.statsMu.Lock()
	cs.stats[k]++
	cs.statsMu.Unlock()
}

// TakeStats returns and resets the per-method outcome counts.
func (cs *Clients) TakeStats() map[string]int {
	cs.statsMu.Lock()
	defer cs.statsMu.Unlock()
	s := cs.stats
	cs.stats = map[string]int{}
	return s
}
