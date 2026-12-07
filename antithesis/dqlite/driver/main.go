// dqdriver is the Antithesis workload driver for a 5-node dqlite cluster.
//
// It sends SQL operations through the nodes' own go-dqlite clients (see
// clients.go), checks every response against a model of what the database
// must contain (model.go), and checks Raft safety across nodes from their
// forwarded logs (logs.go).
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/antithesishq/antithesis-sdk-go/lifecycle"
	"hegel.dev/go/hegel"
)

var (
	nodes   []string
	clients *Clients
	states  *NodeStates
	model   = NewModel()
	active  atomic.Bool

	// Rules hold it shared; an eventually holds it exclusively.
	quiesce sync.RWMutex

	eventuallyDisabled = os.Getenv("EVENTUALLY_DISABLE") == "1"
	eventuallyOnce     sync.Once
	ruleCalls          atomic.Int64
)

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	nodes = strings.Split(envOr("NODES", "node1,node2,node3,node4,node5"), ",")
	clients = NewClients(envOr("CLIENT_SOCKET_DIR", "/clients"), &active)
	states = NewNodeStates(&active)
	states.Start(envOr("LOG_SOCKET", "/logs/driver.sock"))

	waitFor("every node's client answers health", func() (bool, string) {
		for _, n := range nodes {
			if r, ok := clients.CallWait(n, "health", nil, 2*time.Second); !ok || r.Outcome != "ok" {
				return false, n + " not answering"
			}
		}
		return true, ""
	})
	waitFor("schema setup", func() (bool, string) {
		for _, n := range nodes {
			r, ok := clients.CallWait(n, "setup", nil, 15*time.Second)
			if ok && r.Outcome == "ok" {
				return true, ""
			}
			if ok {
				return false, n + ": " + r.Error
			}
		}
		return false, "no node answered"
	})
	waitFor("every node serves reads", func() (bool, string) {
		for _, n := range nodes {
			r, ok := clients.CallWait(n, "bank_read", nil, 15*time.Second)
			if !ok || r.Outcome != "ok" {
				return false, fmt.Sprintf("%s: %s", n, r.Error)
			}
		}
		return true, ""
	})

	lifecycle.SetupComplete(map[string]any{"nodes": nodes})
	log.Printf("setup complete; waiting for /workload-active")
	for {
		if _, err := os.Stat("/workload-active"); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	active.Store(true)
	assert.Reachable("the workload starts", nil)
	go func() {
		for range time.Tick(30 * time.Second) {
			b, _ := json.Marshal(clients.TakeStats())
			log.Printf("stats (30s): rules=%d ops=%s", ruleCalls.Swap(0), b)
		}
	}()
	log.Printf("workload active")

	if s := os.Getenv("EVENTUALLY_AFTER"); s != "" {
		secs, _ := strconv.Atoi(s)
		go func() {
			time.Sleep(time.Duration(secs) * time.Second)
			runEventually()
		}()
	}

	hegel.Workload(func(tc hegel.TestCase) {
		hegel.RunStateful(tc, &machine{},
			hegel.WithConcurrency(),
			hegel.WithStatefulStepCount(math.MaxInt),
		)
	},
		hegel.WithPhases(hegel.PhaseGenerate),
		hegel.SuppressHealthCheck(hegel.TooSlow),
	)
}

// waitFor retries check until it passes, printing the reason when it changes.
func waitFor(what string, check func() (bool, string)) {
	last := ""
	for {
		ok, why := check()
		if ok {
			log.Printf("ready: %s", what)
			return
		}
		if why != last {
			log.Printf("waiting for %s: %s", what, why)
			last = why
		}
		time.Sleep(500 * time.Millisecond)
	}
}

type machine struct{}

func drawNode(tc hegel.TestCase) string {
	ruleCalls.Add(1)
	return nodes[hegel.Draw(tc, hegel.Integers(0, len(nodes)-1))]
}

func intValue(r Result) (*int64, bool) {
	if len(r.Value) == 0 || string(r.Value) == "null" {
		return nil, true
	}
	var v int64
	if err := json.Unmarshal(r.Value, &v); err != nil {
		return nil, false
	}
	return &v, true
}

func (m *machine) RulePut(tc hegel.TestCase) {
	quiesce.RLock()
	defer quiesce.RUnlock()
	node := drawNode(tc)
	key := hegel.Draw(tc, hegel.Integers(0, kvKeys-1))
	value, w := model.PutSent(key, time.Now())
	st, _ := clients.Call(node, 0, "kv_put", map[string]any{"key": key, "value": value},
		func(r Result, end time.Time) { model.PutComplete(key, w, r, end) })
	if st == NotSent {
		model.PutNotSent(key, w)
	}
}

func (m *machine) RuleGet(tc hegel.TestCase) {
	quiesce.RLock()
	defer quiesce.RUnlock()
	node := drawNode(tc)
	key := hegel.Draw(tc, hegel.Integers(0, kvKeys-1))
	start := time.Now()
	clients.Call(node, 0, "kv_get", map[string]any{"key": key}, func(r Result, end time.Time) {
		if r.Outcome != "ok" {
			return
		}
		v, ok := intValue(r)
		if !ok {
			assert.Unreachable("a node returns a malformed value", map[string]any{"node": node, "value": string(r.Value)})
			return
		}
		model.GetComplete(node, key, v, start, end, false)
	})
}

func (m *machine) RuleIncr(tc hegel.TestCase) {
	quiesce.RLock()
	defer quiesce.RUnlock()
	node := drawNode(tc)
	key := hegel.Draw(tc, hegel.Integers(0, counterKeys-1))
	sent := time.Now()
	model.IncrSent(key, sent)
	st, _ := clients.Call(node, 0, "incr", map[string]any{"key": key}, func(r Result, end time.Time) {
		if r.Outcome == "ok" {
			v, _ := intValue(r)
			assert.Always(v != nil && *v == 1, "an increment updates exactly one row", map[string]any{"node": node, "rows": string(r.Value)})
		}
		model.IncrComplete(key, sent, r, end)
	})
	if st == NotSent {
		model.IncrNotSent(key, sent)
	}
}

func (m *machine) RuleCounterRead(tc hegel.TestCase) {
	quiesce.RLock()
	defer quiesce.RUnlock()
	node := drawNode(tc)
	key := hegel.Draw(tc, hegel.Integers(0, counterKeys-1))
	start := time.Now()
	clients.Call(node, 0, "counter_get", map[string]any{"key": key}, func(r Result, end time.Time) {
		if r.Outcome != "ok" {
			return
		}
		v, ok := intValue(r)
		if !ok || v == nil {
			assert.Unreachable("a node returns a malformed value", map[string]any{"node": node, "value": string(r.Value)})
			return
		}
		model.CounterComplete(node, key, *v, start, end, false)
	})
}

func (m *machine) RuleTransfer(tc hegel.TestCase) {
	quiesce.RLock()
	defer quiesce.RUnlock()
	node := drawNode(tc)
	from := hegel.Draw(tc, hegel.Integers(0, bankAccounts-1))
	to := hegel.Draw(tc, hegel.Integers(0, bankAccounts-2))
	if to >= from {
		to++
	}
	amount := hegel.Draw(tc, hegel.Integers(1, bankInitial))
	clients.Call(node, 0, "transfer", map[string]any{"from": from, "to": to, "amount": amount}, func(r Result, end time.Time) {
		if r.Outcome == "ok" {
			moved := string(r.Value) == "true"
			assert.Sometimes(!moved, "a transfer is refused for insufficient funds", nil)
			assert.Sometimes(moved, "a transfer moves money", nil)
		}
		assert.Sometimes(r.Outcome == "unknown", "a transfer's commit outcome is unknown", map[string]any{"error": r.Error})
	})
}

func (m *machine) RuleBankRead(tc hegel.TestCase) {
	quiesce.RLock()
	defer quiesce.RUnlock()
	node := drawNode(tc)
	method := "bank_read"
	if hegel.Draw(tc, hegel.Booleans()) {
		method = "bank_read_tx"
	}
	clients.Call(node, 0, method, nil, func(r Result, end time.Time) {
		if r.Outcome != "ok" {
			return
		}
		var balances []int64
		if err := json.Unmarshal(r.Value, &balances); err != nil {
			assert.Unreachable("a node returns a malformed value", map[string]any{"node": node, "value": string(r.Value)})
			return
		}
		CheckBank(node, balances, false)
	})
}

// RuleEventually rarely stops faults for good and checks recovery.
func (m *machine) RuleEventually(tc hegel.TestCase) {
	if eventuallyDisabled {
		return
	}
	if !hegel.Draw(tc, hegel.WeightedBooleans(0.00002)) {
		return
	}
	runEventually()
}

func runEventually() {
	eventuallyOnce.Do(eventually)
}

func eventually() {
	quiesce.Lock()
	log.Printf("eventually: stopping faults")
	if sf := os.Getenv("ANTITHESIS_STOP_FAULTS"); sf != "" {
		if out, err := exec.Command(sf, "3600").CombinedOutput(); err != nil {
			log.Printf("eventually: %s: %v: %s", sf, err, out)
		}
	}
	deadline := time.Now().Add(3 * time.Minute)

	// Recovery: every node's client answers a real request.
	serving := map[string]bool{}
	for time.Now().Before(deadline) && len(serving) < len(nodes) {
		for _, n := range nodes {
			if serving[n] {
				continue
			}
			if r, ok := clients.CallWait(n, "bank_read", nil, 10*time.Second); ok && r.Outcome == "ok" {
				serving[n] = true
			}
		}
		if len(serving) < len(nodes) {
			time.Sleep(time.Second)
		}
	}
	log.Printf("eventually: assertions start")
	recovered := len(serving) == len(nodes)
	assert.Always(recovered, "every node serves requests once faults stop", map[string]any{"serving": serving})
	if !recovered {
		log.Printf("eventually: not recovered; ending timeline")
		os.Exit(0)
	}

	// Every client answers what it owes.
	for time.Now().Before(deadline) {
		busy := false
		for _, n := range clients.Outstanding() {
			if n > 0 {
				busy = true
			}
		}
		if !busy {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	out := clients.Outstanding()
	drained := true
	for _, n := range out {
		if n > 0 {
			drained = false
		}
	}
	assert.Always(drained, "every node's client answers its outstanding requests once faults stop", map[string]any{"outstanding": out})

	// Durability: everything acknowledged is still there.
	reader := nodes[0]
	for key := 0; key < kvKeys; key++ {
		start := time.Now()
		r, ok := clients.CallWait(reader, "kv_get", map[string]any{"key": key}, 15*time.Second)
		if ok && r.Outcome == "ok" {
			v, _ := intValue(r)
			model.GetComplete(reader, key, v, start, time.Now(), true)
		}
	}
	for key := 0; key < counterKeys; key++ {
		start := time.Now()
		r, ok := clients.CallWait(reader, "counter_get", map[string]any{"key": key}, 15*time.Second)
		if ok && r.Outcome == "ok" {
			if v, _ := intValue(r); v != nil {
				model.CounterComplete(reader, key, *v, start, time.Now(), true)
			}
		}
	}
	if r, ok := clients.CallWait(reader, "bank_read", nil, 15*time.Second); ok && r.Outcome == "ok" {
		var balances []int64
		if json.Unmarshal(r.Value, &balances) == nil {
			CheckBank(reader, balances, true)
		}
	}

	// Replication: every node catches up with the latest applied entry.
	clients.CallWait(reader, "kv_put", map[string]any{"key": 0, "value": -1}, 15*time.Second)
	var target uint64
	for _, a := range states.Applied() {
		if a > target {
			target = a
		}
	}
	var applied map[string]uint64
	for {
		applied = states.Applied()
		caught := 0
		for _, n := range nodes {
			if applied[n] >= target {
				caught++
			}
		}
		if caught == len(nodes) || time.Now().After(deadline.Add(time.Minute)) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	all := true
	for _, n := range nodes {
		if applied[n] < target {
			all = false
		}
	}
	assert.Always(all, "every node applies the latest entries once faults stop", map[string]any{"target": target, "applied": applied})

	log.Printf("eventually: ending timeline")
	os.Exit(0)
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
