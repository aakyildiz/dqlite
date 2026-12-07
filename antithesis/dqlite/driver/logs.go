package main

// Receives the "dqlite-at ..." lines that the patched libdqlite prints, as
// forwarded by each node's log-forward, and checks the Raft safety properties
// that no single node can see (raft-tla's ElectionSafety, LogMatching /
// StateMachineSafety on applied entries, and durability of term and vote).

import (
	"encoding/json"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
)

type datagram struct {
	Container string `json:"container"`
	Boot      int64  `json:"boot"`
	Seq       uint64 `json:"seq"`
	Line      string `json:"line"`
}

type entryID struct {
	term uint64
	hash string
	by   string
}

type containerState struct {
	boot     int64
	seq      uint64
	raftID   uint64
	leading  uint64 // term it leads in, 0 if not leader
	applied  uint64
	lastSeen time.Time
}

type voteKey struct{ id, term uint64 }

type NodeStates struct {
	active *atomic.Bool

	mu         sync.Mutex
	containers map[string]*containerState
	leaders    map[uint64]uint64  // term -> raft id
	votes      map[voteKey]uint64 // (voter, term) -> candidate
	led        map[voteKey]bool   // (leader, term) -> became leader
	maxTerm    map[uint64]uint64  // raft id -> highest durable term seen
	entries    map[uint64]entryID // applied index -> entry
	maxIndex   uint64
}

func NewNodeStates(active *atomic.Bool) *NodeStates {
	return &NodeStates{
		active:     active,
		containers: map[string]*containerState{},
		leaders:    map[uint64]uint64{},
		votes:      map[voteKey]uint64{},
		led:        map[voteKey]bool{},
		maxTerm:    map[uint64]uint64{},
		entries:    map[uint64]entryID{},
	}
}

// Start binds the socket and starts the receiving and parsing goroutines.
func (ns *NodeStates) Start(path string) {
	_ = os.Remove(path)
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		log.Fatalf("bind %s: %v", path, err)
	}
	_ = os.Chmod(path, 0o777)
	_ = conn.SetReadBuffer(4 << 20)
	ch := make(chan []byte, 1000)
	go func() {
		buf := make([]byte, 64*1024)
		for {
			n, _, err := conn.ReadFromUnix(buf)
			if err != nil {
				log.Printf("log socket: %v", err)
				continue
			}
			b := make([]byte, n)
			copy(b, buf[:n])
			// Blocking: when parsing falls behind, the kernel queue fills
			// and the forwarders wait (log-forward retries on EAGAIN).
			ch <- b
		}
	}()
	go func() {
		for b := range ch {
			var d datagram
			if err := json.Unmarshal(b, &d); err != nil {
				continue
			}
			ns.record(d)
		}
	}()
}

func fields(line string) (string, map[string]string) {
	i := strings.Index(line, "dqlite-at ")
	if i < 0 {
		return "", nil
	}
	parts := strings.Fields(line[i+len("dqlite-at "):])
	if len(parts) == 0 {
		return "", nil
	}
	kv := map[string]string{}
	for _, p := range parts[1:] {
		if k, v, ok := strings.Cut(p, "="); ok {
			kv[k] = v
		}
	}
	return parts[0], kv
}

func u64(kv map[string]string, k string) uint64 {
	v, _ := strconv.ParseUint(kv[k], 10, 64)
	return v
}

func (ns *NodeStates) record(d datagram) {
	kind, kv := fields(d.Line)
	ns.mu.Lock()
	defer ns.mu.Unlock()
	cs := ns.containers[d.Container]
	if cs != nil && cs.boot == d.Boot {
		assert.Always(d.Seq == cs.seq+1, "the driver receives every forwarded log line",
			map[string]any{"container": d.Container, "seq": d.Seq, "last_seq": cs.seq})
	} else {
		cs = &containerState{boot: d.Boot}
		ns.containers[d.Container] = cs
	}
	cs.seq = d.Seq
	cs.lastSeen = time.Now()
	if kind == "" {
		return
	}
	id := u64(kv, "id")
	if id != 0 {
		cs.raftID = id
	}
	details := map[string]any{"container": d.Container, "line": d.Line}

	switch kind {
	case "start":
		assert.Reachable("the driver reads a node's startup state from its logs", nil)
		term, vote := u64(kv, "term"), u64(kv, "vote")
		if max, ok := ns.maxTerm[id]; ok {
			details["highest_term_before"] = max
			assert.Always(term >= max, "a node's term never goes backwards across restarts", details)
		}
		if cand, ok := ns.votes[voteKey{id, term}]; ok {
			details["voted_for_before"] = cand
			assert.Always(vote == cand, "a node remembers its vote across restarts", details)
		}
		cs.leading = 0
		cs.applied = 0
		ns.bumpTerm(id, term)
	case "term":
		assert.Reachable("the driver reads a node's term changes from its logs", nil)
		term := u64(kv, "term")
		if cs.leading != 0 && term > cs.leading {
			cs.leading = 0
		}
		ns.bumpTerm(id, term)
	case "vote":
		assert.Reachable("the driver reads a node's votes from its logs", nil)
		k := voteKey{id, u64(kv, "term")}
		cand := u64(kv, "for")
		prev, ok := ns.votes[k]
		if ok {
			details["previous_vote"] = prev
		} else {
			ns.votes[k] = cand
		}
		assert.Always(!ok || prev == cand, "a node votes for at most one candidate per term", details)
		ns.bumpTerm(id, k.term)
	case "leader":
		assert.Reachable("the driver reads a node's elections from its logs", nil)
		term := u64(kv, "term")
		prev, ok := ns.leaders[term]
		if ok {
			details["previous_leader"] = prev
		} else {
			ns.leaders[term] = id
		}
		assert.Always(!ok || prev == id, "at most one leader is elected per term", details)
		// dqlite#928: a single voter bumps its term when it self-elects, so
		// a node's two leaderships never share a term.
		lk := voteKey{id, term}
		assert.Always(!ns.led[lk], "a node never becomes leader twice in the same term", details)
		ns.led[lk] = true
		cs.leading = term
		ns.bumpTerm(id, term)
		if ns.active.Load() {
			leaders := map[string]uint64{}
			for name, c := range ns.containers {
				if c.leading != 0 {
					leaders[name] = c.leading
				}
			}
			assert.Sometimes(len(leaders) >= 2, "two nodes believe they lead at once", map[string]any{"leaders": leaders})
		}
	case "applied":
		assert.Reachable("the driver reads a node's applied entries from its logs", nil)
		idx := u64(kv, "index")
		e := entryID{term: u64(kv, "term"), hash: kv["hash"], by: d.Container}
		prev, ok := ns.entries[idx]
		if ok {
			details["first_seen"] = map[string]any{"container": prev.by, "term": prev.term, "hash": prev.hash}
		} else {
			ns.entries[idx] = e
		}
		assert.Always(!ok || (prev.term == e.term && prev.hash == e.hash),
			"every node applies the same entry at each log index", details)
		if idx > ns.maxIndex {
			ns.maxIndex = idx
		}
		if idx > cs.applied {
			cs.applied = idx
		}
		ns.pruneEntries()
		if ns.active.Load() {
			var lo, hi uint64
			first := true
			for _, c := range ns.containers {
				if c.applied == 0 {
					continue
				}
				if first || c.applied < lo {
					lo = c.applied
				}
				if c.applied > hi {
					hi = c.applied
				}
				first = false
			}
			assert.SometimesGreaterThan(hi-lo, uint64(150), "a node falls far behind the most advanced node",
				map[string]any{"most_advanced": hi, "least_advanced": lo})
		}
	case "snapshot":
		assert.Reachable("the driver reads a node's snapshot installs from its logs", nil)
		idx := u64(kv, "index")
		if idx > cs.applied {
			cs.applied = idx
		}
	}
}

func (ns *NodeStates) bumpTerm(id, term uint64) {
	if id == 0 {
		return
	}
	if term > ns.maxTerm[id] {
		ns.maxTerm[id] = term
	}
}

func (ns *NodeStates) pruneEntries() {
	const keep = 100_000
	if len(ns.entries) <= 2*keep {
		return
	}
	for idx := range ns.entries {
		if idx+keep < ns.maxIndex {
			delete(ns.entries, idx)
		}
	}
}

// Applied returns each container's latest applied index in this boot.
func (ns *NodeStates) Applied() map[string]uint64 {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	out := map[string]uint64{}
	for name, c := range ns.containers {
		out[name] = c.applied
	}
	return out
}
