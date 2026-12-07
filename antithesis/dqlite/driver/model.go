package main

// What the cluster should contain, and the checks on each response.
//
// dqlite promises linearizable reads and writes (every statement runs on the
// leader, and reads go through a Raft barrier), and SQLite transactions on top.

import (
	"sort"
	"sync"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
)

const (
	kvKeys       = 8
	counterKeys  = 3
	bankAccounts = 5
	bankInitial  = 100
	bankTotal    = bankAccounts * bankInitial

	// A read that has waited longer than this no longer pins the history;
	// when its answer arrives, the checks that need pruned history skip it.
	abandon = 30 * time.Second
	// How long after its outcome arrived a write with an unknown outcome may
	// still be appended to the log (say, a request delayed in the network).
	ambiguityWindow = 60 * time.Second
)

// ---------- Registers ----------

type write struct {
	value   int64
	sent    time.Time
	acked   time.Time // zero unless acknowledged
	settled time.Time // when the outcome (ok or unknown) arrived; zero while pending
	unknown bool
}

type keyHistory struct {
	writes      []*write
	firstAck    time.Time // earliest acknowledgement ever, never pruned
	prunedUntil time.Time // reads that started before this skip the check
}

// overwrittenBefore: w was acknowledged, and some write sent after w's
// acknowledgement was itself acknowledged before t.
func (h *keyHistory) overwrittenBefore(w *write, t time.Time) bool {
	if w.acked.IsZero() {
		return false
	}
	for _, o := range h.writes {
		if o != w && !o.acked.IsZero() && o.sent.After(w.acked) && o.acked.Before(t) {
			return true
		}
	}
	return false
}

// supersededUnknown: w's outcome is unknown, and a write sent after any time w
// could still be appended was acknowledged before t. An unknown write can stay
// the current value indefinitely (it may be committed long after it was
// sent, e.g. by a later leader), so only such an overwrite retires it: by
// Raft's log matching, w can't be committed after that later write.
func (h *keyHistory) supersededUnknown(w *write, t time.Time) bool {
	limit := w.settled.Add(ambiguityWindow)
	for _, o := range h.writes {
		if o != w && !o.acked.IsZero() && o.sent.After(limit) && o.acked.Before(t) {
			return true
		}
	}
	return false
}

func (h *keyHistory) find(v int64) *write {
	for _, w := range h.writes {
		if w.value == v {
			return w
		}
	}
	return nil
}

// mayReturn: may a read that ran from start to end return got (nil: no row)?
func (h *keyHistory) mayReturn(got *int64, start, end time.Time) bool {
	if got == nil {
		return h.firstAck.IsZero() || !h.firstAck.Before(start)
	}
	w := h.find(*got)
	if w == nil {
		return false
	}
	if w.unknown && h.supersededUnknown(w, start) {
		return false
	}
	return w.sent.Before(end) && !h.overwrittenBefore(w, start)
}

// ts renders a time for assertion details, null when unset.
func ts(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UnixNano()
}

func (h *keyHistory) prune(now time.Time) {
	cutoff := now.Add(-abandon)
	if cutoff.After(h.prunedUntil) {
		h.prunedUntil = cutoff
	}
	kept := h.writes[:0]
	for _, w := range h.writes {
		drop := false
		switch {
		case !w.acked.IsZero():
			drop = h.overwrittenBefore(w, cutoff)
		case w.unknown:
			drop = h.supersededUnknown(w, cutoff)
		}
		if !drop {
			kept = append(kept, w)
		}
	}
	for i := len(kept); i < len(h.writes); i++ {
		h.writes[i] = nil
	}
	h.writes = kept
}

// ---------- Counters ----------

// counter tracks increments as timestamps, folding old ones into base counts.
type counter struct {
	baseSent, baseAcked, baseFailed int64
	sent, acked, failed             []time.Time // ascending
	prunedUntil                     time.Time
}

func countBefore(ts []time.Time, t time.Time) int64 {
	return int64(sort.Search(len(ts), func(i int) bool { return !ts[i].Before(t) }))
}

func (c *counter) prune(now time.Time) {
	cutoff := now.Add(-abandon)
	if cutoff.After(c.prunedUntil) {
		c.prunedUntil = cutoff
	}
	fold := func(ts []time.Time, base *int64) []time.Time {
		n := int(countBefore(ts, cutoff))
		*base += int64(n)
		return append(ts[:0:0], ts[n:]...)
	}
	c.sent = fold(c.sent, &c.baseSent)
	c.acked = fold(c.acked, &c.baseAcked)
	c.failed = fold(c.failed, &c.baseFailed)
}

func insertSorted(ts []time.Time, t time.Time) []time.Time {
	i := sort.Search(len(ts), func(i int) bool { return ts[i].After(t) })
	ts = append(ts, time.Time{})
	copy(ts[i+1:], ts[i:])
	ts[i] = t
	return ts
}

// ---------- Model ----------

type Model struct {
	mu        sync.Mutex
	nextValue int64
	kv        [kvKeys]*keyHistory
	counters  [counterKeys]*counter
	// Transfers with an unknown outcome: they may or may not have moved
	// money, which never changes the total.
}

func NewModel() *Model {
	m := &Model{}
	for i := range m.kv {
		m.kv[i] = &keyHistory{}
	}
	for i := range m.counters {
		m.counters[i] = &counter{}
	}
	return m
}

// PutSent records a put as sent, and returns its unique value.
func (m *Model) PutSent(key int, now time.Time) (int64, *write) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextValue++
	w := &write{value: m.nextValue, sent: now}
	m.kv[key].writes = append(m.kv[key].writes, w)
	return w.value, w
}

func (m *Model) PutNotSent(key int, w *write) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.kv[key]
	for i, o := range h.writes {
		if o == w {
			h.writes = append(h.writes[:i], h.writes[i+1:]...)
			return
		}
	}
}

func (m *Model) PutComplete(key int, w *write, r Result, end time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.kv[key]
	switch r.Outcome {
	case "ok":
		w.acked = end
		w.settled = end
		if h.firstAck.IsZero() || end.Before(h.firstAck) {
			h.firstAck = end
		}
	case "failed":
		// Nothing was sent to the cluster.
		for i, o := range h.writes {
			if o == w {
				h.writes = append(h.writes[:i], h.writes[i+1:]...)
				break
			}
		}
	default:
		w.unknown = true
		w.settled = end
	}
	assert.Sometimes(r.Outcome == "unknown", "a write's outcome is unknown", map[string]any{"key": key, "error": r.Error})
	h.prune(end)
}

// GetComplete checks a read of key that ran from start to end.
func (m *Model) GetComplete(node string, key int, got *int64, start, end time.Time, final bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.kv[key]
	if start.Before(h.prunedUntil) {
		return
	}
	ok := h.mayReturn(got, start, end)
	details := map[string]any{"node": node, "key": key, "start": start.UnixNano(), "end": end.UnixNano()}
	if got != nil {
		details["got"] = *got
		if w := h.find(*got); w != nil {
			details["write"] = map[string]any{"sent": w.sent.UnixNano(), "acked": ts(w.acked), "unknown": w.unknown}
			assert.Sometimes(w.unknown || w.acked.IsZero() || w.acked.After(start),
				"a read returns a write that was not yet acknowledged when the read started", details)
		}
	} else {
		details["got"] = nil
	}
	if !ok {
		hist := []map[string]any{}
		for _, w := range h.writes {
			hist = append(hist, map[string]any{"value": w.value, "sent": w.sent.UnixNano(), "acked": ts(w.acked), "unknown": w.unknown})
		}
		details["history"] = hist
	}
	if final {
		assert.Always(ok, "acknowledged writes survive once faults stop", details)
	} else {
		assert.Always(ok, "a read returns the latest acknowledged write or one that overlapped it", details)
	}
	overlapping := false
	for _, w := range h.writes {
		if w.sent.Before(end) && (w.settled.IsZero() || w.settled.After(start)) {
			overlapping = true
			break
		}
	}
	assert.Sometimes(overlapping, "a read overlaps a write to the same key", map[string]any{"key": key})
}

func (m *Model) IncrSent(key int, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counters[key]
	c.sent = insertSorted(c.sent, now)
}

func (m *Model) IncrNotSent(key int, sent time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counters[key]
	c.failed = insertSorted(c.failed, sent)
}

func (m *Model) IncrComplete(key int, sent time.Time, r Result, end time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counters[key]
	switch r.Outcome {
	case "ok":
		c.acked = insertSorted(c.acked, end)
	case "failed":
		c.failed = insertSorted(c.failed, sent)
	}
	c.prune(end)
}

// CounterComplete checks a read of counter key that ran from start to end.
func (m *Model) CounterComplete(node string, key int, got int64, start, end time.Time, final bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counters[key]
	if start.Before(c.prunedUntil) {
		return
	}
	lower := c.baseAcked + countBefore(c.acked, start)
	upper := c.baseSent + countBefore(c.sent, end) - c.baseFailed - countBefore(c.failed, end)
	details := map[string]any{"node": node, "key": key, "got": got, "acked_before_start": lower, "sent_before_end": upper}
	if final {
		assert.Always(got >= lower, "acknowledged increments survive once faults stop", details)
	} else {
		assert.Always(got >= lower, "a counter read reflects every increment acknowledged before it started", details)
	}
	assert.Always(got <= upper, "an increment is applied at most once", details)
	ackedByEnd := c.baseAcked + countBefore(c.acked, end)
	assert.Sometimes(got > ackedByEnd, "a counter read reflects an increment whose outcome was not yet known", details)
}

// CheckBank checks one read of every balance.
func CheckBank(node string, balances []int64, final bool) {
	var sum int64
	min := int64(0)
	for i, b := range balances {
		sum += b
		if i == 0 || b < min {
			min = b
		}
	}
	details := map[string]any{"node": node, "balances": balances, "sum": sum}
	if final {
		assert.Always(len(balances) == bankAccounts && sum == bankTotal, "account balances sum to the initial total once faults stop", details)
	} else {
		assert.Always(len(balances) == bankAccounts && sum == bankTotal, "account balances always sum to the initial total", details)
	}
	assert.Always(min >= 0, "no account balance is ever negative", details)
	assert.SometimesLessThanOrEqualTo(min, int64(5), "an account is nearly drained", details)
}
