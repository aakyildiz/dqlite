package main

import (
	"testing"
	"time"
)

func TestUnknownWriteStaysUntilSuperseded(t *testing.T) {
	t0 := time.Unix(1000, 0)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	h := &keyHistory{}
	a := &write{value: 1, sent: at(0), acked: at(1), settled: at(1)}
	u := &write{value: 2, sent: at(2), settled: at(3), unknown: true}
	h.writes = []*write{a, u}
	h.firstAck = a.acked

	// Long after it settled, with no later write, u may still be current.
	h.prune(at(500))
	got := int64(2)
	if !h.mayReturn(&got, at(500), at(501)) {
		t.Fatal("pruned an unknown write that is still the latest possible value")
	}

	// An acked write sent within the ambiguity window doesn't retire u...
	b := &write{value: 3, sent: at(10), acked: at(11), settled: at(11)}
	h.writes = append(h.writes, b)
	h.prune(at(600))
	if h.find(2) == nil {
		t.Fatal("unknown write retired by a write that it may have followed")
	}
	// ...one sent after it, once acknowledged, does.
	c := &write{value: 4, sent: at(100), acked: at(101), settled: at(101)}
	h.writes = append(h.writes, c)
	if h.mayReturn(&got, at(200), at(201)) {
		t.Fatal("unknown write returned after a later acknowledged overwrite")
	}
	h.prune(at(700))
	if h.find(2) != nil {
		t.Fatal("superseded unknown write kept")
	}
}
