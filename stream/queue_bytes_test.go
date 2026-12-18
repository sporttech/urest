package stream

import (
	"bytes"
	"net/http/httptest"
	"testing"
	"time"
)

func TestEncodedQueueLimit(t *testing.T) {
	raw := object("repeated")
	limit := len(DefaultCompression().encode(commonWriters, raw)) - 2
	for _, transport := range []Transport{SSE, WebSocket} {
		sub := New(transport, Options{AcceptGzip: true, MaxQueueBytes: limit})
		var b Broadcaster
		if !b.TryBroadcastImmediate(Broadcast{Common: raw, Recipients: []Recipient{{Subscription: sub}}}) {
			t.Fatal("rejected raw size")
		}
		got := drain(t, sub)
		if len(got) != 1 || got[0].size() != limit || !bytes.Equal(decode(t, got[0].data), raw) {
			t.Fatal("compressed payload mismatch")
		}
		sub = New(transport, Options{AcceptGzip: true, MaxQueueBytes: limit - 1})
		b2 := new(Broadcaster)
		b2.TryBroadcastImmediate(Broadcast{Common: raw, Recipients: []Recipient{{Subscription: sub}}})
		w := httptest.NewRecorder()
		sub.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
		if q, ok := sub.Overflow(); !ok || !q.Snapshot || q.MessageBytes != limit || w.Code != 503 {
			t.Fatalf("overflow %+v, HTTP %d", q, w.Code)
		}
	}
}

func TestEncodedPairBudget(t *testing.T) {
	raw, p := object("common"), object("personal")
	cfg := DefaultCompression()
	size := len(cfg.encode(commonWriters, raw)) + len(cfg.encode(personalWriters, p)) + 3
	for _, extra := range []int{0, 1} {
		s := New(SSE, Options{AcceptGzip: true, AcceptGzipBlocks: true, MaxQueueBytes: size + extra})
		s.TrySend([]byte("x"))
		b := new(Broadcaster)
		if !b.TryBroadcast(Broadcast{raw, []Recipient{{s, p, false}}}) {
			t.Fatal("failed to reserve slot")
		}
		if extra == 0 {
			select {
			case <-s.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("expected overflow")
			}
			q, ok := s.Overflow()
			if !ok || q.MessageBytes != size || q.QueuedBytes != 1 || q.Snapshot {
				t.Fatal(q)
			}
		} else {
			got := drain(t, s)
			if len(got) != 2 || got[1].size() != size {
				t.Fatal("pair not delivered")
			}
		}
	}
}

func TestRawWhenCompressionIneffective(t *testing.T) {
	cfg := Compression{Enabled: true, MinBytes: 1, MinSavingPercent: 10}
	s := New(SSE, Options{AcceptGzip: true, MaxQueueBytes: 2})
	b := Broadcaster{Compression: &cfg}
	b.TryBroadcast(Broadcast{Common: []byte("123"), Recipients: []Recipient{{Subscription: s}}})
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("expected raw overflow")
	}
	if q, ok := s.Overflow(); !ok || q.MessageBytes != 3 {
		t.Fatal(q)
	}
}

func TestPendingByteLimit(t *testing.T) {
	s := New(SSE, Options{MaxPendingBytes: 10, MaxQueueBytes: 2})
	p := &pending{ready: make(chan struct{})}
	if !s.enqueue(queued{message: message{data: make([]byte, 10)}, pending: p}) || s.pendingBytes != 10 || s.bytes != 0 {
		t.Fatal("pending budget")
	}
	if !(task{sub: s, slot: p}).finish(message{data: []byte("x")}) || s.pendingBytes != 0 || s.bytes != 1 {
		t.Fatal("transfer")
	}
	p = &pending{ready: make(chan struct{})}
	if !s.enqueue(queued{message: message{data: make([]byte, 6)}, pending: p}) {
		t.Fatal("pending budget not released")
	}
	if s.enqueue(queued{message: message{data: make([]byte, 5)}, pending: &pending{ready: make(chan struct{})}}) {
		t.Fatal("accepted over budget")
	}
	q, ok := s.Overflow()
	if !ok || !q.PendingLimit || q.PendingBytes != 6 || q.MessageBytes != 5 || q.MaxPendingBytes != 10 || q.QueuedBytes != 1 {
		t.Fatal(q)
	}
	if (task{sub: s, slot: p}).finish(message{data: []byte("y")}) || s.pendingBytes != 0 {
		t.Fatal("closed subscription retained charge")
	}
}

func TestPendingOverflowIsLocal(t *testing.T) {
	raw := object("large")
	small := New(SSE, Options{MaxPendingBytes: len(raw) - 1, AcceptGzip: true})
	other := New(WebSocket, Options{MaxPendingBytes: len(raw), MaxQueueBytes: 512, AcceptGzip: true})
	b := new(Broadcaster)
	if b.TryBroadcastImmediate(Broadcast{Common: raw, Recipients: []Recipient{{Subscription: small}, {Subscription: other}}}) {
		t.Fatal("accepted oversized raw input")
	}
	if q, ok := small.Overflow(); !ok || !q.PendingLimit || !q.Snapshot {
		t.Fatal(q)
	}
	if got := drain(t, other); len(got) != 1 || !bytes.Equal(decode(t, got[0].data), raw) || other.pendingBytes != 0 {
		t.Fatal("second subscriber")
	}
}
