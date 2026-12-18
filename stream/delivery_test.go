package stream

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type flushCounter struct {
	*httptest.ResponseRecorder
	count int
}

func (w *flushCounter) SetWriteDeadline(time.Time) error { return nil }
func (w *flushCounter) Flush()                           { w.count++; w.ResponseRecorder.Flush() }
func TestDeliveryBatch(t *testing.T) {
	for _, tc := range []struct{ cap, flushes int }{{0, 6}, {19, 6}, {20, 5}, {1400, 5}} {
		b := new(Broadcaster)
		if err := b.SetDelivery(Delivery{SSEBatchBytes: tc.cap}); err != nil {
			t.Fatal(err)
		}
		s := New(SSE, Options{})
		group := Broadcast{Common: []byte("{}"), Recipients: []Recipient{{Subscription: s}}}
		b.TryBroadcastImmediate(group)
		b.TryBroadcast(group)
		b.TryBroadcast(group)
		s.TrySend([]byte("control"))
		b.TryBroadcast(group)
		s.Shutdown()
		w := &flushCounter{ResponseRecorder: httptest.NewRecorder()}
		s.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
		if w.count != tc.flushes || w.Body.String() != strings.Repeat("data: {}\n\n", 3)+"data: control\n\ndata: {}\n\nevent: shutdown\ndata: shutdown\n\n" || s.bytes != 0 {
			t.Fatal(tc, w.count, w.Body.String(), s.bytes)
		}
	}
}
func TestDeliveryPending(t *testing.T) {
	s := New(SSE, Options{})
	d := &Delivery{SSEBatchBytes: 1400, SSEWaitMS: 100}
	p := &pending{ready: make(chan struct{})}
	s.enqueue(queued{pending: p, delivery: d, message: message{data: []byte("x")}})
	m, next := s.gather(httptest.NewRequest("GET", "/", nil), message{data: []byte("first")}, queued{delivery: d, created: time.Now()})
	if next == nil || next.pending != p || string(m.data) != "first" || s.bytes != 0 {
		t.Fatal("lost pending head")
	}
}
func TestDeliveryPace(t *testing.T) {
	b := new(Broadcaster)
	d := Delivery{PaceMS: 20}
	if b.SetDelivery(d) != nil || b.SetDelivery(Delivery{PaceMS: 51}) == nil || b.Delivery() != d {
		t.Fatal("bad settings")
	}
	a, c := New(SSE, Options{}), New(SSE, Options{})
	g := Broadcast{Common: []byte("{}"), Recipients: []Recipient{{Subscription: a}, {Subscription: c}}}
	b.TryBroadcast(g)
	if (<-a.queue).at.Sub((<-c.queue).at) != 20*time.Millisecond {
		t.Fatal("missing spacing")
	}
	b.TryBroadcast(g)
	if (<-c.queue).at.Sub((<-a.queue).at) != 20*time.Millisecond {
		t.Fatal("missing rotation")
	}
}
