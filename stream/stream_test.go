package stream

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

func TestSubscriptionClosesOnOverflow(t *testing.T) {
	for _, transport := range []Transport{SSE, WebSocket} {
		for _, options := range []Options{
			{QueueSize: 1, MaxQueueBytes: 16},
			{QueueSize: 4, MaxQueueBytes: 3},
		} {
			sub := New(transport, options)
			if !sub.TrySend([]byte("one")) {
				t.Fatal("snapshot should fit")
			}
			if sub.TrySend([]byte("two")) {
				t.Fatal("message beyond the queue limit was accepted")
			}
			select {
			case <-sub.Done():
			default:
				t.Fatal("overflow did not close the subscription")
			}
			if sub.TrySend(nil) {
				t.Fatal("message was accepted after overflow")
			}
			sub.Close()
		}
	}
}

func TestSubscriptionPreservesMessageOrder(t *testing.T) {
	sub := New(SSE, Options{QueueSize: 2, MaxQueueBytes: len("snapshotdiff"), SSEChunkSize: 1})
	if !sub.TrySend([]byte("snapshot")) || !sub.TrySend([]byte("diff")) {
		t.Fatal("snapshot and diff should each take one queue slot")
	}
	sub.Shutdown()
	deadline := sub.writeDeadline(sub.options.WriteTimeout)
	sub.Shutdown()
	if !sub.writeDeadline(sub.options.WriteTimeout).Equal(deadline) {
		t.Fatal("repeated Shutdown extended the deadline")
	}
	if sub.TrySend([]byte("late update")) {
		t.Fatal("message was accepted after Shutdown")
	}
	defer sub.Close()
	var got []string
	sub.sendLoop(httptest.NewRequest(http.MethodGet, "/", nil), func(m message) error {
		if m.shutdown {
			got = append(got, "shutdown")
		} else {
			got = append(got, string(m.data))
		}
		return nil
	}, func() error { return nil })
	if want := []string{"snapshot", "diff", "shutdown"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestSubscriptionExpiredBeforeServing(t *testing.T) {
	sub := New(SSE, Options{WriteTimeout: time.Nanosecond})
	sub.TrySend([]byte("snapshot"))
	sub.Shutdown()
	response := httptest.NewRecorder()
	sub.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("got status %d, want 503", response.Code)
	}
}
