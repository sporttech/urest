package stream

import (
	"testing"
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
	sub := New(SSE, Options{QueueSize: 3, SSEChunkSize: 1})
	if !sub.TrySend([]byte("snapshot")) || !sub.TrySend([]byte("diff")) {
		t.Fatal("snapshot and diff should each take one queue slot")
	}
	sub.Shutdown()
	for _, want := range []string{"snapshot", "diff"} {
		select {
		case got := <-sub.queue:
			if !sub.take(got) || got.shutdown || string(got.data) != want {
				t.Fatalf("got %+v, want %q", got, want)
			}
		default:
			t.Fatalf("missing %q", want)
		}
	}
	select {
	case got := <-sub.queue:
		if !got.shutdown {
			t.Fatal("terminal message did not follow all data")
		}
	default:
		t.Fatal("missing terminal message")
	}
	sub.Close()
}
