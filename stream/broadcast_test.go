package stream

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/rand"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func decode(t *testing.T, data []byte) []byte {
	t.Helper()
	var encoded string
	if len(data) > 0 && data[0] == '"' {
		if err := json.Unmarshal(data, &encoded); err != nil {
			t.Fatal(err)
		}
	} else {
		encoded = string(data)
	}
	payload, ok := strings.CutPrefix(encoded, "BASE64/GZIP:")
	if !ok {
		t.Fatalf("expected gzip, got %.30q", data)
	}
	z, err := gzip.NewReader(base64.NewDecoder(base64.StdEncoding, strings.NewReader(payload)))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	plain, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	return plain
}

func object(c string) []byte {
	return []byte(`{"field":"` + strings.Repeat(c, 8000) + `"}`)
}

func drain(t *testing.T, s *Subscription) []message {
	t.Helper()
	s.Shutdown()
	defer s.Close()
	var got []message
	terminal := false
	s.sendLoop(httptest.NewRequest("GET", "/", nil), func(m message) error {
		if m.shutdown {
			terminal = true
		} else {
			got = append(got, m)
		}
		return nil
	}, func() error { return nil })
	if !terminal || s.bytes != 0 {
		t.Fatal("did not drain")
	}
	return got
}

func TestMixedBroadcast(t *testing.T) {
	var b Broadcaster
	raw := New(SSE, Options{})
	legacy := New(SSE, Options{AcceptGzip: true})
	modern := New(SSE, Options{AcceptGzip: true, AcceptGzipBlocks: true})
	common, personal := object("общий"), object("personal")
	if !b.TryBroadcast(Broadcast{common, []Recipient{{raw, personal, false}, {legacy, personal, false}, {modern, personal, false}, {modern, nil, true}, {modern, nil, false}, {modern, personal, true}}}) {
		t.Fatal("broadcast rejected")
	}
	modern.TrySend([]byte("control"))
	// Use a fresh budget: the first group may occupy all workers.
	new(Broadcaster).TryBroadcast(Broadcast{Recipients: []Recipient{{modern, personal, false}}})
	r, l, m := drain(t, raw), drain(t, legacy), drain(t, modern)
	if len(r) != 1 || len(l) != 1 || len(m) != 5 {
		t.Fatalf("lengths %d %d %d", len(r), len(l), len(m))
	}
	if !bytes.Equal(r[0].data, common) || !bytes.Equal(r[0].personal, personal) || !bytes.Equal(l[0].personal, personal) {
		t.Fatal("legacy representation")
	}
	if &l[0].data[0] != &m[0].data[0] || &m[0].data[1] != &m[1].data[0] {
		t.Fatal("common buffer not shared")
	}
	if !bytes.Equal(decode(t, m[0].data), common) ||
		!bytes.Equal(decode(t, m[0].personal), personal) ||
		!bytes.Equal(decode(t, m[1].data), common) ||
		!bytes.Equal(decode(t, m[2].data), personal) ||
		string(m[3].data) != "control" ||
		!bytes.Equal(decode(t, m[4].data), personal) {
		t.Fatal("content or order")
	}
}

func TestOverload(t *testing.T) {
	var b Broadcaster
	b.workers.Store(maxWorkers)
	small := New(SSE, Options{MaxQueueBytes: 16, AcceptGzip: true})
	healthy := New(SSE, Options{AcceptGzip: true})
	data := object("raw")
	if b.TryBroadcast(Broadcast{data, []Recipient{{small, nil, false}, {healthy, nil, false}}}) {
		t.Fatal("accepted oversized message")
	}
	select {
	case <-small.Done():
	default:
		t.Fatal("slow subscriber still active")
	}
	got := drain(t, healthy)
	if len(got) != 1 || !bytes.Equal(got[0].data, data) {
		t.Fatal("raw fallback missing")
	}
}

func TestPendingHeadOrder(t *testing.T) {
	s := New(SSE, Options{PingInterval: time.Millisecond})
	head := &pending{ready: make(chan struct{})}
	s.enqueue(queued{pending: head})
	s.TrySend([]byte("next"))
	s.Shutdown()
	var got []string
	s.sendLoop(httptest.NewRequest("GET", "/", nil), func(m message) error {
		if m.shutdown {
			got = append(got, "shutdown")
		} else {
			got = append(got, string(m.data))
		}
		return nil
	}, func() error {
		select {
		case <-head.ready:
		default:
			(task{sub: s, slot: head}).finish(message{data: []byte("first")})
		}
		return nil
	})
	if strings.Join(got, ",") != "first,next,shutdown" {
		t.Fatalf("order %v", got)
	}
}

func TestPendingCancellation(t *testing.T) {
	for _, mode := range []string{"close", "shutdown", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			s := New(SSE, Options{WriteTimeout: 20 * time.Millisecond, PingInterval: time.Millisecond})
			s.enqueue(queued{pending: &pending{ready: make(chan struct{})}})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			pinged := make(chan struct{}, 1)
			go func() {
				defer close(done)
				s.sendLoop(httptest.NewRequestWithContext(ctx, "GET", "/", nil), func(m message) error { t.Error("unexpected delivery"); return nil }, func() error {
					select {
					case pinged <- struct{}{}:
					default:
					}
					return nil
				})
			}()
			select {
			case <-pinged:
			case <-time.After(time.Second):
				t.Fatal("no keepalive")
			}
			switch mode {
			case "close":
				s.Close()
			case "shutdown":
				s.Shutdown()
			case "cancel":
				cancel()
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("writer stuck")
			}
		})
	}
}

type recorder struct{ *httptest.ResponseRecorder }

func (recorder) SetWriteDeadline(time.Time) error { return nil }

func TestBroadcastTransport(t *testing.T) {
	var b Broadcaster
	common, personal := object("a"), object("b")
	for _, size := range []int{-1, 0, 1, 13, 70} {
		transport := SSE
		if size < 0 {
			transport = WebSocket
		}
		s := New(transport, Options{AcceptGzip: true, AcceptGzipBlocks: true, SSEChunkSize: size})
		b.TryBroadcast(Broadcast{common, []Recipient{{s, personal, false}}})
		var payload []byte
		if transport == WebSocket {
			ws := dialWithSmallWriteBuffer(t, s)
			kind, msg, err := ws.ReadMessage()
			if kind != websocket.TextMessage || err != nil {
				t.Fatalf("kind %d: %v", kind, err)
			}
			payload = msg
			ws.Close()
		} else {
			s.Shutdown()
			w := recorder{httptest.NewRecorder()}
			s.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
			var count, total int
			for _, line := range strings.Split(w.Body.String(), "\n") {
				data, ok := strings.CutPrefix(line, "data: ")
				if !ok || data == "shutdown" {
					continue
				}
				if size == 0 {
					payload = []byte(data)
					count++
					total = 1
					continue
				}
				var c chunk
				if err := json.Unmarshal([]byte(data), &c); err != nil {
					t.Fatal(err)
				}
				if c.Index != count {
					t.Fatal("chunk order")
				}
				part, err := base64.StdEncoding.DecodeString(c.Payload)
				if err != nil {
					t.Fatal(err)
				}
				payload = append(payload, part...)
				count++
				total = c.Total
			}
			if count != total {
				t.Fatalf("got %d of %d chunks", count, total)
			}
		}
		var parts []json.RawMessage
		if err := json.Unmarshal(payload, &parts); err != nil || len(parts) != 2 {
			t.Fatalf("size %d: %v", size, err)
		}
		if !bytes.Equal(decode(t, parts[0]), common) ||
			!bytes.Equal(decode(t, parts[1]), personal) {
			t.Fatal("mismatched payload")
		}
	}
}

func TestBroadcastIncompressible(t *testing.T) {
	// Random base64 data is already close to the limit attainable after gzip
	// and base64. Even a literal prefix must survive a rejected compression.
	data := make([]byte, 8192)
	rand.New(rand.NewSource(42)).Read(data)
	input := []byte(`"BASE64/GZIP:` + base64.StdEncoding.EncodeToString(data) + `"`)
	s := New(SSE, Options{AcceptGzip: true})
	new(Broadcaster).TryBroadcast(Broadcast{input, []Recipient{{s, nil, false}}})
	got := drain(t, s)
	if len(got) != 1 || !bytes.Equal(got[0].data, input) {
		t.Fatal("raw JSON changed")
	}
}

func TestBroadcastFIFO(t *testing.T) {
	var b Broadcaster
	s := New(SSE, Options{QueueSize: 200, AcceptGzip: true})
	for i := range 100 {
		data := object(strconv.Itoa(i))
		if !b.TryBroadcast(Broadcast{data, []Recipient{{s, nil, false}}}) || !s.TrySend([]byte("control")) {
			t.Fatal("unexpected rejection")
		}
	}
	got := drain(t, s)
	if len(got) != 200 {
		t.Fatalf("got %d messages", len(got))
	}
	for i := range 100 {
		payload := got[2*i].data
		if bytes.HasPrefix(payload, []byte("BASE64/GZIP:")) {
			payload = decode(t, payload)
		}
		if !bytes.Equal(payload, object(strconv.Itoa(i))) || string(got[2*i+1].data) != "control" {
			t.Fatalf("order at %d", i)
		}
	}
}

func TestCompressionThresholds(t *testing.T) {
	common, personal := object("c"), object("personal")
	for _, tc := range []struct {
		name             string
		cfg              Compression
		common, personal bool
	}{
		{"disabled", Compression{false, 1, 0}, false, false},
		{"small only skipped", Compression{true, len(common) + 1, 10}, false, true},
		{"exact minimum", Compression{true, len(common), 10}, true, true},
		{"all skipped", Compression{true, len(personal) + 1, 0}, false, false},
		{"minimum savings", Compression{true, 1, 100}, false, false},
		{"zero savings", Compression{true, 1, 0}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := Broadcaster{Compression: &tc.cfg}
			s := New(SSE, Options{AcceptGzip: true, AcceptGzipBlocks: true})
			if !b.TryBroadcast(Broadcast{common, []Recipient{{s, personal, false}, {s, personal, true}, {s, nil, false}}}) {
				t.Fatal("rejected")
			}
			got := drain(t, s)
			if len(got) != 3 {
				t.Fatal(len(got))
			}
			check := func(data, original []byte, compressed bool) {
				t.Helper()
				if compressed {
					data = decode(t, data)
				}
				if !bytes.Equal(data, original) {
					t.Fatal("wrong representation")
				}
			}
			check(got[0].data, common, tc.common)
			check(got[0].personal, personal, tc.personal)
			check(got[1].data, personal, tc.personal)
			check(got[2].data, common, tc.common)
		})
	}
}
