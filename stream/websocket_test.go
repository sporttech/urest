package stream

import (
	"context"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func dialWithSmallWriteBuffer(t *testing.T, s *Subscription) *websocket.Conn {
	t.Helper()
	socketConfigured := make(chan error, 1)
	server := httptest.NewUnstartedServer(s)
	server.Config.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		socketConfigured <- conn.(*net.TCPConn).SetWriteBuffer(4096)
		return ctx
	}
	server.Start()
	t.Cleanup(server.Close)

	dialer := websocket.Dialer{HandshakeTimeout: 3 * time.Second}
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := <-socketConfigured; err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestWebSocketWriteTimeoutScalesWithPayload(t *testing.T) {
	for _, tt := range []struct {
		size int
		want time.Duration
	}{
		{0, 2 * time.Second},
		{250 * 1024, 2 * time.Second},
		{500 * 1024, 2 * time.Second},
		{750 * 1024, 3 * time.Second},
		{1000 * 1024, 4 * time.Second},
	} {
		if got := webSocketWriteTimeout(tt.size, 2*time.Second); got != tt.want {
			t.Errorf("timeout for %d bytes = %s, want %s", tt.size, got, tt.want)
		}
	}
}

func TestWebSocketLargeWriteContinuesPastBaseTimeout(t *testing.T) {
	const payloadSize = 4 << 20
	s := New(WebSocket, Options{WriteTimeout: 250 * time.Millisecond, IdleTimeout: 250 * time.Millisecond})
	conn := dialWithSmallWriteBuffer(t, s)
	if !s.TrySend(make([]byte, payloadSize)) {
		t.Fatal("large message was not queued")
	}
	kind, reader, err := conn.NextReader()
	if err != nil || kind != websocket.TextMessage {
		t.Fatalf("got message type %d and error %v, want the beginning of a text message", kind, err)
	}
	// With the small socket buffer the full message cannot be written while the client waits.
	time.Sleep(400 * time.Millisecond)
	if n, err := io.Copy(io.Discard, reader); n != payloadSize || err != nil {
		t.Fatalf("read %d bytes with error %v, want the complete message", n, err)
	}
}

func TestWebSocketShutdownWithBlockedWrite(t *testing.T) {
	const payloadSize = 8 << 20
	s := New(WebSocket, Options{WriteTimeout: 250 * time.Millisecond})
	conn := dialWithSmallWriteBuffer(t, s)
	if !s.TrySend(make([]byte, payloadSize)) {
		t.Fatal("large message was not queued")
	}
	kind, reader, err := conn.NextReader()
	if err != nil || kind != websocket.TextMessage {
		t.Fatalf("got message type %d and error %v, want the beginning of a text message", kind, err)
	}
	s.Shutdown()

	// The message's own timeout exceeds four seconds. Shutdown must interrupt it earlier.
	select {
	case <-s.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("subscription stayed open with a blocked write")
	}
	if n, err := io.Copy(io.Discard, reader); n == 0 || n >= payloadSize || err == nil {
		t.Fatalf("read %d bytes with error %v, want a partial message", n, err)
	}
}

func TestWebSocketShutdownSendsNormalClose(t *testing.T) {
	s := New(WebSocket, Options{QueueSize: 1})
	s.TrySend([]byte("snapshot"))
	s.Shutdown()
	server := httptest.NewServer(s)
	defer server.Close()

	dialer := websocket.Dialer{HandshakeTimeout: 3 * time.Second}
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"snapshot", `{"event":"shutdown"}`} {
		kind, data, err := conn.ReadMessage()
		if err != nil || kind != websocket.TextMessage || string(data) != want {
			t.Fatalf("got message type %d, data %q, error %v, want text message %q", kind, data, err, want)
		}
	}
	_, _, err = conn.ReadMessage()
	if !websocket.IsCloseError(err, websocket.CloseNormalClosure) {
		t.Fatalf("got %v, want normal WebSocket closure", err)
	}
	select {
	case <-s.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("subscription stayed open after the client acknowledged closure")
	}
}
