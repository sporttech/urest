package stream

import (
	"bufio"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestSSEFramesMixedLineEndings(t *testing.T) {
	s := New(SSE, Options{QueueSize: 1})
	s.TrySend([]byte("one\rtwo\r\nthree\nfour\r"))
	s.Shutdown()
	server := httptest.NewServer(s)
	defer server.Close()
	client := server.Client()
	client.Timeout = 3 * time.Second
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	want := "data: one\ndata: two\ndata: three\ndata: four\ndata: \n\nevent: shutdown\ndata: shutdown\n\n"
	if response.StatusCode != http.StatusOK || string(body) != want {
		t.Fatalf("got status %d and body %q, want status 200 and body %q", response.StatusCode, body, want)
	}
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
	writes   []time.Time
}

func (w *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	w.deadline = deadline
	return nil
}

func (w *deadlineRecorder) Write(data []byte) (int, error) {
	w.writes = append(w.writes, w.deadline)
	if len(w.writes) == 2 {
		// Model a client that stops reading during the second message.
		<-time.After(time.Until(w.deadline))
		return 0, os.ErrDeadlineExceeded
	}
	return w.ResponseRecorder.Write(data)
}

func TestSSEShutdownSharesDeadlineAcrossWrites(t *testing.T) {
	s := New(SSE, Options{QueueSize: 2, WriteTimeout: 250 * time.Millisecond})
	s.TrySend([]byte("snapshot"))
	s.TrySend([]byte("diff"))
	s.Shutdown()
	deadline := s.writeDeadline(s.options.WriteTimeout)
	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if len(w.writes) != 2 || !w.writes[0].Equal(deadline) || !w.writes[1].Equal(deadline) {
		t.Fatalf("write deadlines %v, want two writes with deadline %v", w.writes, deadline)
	}
	if got := w.Body.String(); got != "data: snapshot\n\n" {
		t.Fatalf("got %q, want only the first event", got)
	}
	<-s.Done()
}

func TestSSEHeartbeatAfterIdleOnHTTP2(t *testing.T) {
	s := New(SSE, Options{WriteTimeout: 75 * time.Millisecond, PingInterval: 250 * time.Millisecond})
	s.TrySend([]byte(`{"snapshot":true}`))
	server := httptest.NewUnstartedServer(s)
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	client := server.Client()
	client.Timeout = 3 * time.Second
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.ProtoMajor != 2 || response.StatusCode != http.StatusOK {
		t.Fatalf("unexpected response: %s %s", response.Proto, response.Status)
	}
	reader := bufio.NewReader(response.Body)
	for _, want := range []string{"data: {\"snapshot\":true}\n", "\n", "data: {}\n"} {
		line, err := reader.ReadString('\n')
		if err != nil || line != want {
			t.Fatalf("got %q (%v), want %q", line, err, want)
		}
	}
}
