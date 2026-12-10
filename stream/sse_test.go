package stream

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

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
