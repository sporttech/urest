package stream

import (
	"math"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Give each 500 KiB of payload the base write timeout, with a one-timeout minimum.
const webSocketWriteBudgetBytes = 500 * 1024

func webSocketWriteTimeout(size int, base time.Duration) time.Duration {
	if size <= webSocketWriteBudgetBytes {
		return base
	}
	scaled := float64(base) * float64(size) / webSocketWriteBudgetBytes
	if scaled >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(scaled)
}

func (s *Subscription) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	baseTimeout := s.options.WriteTimeout
	handshakeTimeout := time.Until(s.writeDeadline(baseTimeout))
	if handshakeTimeout <= 0 {
		http.Error(w, "Subscription shutdown timed out", http.StatusServiceUnavailable)
		return
	}
	upgrader := websocket.Upgrader{
		HandshakeTimeout: handshakeTimeout,
		CheckOrigin:      s.options.CheckOrigin,
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	go func() {
		// Closing the socket interrupts a write whose deadline predates Shutdown.
		defer conn.Close()
		select {
		case <-s.done:
			return
		case <-s.shutdownStarted:
		}
		select {
		case <-s.done:
		case <-time.After(time.Until(s.writeDeadline(baseTimeout))):
		}
	}()
	conn.SetReadLimit(64 << 10)
	conn.SetReadDeadline(time.Now().Add(s.options.IdleTimeout))

	var readDeadlineMu sync.Mutex
	var writingUntil time.Time
	refreshReadDeadline := func() error {
		start := time.Now()
		if writingUntil.After(start) {
			start = writingUntil
		}
		return conn.NetConn().SetReadDeadline(start.Add(s.options.IdleTimeout))
	}
	setWritingUntil := func(deadline time.Time) error {
		readDeadlineMu.Lock()
		defer readDeadlineMu.Unlock()
		writingUntil = deadline
		return refreshReadDeadline()
	}
	conn.SetPongHandler(func(string) error {
		readDeadlineMu.Lock()
		defer readDeadlineMu.Unlock()
		return refreshReadDeadline()
	})
	go func() {
		defer s.Close()
		for {
			if _, _, err := conn.NextReader(); err != nil {
				return
			}
		}
	}()
	write := func(kind int, m message) error {
		timeout := webSocketWriteTimeout(m.size(), baseTimeout)
		deadline := s.writeDeadline(timeout)
		if time.Until(deadline) <= 0 {
			return os.ErrDeadlineExceeded
		}
		if timeout > baseTimeout {
			// The send loop cannot ping while it is writing a large message.
			if err := setWritingUntil(deadline); err != nil {
				return err
			}
			defer setWritingUntil(time.Time{})
		}
		if err := conn.SetWriteDeadline(deadline); err != nil {
			return err
		}
		if len(m.personal) == 0 {
			return conn.WriteMessage(kind, m.data)
		}
		writer, err := conn.NextWriter(kind)
		if err != nil {
			return err
		}
		for _, part := range m.parts() {
			if _, err := writer.Write(part); err != nil {
				return err
			}
		}
		return writer.Close()
	}
	s.sendLoop(r, func(m message) error {
		if m.shutdown {
			if err := write(websocket.TextMessage, message{data: []byte(`{"event":"shutdown"}`)}); err != nil {
				return err
			}
			if err := write(websocket.CloseMessage, message{data: websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")}); err != nil {
				return err
			}
			// The reader signals done when the peer replies with a Close frame.
			select {
			case <-s.done:
			case <-r.Context().Done():
			case <-time.After(time.Until(s.writeDeadline(baseTimeout))):
			}
			return nil
		}
		return write(websocket.TextMessage, m)
	}, func() error { return write(websocket.PingMessage, message{}) })
}
