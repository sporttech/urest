package stream

import (
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

func (s *Subscription) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{
		HandshakeTimeout: s.options.WriteTimeout,
		CheckOrigin:      s.options.CheckOrigin,
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(64 << 10)
	conn.SetReadDeadline(time.Now().Add(s.options.IdleTimeout))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(s.options.IdleTimeout))
	})
	go func() {
		defer s.Close()
		for {
			if _, _, err := conn.NextReader(); err != nil {
				return
			}
		}
	}()
	write := func(kind int, data []byte) error {
		if err := conn.SetWriteDeadline(time.Now().Add(s.options.WriteTimeout)); err != nil {
			return err
		}
		return conn.WriteMessage(kind, data)
	}
	s.sendLoop(r, func(m message) error {
		if m.shutdown {
			return write(websocket.TextMessage, []byte(`{"event":"shutdown"}`))
		}
		return write(websocket.TextMessage, m.data)
	}, func() error { return write(websocket.PingMessage, nil) })
}
