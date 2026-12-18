package stream

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

var chunkSequence atomic.Uint64

type chunk struct {
	ChunkID string `json:"chunkId"`
	Index   int    `json:"index"`
	Total   int    `json:"total"`
	Payload string `json:"payload"`
}

func (s *Subscription) serveSSE(w http.ResponseWriter, r *http.Request) {
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Time{}); err != nil {
		http.Error(w, "SSE requires write deadlines", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")

	write := func(event, id string, m message) error {
		deadline := s.writeDeadline(s.options.WriteTimeout)
		if time.Until(deadline) <= 0 {
			return os.ErrDeadlineExceeded
		}
		if err := controller.SetWriteDeadline(deadline); err != nil {
			return err
		}
		if m.framed != nil {
			if _, err := w.Write(m.framed); err != nil {
				return err
			}
		} else if event == "heartbeat" {
			if _, err := w.Write([]byte(": heartbeat\n\n")); err != nil {
				return err
			}
		} else if len(m.personal) > 0 && bytes.IndexAny(m.data, "\r\n") < 0 && bytes.IndexAny(m.personal, "\r\n") < 0 {
			// Stream the array under one deadline, with a single event delimiter.
			for _, part := range [][]byte{[]byte("data: ["), m.data, comma, m.personal, []byte("]\n\n")} {
				if _, err := w.Write(part); err != nil {
					return err
				}
			}
		} else {
			data := m.data
			if len(m.personal) > 0 {
				data = bytes.Join(m.parts(), nil)
			}
			var frame bytes.Buffer
			if event != "" {
				fmt.Fprintf(&frame, "event: %s\n", event)
			}
			if id != "" {
				fmt.Fprintf(&frame, "id: %s\n", id)
			}
			if bytes.IndexByte(data, '\r') >= 0 {
				// EventSource treats CRLF and bare CR as line endings.
				data = bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
				data = bytes.ReplaceAll(data, []byte("\r"), []byte("\n"))
			}
			for _, line := range bytes.Split(data, []byte{'\n'}) {
				frame.WriteString("data: ")
				frame.Write(line)
				frame.WriteByte('\n')
			}
			frame.WriteByte('\n')
			if _, err := w.Write(frame.Bytes()); err != nil {
				return err
			}
		}
		if err := controller.Flush(); err != nil {
			return err
		}
		return controller.SetWriteDeadline(time.Time{})
	}

	sent := false
	s.sendLoop(r, func(m message) error {
		sent = true
		if m.shutdown {
			return write("shutdown", "", message{data: []byte("shutdown")})
		}
		size := s.options.SSEChunkSize
		if size <= 0 || m.size() <= size {
			return write("", "", m)
		}
		id := fmt.Sprintf("%d-%d", time.Now().UnixNano(), chunkSequence.Add(1))
		total := 1 + (m.size()-1)/size
		parts := m.parts()
		var buf []byte
		if len(parts) > 1 {
			buf = make([]byte, size)
		}
		for i, start := 0, 0; start < m.size(); i, start = i+1, start+size {
			select {
			case <-s.done:
				return nil
			default:
			}
			n := min(size, m.size()-start)
			var payload []byte
			if len(parts[0]) >= n {
				payload = parts[0][:n]
				parts[0] = parts[0][n:]
			} else {
				payload = buf[:n]
				for dst := payload; len(dst) > 0; {
					if len(parts[0]) == 0 {
						parts = parts[1:]
						continue
					}
					k := copy(dst, parts[0])
					parts[0] = parts[0][k:]
					dst = dst[k:]
				}
			}
			data, err := json.Marshal(chunk{id, i, total, base64.StdEncoding.EncodeToString(payload)})
			if err != nil {
				return err
			}
			if err := write("chunk", id+"-"+strconv.Itoa(i), message{data: data}); err != nil {
				return err
			}
		}
		return nil
	}, func() error {
		// A JSON heartbeat cannot stand in for the initial snapshot.
		if !sent {
			return write("heartbeat", "", message{})
		}
		return write("", "", message{data: []byte("{}")})
	})
}
