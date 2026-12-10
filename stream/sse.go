package stream

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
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
	deadline := func() error {
		return controller.SetWriteDeadline(time.Now().Add(s.options.WriteTimeout))
	}
	if err := controller.SetWriteDeadline(time.Time{}); err != nil {
		http.Error(w, "SSE requires write deadlines", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")

	write := func(event, id string, data []byte) error {
		if err := deadline(); err != nil {
			return err
		}
		var frame bytes.Buffer
		if event != "" {
			fmt.Fprintf(&frame, "event: %s\n", event)
		}
		if id != "" {
			fmt.Fprintf(&frame, "id: %s\n", id)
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
		if err := controller.Flush(); err != nil {
			return err
		}
		return controller.SetWriteDeadline(time.Time{})
	}

	s.sendLoop(r, func(m message) error {
		if m.shutdown {
			return write("shutdown", "", []byte("shutdown"))
		}
		size := s.options.SSEChunkSize
		if size <= 0 || len(m.data) <= size {
			return write("", "", m.data)
		}
		id := fmt.Sprintf("%d-%d", time.Now().UnixNano(), chunkSequence.Add(1))
		total := 1 + (len(m.data)-1)/size
		for i, start := 0, 0; start < len(m.data); i, start = i+1, start+size {
			select {
			case <-s.done:
				return nil
			default:
			}
			end := min(start+size, len(m.data))
			data, err := json.Marshal(chunk{id, i, total, base64.StdEncoding.EncodeToString(m.data[start:end])})
			if err != nil {
				return err
			}
			if err := write("chunk", id+"-"+strconv.Itoa(i), data); err != nil {
				return err
			}
		}
		return nil
	}, func() error { return write("", "", []byte("{}")) })
}
