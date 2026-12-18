package stream

import (
	"bytes"
	"errors"
	"net/http"
	"time"
)

// Delivery controls future broadcasts, including on open connections.
// Zero keeps immediate delivery. Batching only applies to compact SSE events.
type Delivery struct {
	SSEBatchBytes int `json:"sseBatchBytes"`
	SSEWaitMS     int `json:"sseWaitMs"`
	PaceMS        int `json:"paceMs"`
}

func (d Delivery) Validate() error {
	if d.SSEBatchBytes < 0 || d.SSEBatchBytes > 16384 || d.SSEWaitMS < 0 || d.SSEWaitMS > 150 || d.PaceMS < 0 || d.PaceMS > 50 || (d.SSEWaitMS > 0 && d.SSEBatchBytes == 0) {
		return errors.New("sseBatchBytes must be 0..16384, sseWaitMs 0..150 (requires batching), paceMs 0..50")
	}
	return nil
}

func (b *Broadcaster) SetDelivery(d Delivery) error {
	if err := d.Validate(); err != nil {
		return err
	}
	if d == (Delivery{}) {
		b.delivery.Store(nil)
	} else {
		b.delivery.Store(&d)
	}
	return nil
}
func (b *Broadcaster) Delivery() Delivery {
	if d := b.delivery.Load(); d != nil {
		return *d
	}
	return Delivery{}
}

func (s *Subscription) waitPace(r *http.Request, at time.Time) bool {
	if at.IsZero() || !time.Now().Before(at) {
		return true
	}
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-s.shutdownStarted:
		return true
	case <-s.done:
		return false
	case <-r.Context().Done():
		return false
	}
}

// Only compact messages can be framed without newline escaping. Oversized
// messages continue through the usual chunking path.
func (s *Subscription) fits(m message, remaining int) bool {
	return m.size()+8 <= remaining && (s.options.SSEChunkSize <= 0 || m.size() <= s.options.SSEChunkSize) &&
		bytes.IndexAny(m.data, "\r\n") < 0 && bytes.IndexAny(m.personal, "\r\n") < 0
}
func appendEvent(dst []byte, m message) []byte {
	dst = append(dst, "data: "...)
	for _, part := range m.parts() {
		dst = append(dst, part...)
	}
	return append(dst, '\n', '\n')
}

// Preserve FIFO by retaining at most one lookahead, still charged to the
// subscription. Never wait for compression or pacing while holding a batch.
func (s *Subscription) gather(r *http.Request, first message, q queued) (message, *queued) {
	d := q.delivery
	if s.transport != SSE || d == nil || d.SSEBatchBytes == 0 || !s.fits(first, d.SSEBatchBytes) {
		return first, nil
	}
	left := d.SSEBatchBytes - first.size() - 8
	var buf []byte
	var timeout <-chan time.Time
	wait := time.Duration(d.SSEWaitMS) * time.Millisecond
	switch n := first.size() + 8; {
	case n >= 1000:
		wait = 0
	case n >= 500:
		wait /= 4
	case n >= 200:
		wait /= 2
	}
	end := q.created.Add(wait)
	if wait > 0 && time.Now().Before(end) {
		timer := time.NewTimer(time.Until(end))
		defer timer.Stop()
		timeout = timer.C
	}
	var carry *queued
	for left >= 8 {
		var next queued
		var ok bool
		if timeout == nil || !time.Now().Before(end) {
			select {
			case next, ok = <-s.queue:
			default:
				return batchResult(first, buf), nil
			}
		} else {
			select {
			case next, ok = <-s.queue:
			case <-s.done:
				return first, nil
			case <-r.Context().Done():
				return first, nil
			case <-timeout:
				return batchResult(first, buf), nil
			}
		}
		if !ok {
			break
		}
		carry = &next
		if next.delivery != d || next.at.After(time.Now()) {
			break
		}
		m := next.message
		if next.pending != nil {
			select {
			case <-next.pending.ready:
				m = next.pending.result
			default:
				return batchResult(first, buf), carry
			}
		}
		if !s.fits(m, left) {
			break
		}
		if !s.take(m.size()) {
			return first, nil
		}
		carry = nil
		if buf == nil {
			buf = appendEvent(make([]byte, 0, d.SSEBatchBytes), first)
		}
		buf = appendEvent(buf, m)
		left = d.SSEBatchBytes - len(buf)
	}
	return batchResult(first, buf), carry
}
func batchResult(first message, buf []byte) message {
	if buf != nil {
		return message{framed: buf}
	}
	return first
}
