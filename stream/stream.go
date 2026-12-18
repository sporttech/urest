// Package stream delivers subscription messages over SSE and WebSocket.
package stream

import (
	"net/http"
	"sync"
	"time"
)

type Transport uint8

const (
	SSE Transport = iota
	WebSocket
)

const DefaultMaxPendingBytes = 128 << 20

type Options struct {
	MaxPendingBytes  int // Raw bytes awaiting encoding per subscription.
	QueueSize        int
	MaxQueueBytes    int           // Sum of prepared payload sizes, including JSON framing.
	WriteTimeout     time.Duration // Base write timeout and total from Shutdown.
	PingInterval     time.Duration
	IdleTimeout      time.Duration
	SSEChunkSize     int
	AcceptGzip       bool // BASE64/GZIP: standalone payload or first array element
	AcceptGzipBlocks bool // additionally decode compressed second array elements
	CheckOrigin      func(*http.Request) bool
}

type message struct {
	data     []byte
	personal []byte
	shutdown bool
	framed   []byte
}

// Subscription owns a single subscriber's queue. Queue the initial snapshot
// before registering the subscriber for updates and calling ServeHTTP.
type Subscription struct {
	transport        Transport
	options          Options
	queue            chan queued
	done             chan struct{}
	shutdownStarted  chan struct{}
	mutex            sync.Mutex
	bytes            int
	pendingBytes     int
	overflow         *QueueOverflow
	snapshotReady    <-chan struct{}
	shutdownDeadline time.Time
}

func New(transport Transport, options Options) *Subscription {
	if options.QueueSize <= 0 {
		options.QueueSize = 20
	}
	if options.MaxQueueBytes <= 0 {
		options.MaxQueueBytes = 32 << 20
	}
	if options.MaxPendingBytes <= 0 {
		options.MaxPendingBytes = DefaultMaxPendingBytes
	}
	if options.WriteTimeout <= 0 {
		options.WriteTimeout = 2 * time.Second
	}
	if options.PingInterval <= 0 {
		options.PingInterval = 10 * time.Second
	}
	if options.IdleTimeout <= 0 {
		options.IdleTimeout = 30 * time.Second
	}
	return &Subscription{
		transport: transport, options: options,
		queue: make(chan queued, options.QueueSize), done: make(chan struct{}),
		shutdownStarted: make(chan struct{}),
	}
}

func (s *Subscription) Done() <-chan struct{} { return s.done }
func (s *Subscription) Transport() Transport  { return s.transport }

// QueueOverflow records the first rejected enqueue. Byte counts include
// encoded blocks, JSON framing and prepared lookahead, excluding transport headers.
type QueueOverflow struct {
	PendingLimit                             bool
	PendingBytes, MaxPendingBytes            int
	Snapshot                                 bool
	MessageBytes, QueuedBytes, MaxQueueBytes int
	QueuedMessages, QueueSize                int
}

// Overflow returns a copy of the cause of an overflow disconnect, if any.
func (s *Subscription) Overflow() (QueueOverflow, bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.overflow == nil {
		return QueueOverflow{}, false
	}
	return *s.overflow, true
}

// TrySend never waits for space or a socket. Data must remain immutable.
// Overflow aborts the subscription because following diffs depend on it.
func (s *Subscription) TrySend(data []byte) bool {
	return s.enqueue(queued{message: message{data: data}})
}

type queued struct {
	delivery    *Delivery
	created, at time.Time
	message
	pending  *pending
	snapshot bool
}

func (s *Subscription) enqueue(q queued) bool {
	if q.pending != nil {
		q.pending.rawBytes = q.size()
		q.message = message{}
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	select {
	case <-s.done:
		return false
	default:
	}
	if !s.shutdownDeadline.IsZero() {
		return false
	}
	size := q.size()
	if q.pending != nil && q.pending.rawBytes > s.options.MaxPendingBytes-s.pendingBytes {
		s.rejectLocked(q.pending.rawBytes, len(s.queue), q.snapshot, true)
		return false
	}
	byteLimit := size > s.options.MaxQueueBytes-s.bytes
	if !byteLimit {
		select {
		case s.queue <- q:
			s.bytes += size
			if q.pending != nil {
				s.pendingBytes += q.pending.rawBytes
				if q.snapshot {
					s.snapshotReady = q.pending.ready
				}
			}
			return true
		default:
		}
	}
	// A failed nonblocking send observed a full channel, even if a reader
	// has already removed an entry by the time we collect diagnostics.
	depth := cap(s.queue)
	if byteLimit {
		depth = len(s.queue)
	}
	s.rejectLocked(size, depth, q.snapshot, false)
	return false
}

func (s *Subscription) rejectLocked(size, depth int, snapshot, pendingLimit bool) {
	s.overflow = &QueueOverflow{
		PendingBytes: s.pendingBytes, MaxPendingBytes: s.options.MaxPendingBytes, PendingLimit: pendingLimit,
		Snapshot: snapshot, MessageBytes: size, QueuedBytes: s.bytes, MaxQueueBytes: s.options.MaxQueueBytes,
		QueuedMessages: depth, QueueSize: cap(s.queue),
	}
	close(s.done)
}

// Shutdown stops accepting messages and gives the serving goroutine one
// WriteTimeout to drain the queue and send the terminal event.
func (s *Subscription) Shutdown() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	select {
	case <-s.done:
		return
	default:
	}
	if s.shutdownDeadline.IsZero() {
		s.shutdownDeadline = time.Now().Add(s.options.WriteTimeout)
		close(s.queue)
		close(s.shutdownStarted)
	}
}

func (s *Subscription) writeDeadline(timeout time.Duration) time.Time {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if !s.shutdownDeadline.IsZero() {
		return s.shutdownDeadline
	}
	return time.Now().Add(timeout)
}

func (s *Subscription) shutdownExpired() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return !s.shutdownDeadline.IsZero() && time.Until(s.shutdownDeadline) <= 0
}

// Close signals the serving goroutine without doing network IO.
func (s *Subscription) Close() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	select {
	case <-s.done:
	default:
		close(s.done)
	}
}

func (s *Subscription) take(size int) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.bytes -= size
	select {
	case <-s.done:
		return false
	default:
		return s.shutdownDeadline.IsZero() || time.Until(s.shutdownDeadline) > 0
	}
}

// ServeHTTP must be called once, from the HTTP request goroutine.
func (s *Subscription) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer s.Close()
	// Keep the handshake open until the initial payload has passed the byte
	// check. The HTTP goroutine waits, never the producer or Hub.
	s.mutex.Lock()
	ready := s.snapshotReady
	s.mutex.Unlock()
	if ready != nil {
		s.await(r, ready, nil, nil)
	}
	select {
	case <-s.done:
		http.Error(w, "Subscription queue exceeded", http.StatusServiceUnavailable)
		return
	default:
	}
	if s.shutdownExpired() {
		http.Error(w, "Subscription shutdown timed out", http.StatusServiceUnavailable)
		return
	}
	if s.transport == WebSocket {
		s.serveWebSocket(w, r)
		return
	}
	s.serveSSE(w, r)
}

func (s *Subscription) sendLoop(r *http.Request, send func(message) error, ping func() error) {
	ticker := time.NewTicker(s.options.PingInterval)
	defer ticker.Stop()
	var carry *queued
	for {
		var q queued
		if carry != nil {
			q = *carry
			carry = nil
		} else {
			select {
			case <-s.done:
				return
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if ping() != nil {
					return
				}
				continue
			case item, ok := <-s.queue:
				if !ok {
					if s.take(0) {
						send(message{shutdown: true})
					}
					return
				}
				q = item
			}
		}
		if q.pending != nil && !s.await(r, q.pending.ready, ticker.C, ping) {
			return
		}
		m := q.message
		if q.pending != nil {
			m = q.pending.result
		}
		if !s.waitPace(r, q.at) || !s.take(m.size()) {
			return
		}
		m, carry = s.gather(r, m, q)
		select {
		case <-s.done:
			return
		case <-r.Context().Done():
			return
		default:
		}
		if s.shutdownExpired() || send(m) != nil {
			return
		}
	}
}

// Wait only on the writer side, respecting the original shutdown deadline
// even when Shutdown starts while the head of the queue is still pending.
func (s *Subscription) await(r *http.Request, ready <-chan struct{}, ticks <-chan time.Time, ping func() error) bool {
	shutdown := s.shutdownStarted
	var expired <-chan time.Time
	for {
		select {
		case <-s.done:
			return false
		case <-r.Context().Done():
			return false
		case <-ready:
			return true
		case <-shutdown:
			shutdown = nil
			expired = time.After(time.Until(s.writeDeadline(0)))
		case <-expired:
			return false
		case <-ticks:
			if ping() != nil {
				return false
			}
		}
	}
}
