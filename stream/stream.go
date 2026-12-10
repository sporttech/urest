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

type Options struct {
	QueueSize     int
	MaxQueueBytes int
	WriteTimeout  time.Duration // Base write timeout and total from Shutdown.
	PingInterval  time.Duration
	IdleTimeout   time.Duration
	SSEChunkSize  int
	CheckOrigin   func(*http.Request) bool
}

type message struct {
	data     []byte
	shutdown bool
}

// Subscription owns a single subscriber's queue. Queue the initial snapshot
// before registering the subscriber for updates and calling ServeHTTP.
type Subscription struct {
	transport        Transport
	options          Options
	queue            chan []byte
	done             chan struct{}
	shutdownStarted  chan struct{}
	mutex            sync.Mutex
	bytes            int
	shutdownDeadline time.Time
}

func New(transport Transport, options Options) *Subscription {
	if options.QueueSize <= 0 {
		options.QueueSize = 20
	}
	if options.MaxQueueBytes <= 0 {
		options.MaxQueueBytes = 32 << 20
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
		queue: make(chan []byte, options.QueueSize), done: make(chan struct{}),
		shutdownStarted: make(chan struct{}),
	}
}

func (s *Subscription) Done() <-chan struct{} { return s.done }
func (s *Subscription) Transport() Transport  { return s.transport }

// TrySend never waits for space or a socket. Data must remain immutable.
// Overflow aborts the subscription because following diffs depend on it.
func (s *Subscription) TrySend(data []byte) bool {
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
	if len(data) <= s.options.MaxQueueBytes-s.bytes {
		select {
		case s.queue <- data:
			s.bytes += len(data)
			return true
		default:
		}
	}
	close(s.done)
	return false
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

func (s *Subscription) take(data []byte) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.bytes -= len(data)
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
	for {
		select {
		case <-s.done:
			return
		case <-r.Context().Done():
			return
		case data, ok := <-s.queue:
			if !s.take(data) {
				return
			}
			if !ok {
				send(message{shutdown: true})
				return
			}
			if send(message{data: data}) != nil {
				return
			}
		case <-ticker.C:
			if ping() != nil {
				return
			}
		}
	}
}
