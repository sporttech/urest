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
	WriteTimeout  time.Duration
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
	transport Transport
	options   Options
	queue     chan message
	done      chan struct{}
	mutex     sync.Mutex
	bytes     int
	finishing bool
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
		queue: make(chan message, options.QueueSize), done: make(chan struct{}),
	}
}

func (s *Subscription) Done() <-chan struct{} { return s.done }
func (s *Subscription) Transport() Transport  { return s.transport }

// TrySend never waits for space or a socket. Data must remain immutable.
// Overflow aborts the subscription because following diffs depend on it.
func (s *Subscription) TrySend(data []byte) bool {
	return s.enqueue(message{data: data})
}

// Shutdown queues a terminal message for a subscription that ended normally.
func (s *Subscription) Shutdown() { s.enqueue(message{shutdown: true}) }

func (s *Subscription) enqueue(m message) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	select {
	case <-s.done:
		return false
	default:
	}
	if s.finishing {
		return false
	}
	if len(m.data) <= s.options.MaxQueueBytes-s.bytes {
		select {
		case s.queue <- m:
			s.bytes += len(m.data)
			s.finishing = m.shutdown
			return true
		default:
		}
	}
	close(s.done)
	return false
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

func (s *Subscription) take(m message) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.bytes -= len(m.data)
	select {
	case <-s.done:
		return false
	default:
		return true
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
		case m := <-s.queue:
			if !s.take(m) || send(m) != nil || m.shutdown {
				return
			}
		case <-ticker.C:
			if ping() != nil {
				return
			}
		}
	}
}
