package stream

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"io"
	"sync"
	"sync/atomic"
)

// Broadcast and Recipient carry immutable compact JSON, never model pointers.
// With two blocks the wire payload is a single JSON array [common,personal].
type Broadcast struct {
	Common     []byte
	Recipients []Recipient
}

type Recipient struct {
	Subscription *Subscription
	Personal     []byte
	Replace      bool // omit Common, skipping delivery entirely for an empty replacement
}

const (
	DefaultCompressionMinBytes         = 2048
	DefaultCompressionMinSavingPercent = 10
	maxWorkers                         = 4
)

// Compression applies to every block in a group. MinBytes is positive,
// MinSavingPercent is in [0,100] and includes base64 and JSON framing.
type Compression struct {
	Enabled          bool
	MinBytes         int
	MinSavingPercent int
}

func DefaultCompression() Compression {
	return Compression{Enabled: true, MinBytes: DefaultCompressionMinBytes, MinSavingPercent: DefaultCompressionMinSavingPercent}
}

// Broadcaster bounds concurrent compression across calls. Its zero value is
// ready for use. Calls for an ordered sequence of updates must be serialized.
type Broadcaster struct {
	// Set once before first use. Nil selects DefaultCompression.
	Compression *Compression
	workers     atomic.Int32
}

type pending struct {
	ready  chan struct{}
	result message
}

type task struct {
	slot         *pending
	raw          message
	standalone   bool
	gzipPersonal bool
}

func (m message) size() int {
	if len(m.personal) > 0 {
		return len(m.data) + len(m.personal) + 3
	}
	return len(m.data)
}

var openArray = []byte("[")
var comma = []byte(",")
var closeArray = []byte("]")

func (m message) parts() [][]byte {
	if len(m.personal) == 0 {
		return [][]byte{m.data}
	}
	return [][]byte{openArray, m.data, comma, m.personal, closeArray}
}

// TryBroadcast reserves one FIFO entry per nonempty delivery. A false result
// means at least one recipient rejected it; do not retry the whole broadcast.
// Saturation bypasses compression without skipping or reordering messages.
func (b *Broadcaster) TryBroadcast(group Broadcast) bool {
	cfg := DefaultCompression()
	if b.Compression != nil {
		cfg = *b.Compression
	}
	ok := true
	var jobs []task
	parallelism := 1
	for _, r := range group.Recipients {
		s := r.Subscription
		raw := message{data: group.Common, personal: r.Personal}
		standalone := r.Replace || len(raw.data) == 0
		if standalone {
			raw = message{data: r.Personal}
		}
		if raw.size() == 0 {
			continue
		}
		q := queued{message: raw}
		personal := s.options.AcceptGzipBlocks && len(raw.personal) >= cfg.MinBytes
		if cfg.Enabled && s.options.AcceptGzip && (len(raw.data) >= cfg.MinBytes || personal) {
			q.pending = &pending{ready: make(chan struct{})}
		}
		if !s.enqueue(q) {
			ok = false
			continue
		}
		if q.pending != nil {
			if standalone || personal {
				parallelism = maxWorkers
			}
			if jobs == nil {
				jobs = make([]task, 0, len(group.Recipients))
			}
			jobs = append(jobs, task{slot: q.pending, raw: raw, standalone: standalone, gzipPersonal: personal})
		}
	}
	if len(jobs) == 0 {
		return ok
	}
	// Single blocks are sent as bare text. Array elements use the same
	// compressed buffer, including the surrounding JSON quotes.
	data := group.Common
	common := sync.OnceValue(func() []byte { return cfg.encode(commonWriters, data) })
	var next atomic.Int64
	for i := 0; i < min(len(jobs), parallelism); i++ {
		if b.workers.Add(1) > maxWorkers {
			b.workers.Add(-1)
			if i == 0 {
				for _, j := range jobs {
					j.finish(j.raw)
				}
			}
			break
		}
		go func() {
			defer b.workers.Add(-1)
			for {
				k := next.Add(1) - 1
				if k >= int64(len(jobs)) {
					return
				}
				j := jobs[k]
				m := j.raw
				if j.standalone {
					m.data = cfg.encode(personalWriters, m.data)
				} else {
					m.data = common()
					if j.gzipPersonal {
						m.personal = cfg.encode(personalWriters, m.personal)
					}
				}
				if len(m.personal) == 0 && len(m.data) < len(j.raw.data) {
					m.data = m.data[1 : len(m.data)-1]
				}
				j.finish(m)
			}
		}()
	}
	return ok
}

func (j task) finish(m message) {
	j.slot.result = m
	close(j.slot.ready)
}

// Shared payloads amortize a slower, denser encoding across clients.
var commonWriters = writerPool(gzip.DefaultCompression)
var personalWriters = writerPool(gzip.BestSpeed)

func writerPool(level int) *sync.Pool {
	return &sync.Pool{New: func() any {
		w, _ := gzip.NewWriterLevel(io.Discard, level)
		return w
	}}
}

var quotedPrefix = []byte(`"BASE64/GZIP:`)

// encode produces a JSON string when gzip plus base64 meets the savings threshold.
func (cfg Compression) encode(gzipWriters *sync.Pool, data []byte) []byte {
	if len(data) < cfg.MinBytes {
		return data
	}
	var buf bytes.Buffer
	w := gzipWriters.Get().(*gzip.Writer)
	w.Reset(&buf)
	w.Write(data)
	w.Close()
	w.Reset(io.Discard)
	gzipWriters.Put(w)
	size := len(quotedPrefix) + base64.StdEncoding.EncodedLen(buf.Len()) + 1
	if int64(size)*100 > int64(len(data))*int64(100-cfg.MinSavingPercent) {
		return data
	}
	out := make([]byte, size)
	copy(out, quotedPrefix)
	base64.StdEncoding.Encode(out[len(quotedPrefix):], buf.Bytes())
	out[size-1] = '"'
	return out
}
