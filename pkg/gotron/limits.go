package gotron

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Request limiting of the network listeners (Config.RPC.Limits). Nothing
// here waits for capacity: whatever does not fit is rejected at once.

const (
	// The JSON-RPC body and batch caps, given to the handler and used to
	// count batch entries in front of it.
	jsonrpcMaxBody  = 4 << 20
	jsonrpcMaxBatch = 100

	// maxRateClients bounds the per-IP rate table.
	maxRateClients = 16384

	msgBusy        = "too many concurrent requests"
	msgRate        = "request rate limit exceeded"
	msgStreamsFull = "too many concurrent streams"
)

// slots is a non-blocking counting semaphore.
type slots struct {
	used atomic.Int64
	max  int64
}

func (s *slots) acquire() bool {
	for {
		n := s.used.Load()
		if n >= s.max {
			return false
		}
		if s.used.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (s *slots) release() { s.used.Add(-1) }

// limits is the limiter state shared by a node's network listeners.
type limits struct {
	streams        slots
	requests       slots
	rate           *ipRate // nil when the rate is unlimited
	streamsPerConn uint32
	maxConns       int
}

func newLimits(c LimitsConfig) *limits {
	c = c.withDefaults()
	l := &limits{streamsPerConn: uint32(c.MaxStreamsPerConn), maxConns: c.MaxConnections}
	l.streams.max = int64(c.MaxStreams)
	l.requests.max = int64(c.MaxConcurrentRequests)
	if c.RequestsPerSecond > 0 {
		l.rate = newIPRate(c.RequestsPerSecond, c.Burst, maxRateClients)
	}
	return l
}

// ipRate is a token bucket per client IP. The table holds at most max
// entries, least recently used last; idle entries are dropped as others are
// used, so it needs no goroutine.
type ipRate struct {
	mu      sync.Mutex
	perSec  float64
	burst   float64
	max     int
	now     func() time.Time
	order   *list.List // of *bucket, most recently used first
	clients map[netip.Addr]*list.Element
}

type bucket struct {
	addr   netip.Addr
	tokens float64
	last   time.Time
}

func newIPRate(perSec, burst, max int) *ipRate {
	return &ipRate{
		perSec: float64(perSec), burst: float64(burst), max: max, now: time.Now,
		order: list.New(), clients: map[netip.Addr]*list.Element{},
	}
}

func (r *ipRate) refilled(b *bucket, now time.Time) float64 {
	return math.Min(r.burst, b.tokens+now.Sub(b.last).Seconds()*r.perSec)
}

// take charges cost tokens to addr for a request that has already paid paid
// tokens. A request larger than the burst needs a full bucket and leaves it
// in debt, so it is delayed rather than refused for ever. A refused call
// charges nothing (tokens already paid stay spent) and retry is the wait
// until the whole request would pass.
func (r *ipRate) take(addr netip.Addr, paid, cost int) (ok bool, retry time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	// A full bucket is the same as no entry. Dropping up to two per call
	// shrinks the table faster than calls can grow it.
	for range 2 {
		e := r.order.Back()
		if e == nil || r.refilled(e.Value.(*bucket), now) < r.burst {
			break
		}
		r.remove(e)
	}
	e := r.clients[addr]
	if e == nil {
		if len(r.clients) >= r.max {
			r.remove(r.order.Back())
		}
		e = r.order.PushFront(&bucket{addr: addr, tokens: r.burst, last: now})
		r.clients[addr] = e
	} else {
		r.order.MoveToFront(e)
	}
	b := e.Value.(*bucket)
	b.tokens, b.last = r.refilled(b, now), now
	total := math.Min(float64(paid+cost), r.burst)
	if b.tokens < total-float64(paid) {
		return false, time.Duration((total - b.tokens) / r.perSec * float64(time.Second))
	}
	b.tokens -= float64(cost)
	return true, 0
}

func (r *ipRate) remove(e *list.Element) {
	delete(r.clients, e.Value.(*bucket).addr)
	r.order.Remove(e)
}

// listen binds a TCP listener that holds at most maxConns connections.
func (l *limits) listen(addr string) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	cl := &connLimitListener{TCPListener: ln.(*net.TCPListener)}
	cl.open.max = int64(l.maxConns)
	return cl, nil
}

type connLimitListener struct {
	*net.TCPListener
	open slots
}

// Accept closes connections over the cap at once. It does not return an
// error for them, which would stop the server.
func (l *connLimitListener) Accept() (net.Conn, error) {
	for {
		c, err := l.AcceptTCP()
		if err != nil {
			return nil, err
		}
		if !l.open.acquire() {
			_ = c.Close()
			continue
		}
		return &limitedConn{TCPConn: c, release: sync.OnceFunc(l.open.release)}, nil
	}
}

// limitedConn frees its slot on Close. It embeds *net.TCPConn to keep
// CloseWrite, which net/http uses to close gracefully.
type limitedConn struct {
	*net.TCPConn
	release func()
}

func (c *limitedConn) Close() error {
	defer c.release()
	return c.TCPConn.Close()
}

func (l *limits) unaryInterceptor(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if !l.requests.acquire() {
		return nil, status.Error(codes.ResourceExhausted, msgBusy)
	}
	defer l.requests.release()
	if l.rate != nil {
		var addr netip.Addr
		if p, ok := peer.FromContext(ctx); ok {
			if tcp, ok := p.Addr.(*net.TCPAddr); ok {
				addr = tcp.AddrPort().Addr().Unmap()
			}
		}
		if ok, _ := l.rate.take(addr, 0, 1); !ok {
			return nil, status.Error(codes.ResourceExhausted, msgRate)
		}
	}
	return handler(ctx, req)
}

func (l *limits) streamInterceptor(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if !l.streams.acquire() {
		return status.Error(codes.ResourceExhausted, msgStreamsFull)
	}
	defer l.streams.release()
	return handler(srv, ss)
}

// httpHandler limits the TRON HTTP API.
func (l *limits) httpHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reject := func(msg string, retry time.Duration) {
			writeTooMany(w, retry, map[string]string{"Error": msg})
		}
		if !l.requests.acquire() {
			reject(msgBusy, 0)
			return
		}
		defer l.requests.release()
		if l.rate != nil {
			if ok, retry := l.rate.take(clientIP(r), 0, 1); !ok {
				reject(msgRate, retry)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// jsonrpcHandler limits JSON-RPC, charging a batch one request per entry.
func (l *limits) jsonrpcHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reject := func(msg string, retry time.Duration) {
			writeTooMany(w, retry, map[string]any{
				"jsonrpc": "2.0", "id": nil,
				"error": map[string]any{"code": -32005, "message": msg},
			})
		}
		if !l.requests.acquire() {
			reject(msgBusy, 0)
			return
		}
		defer l.requests.release()
		if l.rate != nil {
			// One token is due before the body is read, the rest once the
			// entries are counted.
			addr := clientIP(r)
			ok, retry := l.rate.take(addr, 0, 1)
			if ok && r.Method == http.MethodPost {
				if n := batchLen(r); n > 1 {
					ok, retry = l.rate.take(addr, 1, n-1)
				}
			}
			if !ok {
				reject(msgRate, retry)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// batchLen returns the number of entries of a batch the handler will
// execute, else 1. It leaves r.Body reading as before, errors included.
func batchLen(r *http.Request) int {
	body := r.Body
	data, err := io.ReadAll(io.LimitReader(body, jsonrpcMaxBody+1))
	var rest io.Reader = body
	if err != nil {
		rest = errReader{err}
	}
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(data), rest), body}

	trimmed := bytes.TrimSpace(data)
	if err != nil || len(data) > jsonrpcMaxBody || len(trimmed) == 0 || trimmed[0] != '[' {
		return 1
	}
	var elems []json.RawMessage
	if json.Unmarshal(trimmed, &elems) != nil || len(elems) == 0 || len(elems) > jsonrpcMaxBatch {
		return 1
	}
	return len(elems)
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// clientIP is the TCP peer. Forwarding headers are not trusted.
func clientIP(r *http.Request) netip.Addr {
	ap, _ := netip.ParseAddrPort(r.RemoteAddr)
	return ap.Addr().Unmap()
}

// writeTooMany answers 429 with Retry-After in whole seconds, at least 1.
func writeTooMany(w http.ResponseWriter, retry time.Duration, body any) {
	secs := max(1, int64(math.Ceil(retry.Seconds())))
	w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTooManyRequests)
	_ = json.NewEncoder(w).Encode(body)
}
