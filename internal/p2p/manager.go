package p2p

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

func sha256Of(b []byte) [32]byte { return sha256.Sum256(b) }

// Broadcast rejection sentinels (P2-7): BroadcastTransaction wraps these
// so callers can classify rejections instead of string-matching errors.
var (
	ErrBroadcastInvalidTx    = errors.New("p2p: transaction needs raw_data with one contract and a signature")
	ErrBroadcastBadSignature = errors.New("p2p: bad signature length")
	ErrBroadcastTxTooBig     = errors.New("p2p: transaction too large")
)

// BlockEvent is a block fetched from a peer. ID is computed from the received
// header bytes; the witness signature and contents are not verified here.
type BlockEvent struct {
	Peer  string
	ID    tron.BlockID
	Block *core.Block
}

// TxEvent is a batch of unconfirmed, unverified transactions; IDs[i] is the
// txid of Txs[i].
type TxEvent struct {
	Peer string
	IDs  []tron.TxID
	Txs  []*core.Transaction
}

// Config configures a Manager. Zero durations and sizes take defaults.
type Config struct {
	Network  Network
	Strategy HeadStrategy
	// AdvertiseIP and AdvertisePort fill the HELLO endpoint. java-tron only
	// requires them to be well formed; it uses the socket address.
	AdvertiseIP   string
	AdvertisePort int
	NodeID        []byte // 64 bytes; random if empty
	MaxPeers      int    // outbound target for Run (default 8)

	// OnBlock and OnTransactions each run on their own goroutine, never on a
	// connection's read loop, so slow transaction handling does not delay
	// blocks. Events are dropped if a callback falls far behind.
	OnBlock        func(BlockEvent)
	OnTransactions func(TxEvent)
	// CheckBlock and CheckTransaction, when set, vet requested data before it
	// counts as delivered. Data that fails is dropped, not passed to the
	// callbacks above, and asked for again from another peer that announced it:
	// ids do not cover signatures, so a bad copy says nothing about the id.
	// They run on the connection's read loop: they must be fast and do no I/O.
	// Block sync deliveries are not checked here.
	CheckBlock       func(*core.Block, tron.BlockID) error
	CheckTransaction func(*core.Transaction) error
	Logf             func(format string, args ...any)

	DialTimeout      time.Duration // 5s
	HandshakeTimeout time.Duration // 10s
	PingInterval     time.Duration // 15s
	PongTimeout      time.Duration // 20s
	IdleTimeout      time.Duration // 60s
	FetchTimeout     time.Duration // 5s
	// SilenceTimeout drops an outbound peer that announces nothing for this
	// long. Some mainnet nodes complete both handshakes and answer pings but
	// never gossip. Blocks arrive every 3s. 30s; ignored for HeadGenesis.
	SilenceTimeout time.Duration
	SeenCapacity   int // 1<<17 hashes
	// AllowPrivateDiscovered permits addresses learned from DNS or UDP
	// discovery to be private, loopback or link-local. Off by default, so
	// hostile discovery data cannot make this node probe its own network.
	// Network.Seeds, AddCandidates and Dial are never filtered.
	AllowPrivateDiscovered bool

	// Block sync pacing and timeouts; tests shorten them.
	syncGap          time.Duration // syncRetryGap
	syncReplyTimeout time.Duration // 10s
	syncBlockTimeout time.Duration // 10s, between blocks of a batch
	syncBatchTimeout time.Duration // 60s
}

func (c *Config) setDefaults() error {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.DialTimeout, 5*time.Second)
	def(&c.HandshakeTimeout, 10*time.Second)
	def(&c.PingInterval, 15*time.Second)
	def(&c.PongTimeout, 20*time.Second)
	def(&c.IdleTimeout, 60*time.Second)
	def(&c.FetchTimeout, 5*time.Second)
	def(&c.SilenceTimeout, 30*time.Second)
	def(&c.syncGap, syncRetryGap)
	def(&c.syncReplyTimeout, 10*time.Second)
	def(&c.syncBlockTimeout, 10*time.Second)
	def(&c.syncBatchTimeout, time.Minute)
	if c.SeenCapacity <= 0 {
		c.SeenCapacity = 1 << 17
	}
	if c.MaxPeers <= 0 {
		c.MaxPeers = 8
	}
	if c.AdvertiseIP == "" {
		c.AdvertiseIP = "127.0.0.1"
	}
	// java-tron validates the HELLO address as IPv4 and bans us if it is not.
	if ip := net.ParseIP(c.AdvertiseIP); ip == nil || ip.To4() == nil {
		return fmt.Errorf("p2p: AdvertiseIP %q is not IPv4", c.AdvertiseIP)
	}
	if c.AdvertisePort <= 0 {
		c.AdvertisePort = 18888
	}
	if len(c.NodeID) == 0 {
		c.NodeID = make([]byte, nodeIDLen)
		if _, err := rand.Read(c.NodeID); err != nil {
			return err
		}
	}
	if len(c.NodeID) != nodeIDLen {
		return fmt.Errorf("p2p: node id must be %d bytes", nodeIDLen)
	}
	if c.Network.ID == 0 || c.Network.Genesis.IsZero() {
		return errors.New("p2p: network id and genesis are required")
	}
	return nil
}

// Manager owns the peers and the state shared between them.
type Manager struct {
	cfg      Config
	inv      *tracker
	outbound *txCache
	blocks   chan BlockEvent
	txs      chan TxEvent
	dropped  atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	peers     map[*Peer]struct{}
	listeners []net.Listener
	head      tron.BlockID // highest block delivered to us
	closed    bool
	dialer    dialer
}

// NewManager validates cfg and starts the background goroutines.
func NewManager(cfg Config) (*Manager, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	m := &Manager{
		cfg:      cfg,
		inv:      newTracker(cfg.SeenCapacity, cfg.FetchTimeout),
		outbound: newTxCache(10_000, time.Hour),
		blocks:   make(chan BlockEvent, 256),
		txs:      make(chan TxEvent, 4096),
		peers:    make(map[*Peer]struct{}),
		head:     cfg.Network.Genesis,
		dialer:   newDialer(),
	}
	m.ctx, m.cancel = context.WithCancel(context.Background())
	m.wg.Add(3)
	go dispatch(m, m.blocks, cfg.OnBlock)
	go dispatch(m, m.txs, cfg.OnTransactions)
	go m.sweepLoop()
	return m, nil
}

func (m *Manager) logf(format string, args ...any) {
	if m.cfg.Logf != nil {
		m.cfg.Logf(format, args...)
	}
}

func emit[T any](m *Manager, ch chan T, e T) {
	select {
	case ch <- e:
	default:
		m.dropped.Add(1)
	}
}

// DroppedEvents counts events discarded because the callbacks were too slow.
func (m *Manager) DroppedEvents() uint64 { return m.dropped.Load() }

func dispatch[T any](m *Manager, ch <-chan T, fn func(T)) {
	defer m.wg.Done()
	for {
		select {
		case <-m.ctx.Done():
			return
		case e := <-ch:
			if fn != nil {
				fn(e)
			}
		}
	}
}

func (m *Manager) sweepLoop() {
	defer m.wg.Done()
	t := time.NewTicker(max(m.cfg.FetchTimeout/4, 10*time.Millisecond))
	defer t.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case now := <-t.C:
			m.refetch(m.inv.sweep(now))
		}
	}
}

func (m *Manager) refetch(batches []fetchBatch) {
	for _, b := range batches {
		b.peer.fetch(b.typ, b.ids)
	}
}

func (m *Manager) noteHead(id tron.BlockID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if id.Height() > m.head.Height() {
		m.head = id
	}
}

// Head returns the highest block fetched from any peer, or genesis. It is not
// verified. Heights merely claimed in a HELLO are not counted.
func (m *Manager) Head() tron.BlockID {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.head
}

// Peers returns the connected peers.
func (m *Manager) Peers() []*Peer {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*Peer, 0, len(m.peers))
	for p := range m.peers {
		out = append(out, p)
	}
	return out
}

func (m *Manager) params() handshakeParams {
	return handshakeParams{
		self:     identity{m.cfg.NodeID, m.cfg.AdvertiseIP, int32(m.cfg.AdvertisePort)},
		network:  m.cfg.Network,
		strategy: m.cfg.Strategy,
		local:    ChainState{Head: m.Head(), Solid: m.cfg.Network.Genesis},
	}
}

// Dial connects to addr and completes both handshake layers.
func (m *Manager) Dial(ctx context.Context, addr string) (*Peer, error) {
	d := net.Dialer{Timeout: m.cfg.DialTimeout}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return m.establish(ctx, conn, addr, false)
}

// Listen accepts inbound peers on addr until the manager is closed.
func (m *Manager) Listen(addr string) (net.Addr, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		l.Close()
		return nil, errClosed
	}
	m.listeners = append(m.listeners, l)
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		slots := make(chan struct{}, 32) // bound pending handshakes
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			select {
			case slots <- struct{}{}:
			default:
				conn.Close()
				continue
			}
			m.wg.Add(1)
			go func() {
				defer m.wg.Done()
				defer func() { <-slots }()
				if _, err := m.establish(m.ctx, conn, conn.RemoteAddr().String(), true); err != nil {
					m.logf("inbound %s: %v", conn.RemoteAddr(), err)
				}
			}()
		}
	}()
	return l.Addr(), nil
}

const (
	maxInbound      = 32
	maxInboundPerIP = 2 // java-tron's maxConnectionsWithSameIp
)

var errTooManyInbound = errors.New("p2p: too many inbound peers")

func (m *Manager) roomForInboundLocked(conn net.Conn) bool {
	host := func(a net.Addr) string { h, _, _ := net.SplitHostPort(a.String()); return h }
	total, same := 0, 0
	for p := range m.peers {
		if p.inbound {
			total++
			if host(p.t.conn.RemoteAddr()) == host(conn.RemoteAddr()) {
				same++
			}
		}
	}
	return total < maxInbound && same < maxInboundPerIP
}

func (m *Manager) establish(ctx context.Context, conn net.Conn, addr string, inbound bool) (*Peer, error) {
	t := &transport{conn: conn, br: bufio.NewReaderSize(conn, 64<<10)}
	conn.SetDeadline(time.Now().Add(m.cfg.HandshakeTimeout))
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	stopClose := context.AfterFunc(m.ctx, func() { conn.Close() })
	shake := dialHandshake
	if inbound {
		shake = acceptHandshake
	}
	res, err := shake(t, m.params())
	stop()
	stopClose()
	if err != nil {
		conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = ctxErr
		}
		return nil, fmt.Errorf("p2p: handshake with %s: %w", addr, err)
	}
	conn.SetDeadline(time.Time{})
	p := &Peer{
		m: m, t: t, addr: addr, inbound: inbound,
		hello: res.chain, state: res.peerState, since: time.Now(),
		send: make(chan []byte, sendQueueLen), done: make(chan struct{}),
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		conn.Close()
		return nil, errClosed
	}
	if inbound && !m.roomForInboundLocked(conn) {
		m.mu.Unlock()
		conn.Close()
		return nil, errTooManyInbound
	}
	m.peers[p] = struct{}{}
	p.lastInv.Store(time.Now().UnixNano())
	p.knownHead.Store(res.peerState.Head.Height())
	var silence time.Duration
	if !inbound && m.cfg.Strategy != HeadGenesis {
		silence = m.cfg.SilenceTimeout
	}
	m.wg.Add(3)
	m.mu.Unlock()

	go func() { defer m.wg.Done(); p.writeLoop() }()
	go func() { defer m.wg.Done(); p.keepAlive(m.cfg.PingInterval, m.cfg.PongTimeout, silence) }()
	go func() {
		defer m.wg.Done()
		p.readLoop(m.cfg.IdleTimeout)
		m.mu.Lock()
		delete(m.peers, p)
		m.mu.Unlock()
		m.refetch(m.inv.drop(p))
		m.logf("%s: closed: %v %s", p.addr, p.err, p.summary())
	}()
	if !inbound && m.cfg.Strategy == HeadGenesisSync {
		p.requestChain(p.state.Head)
	}
	return p, nil
}

// BroadcastTransaction announces tx to every peer and serves it when pulled.
// It returns the number of peers told. The transaction is not validated: an
// invalid one can get this node disconnected by the peers that fetch it.
func (m *Manager) BroadcastTransaction(tx *core.Transaction) (int, error) {
	if tx.GetRawData() == nil || len(tx.RawData.Contract) != 1 || len(tx.Signature) == 0 {
		return 0, ErrBroadcastInvalidTx
	}
	// java-tron answers any other signature length with BAD_TX and a 1h ban.
	for _, s := range tx.Signature {
		if len(s) < 65 || len(s) > 68 {
			return 0, fmt.Errorf("%w: length %d, want 65..68", ErrBroadcastBadSignature, len(s))
		}
	}
	clean := proto.Clone(tx).(*core.Transaction)
	clean.Ret = nil
	b, err := proto.Marshal(clean)
	if err != nil {
		return 0, err
	}
	if len(b) >= trxBatchBytes {
		return 0, fmt.Errorf("%w: %d bytes", ErrBroadcastTxTooBig, len(b))
	}
	id, err := txID(b)
	if err != nil {
		return 0, err
	}
	m.outbound.put(id, clean)
	m.inv.markSeen(core.Inventory_TRX, id)
	peers := m.Peers()
	for _, p := range peers {
		p.enqueue(MsgInventory, &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id.Bytes()}})
	}
	return len(peers), nil
}

// Close disconnects all peers and stops the manager.
func (m *Manager) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	for _, l := range m.listeners {
		l.Close()
	}
	m.mu.Unlock()
	var wg sync.WaitGroup
	for _, p := range m.Peers() {
		wg.Add(1)
		go func() { defer wg.Done(); p.Close() }()
	}
	wg.Wait()
	m.cancel()
	m.wg.Wait()
}
