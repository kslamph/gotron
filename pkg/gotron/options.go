package gotron

import "google.golang.org/grpc"

type options struct {
	fetcher         *ForkFetcher
	native          ForkNativeUpstream
	storage         ForkStorageUpstream
	transport       P2PTransport
	full, solidity  grpc.ClientConnInterface
	followerStorage ForkStorageUpstream
	zk              ZkSnarkVerifier
	logf            func(string, ...any)
	services        []StartFunc
	timing          followerTiming
}

// Option customises a Node beyond Config.
type Option func(*options)

// WithForkFetcher supplies the fork's state source.
func WithForkFetcher(f *ForkFetcher) Option { return func(o *options) { o.fetcher = f } }

// WithForkUpstreams replaces the HTTP and JSON-RPC clients of fork mode.
// storage may be nil: contract storage then cannot be read.
func WithForkUpstreams(native ForkNativeUpstream, storage ForkStorageUpstream) Option {
	return func(o *options) { o.native, o.storage = native, storage }
}

// WithP2PTransport replaces the follower's P2P manager. A transport that
// implements P2PBinder is bound to receive blocks and transactions. The
// caller keeps ownership and closes it.
func WithP2PTransport(t P2PTransport) Option { return func(o *options) { o.transport = t } }

// WithFallbackConns supplies the follower's upstream connections, either of
// which may be nil. The caller keeps ownership.
func WithFallbackConns(full, solidity grpc.ClientConnInterface) Option {
	return func(o *options) { o.full, o.solidity = full, solidity }
}

// WithFallbackStorage supplies the follower's contract storage upstream.
func WithFallbackStorage(s ForkStorageUpstream) Option {
	return func(o *options) { o.followerStorage = s }
}

// WithZkSnarkVerifier replaces the shielded-precompile verifier.
func WithZkSnarkVerifier(v ZkSnarkVerifier) Option { return func(o *options) { o.zk = v } }

// WithLogger receives diagnostics.
func WithLogger(logf func(format string, args ...any)) Option {
	return func(o *options) { o.logf = logf }
}

// WithService adds a service that lives as long as the Node. Services start
// in order and stop in reverse order.
func WithService(start StartFunc) Option {
	return func(o *options) { o.services = append(o.services, start) }
}
