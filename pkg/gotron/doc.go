// Package gotron embeds a gotron node in a Go program. A Node runs in one of
// three modes:
//
//   - devnet: a local chain that mines your transactions;
//   - fork: a local chain over the live state of a remote one;
//   - follower: a stateless P2P follower of a TRON network, with optional
//     java-tron upstreams for what it does not hold.
//
// The Node serves calls in process. With DefaultConfig it opens no listening
// socket: callers can use InProcessGRPC (a bufconn pipe to the same gRPC
// services) or set Config.RPC addresses to bind the TRON gRPC, HTTP REST
// and Ethereum JSON-RPC gateways ("127.0.0.1:0" picks an ephemeral port;
// see GRPCAddr and friends). WithService remains available for custom
// services. Messages it returns are shared and must not be modified.
//
//	node, err := gotron.New(gotron.DefaultConfig(gotron.ModeDevNet))
//	...
//	err = node.Start(ctx)
//	defer node.Stop(context.Background())
package gotron
