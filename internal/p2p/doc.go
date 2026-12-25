// Package p2p implements the TRON peer-to-peer wire protocol needed by a
// stateless follower node: varint32 framing with Snappy CompressMessage
// wrapping, the two-layer (libp2p + chain) handshake, keepalive, inventory
// gossip, DNS tree and UDP Kademlia discovery.
//
// The behaviour mirrors java-tron's :p2p module and framework/core/net.
package p2p
