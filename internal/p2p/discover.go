package p2p

// UDP Kademlia discovery: one type byte followed by a Discover.proto message.
// This is a crawler, not a DHT participant: it pings, asks FIND_NODE and
// answers the pings it receives.

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"time"

	"google.golang.org/protobuf/proto"

	pbp2p "github.com/kslamph/gotron/pb/p2p"
)

const (
	KadPing      byte = 0x01
	KadPong      byte = 0x02
	KadFindNode  byte = 0x03
	KadNeighbors byte = 0x04

	maxDiscoveryPacket = 2048 // exclusive
	maxDiscovered      = 256
)

func parseKad(pkt []byte) (byte, proto.Message, error) {
	if len(pkt) <= 1 || len(pkt) >= maxDiscoveryPacket {
		return 0, nil, fmt.Errorf("%w: discovery packet length %d", ErrBadFrame, len(pkt))
	}
	var m proto.Message
	switch pkt[0] {
	case KadPing:
		m = new(pbp2p.PingMessage)
	case KadPong:
		m = new(pbp2p.PongMessage)
	case KadFindNode:
		m = new(pbp2p.FindNeighbours)
	case KadNeighbors:
		m = new(pbp2p.Neighbours)
	default:
		return 0, nil, fmt.Errorf("%w: discovery type %#02x", ErrBadFrame, pkt[0])
	}
	if err := proto.Unmarshal(pkt[1:], m); err != nil {
		return 0, nil, fmt.Errorf("%w: discovery: %v", ErrBadFrame, err)
	}
	return pkt[0], m, nil
}

// Discover crawls from the bootstrap host:port list until ctx ends or enough
// nodes are known, and returns dialable addresses reported by peers.
func (m *Manager) Discover(ctx context.Context, bootstrap []string) ([]string, error) {
	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	defer context.AfterFunc(ctx, func() { conn.SetReadDeadline(time.Now()) })()

	self := identity{m.cfg.NodeID, m.cfg.AdvertiseIP, int32(m.cfg.AdvertisePort)}
	send := func(to *net.UDPAddr, typ byte, body proto.Message) {
		if b, err := encodeMsg(typ, body); err == nil && len(b) < maxDiscoveryPacket {
			conn.WriteToUDP(b, to)
		}
	}
	// pinged holds addresses we contacted; only they get to add neighbours.
	pinged := map[string]bool{}
	ping := func(addr string) {
		if pinged[addr] || len(pinged) >= maxDiscovered {
			return
		}
		to, err := net.ResolveUDPAddr("udp", addr)
		if err != nil {
			return
		}
		pinged[to.String()] = true
		send(to, KadPing, &pbp2p.PingMessage{
			From:    self.endpoint(),
			To:      &pbp2p.Endpoint{Address: []byte(to.IP.String()), Port: int32(to.Port)},
			Version: m.cfg.Network.ID, Timestamp: time.Now().UnixMilli(),
		})
	}
	for _, a := range bootstrap {
		ping(a)
	}

	found := map[string]bool{}
	var out []string
	buf := make([]byte, maxDiscoveryPacket)
	for len(out) < maxDiscovered && ctx.Err() == nil {
		n, from, err := conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				break
			}
			return out, err
		}
		if !pinged[from.String()] {
			continue
		}
		_, msg, err := parseKad(buf[:n])
		if err != nil {
			continue
		}
		switch v := msg.(type) {
		case *pbp2p.PingMessage:
			// echo carries the network id.
			send(from, KadPong, &pbp2p.PongMessage{From: self.endpoint(), Echo: m.cfg.Network.ID, Timestamp: time.Now().UnixMilli()})
		case *pbp2p.PongMessage:
			if v.Echo != m.cfg.Network.ID {
				continue
			}
			target := make([]byte, nodeIDLen)
			if _, err := rand.Read(target); err != nil {
				return out, err
			}
			send(from, KadFindNode, &pbp2p.FindNeighbours{From: self.endpoint(), TargetId: target, Timestamp: time.Now().UnixMilli()})
		case *pbp2p.Neighbours:
			for _, e := range v.Neighbours {
				if a, ok := endpointAddr(e); ok && m.dialable(a) && !found[a] && len(out) < maxDiscovered {
					found[a] = true
					out = append(out, a)
					ping(a)
				}
			}
		}
	}
	return out, nil
}
