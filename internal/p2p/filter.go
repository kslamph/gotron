package p2p

import (
	"net"
	"net/netip"
)

// nonPublic lists ranges netip's predicates do not cover.
var nonPublic = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), // carrier-grade NAT
	netip.MustParsePrefix("240.0.0.0/4"),
}

// publicAddr reports whether host:port is a literal public unicast address.
func publicAddr(hostport string) bool {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return false
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return false
	}
	for _, p := range nonPublic {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

// dialable reports whether a discovered (untrusted) address may be contacted.
func (m *Manager) dialable(hostport string) bool {
	return m.cfg.AllowPrivateDiscovered || publicAddr(hostport)
}

// filterDiscovered drops discovered addresses that must not be contacted.
func (m *Manager) filterDiscovered(addrs []string) []string {
	out := make([]string, 0, len(addrs))
	for _, a := range addrs {
		if m.dialable(a) {
			out = append(out, a)
		}
	}
	return out
}
