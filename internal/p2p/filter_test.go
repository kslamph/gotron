package p2p

import "testing"

func TestDiscoveredAddressFilter(t *testing.T) {
	for addr, want := range map[string]bool{
		"3.225.171.164:18888":        true,
		"[2600:1f18::1]:18888":       true,
		"127.0.0.1:18888":            false,
		"10.1.2.3:18888":             false,
		"172.16.0.1:18888":           false,
		"192.168.1.1:18888":          false,
		"169.254.169.254:80":         false,
		"100.64.0.1:18888":           false,
		"0.1.2.3:18888":              false,
		"255.255.255.255:18888":      false,
		"224.0.0.1:18888":            false,
		"[::1]:18888":                false,
		"[fe80::1]:18888":            false,
		"[fd00::1]:18888":            false,
		"[::ffff:192.168.1.1]:18888": false,
		"internal.example.com:18888": false,
		"not-an-address":             false,
	} {
		if got := publicAddr(addr); got != want {
			t.Errorf("publicAddr(%q) = %v, want %v", addr, got, want)
		}
	}
	m := &Manager{}
	in := []string{"127.0.0.1:1", "8.8.8.8:1"}
	if got := m.filterDiscovered(in); len(got) != 1 || got[0] != "8.8.8.8:1" {
		t.Fatalf("default filter = %v", got)
	}
	m.cfg.AllowPrivateDiscovered = true
	if got := m.filterDiscovered(in); len(got) != 2 {
		t.Fatalf("opted out = %v", got)
	}
}
