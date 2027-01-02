package gotron

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFallbackNodesConfig(t *testing.T) {
	load := func(fallback string) (Config, error) {
		path := filepath.Join(t.TempDir(), "gotron.yaml")
		if err := os.WriteFile(path, []byte("mode: follower\nfallback:\n"+fallback), 0o600); err != nil {
			t.Fatal(err)
		}
		return LoadConfigFile(path)
	}
	c, err := load("  grpc_nodes: [\"a.example:50051\", \"[::1]:50051\"]\n  grpc_node_interval: 100ms\n")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Fallback.GRPCNodes) != 2 || c.Fallback.GRPCNodeInterval != 100*time.Millisecond {
		t.Fatalf("%+v", c.Fallback)
	}
	c.P2P.WitnessMode = WitnessSignerPolicy
	if err := c.Validate(); err != nil {
		t.Errorf("signer_policy with grpc_nodes: %v", err)
	}
	for in, want := range map[string]string{
		"  grpc: a:1\n  grpc_nodes: [\"b:1\"]\n":               "both set",
		"  grpc_nodes: [\"secret-host\"]\n":                    "grpc_nodes[0]: want host:port",
		"  grpc_nodes: [\"a:1\", \":1\"]\n":                    "grpc_nodes[1]: want host:port",
		"  grpc_nodes: [\"https://a:1\"]\n":                    "want grpcs://",
		"  grpc_nodes: [\"grpcs://secret-host\"]\n":            "want host:port",
		"  grpc_nodes: [\"grpcs://x@a:1/p\"]\n":                "want host:port",
		"  grpc_nodes: [\"a:1\", \"grpcs://a:1\"]\n":           "is a duplicate",
		"  grpc_nodes: [\"a:1\", \"a:1\"]\n":                   "grpc_nodes[1] is a duplicate",
		"  grpc_nodes: [\"a:1\"]\n  grpc_node_interval: -1s\n": "negative",
	} {
		if _, err := load(in); err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "secret-host") {
			t.Errorf("%q: %v, want %q", in, err, want)
		}
	}
}

// Each node's scheme decides what goes over the wire: a TLS handshake record
// or HTTP/2's plaintext preface.
func TestFallbackNodesTLS(t *testing.T) {
	const handshake, preface = 0x16, 'P'
	for _, c := range []struct {
		scheme string
		tls    bool
		want   byte
	}{
		{"grpcs://", false, handshake}, {"", true, handshake},
		{"grpc://", true, preface}, {"", false, preface},
	} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lis.Close() })
		n := fallbackNode(t, &logCapture{}, func(cfg *Config) {
			cfg.Fallback.APIKeyEnv = ""
			cfg.Fallback.TLS = c.tls
			cfg.Fallback.GRPCNodes = []string{c.scheme + lis.Addr().String()}
		})
		if _, err := n.upstreams(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			for i := len(n.closers) - 1; i >= 0; i-- {
				_ = n.closers[i]()
			}
			n.closers = nil
		})
		_ = lis.(*net.TCPListener).SetDeadline(time.Now().Add(5 * time.Second))
		conn, err := lis.Accept()
		if err != nil {
			t.Fatal(err)
		}
		first := make([]byte, 1)
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err = io.ReadFull(conn, first)
		_ = conn.Close()
		if err != nil || first[0] != c.want {
			t.Errorf("%q with tls %v: first byte %#x, want %#x (%v)", c.scheme, c.tls, first[0], c.want, err)
		}
	}
}
