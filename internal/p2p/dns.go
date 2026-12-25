package p2p

// EIP-1459 style node lists as published by java-tron (p2p/dns/tree).

import (
	"context"
	"encoding/base32"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"google.golang.org/protobuf/proto"

	pbp2p "github.com/kslamph/gotron/pb/p2p"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

const (
	treeScheme     = "tree://"
	rootPrefix     = "tree-root-v1:"
	branchPrefix   = "tree-branch:"
	nodesPrefix    = "nodes:"
	entryHashLen   = 26
	maxTreeEntries = 1024
)

var b32 = base32.StdEncoding.WithPadding(base32.NoPadding)

// TXTResolver looks up TXT records, joining the strings of each record.
type TXTResolver func(ctx context.Context, name string) ([]string, error)

type treeLink struct {
	domain string
	signer tron.Address
}

func parseTreeURL(u string) (treeLink, error) {
	key, domain, ok := strings.Cut(strings.TrimPrefix(u, treeScheme), "@")
	if !ok || !strings.HasPrefix(u, treeScheme) || domain == "" {
		return treeLink{}, fmt.Errorf("p2p: bad tree url %q", u)
	}
	raw, err := b32.DecodeString(key)
	if err != nil {
		return treeLink{}, fmt.Errorf("p2p: tree public key: %w", err)
	}
	pub, err := secp256k1.ParsePubKey(raw)
	if err != nil {
		return treeLink{}, fmt.Errorf("p2p: tree public key: %w", err)
	}
	addr, err := crypto.AddressFromPubKeyBytes(pub.SerializeUncompressed())
	if err != nil {
		return treeLink{}, err
	}
	return treeLink{domain, addr}, nil
}

func decodeBase64URL(s string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
}

func entryHash(txt string) string {
	h := crypto.Keccak256([]byte(txt))
	return b32.EncodeToString(h[:16])[:entryHashLen]
}

func validEntryHash(s string) bool {
	if len(s) != entryHashLen {
		return false
	}
	// 26 characters carry 130 bits; pad to a decodable length.
	_, err := b32.DecodeString(s + "AAAAAA")
	return err == nil
}

// rootSigningText is protobuf-java's TextFormat of DnsRoot.TreeRoot, which is
// what java-tron signs. The values are base32, so no escaping applies.
func rootSigningText(r *pbp2p.DnsRoot_TreeRoot) string {
	var b strings.Builder
	if len(r.ERoot) > 0 {
		fmt.Fprintf(&b, "eRoot: \"%s\"\n", r.ERoot)
	}
	if len(r.LRoot) > 0 {
		fmt.Fprintf(&b, "lRoot: \"%s\"\n", r.LRoot)
	}
	if r.Seq != 0 {
		b.WriteString("seq: " + strconv.Itoa(int(r.Seq)) + "\n")
	}
	return b.String()
}

// parseRoot verifies the signature and returns the node subtree hash.
func parseRoot(txt string, signer tron.Address) (string, error) {
	raw, err := decodeBase64URL(strings.TrimPrefix(txt, rootPrefix))
	if err != nil {
		return "", fmt.Errorf("p2p: tree root: %w", err)
	}
	var root pbp2p.DnsRoot
	if err := proto.Unmarshal(raw, &root); err != nil {
		return "", fmt.Errorf("p2p: tree root: %w", err)
	}
	tr := root.GetTreeRoot()
	if tr == nil || !validEntryHash(string(tr.ERoot)) || !validEntryHash(string(tr.LRoot)) {
		return "", errors.New("p2p: tree root has invalid subtree hashes")
	}
	sig, err := decodeBase64URL(string(root.Signature))
	if err != nil {
		return "", fmt.Errorf("p2p: tree root signature: %w", err)
	}
	got, err := crypto.RecoverAddress(crypto.Keccak256([]byte(rootSigningText(tr))), sig)
	if err != nil {
		return "", fmt.Errorf("p2p: tree root signature: %w", err)
	}
	if got != signer {
		return "", errors.New("p2p: tree root signed by another key")
	}
	return string(tr.ERoot), nil
}

func parseNodes(txt string) ([]*pbp2p.Endpoint, error) {
	raw, err := decodeBase64URL(strings.ReplaceAll(strings.TrimPrefix(txt, nodesPrefix), `"`, ""))
	if err != nil {
		return nil, fmt.Errorf("p2p: tree nodes: %w", err)
	}
	var eps pbp2p.EndPoints
	if err := proto.Unmarshal(raw, &eps); err != nil {
		return nil, fmt.Errorf("p2p: tree nodes: %w", err)
	}
	return eps.Nodes, nil
}

// endpointAddr returns "host:port" for a dialable IP endpoint.
func endpointAddr(e *pbp2p.Endpoint) (string, bool) {
	ip := net.ParseIP(string(e.Address))
	if ip == nil {
		ip = net.ParseIP(string(e.AddressIpv6))
	}
	if ip == nil || ip.IsUnspecified() || ip.IsMulticast() || ip.Equal(net.IPv4bcast) || e.Port <= 0 || e.Port > 65535 {
		return "", false
	}
	return net.JoinHostPort(ip.String(), strconv.Itoa(int(e.Port))), true
}

// ResolveTree walks the node subtree of a tree:// URL until it has at least
// limit addresses, visiting branches in random order. The root signature and
// every entry hash are verified. A nil resolver uses the system DNS. Link
// subtrees are not followed.
func ResolveTree(ctx context.Context, url string, limit int, lookup TXTResolver) ([]string, error) {
	link, err := parseTreeURL(url)
	if err != nil {
		return nil, err
	}
	if lookup == nil {
		lookup = net.DefaultResolver.LookupTXT
	}
	txts, err := lookup(ctx, link.domain)
	if err != nil {
		return nil, fmt.Errorf("p2p: tree root lookup: %w", err)
	}
	var eroot string
	err = errors.New("p2p: no tree root record")
	for _, txt := range txts {
		if strings.HasPrefix(txt, rootPrefix) {
			if eroot, err = parseRoot(txt, link.signer); err == nil {
				break
			}
		}
	}
	if err != nil {
		return nil, err
	}

	queue := []string{eroot}
	visited := map[string]bool{}
	var out []string
	var lastErr error
	for len(queue) > 0 && len(out) < limit && len(visited) < maxTreeEntries {
		if ctx.Err() != nil {
			lastErr = ctx.Err()
			break
		}
		i := rand.IntN(len(queue))
		hash := queue[i]
		queue[i] = queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		if visited[hash] || !validEntryHash(hash) {
			continue
		}
		visited[hash] = true
		txts, err := lookup(ctx, hash+"."+link.domain)
		if err != nil {
			lastErr = err
			continue
		}
		txt := strings.Join(txts, "")
		if entryHash(txt) != hash {
			lastErr = fmt.Errorf("p2p: tree entry %s hash mismatch", hash)
			continue
		}
		switch {
		case strings.HasPrefix(txt, branchPrefix):
			children := strings.Split(strings.TrimPrefix(txt, branchPrefix), ",")
			queue = append(queue, children[:min(len(children), maxTreeEntries-len(queue))]...)
		case strings.HasPrefix(txt, nodesPrefix):
			nodes, err := parseNodes(txt)
			if err != nil {
				lastErr = err
				continue
			}
			for _, n := range nodes {
				if a, ok := endpointAddr(n); ok {
					out = append(out, a)
				}
			}
		}
	}
	if len(out) == 0 && lastErr != nil {
		return nil, lastErr
	}
	return out, nil
}
