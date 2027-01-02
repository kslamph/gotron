package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	tronlib "github.com/kslamph/tronlib/v2"
	txtx "github.com/kslamph/tronlib/v2/tx"
)

// Deterministic test signers (never used outside this suite).
var (
	aliceKey   = testSigner(0x11)
	bobKey     = testSigner(0x22)
	carolKey   = testSigner(0x33)
	daveKey    = testSigner(0x44)
	charlieKey = testSigner(0x66)
)

func testSigner(b byte) tronlib.Signer {
	s, err := tronlib.KeyFromHex(hex.EncodeToString(bytes.Repeat([]byte{b}, 32)))
	if err != nil {
		panic(err)
	}
	return s
}

func alice() tronlib.Address   { return aliceKey.Address() }
func bob() tronlib.Address     { return bobKey.Address() }
func carol() tronlib.Address   { return carolKey.Address() }
func dave() tronlib.Address    { return daveKey.Address() }
func charlie() tronlib.Address { return charlieKey.Address() }

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// --- node process management ----------------------------------------------
//
// The gotron node runs in a child process (cmd/nodehelper): gotron's and
// tronlib's generated protobufs cannot coexist in one binary (both
// register java-tron "protocol" files under different Go packages), so
// the suite talks to a real node over its real gateways.

var (
	nodehelperOnce sync.Once
	nodehelperPath string
	nodehelperErr  error
)

func e2eRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Dir(file)
}

func buildNodehelper(t *testing.T) string {
	t.Helper()
	nodehelperOnce.Do(func() {
		root, err := filepath.Abs(e2eRoot(t))
		if err != nil {
			nodehelperErr = err
			return
		}
		out := filepath.Join(os.TempDir(), fmt.Sprintf("gotron-nodehelper-%d", os.Getpid()))
		cmd := exec.Command("go", "build", "-race", "-o", out, "./cmd/nodehelper")
		cmd.Dir = root
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			nodehelperErr = fmt.Errorf("build nodehelper: %w: %s", err, stderr.String())
			return
		}
		nodehelperPath = out
	})
	if nodehelperErr != nil {
		t.Fatal(nodehelperErr)
	}
	return nodehelperPath
}

type nodeProc struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	encMu   sync.Mutex
	enc     *json.Encoder
	mu      sync.Mutex
	pending map[int64]chan map[string]any
	nextID  int64

	GRPC         string
	GRPCSolidity string
	HTTP         string
	JSONRPC      string
	GenesisID    string
	ChainID      uint64

	BlockEvents   chan map[string]any
	LogEvents     chan map[string]any
	PendingEvents chan map[string]any
}

type readyInfo struct {
	Type         string `json:"type"`
	GRPC         string `json:"grpc"`
	GRPCSolidity string `json:"grpc_solidity"`
	HTTP         string `json:"http"`
	JSONRPC      string `json:"jsonrpc"`
	GenesisID    string `json:"genesis_id"`
	ChainID      uint64 `json:"chain_id"`
}

func startNodeProc(t *testing.T, args ...string) *nodeProc {
	t.Helper()
	bin := buildNodehelper(t)
	cmd := exec.Command(bin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nodehelper: %v", err)
	}
	p := &nodeProc{
		cmd: cmd, stdin: stdin, enc: json.NewEncoder(stdin),
		pending:       map[int64]chan map[string]any{},
		BlockEvents:   make(chan map[string]any, 256),
		LogEvents:     make(chan map[string]any, 256),
		PendingEvents: make(chan map[string]any, 256),
	}
	lines := make(chan string, 512)
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()

	// First line is the ready banner.
	select {
	case line, ok := <-lines:
		if !ok {
			t.Fatalf("nodehelper exited before ready (args %v)", args)
		}
		var r readyInfo
		if err := json.Unmarshal([]byte(line), &r); err != nil || r.Type != "ready" {
			t.Fatalf("bad ready line %q: %v", line, err)
		}
		p.GRPC, p.GRPCSolidity, p.HTTP, p.JSONRPC = r.GRPC, r.GRPCSolidity, r.HTTP, r.JSONRPC
		p.GenesisID, p.ChainID = r.GenesisID, r.ChainID
	case <-time.After(30 * time.Second):
		t.Fatalf("nodehelper not ready in 30s (args %v)", args)
	}

	go p.demux(lines)
	t.Cleanup(func() { p.stop() })
	return p
}

func (p *nodeProc) demux(lines <-chan string) {
	for line := range lines {
		var msg map[string]any
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			continue
		}
		if ev, _ := msg["event"].(string); ev != "" {
			switch ev {
			case "block":
				select {
				case p.BlockEvents <- msg:
				default:
				}
			case "log":
				select {
				case p.LogEvents <- msg:
				default:
				}
			case "pending":
				select {
				case p.PendingEvents <- msg:
				default:
				}
			default:
				// stream_error and friends: surface via stderr-ish log line
				fmt.Fprintf(os.Stderr, "nodehelper event: %s\n", line)
			}
			continue
		}
		if idf, ok := msg["id"].(float64); ok {
			p.mu.Lock()
			ch := p.pending[int64(idf)]
			p.mu.Unlock()
			if ch != nil {
				select {
				case ch <- msg:
				default:
				}
			}
		}
	}
}

// call sends a control command and waits for its response.
func (p *nodeProc) call(t *testing.T, fields map[string]any) map[string]any {
	t.Helper()
	p.mu.Lock()
	p.nextID++
	id := p.nextID
	ch := make(chan map[string]any, 1)
	p.pending[id] = ch
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.pending, id)
		p.mu.Unlock()
	}()
	fields["id"] = id
	p.encMu.Lock()
	err := p.enc.Encode(fields)
	p.encMu.Unlock()
	if err != nil {
		t.Fatalf("nodehelper command %v: %v", fields["cmd"], err)
	}
	select {
	case resp := <-ch:
		if ok, _ := resp["ok"].(bool); !ok {
			t.Fatalf("nodehelper command %v failed: %v", fields["cmd"], resp["error"])
		}
		return resp
	case <-time.After(30 * time.Second):
		t.Fatalf("nodehelper command %v timed out", fields["cmd"])
	}
	return nil
}

func (p *nodeProc) stop() {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- p.cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		_ = p.cmd.Process.Kill()
		<-done
	}
	_ = p.stdin.Close()
}

// recvEvent waits for the next event of a kind matching pred.
func recvEvent(t *testing.T, ch <-chan map[string]any, what string, pred func(map[string]any) bool) map[string]any {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case ev := <-ch:
			if pred == nil || pred(ev) {
				return ev
			}
			t.Logf("skipping %s event: %v", what, ev)
		case <-deadline:
			t.Fatalf("timeout waiting for %s event", what)
		}
	}
}

// startDevnet starts a devnet nodehelper process with all gateways on
// ephemeral loopback ports and a tronlib client on its main gRPC port.
// WalletSolidity shares that port in gotron, so no solidity endpoint is
// configured (single-port WaitForSolid is part of what is tested).
func startDevnet(t *testing.T) (*nodeProc, *tronlib.Client) {
	t.Helper()
	proc := startNodeProc(t,
		"-mode", "devnet",
		"-premine", fmt.Sprintf("%x=%d", alice().Bytes(), 100_000_000_000),
		"-premine", fmt.Sprintf("%x=%d", bob().Bytes(), 10_000_000_000),
	)
	cli := dialTronlib(t, proc.GRPC)
	return proc, cli
}

func dialTronlib(t *testing.T, grpcAddr string) *tronlib.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cli, err := tronlib.Dial(ctx, "grpc://"+grpcAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// broadcast broadcasts a signed tx, requires node acceptance, polls for
// inclusion and requires execution success. Returns the receipt.
func broadcast(t *testing.T, cli *tronlib.Client, signed tronlib.Tx) *tronlib.Receipt {
	t.Helper()
	ctx := testCtx(t)
	rec, err := cli.Broadcast(ctx, signed)
	if err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	if !rec.OK() {
		t.Fatalf("node rejected tx %s: code=%v node=%s revert=%q", rec.TxID, rec.Code, rec.NodeCode, rec.Revert)
	}
	final, err := cli.Wait(ctx, rec.TxID)
	if err != nil {
		t.Fatalf("wait %s: %v", rec.TxID, err)
	}
	if !final.OK() {
		t.Fatalf("tx %s failed execution: code=%v node=%s revert=%q", rec.TxID, final.Code, final.NodeCode, final.Revert)
	}
	return final
}

// broadcastSolid is broadcast + WaitForSolid.
func broadcastSolid(t *testing.T, cli *tronlib.Client, signed tronlib.Tx) *tronlib.Receipt {
	t.Helper()
	ctx := testCtx(t)
	rec, err := cli.Broadcast(ctx, signed)
	if err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	if !rec.OK() {
		t.Fatalf("node rejected tx %s: code=%v node=%s revert=%q", rec.TxID, rec.Code, rec.NodeCode, rec.Revert)
	}
	final, err := cli.WaitForSolid(ctx, rec.TxID)
	if err != nil {
		t.Fatalf("wait-for-solid %s: %v", rec.TxID, err)
	}
	if !final.OK() {
		t.Fatalf("tx %s failed execution: code=%v node=%s revert=%q", rec.TxID, final.Code, final.NodeCode, final.Revert)
	}
	return final
}

func balanceOf(t *testing.T, cli *tronlib.Client, addr tronlib.Address) tronlib.SUN {
	t.Helper()
	b, err := cli.Account(addr).Balance(testCtx(t))
	if err != nil {
		t.Fatalf("balance %s: %v", addr, err)
	}
	return b
}

// deployFullToken deploys e2e/testdata/fulltoken.hex; see deployHex.
func deployFullToken(t *testing.T, cli *tronlib.Client, owner tronlib.Signer) tronlib.Address {
	t.Helper()
	return deployHex(t, cli, owner, "FullToken", "fulltoken.hex", nil)
}

// deployHex deploys bytecode from e2e/testdata with ABI-encoded constructor
// arguments via tronlib and waits for solidification. Returns the contract
// address.
func deployHex(t *testing.T, cli *tronlib.Client, owner tronlib.Signer, name, file string, args []byte) tronlib.Address {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(e2eRoot(t), "testdata", file))
	if err != nil {
		t.Fatal(err)
	}
	code, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	deploy, err := cli.Account(owner.Address()).Deploy(testCtx(t), txtx.DeployParams{
		Name:                       name,
		Bytecode:                   append(code, args...),
		ConsumeUserResourcePercent: 100,
		OriginEnergyLimit:          10_000_000,
	})
	if err != nil {
		t.Fatalf("build deploy: %v", err)
	}
	if deploy, err = deploy.WithFeeLimit(1_000_000_000); err != nil {
		t.Fatalf("deploy fee limit: %v", err)
	}
	signed, err := deploy.Sign(owner)
	if err != nil {
		t.Fatalf("sign deploy: %v", err)
	}
	rec := broadcastSolid(t, cli, signed)
	txid, err := hex.DecodeString(rec.TxID)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := txtx.DeployAddress(txid, owner.Address())
	if err != nil {
		t.Fatalf("deploy address: %v", err)
	}
	return addr
}
