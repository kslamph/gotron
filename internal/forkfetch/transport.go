package forkfetch

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
)

// NativeUpstream reads TRON-native objects. HTTPNative implements it over
// /wallet/*; a gRPC WalletClient adapter can replace it. Missing objects are
// reported as ErrNotFound.
type NativeUpstream interface {
	Account(ctx context.Context, addr Address) (*Account, error)
	Contract(ctx context.Context, addr Address) (*Contract, error)
	AssetIssue(ctx context.Context, id string) (*AssetIssue, error)
	ChainParameters(ctx context.Context) (ChainParameters, error)
	NowBlock(ctx context.Context) (*BlockHeader, error)
	BlockByNum(ctx context.Context, num uint64) (*BlockHeader, error)
}

// StorageUpstream reads contract storage, always at latest state. BlockHash
// identifies the upstream's chain.
type StorageUpstream interface {
	StorageAt(ctx context.Context, addr Address, slot Hash) (Hash, error)
	BlockHash(ctx context.Context, num uint64) (Hash, error)
}

// HTTPConfig configures either HTTP client.
type HTTPConfig struct {
	URL    string
	Header http.Header  // e.g. TRON-PRO-API-KEY
	Client *http.Client // nil for a default client
}

const maxResponseBytes = 16 << 20

type httpPoster struct {
	url    string
	header http.Header
	client *http.Client
}

func newPoster(cfg HTTPConfig) httpPoster {
	client := &http.Client{}
	if cfg.Client != nil {
		c := *cfg.Client
		client = &c
	}
	// Go forwards custom headers such as API keys across hosts on redirect.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return httpPoster{url: cfg.URL, header: cfg.Header.Clone(), client: client}
}

// post returns the body of a 200 response.
func (p httpPoster) post(ctx context.Context, op, path string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url+path, bytes.NewReader(body))
	if err != nil {
		return nil, &UpstreamError{Op: op, Message: "invalid upstream URL"}
	}
	for k, v := range p.header {
		req.Header[http.CanonicalHeaderKey(k)] = v
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // drop the URL, it may embed a key
		}
		return nil, &UpstreamError{Op: op, Err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	switch {
	case resp.StatusCode != http.StatusOK:
		return nil, &UpstreamError{Op: op, Status: resp.StatusCode, Message: snippet(data)}
	case err != nil:
		return nil, &UpstreamError{Op: op, Status: resp.StatusCode, Err: err}
	case len(data) > maxResponseBytes:
		return nil, &UpstreamError{Op: op, Status: resp.StatusCode, Message: "response too large"}
	}
	return data, nil
}

func snippet(b []byte) string {
	if len(b) > 200 {
		b = b[:200]
	}
	return string(bytes.TrimSpace(b))
}
