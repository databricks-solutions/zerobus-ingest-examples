package zerobusexporter // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// tokenProvider is the stream's HeadersProvider. It mints the same
// table-scoped OAuth token as the SDK's own provider (client credentials,
// scope all-apis, the zerobusDirectWriteApi resource and the table's Unity
// Catalog privileges as authorization_details). It exists because the pure-Go
// SDK v0.1.0 reads at most 4,096 bytes of the token response
// (maxTokenResponseBytes in purego/internal/auth/oauth.go), and workspaces can
// return longer ones, which the SDK then fails to parse. The SDK still decides
// when to call it: on every stream open and recovery, after Invalidate on an
// authentication rejection.
type tokenProvider struct {
	tokenURL, clientID, clientSecret, audience string
	client                                     *http.Client

	mu      sync.Mutex
	token   string
	refresh time.Time
	now     func() time.Time
}

const (
	maxTokenResponse = 1 << 20
	refreshBuffer    = 5 * time.Minute
	tokenHTTPTimeout = 30 * time.Second
)

func newTokenProvider(workspaceURL, endpoint, clientID, clientSecret string, client *http.Client) (*tokenProvider, error) {
	u, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil {
		return nil, err
	}
	id, _, _ := strings.Cut(u.Hostname(), ".")
	if id == "" {
		return nil, fmt.Errorf("endpoint %q has no workspace ID as its first host label", endpoint)
	}
	if client == nil {
		client = &http.Client{Timeout: tokenHTTPTimeout}
	}
	c := *client
	// Never follow a redirect with client credentials attached.
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &tokenProvider{
		tokenURL:     strings.TrimRight(strings.TrimSpace(workspaceURL), "/") + "/oidc/v1/token",
		clientID:     clientID,
		clientSecret: clientSecret,
		audience:     "api://databricks/workspaces/" + id + "/zerobusDirectWriteApi",
		client:       &c,
		now:          time.Now,
	}, nil
}

// GetHeaders returns the authorization header, minting a token when the cached
// one is missing or due for refresh. The SDK sets the table-name header itself.
func (p *tokenProvider) GetHeaders(ctx context.Context, table string) (map[string]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.token == "" || !p.now().Before(p.refresh) {
		tok, ttl, err := p.mint(ctx, table)
		if err != nil {
			return nil, err
		}
		buf := refreshBuffer
		if ttl/2 < buf {
			buf = ttl / 2
		}
		p.token, p.refresh = tok, p.now().Add(ttl-buf)
	}
	return map[string]string{"authorization": "Bearer " + p.token}, nil
}

// Invalidate drops the cached token, so the next GetHeaders mints a new one.
func (p *tokenProvider) Invalidate(context.Context, string) {
	p.mu.Lock()
	p.token = ""
	p.mu.Unlock()
}

type ucPrivilege struct {
	Type           string   `json:"type"`
	Privileges     []string `json:"privileges"`
	ObjectType     string   `json:"object_type"`
	ObjectFullPath string   `json:"object_full_path"`
}

func (p *tokenProvider) mint(ctx context.Context, table string) (string, time.Duration, error) {
	parts := strings.Split(strings.TrimSpace(table), ".")
	if len(parts) != 3 {
		return "", 0, status.Errorf(codes.InvalidArgument, "table %q is not catalog.schema.table", table)
	}
	details, _ := json.Marshal([]ucPrivilege{
		{"unity_catalog_privileges", []string{"USE CATALOG"}, "CATALOG", parts[0]},
		{"unity_catalog_privileges", []string{"USE SCHEMA"}, "SCHEMA", parts[0] + "." + parts[1]},
		{"unity_catalog_privileges", []string{"SELECT", "MODIFY"}, "TABLE", strings.Join(parts, ".")},
	})
	form := url.Values{
		"grant_type":            {"client_credentials"},
		"scope":                 {"all-apis"},
		"resource":              {p.audience},
		"authorization_details": {string(details)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, status.Error(codes.InvalidArgument, err.Error())
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(p.clientID, p.clientSecret)
	resp, err := p.client.Do(req)
	if err != nil {
		// Network errors and timeouts are transient: no gRPC status, so the
		// SDK retries the open within its recovery budget.
		return "", 0, fmt.Errorf("token request: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenResponse))
	if err != nil {
		return "", 0, fmt.Errorf("token response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var e struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(raw, &e)
		msg := fmt.Sprintf("token endpoint returned HTTP %d %s", resp.StatusCode, e.Error)
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			return "", 0, errors.New(msg)
		}
		return "", 0, status.Error(codes.Unauthenticated, msg)
	}
	var body struct {
		AccessToken string          `json:"access_token"`
		ExpiresIn   json.RawMessage `json:"expires_in"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || strings.TrimSpace(body.AccessToken) == "" {
		return "", 0, status.Error(codes.Unauthenticated, "token response has no access_token")
	}
	secs := 3600.0
	var n json.Number
	if json.Unmarshal(body.ExpiresIn, &n) == nil {
		if f, err := n.Float64(); err == nil && f > 0 {
			secs = f
		}
	} else if s := ""; json.Unmarshal(body.ExpiresIn, &s) == nil {
		var f float64
		if _, err := fmt.Sscan(s, &f); err == nil && f > 0 {
			secs = f
		}
	}
	return body.AccessToken, time.Duration(secs * float64(time.Second)), nil
}
