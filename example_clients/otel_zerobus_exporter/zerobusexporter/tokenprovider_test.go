package zerobusexporter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTokenProvider(t *testing.T) {
	// A 6 KB token: longer than the 4,096 bytes the SDK's own provider reads.
	token := strings.Repeat("t", 6000)
	var mints atomic.Int32
	var form url.Values
	code := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mints.Add(1)
		require.Equal(t, "/oidc/v1/token", r.URL.Path)
		user, pass, ok := r.BasicAuth()
		require.True(t, ok)
		assert.Equal(t, "id", user)
		assert.Equal(t, "placeholder", pass)
		require.NoError(t, r.ParseForm())
		form = r.PostForm
		w.WriteHeader(code)
		if code != http.StatusOK {
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": token, "expires_in": 3600, "token_type": "Bearer"})
	}))
	defer srv.Close()

	p, err := newTokenProvider(srv.URL+"/", "https://1234.zerobus.example.com", "id", "placeholder", nil)
	require.NoError(t, err)
	now := time.Unix(1700000000, 0)
	p.now = func() time.Time { return now }
	ctx := context.Background()

	h, err := p.GetHeaders(ctx, "cat.sch.tbl")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"authorization": "Bearer " + token}, h)
	assert.Equal(t, "client_credentials", form.Get("grant_type"))
	assert.Equal(t, "all-apis", form.Get("scope"))
	assert.Equal(t, "api://databricks/workspaces/1234/zerobusDirectWriteApi", form.Get("resource"))
	assert.JSONEq(t, `[{"type":"unity_catalog_privileges","privileges":["USE CATALOG"],"object_type":"CATALOG","object_full_path":"cat"},
		{"type":"unity_catalog_privileges","privileges":["USE SCHEMA"],"object_type":"SCHEMA","object_full_path":"cat.sch"},
		{"type":"unity_catalog_privileges","privileges":["SELECT","MODIFY"],"object_type":"TABLE","object_full_path":"cat.sch.tbl"}]`,
		form.Get("authorization_details"))

	// Cached until 5 minutes before expiry.
	now = now.Add(54 * time.Minute)
	_, err = p.GetHeaders(ctx, "cat.sch.tbl")
	require.NoError(t, err)
	assert.EqualValues(t, 1, mints.Load())
	now = now.Add(time.Minute + time.Second)
	_, err = p.GetHeaders(ctx, "cat.sch.tbl")
	require.NoError(t, err)
	assert.EqualValues(t, 2, mints.Load())

	// Invalidate forces a new mint.
	p.Invalidate(ctx, "cat.sch.tbl")
	_, err = p.GetHeaders(ctx, "cat.sch.tbl")
	require.NoError(t, err)
	assert.EqualValues(t, 3, mints.Load())

	// A 401 is an authentication rejection; a 503 has no gRPC status (transient).
	p.Invalidate(ctx, "cat.sch.tbl")
	code = http.StatusUnauthorized
	_, err = p.GetHeaders(ctx, "cat.sch.tbl")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.NotContains(t, err.Error(), "placeholder")
	code = http.StatusServiceUnavailable
	_, err = p.GetHeaders(ctx, "cat.sch.tbl")
	require.Error(t, err)
	assert.Equal(t, codes.Unknown, status.Code(err))

	_, err = p.GetHeaders(ctx, "not-three-parts")
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = newTokenProvider(srv.URL, "https://", "id", "placeholder", nil)
	assert.Error(t, err)
}
