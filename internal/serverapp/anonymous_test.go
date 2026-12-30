package serverapp

import (
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"tidb-graphql/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// allow_anonymous never makes a token optional.
func TestOIDCNeedsATokenEvenIfAnonymousIsAllowed(t *testing.T) {
	var issuer *httptest.Server
	issuer = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": issuer.URL, "jwks_uri": issuer.URL + "/jwks"})
	}))
	defer issuer.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: issuer.Certificate().Raw}), 0o600))
	for _, allowed := range []bool{false, true} {
		cfg := &config.Config{Server: config.ServerConfig{Auth: config.AuthConfig{
			AllowAnonymous: allowed, OIDCEnabled: true, OIDCIssuerURL: issuer.URL, OIDCAudience: "a", OIDCCAFile: ca,
		}}}
		handler, err := buildGraphQLHandler(cfg, testLogger(), nil, nil, nil, nil, nil)
		require.NoError(t, err)
		for _, token := range []string{"", "Bearer wrong"} {
			r := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{__typename}"}`))
			r.Header.Set("Authorization", token)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			assert.Equal(t, http.StatusUnauthorized, w.Code)
		}
	}
}
