package serverapp

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"tidb-graphql/internal/config"
	"tidb-graphql/internal/middleware"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A GraphQL request changes its write deadline, so everything that wraps the response has to allow it.
func TestWrappersAllowWriteDeadlines(t *testing.T) {
	cfg := &config.Config{Server: config.ServerConfig{
		ResponseTimeout: time.Minute, CORSEnabled: true, CORSAllowedOrigins: []string{"*"}, RateLimitEnabled: true, RateLimitRPS: 100, RateLimitBurst: 100,
	}}
	cfg.Observability.MetricsEnabled, cfg.Observability.TracingEnabled = true, true
	var deadlineErr error
	h := http.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		deadlineErr = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	}))
	signIn, err := middleware.AdminTokenAuthMiddleware(middleware.AdminTokenAuthConfig{Token: "token"})
	require.NoError(t, err)
	h = wrapHTTPHandler(cfg, testLogger(), middleware.LoggingMiddleware(testLogger())(signIn(h)))

	server, _, err := buildServer(cfg, testLogger(), h, "")
	require.NoError(t, err)
	assert.Equal(t, time.Minute, server.WriteTimeout)
	s := httptest.NewServer(server.Handler)
	defer s.Close()
	r, err := http.NewRequest(http.MethodPost, s.URL+"/graphql", nil)
	require.NoError(t, err)
	r.Header.Set("Origin", "https://example.com")
	r.Header.Set("X-Admin-Token", "token")
	response, err := s.Client().Do(r)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, http.StatusOK, response.StatusCode)
	assert.NoError(t, deadlineErr)
}

// Other endpoints keep the server's deadline, which includes the time that they take.
func TestHealthKeepsTheServersDeadline(t *testing.T) {
	for _, late := range []bool{false, true} {
		db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
		require.NoError(t, err)
		ping := mock.ExpectPing()
		if late {
			ping.WillDelayFor(600 * time.Millisecond)
		}
		cfg := &config.Config{Server: config.ServerConfig{ResponseTimeout: 300 * time.Millisecond, GraphQLTimeout: time.Minute, HealthCheckTimeout: time.Minute}}
		router := buildRouter(cfg, testLogger(), db, http.NotFoundHandler(), nil, nil)
		server, _, err := buildServer(cfg, testLogger(), wrapHTTPHandler(cfg, testLogger(), router), "")
		require.NoError(t, err)
		s := httptest.NewUnstartedServer(server.Handler)
		s.Config.WriteTimeout = server.WriteTimeout
		s.Start()
		response, err := s.Client().Get(s.URL + "/health")
		if err == nil {
			_ = response.Body.Close()
		}
		assert.Equal(t, late, err != nil, "%v", err)
		s.Close()
		_ = db.Close()
	}
}
