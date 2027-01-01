package serverapp

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"sort"
	"strings"
	"time"

	"tidb-graphql/internal/config"
	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlhandler"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/middleware"
	"tidb-graphql/internal/observability"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/sqlutil"
	"tidb-graphql/internal/tlscert"

	"github.com/XSAM/otelsql"
	"github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

func InitLogger(cfg *config.Config) (*logging.Logger, *observability.LoggerProvider, error) {
	loggerCfg := logging.Config{
		Level:  cfg.Observability.Logging.Level,
		Format: cfg.Observability.Logging.Format,
	}
	logger := logging.NewLogger(loggerCfg)
	slog.SetDefault(logger.Logger)

	if !cfg.Observability.Logging.ExportsEnabled {
		return logger, nil, nil
	}

	logsConfig := cfg.Observability.GetLogsConfig()
	logger.Info("initializing OpenTelemetry logging",
		slog.String("service_name", cfg.Observability.ServiceName),
		slog.String("service_version", cfg.Observability.ServiceVersion),
		slog.String("environment", cfg.Observability.Environment),
		slog.String("otlp_endpoint", logsConfig.Endpoint),
		slog.String("otlp_protocol", logsConfig.Protocol),
		slog.Bool("insecure", logsConfig.Insecure),
	)

	loggerProvider, err := observability.InitLoggerProvider(observability.Config{
		ServiceName:    cfg.Observability.ServiceName,
		ServiceVersion: cfg.Observability.ServiceVersion,
		Environment:    cfg.Observability.Environment,
		OTLPConfig: observability.OTLPExporterConfig{
			Endpoint:          logsConfig.Endpoint,
			Protocol:          logsConfig.Protocol,
			Insecure:          logsConfig.Insecure,
			TLSCertFile:       logsConfig.TLSCertFile,
			TLSClientCertFile: logsConfig.TLSClientCertFile,
			TLSClientKeyFile:  logsConfig.TLSClientKeyFile,
			Headers:           logsConfig.Headers,
			Timeout:           logsConfig.Timeout,
			Compression:       logsConfig.Compression,
			RetryEnabled:      logsConfig.RetryEnabled,
			RetryMaxAttempts:  logsConfig.RetryMaxAttempts,
		},
	})
	if err != nil {
		return nil, nil, err
	}

	logger.Info("OpenTelemetry logging initialized successfully")

	loggerCfg.LoggerProvider = loggerProvider.Provider()
	logger = logging.NewLogger(loggerCfg)
	slog.SetDefault(logger.Logger)

	return logger, loggerProvider, nil
}

func initMetrics(cfg *config.Config, logger *logging.Logger) (*observability.MeterProvider, *observability.GraphQLMetrics, *observability.SchemaRefreshMetrics, *observability.SecurityMetrics, error) {
	if !cfg.Observability.MetricsEnabled {
		return nil, nil, nil, nil, nil
	}

	logger.Info("initializing OpenTelemetry metrics",
		slog.String("service_name", cfg.Observability.ServiceName),
		slog.String("service_version", cfg.Observability.ServiceVersion),
		slog.String("environment", cfg.Observability.Environment),
	)

	meterProvider, err := observability.InitMeterProvider(observability.Config{
		ServiceName:    cfg.Observability.ServiceName,
		ServiceVersion: cfg.Observability.ServiceVersion,
		Environment:    cfg.Observability.Environment,
		OTLPConfig:     observability.OTLPExporterConfig{},
	})
	if err != nil {
		return nil, nil, nil, nil, err
	}

	logger.Info("OpenTelemetry metrics initialized successfully")

	graphqlMetrics, err := observability.InitMetrics(logger.Logger)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	schemaRefreshMetrics, err := observability.InitSchemaRefreshMetrics(logger.Logger)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	securityMetrics, err := observability.InitSecurityMetrics()
	if err != nil {
		return nil, nil, nil, nil, err
	}
	logger.Info("security metrics initialized")

	return meterProvider, graphqlMetrics, schemaRefreshMetrics, securityMetrics, nil
}

func initTracing(cfg *config.Config, logger *logging.Logger) (*observability.TracerProvider, error) {
	if !cfg.Observability.TracingEnabled {
		return nil, nil
	}

	tracesConfig := cfg.Observability.GetTracesConfig()
	logger.Info("initializing OpenTelemetry tracing",
		slog.String("service_name", cfg.Observability.ServiceName),
		slog.String("service_version", cfg.Observability.ServiceVersion),
		slog.String("environment", cfg.Observability.Environment),
		slog.String("otlp_endpoint", tracesConfig.Endpoint),
		slog.String("otlp_protocol", tracesConfig.Protocol),
		slog.Bool("insecure", tracesConfig.Insecure),
	)

	tracerProvider, err := observability.InitTracerProvider(observability.Config{
		ServiceName:      cfg.Observability.ServiceName,
		ServiceVersion:   cfg.Observability.ServiceVersion,
		Environment:      cfg.Observability.Environment,
		TraceSampleRatio: cfg.Observability.TraceSampleRatio,
		OTLPConfig: observability.OTLPExporterConfig{
			Endpoint:          tracesConfig.Endpoint,
			Protocol:          tracesConfig.Protocol,
			Insecure:          tracesConfig.Insecure,
			TLSCertFile:       tracesConfig.TLSCertFile,
			TLSClientCertFile: tracesConfig.TLSClientCertFile,
			TLSClientKeyFile:  tracesConfig.TLSClientKeyFile,
			Headers:           tracesConfig.Headers,
			Timeout:           tracesConfig.Timeout,
			Compression:       tracesConfig.Compression,
			RetryEnabled:      tracesConfig.RetryEnabled,
			RetryMaxAttempts:  tracesConfig.RetryMaxAttempts,
		},
	})
	if err != nil {
		return nil, err
	}

	logger.Info("OpenTelemetry tracing initialized successfully")

	return tracerProvider, nil
}

const schemaPoolSize = 2

// databases are the two connection pools. They use the same account.
type databases struct {
	// requests serves GraphQL requests, health checks and startup checks. Its connections have the request time limit.
	requests *sql.DB
	// schema is for reading schemas, which can take longer than a request should.
	schema *sql.DB
	// statsReg is for the metrics of requests. It may be nil.
	statsReg interface{ Unregister() error }
}

func (d *databases) close() error {
	return errors.Join(d.requests.Close(), d.schema.Close())
}

// newConnectors returns how to connect each pool. Only requests are limited.
func newConnectors(cfg *config.Config) (requests, schema driver.Connector, err error) {
	// The server's own account might only be able to use a database after SET ROLE.
	driverConfig, err := cfg.Database.DriverConfig(!cfg.Server.Auth.DBRoleEnabled)
	if err != nil {
		return nil, nil, err
	}
	requests, err = config.NewRequestConnector(driverConfig, cfg.Server.GraphQLTimeout)
	if err != nil {
		return nil, nil, err
	}
	schema, err = mysql.NewConnector(driverConfig)
	return requests, schema, err
}

func connectDB(cfg *config.Config, logger *logging.Logger) (*databases, error) {
	requestConnector, schemaConnector, err := newConnectors(cfg)
	if err != nil {
		return nil, err
	}

	if cfg.Observability.MetricsEnabled || cfg.Observability.TracingEnabled {
		opts := []otelsql.Option{
			otelsql.WithAttributes(semconv.DBSystemMySQL),
		}

		if cfg.Observability.TracingEnabled {
			opts = append(opts, otelsql.WithSpanOptions(otelsql.SpanOptions{
				DisableErrSkip: true,
			}))
		}

		if cfg.Observability.SQLCommenterEnabled && cfg.Observability.TracingEnabled {
			opts = append(opts, otelsql.WithSQLCommenter(true))
			logger.Info("SQLCommenter enabled - trace context will be injected into SQL queries")
		} else if cfg.Observability.SQLCommenterEnabled && !cfg.Observability.TracingEnabled {
			logger.Warn("SQLCommenter requires tracing to be enabled - skipping SQLCommenter")
		}

		dbs := &databases{requests: otelsql.OpenDB(requestConnector, opts...), schema: otelsql.OpenDB(schemaConnector, opts...)}
		if cfg.Observability.MetricsEnabled {
			dbs.statsReg, err = otelsql.RegisterDBStatsMetrics(dbs.requests, otelsql.WithAttributes(semconv.DBSystemMySQL))
			if err != nil {
				logger.Warn("failed to register DB stats metrics", slog.String("error", err.Error()))
			}
		}

		logger.Info("database instrumentation enabled",
			slog.Bool("metrics", cfg.Observability.MetricsEnabled),
			slog.Bool("tracing", cfg.Observability.TracingEnabled),
			slog.Bool("sqlcommenter", cfg.Observability.SQLCommenterEnabled && cfg.Observability.TracingEnabled),
		)
		return dbs, nil
	}

	return &databases{requests: sql.OpenDB(requestConnector), schema: sql.OpenDB(schemaConnector)}, nil
}

func configureDatabase(ctx context.Context, cfg *config.Config, logger *logging.Logger, dbs *databases, effectiveDatabase string, databases []string, databaseSource string, dsnPresent bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	db := dbs.requests
	db.SetMaxOpenConns(cfg.Database.Pool.MaxOpen)
	db.SetMaxIdleConns(cfg.Database.Pool.MaxIdle)
	db.SetConnMaxLifetime(cfg.Database.Pool.MaxLifetime)
	// A refresh uses one connection at a time, so a manual one can overlap a scheduled one.
	dbs.schema.SetMaxOpenConns(schemaPoolSize)
	dbs.schema.SetMaxIdleConns(1)
	dbs.schema.SetConnMaxLifetime(cfg.Database.Pool.MaxLifetime)

	if err := waitForDatabase(ctx, cfg, logger, db, databases); err != nil {
		return err
	}

	logger.Info("connected to database",
		slog.String("database_effective", effectiveDatabase),
		slog.String("database_source", databaseSource),
		slog.Bool("dsn_present", dsnPresent),
		slog.Int("pool_max_open", cfg.Database.Pool.MaxOpen),
		slog.Int("pool_max_idle", cfg.Database.Pool.MaxIdle),
		slog.Duration("pool_max_lifetime", cfg.Database.Pool.MaxLifetime),
	)
	return nil
}

func waitForDatabase(ctx context.Context, cfg *config.Config, logger *logging.Logger, db *sql.DB, databases []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := cfg.Database.ConnectionTimeout
	interval := cfg.Database.ConnectionRetryInterval

	// Helper to attempt connection
	tryConnect := func() error {
		if cfg.Server.Auth.DBRoleEnabled {
			return verifyRoleDatabaseAccess(ctx, cfg, db, databases)
		}
		return db.PingContext(ctx)
	}

	// If timeout is 0, try once and fail immediately (backward-compatible)
	if timeout == 0 {
		err := tryConnect()
		return cmp.Or(cfg.Database.TLSError(err), err)
	}

	deadline := time.Now().Add(timeout)
	attempt := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		attempt++
		err := tryConnect()

		if err == nil {
			if attempt > 1 {
				logger.Info("database connection established", slog.Int("attempts", attempt))
			}
			return nil
		}

		if tlsErr := cfg.Database.TLSError(err); tlsErr != nil {
			return tlsErr
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("database not available after %v: %w", timeout, err)
		}

		logger.Warn("database not ready, retrying...",
			slog.Int("attempt", attempt),
			slog.Duration("retry_in", interval),
			slog.String("error", err.Error()),
		)
		time.Sleep(interval)

		// Exponential backoff, capped at 30s
		interval = min(interval*2, 30*time.Second)
	}
}

// verifyRoleDatabaseAccess verifies that the current user can access each of the
// provided databases using the configured introspection role. In single-database
// mode databases contains one entry; in multi-database mode it contains all of them.
func verifyRoleDatabaseAccess(ctx context.Context, cfg *config.Config, db *sql.DB, databases []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("failed to acquire connection: %w", err)
	}
	defer func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), "SET ROLE DEFAULT")
		_ = conn.Close()
	}()

	if cfg.Server.Auth.DBRoleIntrospectionRole != "" {
		if _, err := conn.ExecContext(ctx, "SET ROLE NONE"); err != nil {
			return fmt.Errorf("failed to clear roles before introspection: %w", err)
		}
		setRoleSQL := fmt.Sprintf("SET ROLE %s", sqlutil.QuoteIdentifier(cfg.Server.Auth.DBRoleIntrospectionRole))
		if _, err := conn.ExecContext(ctx, setRoleSQL); err != nil {
			return fmt.Errorf("failed to set introspection role %s: %w", cfg.Server.Auth.DBRoleIntrospectionRole, err)
		}
	}

	// Verify access to each configured database.
	for _, dbName := range databases {
		if dbName == "" {
			continue
		}
		useSQL := fmt.Sprintf("USE %s", sqlutil.QuoteIdentifier(dbName))
		if _, err := conn.ExecContext(ctx, useSQL); err != nil {
			return fmt.Errorf("failed to select database %s: %w", dbName, err)
		}
		if _, err := conn.ExecContext(ctx, "SELECT 1"); err != nil {
			return fmt.Errorf("failed to validate database access for %s: %w", dbName, err)
		}
	}

	// Fallback when no explicit databases provided: just ping.
	if len(databases) == 0 {
		if _, err := conn.ExecContext(ctx, "SELECT 1"); err != nil {
			return fmt.Errorf("failed to validate database access: %w", err)
		}
	}

	return nil
}

func discoverRoles(ctx context.Context, db *sql.DB, logger *logging.Logger) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	availableRoles, err := introspection.DiscoverRoles(ctx, db)
	if err != nil {
		logger.Error("failed to discover database roles", slog.String("error", err.Error()))
		return nil, err
	}
	logger.Info("discovered database roles", slog.Any("roles", availableRoles))
	return availableRoles, nil
}

func resolveRoleSchemaTargets(discoveredRoles []string, includePatterns []string, excludePatterns []string, maxRoles int) ([]string, error) {
	if maxRoles <= 0 {
		return nil, fmt.Errorf("role_schema_max_roles must be greater than 0")
	}
	if len(includePatterns) == 0 {
		includePatterns = []string{"*"}
	}

	selected := make([]string, 0, len(discoveredRoles))
	seen := make(map[string]struct{}, len(discoveredRoles))
	for _, role := range discoveredRoles {
		roleName := strings.TrimSpace(role)
		if roleName == "" {
			continue
		}
		if _, exists := seen[roleName]; exists {
			continue
		}
		seen[roleName] = struct{}{}
		if !matchesAnyRolePattern(roleName, includePatterns) {
			continue
		}
		if matchesAnyRolePattern(roleName, excludePatterns) {
			continue
		}
		selected = append(selected, roleName)
	}
	sort.Strings(selected)

	if len(selected) == 0 {
		return nil, fmt.Errorf("no roles selected for schema generation after include/exclude filtering")
	}
	if len(selected) > maxRoles {
		return nil, fmt.Errorf("selected role count %d exceeds role_schema_max_roles %d", len(selected), maxRoles)
	}

	return selected, nil
}

func matchesAnyRolePattern(role string, patterns []string) bool {
	role = strings.ToLower(role)
	for _, pattern := range patterns {
		p := strings.TrimSpace(pattern)
		if p == "" {
			continue
		}
		ok, err := path.Match(strings.ToLower(p), role)
		if err != nil {
			continue
		}
		if ok {
			return true
		}
	}
	return false
}

// validateDBRolePrivileges returns an error if the database user can use any of databases without a role.
func validateDBRolePrivileges(ctx context.Context, db *sql.DB, databases []string, logger *logging.Logger) error {
	if ctx == nil {
		ctx = context.Background()
	}
	found, grants, err := introspection.OwnPrivileges(ctx, db, databases)
	if err != nil {
		logger.Error("failed to validate database user privileges", slog.String("error", err.Error()))
		return err
	}
	if len(found) > 0 {
		logger.Error("the database user has privileges of its own, which apply whatever the role is",
			slog.Any("databases", found),
			slog.Any("grants", grants),
			slog.String("hint", "revoke the user's own grants on these databases, and SHOW DATABASES, and grant what is needed to the roles. "+
				"If no grant explains it, look for another account with the same name and a different host"),
		)
		return fmt.Errorf("the database user has privileges of its own on %s, but with server.auth.db_role_enabled it must only have roles", strings.Join(found, ", "))
	}

	logger.Info("database user privileges validated for role-based authorization")
	return nil
}

func buildQueryExecutor(cfg *config.Config, db *sql.DB, availableRoles []string, effectiveDatabase string) dbexec.QueryExecutor {
	queryExecutor := dbexec.QueryExecutor(dbexec.NewStandardExecutor(db))
	if cfg.Server.Auth.DBRoleEnabled {
		// Multi-db mode: more than one database configured. In this case all table
		// references are fully qualified so a USE statement before each query is
		// unnecessary (and would be ambiguous).
		multiDB := len(cfg.Database.SchemaEntries()) > 1
		queryExecutor = dbexec.NewRoleExecutor(dbexec.RoleExecutorConfig{
			DB:           db,
			DatabaseName: effectiveDatabase,
			RoleFromCtx: func(ctx context.Context) (string, bool) {
				role, ok := middleware.DBRoleFromContext(ctx)
				return role.Role, ok && role.Validated
			},
			AllowedRoles: availableRoles,
			MultiDB:      multiDB,
		})
	}
	return dbexec.NewSnapshotExecutor(queryExecutor)
}

func startSchemaManager(ctx context.Context, cfg *config.Config, logger *logging.Logger, db *sql.DB, metrics *observability.SchemaRefreshMetrics, executor dbexec.QueryExecutor, effectiveDatabase string, availableRoles []string) (*schemarefresh.Manager, context.CancelFunc, error) {
	var roleFromCtx func(context.Context) (string, bool)
	if cfg.Server.Auth.DBRoleEnabled {
		roleFromCtx = func(ctx context.Context) (string, bool) {
			role, ok := middleware.DBRoleFromContext(ctx)
			return role.Role, ok && role.Validated
		}
	}

	// Convert config database entries to schema builder entries.
	var dbEntries []schemarefresh.DatabaseBuildEntry
	for _, entry := range cfg.Database.SchemaEntries() {
		dbEntries = append(dbEntries, schemarefresh.DatabaseBuildEntry{
			Name:      entry.Name,
			Namespace: entry.Namespace,
			Filters:   entry.Filters,
			Naming:    entry.Naming,
		})
	}

	manager, err := schemarefresh.NewManager(ctx, schemarefresh.Config{
		DB:                     db,
		DatabaseName:           effectiveDatabase,
		SchemaEntries:          dbEntries,
		DefaultLimit:           cfg.Server.GraphQLDefaultLimit,
		Logger:                 logger,
		Metrics:                metrics,
		MinInterval:            cfg.Server.SchemaRefreshMinInterval,
		MaxInterval:            cfg.Server.SchemaRefreshMaxInterval,
		Filters:                cfg.SchemaFilters,
		UUIDColumns:            cfg.TypeMappings.UUIDColumns,
		TinyInt1BooleanColumns: cfg.TypeMappings.TinyInt1BooleanColumns,
		TinyInt1IntColumns:     cfg.TypeMappings.TinyInt1IntColumns,
		Naming:                 cfg.Naming,
		VectorRequireIndex:     cfg.Server.Search.VectorRequireIndex,
		VectorMaxTopK:          cfg.Server.Search.VectorMaxTopK,
		Executor:               executor,
		IntrospectionRole:      cfg.Server.Auth.DBRoleIntrospectionRole,
		RoleSchemas:            availableRoles,
		RoleFromCtx:            roleFromCtx,
	})
	if err != nil {
		return nil, nil, err
	}

	schemaCtx, schemaCancel := context.WithCancel(context.Background())
	manager.Start(schemaCtx)

	return manager, schemaCancel, nil
}

func oidcAuthConfig(cfg *config.Config) middleware.OIDCAuthConfig {
	return middleware.OIDCAuthConfig{
		Enabled:   cfg.Server.Auth.OIDCEnabled,
		IssuerURL: cfg.Server.Auth.OIDCIssuerURL,
		Audience:  cfg.Server.Auth.OIDCAudience,
		CAFile:    cfg.Server.Auth.OIDCCAFile,
		ClockSkew: cfg.Server.Auth.OIDCClockSkew,
	}
}

func buildGraphQLHandler(cfg *config.Config, logger *logging.Logger, manager *schemarefresh.Manager, graphqlMetrics *observability.GraphQLMetrics, securityMetrics *observability.SecurityMetrics, executor dbexec.QueryExecutor, availableRoles []string) (http.Handler, error) {
	handler := gqlhandler.New(gqlhandler.Config{
		Snapshots:    manager,
		Executor:     executor,
		Metrics:      graphqlMetrics,
		MaxBodyBytes: cfg.Server.GraphQLMaxBodyBytes,
		Limits: gqlrequest.Limits{
			MaxQueryBytes: cfg.Server.GraphQLMaxQueryBytes,
			MaxSelections: cfg.Server.GraphQLMaxSelections,
		},
		CostLimits: gqlcost.Limits{
			MaxDepth:      cfg.Server.GraphQLMaxDepth,
			MaxRows:       cfg.Server.GraphQLMaxRows,
			MaxComplexity: cfg.Server.GraphQLMaxComplexity,
		},
		Timeout:         cfg.Server.GraphQLTimeout,
		MaxStatements:   cfg.Server.GraphQLMaxSQLStatements,
		ResponseTimeout: cfg.Server.ResponseTimeout,
		GraphiQL:        cfg.Server.GraphiQLEnabled,
	})

	// Middleware order: OIDC auth runs outermost, then DB role extraction.
	// DB role middleware must run after OIDC because it reads claims from the
	// validated JWT token that OIDC places in context. The chain is:
	//   request -> logging -> OIDC auth -> DB role -> GraphQL handler
	dbRoleHandler := handler
	if cfg.Server.Auth.DBRoleEnabled {
		dbRoleHandler = middleware.DBRoleMiddleware(cfg.Server.Auth.DBRoleClaimName, availableRoles)(handler)
		logger.Info("database role middleware enabled")
	}

	authHandler := dbRoleHandler
	if cfg.Server.Auth.OIDCEnabled {
		authMiddleware, err := middleware.OIDCAuthMiddleware(oidcAuthConfig(cfg), logger, securityMetrics)
		if err != nil {
			return nil, err
		}
		authHandler = authMiddleware(dbRoleHandler)
		logger.Info("OIDC auth middleware enabled")
	}

	return middleware.LoggingMiddleware(logger)(authHandler), nil
}

func buildAdminHandler(cfg *config.Config, logger *logging.Logger, manager *schemarefresh.Manager, securityMetrics *observability.SecurityMetrics) (http.Handler, error) {
	if !cfg.Server.Admin.SchemaReloadEnabled {
		logger.Info("admin schema reload endpoint disabled")
		return nil, nil
	}

	var adminHandler http.Handler = http.HandlerFunc(schemaReloadHandler(manager, securityMetrics))
	if cfg.Server.Auth.OIDCEnabled {
		adminAuthMiddleware, err := middleware.OIDCAuthMiddleware(oidcAuthConfig(cfg), logger, securityMetrics)
		if err != nil {
			return nil, err
		}
		adminHandler = adminAuthMiddleware(adminHandler)
		logger.Info("admin schema reload endpoint enabled with OIDC authentication")
	} else {
		adminAuthMiddleware, err := middleware.AdminTokenAuthMiddleware(middleware.AdminTokenAuthConfig{
			Token: cfg.Server.Admin.AuthToken,
		})
		if err != nil {
			return nil, err
		}
		adminHandler = adminAuthMiddleware(adminHandler)
		logger.Info("admin schema reload endpoint enabled with shared token authentication")
	}
	return middleware.LoggingMiddleware(logger)(adminHandler), nil
}

func buildRouter(cfg *config.Config, logger *logging.Logger, db *sql.DB, graphqlHandler http.Handler, adminHandler http.Handler, meterProvider *observability.MeterProvider) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/graphql", graphqlHandler)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/graphql", http.StatusFound)
			return
		}
		http.NotFound(w, r)
	})

	mux.HandleFunc("/health", healthHandler(db, cfg.Server.HealthCheckTimeout))
	if cfg.Server.Admin.SchemaReloadEnabled && adminHandler != nil {
		mux.Handle("/admin/reload-schema", adminHandler)
	}

	if cfg.Observability.MetricsEnabled && meterProvider != nil {
		mux.Handle("/metrics", promhttp.Handler())
		logger.Info("metrics endpoint enabled", slog.String("path", "/metrics"))
	}

	return mux
}

func wrapHTTPHandler(cfg *config.Config, logger *logging.Logger, handler http.Handler) http.Handler {
	if cfg.Observability.MetricsEnabled || cfg.Observability.TracingEnabled {
		handler = otelhttp.NewHandler(handler, "http.server",
			otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
				return httpRootSpanName(r)
			}),
			otelhttp.WithMessageEvents(otelhttp.ReadEvents, otelhttp.WriteEvents),
		)
		logger.Info("HTTP instrumentation enabled")
	}

	if cfg.Server.CORSEnabled {
		handler = middleware.CORSMiddleware(middleware.CORSConfig{
			Enabled:          cfg.Server.CORSEnabled,
			AllowedOrigins:   cfg.Server.CORSAllowedOrigins,
			AllowedMethods:   cfg.Server.CORSAllowedMethods,
			AllowedHeaders:   cfg.Server.CORSAllowedHeaders,
			ExposeHeaders:    cfg.Server.CORSExposeHeaders,
			AllowCredentials: cfg.Server.CORSAllowCredentials,
			MaxAge:           cfg.Server.CORSMaxAge,
		})(handler)
	}

	if cfg.Server.RateLimitEnabled {
		handler = middleware.RateLimitMiddleware(middleware.RateLimitConfig{
			Enabled: cfg.Server.RateLimitEnabled,
			RPS:     cfg.Server.RateLimitRPS,
			Burst:   cfg.Server.RateLimitBurst,
		})(handler)
	}

	return handler
}

func httpRootSpanName(r *http.Request) string {
	if r == nil {
		return "HTTP /*"
	}

	method := strings.TrimSpace(r.Method)
	if method == "" {
		method = "HTTP"
	}

	return method + " " + normalizeHTTPSpanRoute(r.URL.Path)
}

func normalizeHTTPSpanRoute(rawPath string) string {
	switch rawPath {
	case "/", "/graphql", "/health", "/metrics", "/admin/reload-schema":
		return rawPath
	default:
		return "/*"
	}
}

func buildServer(cfg *config.Config, logger *logging.Logger, handler http.Handler, serverAddr string) (*http.Server, tlscert.Manager, error) {
	srv := &http.Server{
		Addr:         serverAddr,
		Handler:      handler,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.ResponseTimeout,
		IdleTimeout:  cfg.Server.IdleTimeout,
	}

	var tlsManager tlscert.Manager
	tlsEnabled := cfg.Server.TLSMode != "" && cfg.Server.TLSMode != "off"
	if tlsEnabled {
		// Map tls_mode to tlscert.CertMode
		var certMode tlscert.CertMode
		switch cfg.Server.TLSMode {
		case "auto":
			certMode = tlscert.CertModeSelfSigned
		case "file":
			certMode = tlscert.CertModeFile
		default:
			certMode = tlscert.CertMode(cfg.Server.TLSMode)
		}

		tlsConfig := tlscert.Config{
			Mode:              certMode,
			CertFile:          cfg.Server.TLSCertFile,
			KeyFile:           cfg.Server.TLSKeyFile,
			SelfSignedCertDir: cfg.Server.TLSAutoCertDir,
			SelfSignedHosts:   []string{"localhost", "127.0.0.1", "::1"},
		}

		var err error
		tlsManager, err = tlscert.NewManager(tlsConfig, logger.Logger)
		if err != nil {
			return nil, nil, err
		}

		srv.TLSConfig, err = tlsManager.GetTLSConfig()
		if err != nil {
			return nil, nil, err
		}

		logger.Info("TLS enabled",
			slog.String("mode", cfg.Server.TLSMode),
			slog.String("cert_source", tlsManager.Description()))
	}

	return srv, tlsManager, nil
}

func startServer(cfg *config.Config, logger *logging.Logger, srv *http.Server, serverAddr string) chan error {
	serverErrors := make(chan error, 1)
	tlsEnabled := cfg.Server.TLSMode != "" && cfg.Server.TLSMode != "off"
	go func() {
		protocol := "http"
		if tlsEnabled {
			protocol = "https"
		}

		logAttrs := []any{
			slog.String("protocol", protocol),
			slog.String("address", serverAddr),
			slog.String("graphql_endpoint", "/graphql"),
			slog.String("health_endpoint", "/health"),
			slog.Int64("graphql_max_body_bytes", cfg.Server.GraphQLMaxBodyBytes),
			slog.Int("graphql_max_query_bytes", cfg.Server.GraphQLMaxQueryBytes),
			slog.Int("graphql_max_selections", cfg.Server.GraphQLMaxSelections),
			slog.Int("graphql_max_depth", cfg.Server.GraphQLMaxDepth),
			slog.Int("graphql_max_rows", cfg.Server.GraphQLMaxRows),
			slog.Duration("graphql_timeout", cfg.Server.GraphQLTimeout),
			slog.Int("graphql_max_sql_statements", cfg.Server.GraphQLMaxSQLStatements),
			slog.Int("graphql_max_complexity", cfg.Server.GraphQLMaxComplexity),
			slog.String("log_level", cfg.Observability.Logging.Level),
			slog.String("log_format", cfg.Observability.Logging.Format),
		}

		if cfg.Observability.MetricsEnabled {
			logAttrs = append(logAttrs, slog.String("metrics_endpoint", "/metrics"))
		}

		if cfg.Server.RateLimitEnabled {
			logAttrs = append(logAttrs,
				slog.Float64("rate_limit_rps", cfg.Server.RateLimitRPS),
				slog.Int("rate_limit_burst", cfg.Server.RateLimitBurst),
			)
		}

		if tlsEnabled {
			logAttrs = append(logAttrs,
				slog.Bool("tls_enabled", true),
				slog.String("tls_mode", cfg.Server.TLSMode))
		} else {
			logAttrs = append(logAttrs, slog.Bool("tls_enabled", false))
		}

		logger.Info("server starting", logAttrs...)

		var err error
		if tlsEnabled {
			err = srv.ListenAndServeTLS("", "")
		} else {
			err = srv.ListenAndServe()
		}

		if err != nil && err != http.ErrServerClosed {
			serverErrors <- fmt.Errorf("server failed: %w", err)
		}
	}()
	return serverErrors
}

// healthHandler returns an HTTP handler for health checks
func healthHandler(db *sql.DB, timeout time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Get logger from context (with request ID if available)
		reqLogger := logging.FromContext(r.Context())

		// Set JSON content type
		w.Header().Set("Content-Type", "application/json")

		// Check database connectivity with a short timeout
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()

		if err := db.PingContext(ctx); err != nil {
			reqLogger.Error("health check failed",
				slog.String("error", err.Error()),
				slog.String("check", "database"),
			)
			w.WriteHeader(http.StatusServiceUnavailable)
			// Return generic error message to avoid leaking internal details
			_, _ = fmt.Fprint(w, `{"status":"unhealthy","database":"failed"}`)
			return
		}

		reqLogger.Debug("health check passed")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, `{"status":"healthy","database":"ok"}`)
	}
}

func schemaReloadHandler(manager *schemarefresh.Manager, securityMetrics *observability.SecurityMetrics) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reqLogger := logging.FromContext(r.Context())
		w.Header().Set("Content-Type", "application/json")

		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			_, _ = fmt.Fprint(w, `{"error":"method not allowed"}`)
			return
		}

		// Check if user is authenticated
		authCtx, authenticated := middleware.AuthFromContext(r.Context())

		// Log admin operation with authentication context if available
		logAttrs := []any{
			slog.String("operation", "schema_reload"),
			slog.String("remote_addr", r.RemoteAddr),
			slog.Bool("authenticated", authenticated),
		}
		if authenticated {
			logAttrs = append(logAttrs,
				slog.String("authenticated_user", authCtx.Subject),
				slog.String("issuer", authCtx.Issuer),
			)
		}
		reqLogger.Info("admin endpoint accessed", logAttrs...)

		refreshCtx, refreshCancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer refreshCancel()

		if err := manager.RefreshNowContext(refreshCtx); err != nil {
			// Record failed admin operation
			if securityMetrics != nil {
				securityMetrics.RecordAdminEndpointAccess(r.Context(), "schema_reload", authenticated, false)
			}
			reqLogger.Error("schema reload failed", slog.String("error", err.Error()))
			w.WriteHeader(http.StatusInternalServerError)
			// Return generic error message to avoid leaking internal details
			_, _ = fmt.Fprint(w, `{"status":"error","message":"schema reload failed"}`)
			return
		}

		// Record successful admin operation
		if securityMetrics != nil {
			securityMetrics.RecordAdminEndpointAccess(r.Context(), "schema_reload", authenticated, true)
		}

		reqLogger.Info("schema reloaded successfully", logAttrs...)
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, `{"status":"ok"}`)
	}
}
