package schemarefresh

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"testing"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/logging"

	"github.com/DATA-DOG/go-sqlmock"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// testRoleKey is the context key the tests use to carry a role.
type testRoleKey struct{}

type structuralFingerprintFixture struct {
	tables      [][]string
	columns     [][]string
	primaryKeys [][]string
	foreignKeys [][]string
	indexes     [][]string
}

func hashRows(rows [][]string) string {
	hash := sha256.New()
	for _, row := range rows {
		for _, value := range row {
			_, _ = fmt.Fprintf(hash, "%d:%s|", len(value), value)
		}
		_, _ = hash.Write([]byte{'\n'})
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func expectedStructuralFingerprint(fixture structuralFingerprintFixture) string {
	return combineComponentHashes(map[string]string{
		"tables":       hashRows(fixture.tables),
		"columns":      hashRows(fixture.columns),
		"primary_keys": hashRows(fixture.primaryKeys),
		"foreign_keys": hashRows(fixture.foreignKeys),
		"indexes":      hashRows(fixture.indexes),
	})
}

func expectedLightweightFingerprint(rows [][]string) string {
	return combineComponentHashes(map[string]string{
		"table_timestamps": hashRows(rows),
	})
}

func rowsFromStrings(columns []string, values [][]string) *sqlmock.Rows {
	rows := sqlmock.NewRows(columns)
	for _, record := range values {
		args := make([]driver.Value, 0, len(record))
		for _, value := range record {
			args = append(args, value)
		}
		rows.AddRow(args...)
	}
	return rows
}

// expectTiDBStructuralFingerprintQueries registers sqlmock expectations for the
// five structural fingerprint queries. databaseNames is the list of schemas passed
// as IN-clause arguments; for single-db tests pass a one-element slice.
// Fixture rows must already include TABLE_SCHEMA as their first column.
func expectTiDBStructuralFingerprintQueries(mock sqlmock.Sqlmock, databaseNames []string, fixture structuralFingerprintFixture) {
	args := make([]driver.Value, len(databaseNames))
	for i, n := range databaseNames {
		args[i] = n
	}

	mock.ExpectQuery("TABLE_TYPE IN \\('BASE TABLE', 'VIEW'\\)").
		WithArgs(args...).
		WillReturnRows(rowsFromStrings(
			[]string{"TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE"},
			fixture.tables,
		))

	mock.ExpectQuery("FROM INFORMATION_SCHEMA.COLUMNS").
		WithArgs(args...).
		WillReturnRows(rowsFromStrings(
			[]string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION", "DATA_TYPE", "COLUMN_TYPE", "IS_NULLABLE", "COLUMN_DEFAULT", "EXTRA"},
			fixture.columns,
		))

	mock.ExpectQuery("CONSTRAINT_NAME = 'PRIMARY'").
		WithArgs(args...).
		WillReturnRows(rowsFromStrings(
			[]string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION"},
			fixture.primaryKeys,
		))

	mock.ExpectQuery(`(?s)COALESCE\(REFERENCED_TABLE_SCHEMA, ''\),.*REFERENCED_TABLE_NAME IS NOT NULL`).
		WithArgs(args...).
		WillReturnRows(rowsFromStrings(
			[]string{"TABLE_SCHEMA", "TABLE_NAME", "CONSTRAINT_NAME", "COLUMN_NAME", "REFERENCED_TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "REFERENCED_COLUMN_NAME", "ORDINAL_POSITION", "POSITION_IN_UNIQUE_CONSTRAINT"},
			fixture.foreignKeys,
		))

	mock.ExpectQuery("FROM INFORMATION_SCHEMA.STATISTICS").
		WithArgs(args...).
		WillReturnRows(rowsFromStrings(
			[]string{"TABLE_SCHEMA", "TABLE_NAME", "INDEX_NAME", "NON_UNIQUE", "SEQ_IN_INDEX", "COLUMN_NAME", "COLLATION", "SUB_PART", "NULLABLE", "INDEX_TYPE"},
			fixture.indexes,
		))
}

func testLogger() *logging.Logger {
	handler := slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo})
	return &logging.Logger{Logger: slog.New(handler)}
}

func testSchemaEntries(names ...string) []DatabaseBuildEntry {
	entries := make([]DatabaseBuildEntry, 0, len(names))
	for _, name := range names {
		entries = append(entries, DatabaseBuildEntry{Name: name})
	}
	return entries
}

func TestComputeFingerprint(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	// Rows now include TABLE_SCHEMA as the first column.
	fixture := structuralFingerprintFixture{
		tables: [][]string{
			{"testdb", "alpha", "BASE TABLE"},
			{"testdb", "v_alpha", "VIEW"},
		},
		columns: [][]string{
			{"testdb", "alpha", "id", "1", "bigint", "bigint(20)", "NO", "", "auto_increment"},
			{"testdb", "alpha", "name", "2", "varchar", "varchar(255)", "NO", "", ""},
			{"testdb", "v_alpha", "id", "1", "bigint", "bigint(20)", "NO", "", ""},
		},
		primaryKeys: [][]string{
			{"testdb", "alpha", "id", "1"},
		},
		foreignKeys: [][]string{
			{"testdb", "alpha", "fk_alpha_parent", "parent_id", "testdb", "parent", "id", "1", "1"},
		},
		indexes: [][]string{
			{"testdb", "alpha", "PRIMARY", "0", "1", "id", "A", "", "", "BTREE"},
			{"testdb", "alpha", "idx_name", "1", "1", "name", "A", "", "YES", "BTREE"},
		},
	}
	expectTiDBStructuralFingerprintQueries(mock, []string{"testdb"}, fixture)

	manager := &Manager{
		db:            db,
		databaseName:  "testdb",
		schemaEntries: testSchemaEntries("testdb"),
		logger:        testLogger(),
	}

	fingerprint, err := manager.computeFingerprint(t.Context())
	if err != nil {
		t.Fatalf("computeFingerprint failed: %v", err)
	}

	expected := expectedStructuralFingerprint(fixture)
	if fingerprint != expected {
		t.Fatalf("fingerprint mismatch: got %s want %s", fingerprint, expected)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestComputeFingerprint_FallsBackToLightweight(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectQuery("TABLE_TYPE IN \\('BASE TABLE', 'VIEW'\\)").
		WithArgs("testdb").
		WillReturnError(fmt.Errorf("structural query unsupported"))

	lightweightRows := [][]string{
		{"testdb", "alpha", "2025-02-01 12:00:00", "2025-02-01 12:05:00"},
	}
	mock.ExpectQuery("CREATE_TIME").
		WithArgs("testdb").
		WillReturnRows(rowsFromStrings(
			[]string{"TABLE_SCHEMA", "TABLE_NAME", "CREATE_TIME", "UPDATE_TIME"},
			lightweightRows,
		))

	manager := &Manager{
		db:            db,
		databaseName:  "testdb",
		schemaEntries: testSchemaEntries("testdb"),
		logger:        testLogger(),
	}

	fingerprint, err := manager.computeFingerprintDetails(t.Context())
	if err != nil {
		t.Fatalf("computeFingerprintDetails failed: %v", err)
	}
	if fingerprint.Mode != fingerprintModeTiDBLightweight {
		t.Fatalf("fingerprint mode mismatch: got %s want %s", fingerprint.Mode, fingerprintModeTiDBLightweight)
	}
	expected := expectedLightweightFingerprint(lightweightRows)
	if fingerprint.Value != expected {
		t.Fatalf("fingerprint mismatch: got %s want %s", fingerprint.Value, expected)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestNewManager_UsesCanonicalSchemaEntries(t *testing.T) {
	// Verifies that NewManager stores the normalized schema-entry list and uses it
	// for fingerprinting when two database entries are provided via Config.
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	fixture := structuralFingerprintFixture{
		tables: [][]string{
			{"shop", "orders", "BASE TABLE"},
			{"auth", "users", "BASE TABLE"},
		},
		columns: [][]string{
			{"shop", "orders", "id", "1", "bigint", "bigint(20)", "NO", "", "auto_increment"},
			{"auth", "users", "id", "1", "bigint", "bigint(20)", "NO", "", "auto_increment"},
		},
		primaryKeys: [][]string{
			{"shop", "orders", "id", "1"},
			{"auth", "users", "id", "1"},
		},
		foreignKeys: [][]string{},
		indexes: [][]string{
			{"shop", "orders", "PRIMARY", "0", "1", "id", "A", "", "", "BTREE"},
			{"auth", "users", "PRIMARY", "0", "1", "id", "A", "", "", "BTREE"},
		},
	}
	expectTiDBStructuralFingerprintQueries(mock, []string{"shop", "auth"}, fixture)

	// The unified schema builder introspects each configured database entry.
	for _, dbName := range []string{"shop", "auth"} {
		mock.ExpectQuery("SELECT TABLE_NAME, TABLE_TYPE, TABLE_COMMENT\\s+FROM INFORMATION_SCHEMA.TABLES").
			WithArgs(dbName).
			WillReturnRows(sqlmock.NewRows([]string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT"}))
	}

	entries := []DatabaseBuildEntry{
		{Name: "shop"},
		{Name: "auth"},
	}
	manager, err := NewManager(context.Background(), Config{
		DB:            db,
		DatabaseName:  "shop",
		SchemaEntries: entries,
		Logger:        testLogger(),
		MinInterval:   time.Second,
		MaxInterval:   2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}

	if len(manager.schemaEntries) != 2 {
		t.Errorf("expected 2 schemaEntries, got %d", len(manager.schemaEntries))
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestComputeFingerprint_MultiDatabase(t *testing.T) {
	// Verifies that in multi-db mode the fingerprint queries use IN(?,?) and that
	// rows from different databases are both included in the hash.
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	// Rows span two databases; TABLE_SCHEMA is the first column.
	fixture := structuralFingerprintFixture{
		tables: [][]string{
			{"shop", "orders", "BASE TABLE"},
			{"auth", "users", "BASE TABLE"},
		},
		columns: [][]string{
			{"shop", "orders", "id", "1", "bigint", "bigint(20)", "NO", "", "auto_increment"},
			{"auth", "users", "id", "1", "bigint", "bigint(20)", "NO", "", "auto_increment"},
		},
		primaryKeys: [][]string{
			{"shop", "orders", "id", "1"},
			{"auth", "users", "id", "1"},
		},
		foreignKeys: [][]string{},
		indexes: [][]string{
			{"shop", "orders", "PRIMARY", "0", "1", "id", "A", "", "", "BTREE"},
			{"auth", "users", "PRIMARY", "0", "1", "id", "A", "", "", "BTREE"},
		},
	}
	expectTiDBStructuralFingerprintQueries(mock, []string{"shop", "auth"}, fixture)

	manager := &Manager{
		db:            db,
		databaseName:  "shop",
		schemaEntries: testSchemaEntries("shop", "auth"),
		logger:        testLogger(),
	}

	fingerprint, err := manager.computeFingerprint(t.Context())
	if err != nil {
		t.Fatalf("computeFingerprint failed: %v", err)
	}

	expected := expectedStructuralFingerprint(fixture)
	if fingerprint != expected {
		t.Fatalf("fingerprint mismatch:\n got  %s\n want %s", fingerprint, expected)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestComputeFingerprint_MultiDatabase_LightweightFallback(t *testing.T) {
	// Verifies lightweight fallback also covers all configured databases.
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	// First structural query fails → triggers lightweight fallback.
	mock.ExpectQuery("TABLE_TYPE IN \\('BASE TABLE', 'VIEW'\\)").
		WithArgs("shop", "auth").
		WillReturnError(fmt.Errorf("structural query unsupported"))

	lightweightRows := [][]string{
		{"auth", "users", "2025-01-01 00:00:00", "2025-01-02 00:00:00"},
		{"shop", "orders", "2025-01-01 00:00:00", ""},
	}
	mock.ExpectQuery("CREATE_TIME").
		WithArgs("shop", "auth").
		WillReturnRows(rowsFromStrings(
			[]string{"TABLE_SCHEMA", "TABLE_NAME", "CREATE_TIME", "UPDATE_TIME"},
			lightweightRows,
		))

	manager := &Manager{
		db:            db,
		databaseName:  "shop",
		schemaEntries: testSchemaEntries("shop", "auth"),
		logger:        testLogger(),
	}

	details, err := manager.computeFingerprintDetails(t.Context())
	if err != nil {
		t.Fatalf("computeFingerprintDetails failed: %v", err)
	}
	if details.Mode != fingerprintModeTiDBLightweight {
		t.Fatalf("expected lightweight mode, got %q", details.Mode)
	}
	expected := expectedLightweightFingerprint(lightweightRows)
	if details.Value != expected {
		t.Fatalf("fingerprint mismatch:\n got  %s\n want %s", details.Value, expected)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSchemaInClause(t *testing.T) {
	tests := []struct {
		name          string
		databaseName  string
		schemaEntries []DatabaseBuildEntry
		wantClause    string
		wantArgs      []any
	}{
		{
			name:          "single database from schema entries",
			databaseName:  "mydb",
			schemaEntries: testSchemaEntries("mydb"),
			wantClause:    "?",
			wantArgs:      []any{"mydb"},
		},
		{
			name:          "multiple databases",
			databaseName:  "shop",
			schemaEntries: testSchemaEntries("shop", "auth"),
			wantClause:    "?,?",
			wantArgs:      []any{"shop", "auth"},
		},
		{
			name:          "fallback to databaseName when schema entries empty",
			databaseName:  "fallback",
			schemaEntries: nil,
			wantClause:    "?",
			wantArgs:      []any{"fallback"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &Manager{databaseName: tt.databaseName, schemaEntries: tt.schemaEntries}
			clause, args := m.schemaInClause()
			if clause != tt.wantClause {
				t.Errorf("clause: got %q want %q", clause, tt.wantClause)
			}
			if len(args) != len(tt.wantArgs) {
				t.Fatalf("args len: got %d want %d", len(args), len(tt.wantArgs))
			}
			for i := range args {
				if args[i] != tt.wantArgs[i] {
					t.Errorf("args[%d]: got %v want %v", i, args[i], tt.wantArgs[i])
				}
			}
		})
	}
}

func TestRefreshOnce_NoChange_BacksOff(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	tp.RegisterSpanProcessor(recorder)
	originalTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(originalTP)
	})

	fixture := structuralFingerprintFixture{
		tables: [][]string{
			{"testdb", "alpha", "BASE TABLE"},
		},
		columns: [][]string{
			{"testdb", "alpha", "id", "1", "bigint", "bigint(20)", "NO", "", "auto_increment"},
		},
		primaryKeys: [][]string{
			{"testdb", "alpha", "id", "1"},
		},
		foreignKeys: [][]string{},
		indexes: [][]string{
			{"testdb", "alpha", "PRIMARY", "0", "1", "id", "A", "", "", "BTREE"},
		},
	}
	expected := expectedStructuralFingerprint(fixture)
	expectTiDBStructuralFingerprintQueries(mock, []string{"testdb"}, fixture)

	manager := &Manager{
		db:            db,
		databaseName:  "testdb",
		schemaEntries: testSchemaEntries("testdb"),
		logger:        testLogger(),
		minInterval:   10 * time.Second,
		maxInterval:   time.Minute,
	}
	manager.active.Store(&snapshotSet{
		Default:         &Snapshot{Fingerprint: expected},
		ByRole:          map[string]*Snapshot{},
		Fingerprint:     expected,
		FingerprintMode: fingerprintModeTiDBStructural,
		FingerprintComponents: map[string]string{
			"tables":       hashRows(fixture.tables),
			"columns":      hashRows(fixture.columns),
			"primary_keys": hashRows(fixture.primaryKeys),
			"foreign_keys": hashRows(fixture.foreignKeys),
			"indexes":      hashRows(fixture.indexes),
		},
		BuiltAt: time.Now(),
	})

	interval := manager.minInterval
	manager.refreshOnce(context.Background(), &interval)

	if interval <= manager.minInterval {
		t.Fatalf("expected backoff interval > min interval, got %v", interval)
	}
	pollSpan := findSpanByName(recorder.Ended(), refreshSpanPoll)
	if pollSpan == nil {
		t.Fatalf("expected %s span", refreshSpanPoll)
	}
	pollAttrs := pollSpan.Attributes()
	if got := readSpanStringAttr(pollAttrs, "schema.refresh.trigger"); got != "poll" {
		t.Fatalf("expected schema.refresh.trigger=poll, got %q", got)
	}
	if got := readSpanStringAttr(pollAttrs, "schema.refresh.outcome"); got != "no_change" {
		t.Fatalf("expected schema.refresh.outcome=no_change, got %q", got)
	}
	if !readSpanBoolAttr(pollAttrs, "schema.refresh.success") {
		t.Fatalf("expected schema.refresh.success=true")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestRefreshOnce_Change_Rebuilds(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	fixture := structuralFingerprintFixture{
		tables: [][]string{
			{"testdb", "alpha", "BASE TABLE"},
		},
		columns: [][]string{
			{"testdb", "alpha", "id", "1", "bigint", "bigint(20)", "NO", "", "auto_increment"},
		},
		primaryKeys: [][]string{
			{"testdb", "alpha", "id", "1"},
		},
		foreignKeys: [][]string{},
		indexes: [][]string{
			{"testdb", "alpha", "PRIMARY", "0", "1", "id", "A", "", "", "BTREE"},
		},
	}
	expected := expectedStructuralFingerprint(fixture)
	expectTiDBStructuralFingerprintQueries(mock, []string{"testdb"}, fixture)

	// Introspection getTables query.
	mockTables := sqlmock.NewRows([]string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT"})
	mock.ExpectQuery("SELECT TABLE_NAME, TABLE_TYPE, TABLE_COMMENT\\s+FROM INFORMATION_SCHEMA.TABLES").
		WithArgs("testdb").
		WillReturnRows(mockTables)

	manager := &Manager{
		db:            db,
		databaseName:  "testdb",
		schemaEntries: testSchemaEntries("testdb"),
		logger:        testLogger(),
		minInterval:   5 * time.Second,
		maxInterval:   time.Minute,
	}
	manager.active.Store(&snapshotSet{
		Default:     &Snapshot{Fingerprint: "old"},
		ByRole:      map[string]*Snapshot{},
		Fingerprint: "old",
		BuiltAt:     time.Now(),
	})

	interval := manager.minInterval
	manager.refreshOnce(context.Background(), &interval)

	snapshot := manager.CurrentSnapshot()
	if snapshot == nil {
		t.Fatalf("expected snapshot after refresh")
	} else {
		if snapshot.Fingerprint != expected {
			t.Fatalf("fingerprint not updated: got %s want %s", snapshot.Fingerprint, expected)
		}
	}
	if interval != manager.minInterval {
		t.Fatalf("interval should reset to min interval, got %v", interval)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestSelectSnapshot(t *testing.T) {
	defaultSnapshot := &Snapshot{Fingerprint: "fp-default"}
	viewerSnapshot := &Snapshot{Fingerprint: "fp-viewer"}
	state := &snapshotSet{
		Default:     defaultSnapshot,
		ByRole:      map[string]*Snapshot{"viewer": viewerSnapshot, "broken": nil},
		Fingerprint: "fp-state",
		BuiltAt:     time.Now(),
	}
	roleFromCtx := func(ctx context.Context) (string, bool) {
		role, ok := ctx.Value(testRoleKey{}).(string)
		return role, ok
	}
	withRole := func(role string) context.Context {
		return context.WithValue(context.Background(), testRoleKey{}, role)
	}
	roles := []string{"viewer", "broken"}

	tests := []struct {
		name    string
		manager *Manager
		state   *snapshotSet
		ctx     context.Context
		want    Selection
		wantErr error
	}{
		{"known role", &Manager{roleSchemas: roles, roleFromCtx: roleFromCtx}, state, withRole("viewer"), Selection{viewerSnapshot, "viewer", "fp-state"}, nil},
		{"missing role", &Manager{roleSchemas: roles, roleFromCtx: roleFromCtx}, state, context.Background(), Selection{}, ErrRoleSchemaNotAvailable},
		{"empty role", &Manager{roleSchemas: roles, roleFromCtx: roleFromCtx}, state, withRole(""), Selection{}, ErrRoleSchemaNotAvailable},
		{"unknown role", &Manager{roleSchemas: roles, roleFromCtx: roleFromCtx}, state, withRole("admin"), Selection{}, ErrRoleSchemaNotAvailable},
		{"role without a snapshot", &Manager{roleSchemas: roles, roleFromCtx: roleFromCtx}, state, withRole("broken"), Selection{}, ErrRoleSchemaNotAvailable},
		{"no way to find the role", &Manager{roleSchemas: roles}, state, withRole("viewer"), Selection{}, ErrRoleSchemaNotAvailable},
		{"role schemas disabled", &Manager{}, state, withRole("viewer"), Selection{defaultSnapshot, "default", "fp-state"}, nil},
		{"role schemas disabled, no snapshot", &Manager{}, &snapshotSet{}, context.Background(), Selection{}, ErrSchemaNotReady},
		{"nothing built yet", &Manager{}, nil, context.Background(), Selection{}, ErrSchemaNotReady},
		{"nothing built yet, with roles", &Manager{roleSchemas: roles, roleFromCtx: roleFromCtx}, nil, withRole("viewer"), Selection{}, ErrSchemaNotReady},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.state != nil {
				tt.manager.active.Store(tt.state)
			}
			got, err := tt.manager.SelectSnapshot(tt.ctx)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("selection = %+v, want %+v", got, tt.want)
			}
		})
	}
}

type refreshMetricsRecorder struct {
	ctx          context.Context
	calls        int
	lastTrigger  string
	lastSuccess  bool
	lastDuration time.Duration
	lastMode     string
}

func (r *refreshMetricsRecorder) RecordRefresh(ctx context.Context, duration time.Duration, success bool, trigger string, fingerprintMode string) {
	r.ctx = ctx
	r.calls++
	r.lastTrigger = trigger
	r.lastSuccess = success
	r.lastDuration = duration
	r.lastMode = fingerprintMode
}

func TestRefreshNowContext_ForwardsContextToMetrics(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	tp.RegisterSpanProcessor(recorder)
	originalTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(originalTP)
	})

	mock.ExpectQuery("TABLE_TYPE IN \\('BASE TABLE', 'VIEW'\\)").
		WithArgs("testdb").
		WillReturnError(fmt.Errorf("structural fingerprint failed"))
	mock.ExpectQuery("CREATE_TIME").
		WithArgs("testdb").
		WillReturnError(fmt.Errorf("lightweight fingerprint failed"))

	metricsRecorder := &refreshMetricsRecorder{}
	manager := &Manager{
		db:              db,
		databaseName:    "testdb",
		schemaEntries:   testSchemaEntries("testdb"),
		logger:          testLogger(),
		recordRefreshFn: metricsRecorder.RecordRefresh,
	}

	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "manual-refresh")
	if err := manager.RefreshNowContext(ctx); err == nil {
		t.Fatalf("expected RefreshNowContext to fail when fingerprint queries fail")
	}

	if metricsRecorder.calls != 1 {
		t.Fatalf("expected exactly one metrics call, got %d", metricsRecorder.calls)
	}
	if got := metricsRecorder.ctx.Value(ctxKey{}); got != "manual-refresh" {
		t.Fatalf("expected forwarded context value %q, got %v", "manual-refresh", got)
	}
	if metricsRecorder.lastTrigger != "manual" {
		t.Fatalf("expected trigger manual, got %q", metricsRecorder.lastTrigger)
	}
	if metricsRecorder.lastSuccess {
		t.Fatalf("expected failed refresh metrics recording")
	}
	manualSpan := findSpanByName(recorder.Ended(), refreshSpanManual)
	if manualSpan == nil {
		t.Fatalf("expected %s span", refreshSpanManual)
	}
	manualAttrs := manualSpan.Attributes()
	if got := readSpanStringAttr(manualAttrs, "schema.refresh.trigger"); got != "manual" {
		t.Fatalf("expected schema.refresh.trigger=manual, got %q", got)
	}
	if got := readSpanStringAttr(manualAttrs, "schema.refresh.outcome"); got != "error" {
		t.Fatalf("expected schema.refresh.outcome=error, got %q", got)
	}
	if readSpanBoolAttr(manualAttrs, "schema.refresh.success") {
		t.Fatalf("expected schema.refresh.success=false")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestBuildSnapshotSet_EmitsSnapshotSpanPerRole(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	emptyTables := sqlmock.NewRows([]string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT"})
	mock.ExpectQuery("SELECT TABLE_NAME, TABLE_TYPE, TABLE_COMMENT\\s+FROM INFORMATION_SCHEMA.TABLES").
		WithArgs("testdb").
		WillReturnRows(emptyTables)

	mock.ExpectExec(regexp.QuoteMeta("SET ROLE NONE")).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta("SET ROLE `viewer`")).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SELECT TABLE_NAME, TABLE_TYPE, TABLE_COMMENT\\s+FROM INFORMATION_SCHEMA.TABLES").
		WithArgs("testdb").
		WillReturnRows(sqlmock.NewRows([]string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT"}))
	mock.ExpectExec(regexp.QuoteMeta("SET ROLE DEFAULT")).
		WillReturnResult(sqlmock.NewResult(0, 0))

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	tp.RegisterSpanProcessor(recorder)
	originalTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(originalTP)
	})

	manager := &Manager{
		db:            db,
		databaseName:  "testdb",
		schemaEntries: testSchemaEntries("testdb"),
		logger:        testLogger(),
		roleSchemas:   []string{"viewer"},
		executor:      dbexec.NewStandardExecutor(db),
	}

	_, err = manager.buildSnapshotSet(context.Background(), fingerprintDetails{
		Value: "fingerprint",
		Mode:  fingerprintModeTiDBStructural,
	})
	if err != nil {
		t.Fatalf("buildSnapshotSet failed: %v", err)
	}

	snapshotSpans := make([]sdktrace.ReadOnlySpan, 0)
	for _, span := range recorder.Ended() {
		if span.Name() == "schema.build_snapshot" {
			snapshotSpans = append(snapshotSpans, span)
		}
	}
	if len(snapshotSpans) != 2 {
		t.Fatalf("expected 2 schema.build_snapshot spans, got %d", len(snapshotSpans))
	}

	roles := map[string]bool{}
	for _, span := range snapshotSpans {
		attrs := span.Attributes()
		role := readSpanStringAttr(attrs, "schema.role")
		success := readSpanBoolAttr(attrs, "schema.build.success")
		mode := readSpanStringAttr(attrs, "schema.fingerprint_mode")
		roles[role] = true
		if !success {
			t.Fatalf("expected schema.build.success=true for role %s", role)
		}
		if mode != fingerprintModeTiDBStructural {
			t.Fatalf("expected schema.fingerprint_mode=%s, got %s", fingerprintModeTiDBStructural, mode)
		}
	}
	if !roles["default"] || !roles["viewer"] {
		t.Fatalf("expected spans for roles default and viewer, got %#v", roles)
	}

	relationshipSpanCount := 0
	for _, span := range recorder.Ended() {
		if span.Name() != "introspection.build_relationships" {
			continue
		}
		relationshipSpanCount++
		if !span.Parent().IsValid() {
			t.Fatalf("expected introspection.build_relationships span to have a valid parent context")
		}
	}
	if relationshipSpanCount == 0 {
		t.Fatalf("expected introspection.build_relationships spans to be emitted")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestNewManager_EmitsStartupRefreshSpan(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	tp.RegisterSpanProcessor(recorder)
	originalTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(originalTP)
	})

	fixture := structuralFingerprintFixture{
		tables: [][]string{
			{"testdb", "alpha", "BASE TABLE"},
		},
		columns: [][]string{
			{"testdb", "alpha", "id", "1", "bigint", "bigint(20)", "NO", "", "auto_increment"},
		},
		primaryKeys: [][]string{
			{"testdb", "alpha", "id", "1"},
		},
		foreignKeys: [][]string{},
		indexes: [][]string{
			{"testdb", "alpha", "PRIMARY", "0", "1", "id", "A", "", "", "BTREE"},
		},
	}
	expectTiDBStructuralFingerprintQueries(mock, []string{"testdb"}, fixture)
	mock.ExpectQuery("SELECT TABLE_NAME, TABLE_TYPE, TABLE_COMMENT\\s+FROM INFORMATION_SCHEMA.TABLES").
		WithArgs("testdb").
		WillReturnRows(sqlmock.NewRows([]string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT"}))

	_, err = NewManager(context.Background(), Config{
		DB:           db,
		DatabaseName: "testdb",
		Logger:       testLogger(),
		MinInterval:  time.Second,
		MaxInterval:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}

	startupSpan := findSpanByName(recorder.Ended(), refreshSpanStartup)
	if startupSpan == nil {
		t.Fatalf("expected %s span", refreshSpanStartup)
	}
	startupAttrs := startupSpan.Attributes()
	if got := readSpanStringAttr(startupAttrs, "schema.refresh.trigger"); got != "startup" {
		t.Fatalf("expected schema.refresh.trigger=startup, got %q", got)
	}
	if got := readSpanStringAttr(startupAttrs, "schema.refresh.outcome"); got != "rebuilt" {
		t.Fatalf("expected schema.refresh.outcome=rebuilt, got %q", got)
	}
	if !readSpanBoolAttr(startupAttrs, "schema.refresh.success") {
		t.Fatalf("expected schema.refresh.success=true")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func readSpanStringAttr(attrs []attribute.KeyValue, key string) string {
	for _, attr := range attrs {
		if string(attr.Key) == key {
			return attr.Value.AsString()
		}
	}
	return ""
}

func readSpanBoolAttr(attrs []attribute.KeyValue, key string) bool {
	for _, attr := range attrs {
		if string(attr.Key) == key {
			return attr.Value.AsBool()
		}
	}
	return false
}

func findSpanByName(spans []sdktrace.ReadOnlySpan, name string) sdktrace.ReadOnlySpan {
	for _, span := range spans {
		if span.Name() == name {
			return span
		}
	}
	return nil
}
