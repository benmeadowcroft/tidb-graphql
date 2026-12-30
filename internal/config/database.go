package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// EffectiveDatabaseName returns the canonical database name used for schema introspection
// and role-aware query execution.
func (d *DatabaseConfig) EffectiveDatabaseName() (name string, source string, err error) {
	return resolveEffectiveDatabaseName(d.Database, d.ConnectionString, d.MyCnfFile)
}

// EffectiveDatabaseNames returns the SQL TABLE_SCHEMA names to expose via GraphQL.
// When Databases is populated (new config style), it returns the Names from that slice.
// Otherwise it returns a single-element slice containing the legacy Database field,
// which is always normalised by Load/Validate before callers see it.
func (d *DatabaseConfig) EffectiveDatabaseNames() []string {
	return d.SchemaDatabaseNames()
}

// SchemaEntries returns the canonical schema-entry list used by runtime code.
// It is always derived from Databases when present, falling back to the legacy
// Database field for single-database deployments.
func (d *DatabaseConfig) SchemaEntries() []DatabaseEntryConfig {
	if len(d.Databases) > 0 {
		entries := make([]DatabaseEntryConfig, len(d.Databases))
		copy(entries, d.Databases)
		return entries
	}
	if d.Database != "" {
		return []DatabaseEntryConfig{{Name: d.Database}}
	}
	return nil
}

// SchemaDatabaseNames returns the SQL TABLE_SCHEMA names from SchemaEntries.
func (d *DatabaseConfig) SchemaDatabaseNames() []string {
	entries := d.SchemaEntries()
	if len(entries) == 0 {
		return nil
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name
	}
	return names
}

// normalizeSchemaEntries keeps Database and Databases synchronized so the
// Databases slice is the canonical schema-selection model at runtime.
func (d *DatabaseConfig) normalizeSchemaEntries() {
	if len(d.Databases) > 0 {
		d.Database = d.Databases[0].Name
		return
	}
	if d.Database != "" {
		d.Databases = []DatabaseEntryConfig{{Name: d.Database}}
	}
}

func resolveEffectiveDatabaseName(databaseName string, connectionString string, myCnfFile string) (name string, source string, err error) {
	configDatabase := strings.TrimSpace(databaseName)
	dsn := strings.TrimSpace(connectionString)
	myCnfPath := strings.TrimSpace(myCnfFile)
	dsnDatabase, parseErr := parseDSNDatabaseName(dsn)
	if parseErr != nil {
		return "", "", parseErr
	}

	if configDatabase != "" {
		if dsnDatabase != "" && configDatabase != dsnDatabase {
			return "", "", fmt.Errorf(
				"database mismatch: database.database=%q but database.dsn targets %q",
				configDatabase,
				dsnDatabase,
			)
		}
		if myCnfPath != "" && dsn == "" {
			return configDatabase, "mycnf", nil
		}
		return configDatabase, "database.database", nil
	}

	if dsnDatabase != "" {
		return dsnDatabase, "dsn", nil
	}

	if myCnfPath != "" {
		return "", "", fmt.Errorf(
			"database.mycnf_file does not provide a database name and database.database is not set",
		)
	}

	return "", "", fmt.Errorf(
		"no effective database name configured: set database.database or include /<database> in database.dsn/database.dsn_file or database.mycnf_file",
	)
}

func parseDSNDatabaseName(connectionString string) (string, error) {
	dsn := strings.TrimSpace(connectionString)
	if dsn == "" {
		return "", nil
	}

	parsed, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", fmt.Errorf("database.dsn is invalid: %w", err)
	}
	return strings.TrimSpace(parsed.DBName), nil
}

// resolveCAFile returns the effective CA file path, checking env var indirection.
func (t *DatabaseTLSConfig) resolveCAFile() string {
	if t.CAFileEnv != "" {
		if path := os.Getenv(t.CAFileEnv); path != "" {
			return path
		}
	}
	return t.CAFile
}

// resolveCertFile returns the effective client cert file path, checking env var indirection.
func (t *DatabaseTLSConfig) resolveCertFile() string {
	if t.CertFileEnv != "" {
		if path := os.Getenv(t.CertFileEnv); path != "" {
			return path
		}
	}
	return t.CertFile
}

// resolveKeyFile returns the effective client key file path, checking env var indirection.
func (t *DatabaseTLSConfig) resolveKeyFile() string {
	if t.KeyFileEnv != "" {
		if path := os.Getenv(t.KeyFileEnv); path != "" {
			return path
		}
	}
	return t.KeyFile
}
