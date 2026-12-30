package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// load runs Load with these flags and this file. It can't run in parallel.
func load(t *testing.T, file string, args ...string) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(file), 0o600))
	oldArgs, oldFlags := os.Args, pflag.CommandLine
	t.Cleanup(func() { os.Args, pflag.CommandLine, defineFlagsOnce = oldArgs, oldFlags, sync.Once{} })
	os.Args = append([]string{"tidb-graphql", "--config=" + path}, args...)
	pflag.CommandLine, defineFlagsOnce = pflag.NewFlagSet("", pflag.ContinueOnError), sync.Once{}
	return Load()
}

func databaseErrors(result *ValidationResult) string {
	var messages []string
	for _, e := range result.Errors {
		if strings.HasPrefix(e.Field, "database.") {
			messages = append(messages, e.Message)
		}
	}
	return strings.Join(messages, "; ")
}

// A flag comes before the environment, and that before the file. Only then is the mode compared with the DSN or my.cnf.
func TestTLSModeOrder(t *testing.T) {
	for _, tt := range []struct {
		file, env, flag, other string
		want                   string // empty if the other place disagrees
	}{
		{file: "off", other: "off", want: "off"},
		{file: "off", other: "verify"},
		{file: "off", env: "verify-full", other: "verify", want: "verify"},
		{file: "verify-full", env: "off", other: "verify"},
		{env: "verify-full", other: "verify", want: "verify"},
		{env: "skip-verify", other: "verify"},
		{file: "off", env: "skip-verify", flag: "verify-full", other: "verify", want: "verify"},
		{file: "verify-full", env: "verify-full", flag: "off", other: "verify"},
		{flag: "verify-ca", other: "off"},
		{other: "off", want: "off"},
		{other: "verify", want: "verify"},
		{file: "off", env: "verify-full", want: "verify"},
		{file: "verify-full", flag: "off", want: "off"},
		{want: "verify"},
	} {
		mycnf := filepath.Join(t.TempDir(), "my.cnf")
		require.NoError(t, os.WriteFile(mycnf, []byte("[client]\nhost=db\nport=4000\nuser=u\ndatabase=shop\nssl-mode="+
			map[string]string{"off": "DISABLED", "verify": "VERIFY_IDENTITY"}[tt.other]+"\n"), 0o600))
		dsn := "u:p@tcp(db:4000)/shop?" + map[string]string{"off": "tls=false", "verify": "tls=true"}[tt.other]
		for _, place := range []string{"dsn: " + dsn, "mycnf_file: " + mycnf} {
			t.Setenv("TIGQL_DATABASE_TLS_MODE", tt.env) // an empty one is as good as none
			file := "database:\n  " + place + "\n"
			if tt.file != "" {
				file += "  tls:\n    mode: " + tt.file + "\n"
			}
			var args []string
			if tt.flag != "" {
				args = []string{"--database.tls.mode=" + tt.flag}
			}
			cfg, err := load(t, file, args...)
			require.NoError(t, err)
			problems := databaseErrors(cfg.Validate())
			driverConfig, err := cfg.Database.DriverConfig(true)
			if tt.want == "" {
				assert.Contains(t, problems, "disagrees with", "%+v %s", tt, place)
				assert.Error(t, err)
				continue
			}
			assert.Empty(t, problems, "%+v %s", tt, place)
			require.NoError(t, err)
			assert.Equal(t, tt.want == "verify", driverConfig.TLS != nil && !driverConfig.TLS.InsecureSkipVerify, "%+v %s", tt, place)
		}
	}
}

func TestMyCnfIsReadOnce(t *testing.T) {
	read, write, err := os.Pipe()
	require.NoError(t, err)
	_, err = write.WriteString("[client]\nhost=db\nuser=u\npassword=p\ndatabase=shop\nssl-mode=REQUIRED\n")
	require.NoError(t, err)
	require.NoError(t, write.Close())
	stdin := os.Stdin
	os.Stdin = read
	t.Cleanup(func() { os.Stdin = stdin })

	cfg, err := load(t, "database:\n  mycnf_file: \"@-\"\n")
	require.NoError(t, err)
	require.NoError(t, read.Close()) // so reading it again fails
	require.Empty(t, databaseErrors(cfg.Validate()))
	driverConfig, err := cfg.Database.DriverConfig(true)
	require.NoError(t, err)
	assert.Equal(t, "db:4000", driverConfig.Addr)
	assert.Equal(t, "shop", driverConfig.DBName)
	assert.True(t, driverConfig.TLS.InsecureSkipVerify)
}

func TestDriverConfigTimes(t *testing.T) {
	for dsn, want := range map[string]*time.Location{
		"":                                 time.UTC,
		"u:p@tcp(db:4000)/shop":            time.UTC,
		"u:p@tcp(db:4000)/shop?loc=Local":  time.Local,
		"u:p@tcp(db)/shop?parseTime=false": time.UTC,
		"u:parseTime&loc=@tcp(db)/shop":    time.UTC,
	} {
		d := DatabaseConfig{Host: "db", Port: 4000, ConnectionString: dsn}
		driverConfig, err := d.DriverConfig(true)
		require.NoError(t, err)
		assert.True(t, driverConfig.ParseTime, dsn)
		assert.Equal(t, want, driverConfig.Loc, dsn)
	}
}

func TestUnixSocketHasNoNameToVerify(t *testing.T) {
	for _, tt := range []struct {
		tls   DatabaseTLSConfig
		fails bool
	}{
		{DatabaseTLSConfig{}, true}, {DatabaseTLSConfig{Mode: "verify-ca"}, true}, {DatabaseTLSConfig{ServerName: "tidb.example"}, false},
		{DatabaseTLSConfig{Mode: "off"}, false}, {DatabaseTLSConfig{Mode: "skip-verify"}, false},
	} {
		d := DatabaseConfig{ConnectionString: "u:p@unix(/tmp/tidb.sock)/shop", TLS: tt.tls}
		_, err := d.DriverConfig(true)
		assert.Equal(t, tt.fails, err != nil, "%+v: %v", tt.tls, err)
	}
}

func TestTLSWarnings(t *testing.T) {
	for mode, warns := range map[string]bool{"": false, "off": true, "skip-verify": true, "verify-ca": false, "verify-full": false} {
		for _, dsn := range []string{"", "u:p@tcp(db:4000)/shop"} {
			for _, databases := range [][]DatabaseEntryConfig{nil, {{Name: "shop"}, {Name: "auth", Namespace: "auth"}}} {
				result := &ValidationResult{}
				d := DatabaseConfig{Host: "localhost", Port: 4000, Database: "shop", ConnectionString: dsn, Databases: databases, TLS: DatabaseTLSConfig{Mode: mode}}
				d.validateTLS(result)
				assert.Empty(t, result.Errors)
				assert.Equal(t, warns, len(result.Warnings) == 1, "%q", mode)
			}
		}
	}
	result := &ValidationResult{}
	(&DatabaseConfig{ConnectionString: "u:p@tcp(db:4000)/shop?tls=preferred"}).validateTLS(result)
	assert.Len(t, result.Warnings, 1)
}

func TestInvalidDSN(t *testing.T) {
	for _, databases := range [][]DatabaseEntryConfig{nil, {{Name: "shop"}, {Name: "auth", Namespace: "auth"}}} {
		d := DatabaseConfig{ConnectionString: "not a DSN", Databases: databases}
		result := &ValidationResult{}
		d.validate(result)
		require.Len(t, result.Errors, 1)
		assert.Equal(t, "database.dsn", result.Errors[0].Field)
	}
}

func TestOtherErrorsAreNotAboutTLS(t *testing.T) {
	d := &DatabaseConfig{}
	assert.NoError(t, d.TLSError(nil))
	assert.NoError(t, d.TLSError(errors.New("connection refused")))
}

func TestTLSErrorHints(t *testing.T) {
	const dsn = "u:p@tcp(db:4000)/shop"
	for _, tt := range []struct {
		d    DatabaseConfig
		err  error
		hint string
	}{
		{DatabaseConfig{}, mysql.ErrNoTLS, "set database.tls.mode to off"},
		{DatabaseConfig{ConnectionString: dsn}, mysql.ErrNoTLS, "set database.tls.mode to off"},
		{DatabaseConfig{ConnectionString: dsn + "?tls=true"}, mysql.ErrNoTLS, "set tls=false in database.dsn"},
		{DatabaseConfig{ConnectionString: dsn + "?tls=true", TLS: DatabaseTLSConfig{Mode: "verify-full"}}, mysql.ErrNoTLS, "set tls=false in database.dsn and database.tls.mode to off"},
		{DatabaseConfig{myCnf: &myCnfSettings{TLSMode: "verify-full"}, TLS: DatabaseTLSConfig{Mode: "verify-full"}}, mysql.ErrNoTLS, "set ssl-mode=DISABLED in my.cnf and database.tls.mode to off"},
		{DatabaseConfig{myCnf: &myCnfSettings{}}, mysql.ErrNoTLS, "set database.tls.mode to off"},
		{DatabaseConfig{myCnf: &myCnfSettings{TLSMode: "skip-verify"}}, mysql.ErrNoTLS, "set ssl-mode=DISABLED in my.cnf"},
		{DatabaseConfig{}, x509.UnknownAuthorityError{}, "set database.tls.ca_file"},
		{DatabaseConfig{}, x509.HostnameError{Certificate: &x509.Certificate{}}, "set database.tls.server_name"},
		{DatabaseConfig{}, x509.CertificateInvalidError{Reason: x509.Expired}, "needs a valid certificate"},
	} {
		err := tt.err
		if !errors.Is(err, mysql.ErrNoTLS) {
			err = &tls.CertificateVerificationError{Err: err}
		}
		assert.ErrorContains(t, tt.d.TLSError(fmt.Errorf("failed: %w", err)), tt.hint)
	}
}

// The system's CAs don't replace one that was asked for.
func TestMissingCAFile(t *testing.T) {
	t.Setenv("TEST_CA_FILE", "")
	for _, tt := range []struct {
		mode, dsn, caFile string
		fails             bool
	}{
		{"", "", "", true}, {"verify-ca", "", "", true}, {"verify-full", "", "", true}, {"", "u:p@tcp(db:4000)/shop?tls=true", "", true},
		{"", "", "ca.pem", false}, {"off", "", "", false}, {"skip-verify", "", "", false},
	} {
		d := DatabaseConfig{ConnectionString: tt.dsn, TLS: DatabaseTLSConfig{Mode: tt.mode, CAFile: tt.caFile, CAFileEnv: "TEST_CA_FILE"}}
		result := &ValidationResult{}
		d.validateTLS(result)
		assert.Equal(t, tt.fails, result.HasErrors(), "%+v", tt)
		if tt.fails {
			assert.Contains(t, result.Error(), "TEST_CA_FILE")
			_, err := d.DriverConfig(true)
			assert.ErrorContains(t, err, "TEST_CA_FILE")
		}
	}
}
