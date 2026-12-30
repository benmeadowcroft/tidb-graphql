package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// The values of database.tls.mode.
const (
	tlsOff        = "off"
	tlsSkipVerify = "skip-verify"
	tlsVerifyCA   = "verify-ca" // does the same as verify-full
	tlsVerifyFull = "verify-full"

	// tlsPreferred isn't a value of database.tls.mode. Only a DSN can have it.
	tlsPreferred = "preferred"
)

// DriverConfig returns the driver's configuration. Its TLS mode depends only on the settings for that, whatever else is in
// the DSN or in the separate fields.
func (d *DatabaseConfig) DriverConfig(selectDatabase bool) (*mysql.Config, error) {
	driverConfig, mode, err := d.resolve()
	if err != nil {
		return nil, err
	}
	if !selectDatabase {
		driverConfig.DBName = ""
	}
	driverConfig.ParseTime = true
	driverConfig.TLSConfig = ""
	driverConfig.AllowFallbackToPlaintext = mode == tlsPreferred
	if driverConfig.TLS, err = d.TLS.driverTLS(mode); err != nil {
		return nil, fmt.Errorf("failed to build TLS config: %w", err)
	}
	return driverConfig, nil
}

// resolve returns where to connect to, and the TLS mode. The mode can come from database.tls.mode, the DSN or my.cnf.
// If two of them are set, they have to agree.
func (d *DatabaseConfig) resolve() (driverConfig *mysql.Config, mode string, err error) {
	otherMode, other := "", ""
	if dsn := strings.TrimSpace(d.ConnectionString); dsn != "" {
		if driverConfig, err = mysql.ParseDSN(dsn); err != nil {
			return nil, "", fmt.Errorf("database.dsn is invalid: %w", err)
		}
		if otherMode, err = dsnTLSMode(driverConfig); err != nil {
			return nil, "", err
		}
		other = "tls=" + driverConfig.TLSConfig + " in database.dsn"
	} else {
		driverConfig = mysql.NewConfig()
		driverConfig.Net, driverConfig.Addr = "tcp", fmt.Sprintf("%s:%d", d.Host, d.Port)
		driverConfig.User, driverConfig.Passwd, driverConfig.DBName = d.User, d.Password, d.Database
		if d.myCnf != nil {
			otherMode, other = d.myCnf.TLSMode, "ssl-mode="+d.myCnf.SSLMode+" in my.cnf"
		}
	}
	switch mode = d.TLS.Mode; {
	case mode == "" && otherMode == "":
		mode = tlsVerifyFull
	case mode == "":
		mode = otherMode
	case otherMode != "" && strictMode(mode) != strictMode(otherMode):
		return nil, "", fmt.Errorf("database.tls.mode is %s, which disagrees with %s: remove one, or make them agree", mode, other)
	}
	if driverConfig.Net == "unix" && strictMode(mode) == tlsVerifyFull && d.TLS.ServerName == "" {
		return nil, "", errors.New("database.dsn has a Unix socket, which has no host name to verify: set database.tls.mode to off, or set database.tls.server_name")
	}
	return driverConfig, mode, nil
}

func strictMode(mode string) string {
	if mode == tlsVerifyCA {
		return tlsVerifyFull
	}
	return mode
}

// dsnTLSMode returns an empty mode if the DSN doesn't set one.
func dsnTLSMode(driverConfig *mysql.Config) (string, error) {
	mode, ok := map[string]string{
		"": "", "false": tlsOff, "true": tlsVerifyFull, "skip-verify": tlsSkipVerify, "preferred": tlsPreferred,
	}[driverConfig.TLSConfig]
	if !ok {
		return "", fmt.Errorf("database.dsn has tls=%s, which isn't supported", driverConfig.TLSConfig)
	}
	if driverConfig.AllowFallbackToPlaintext && mode != tlsPreferred {
		return "", errors.New("database.dsn has allowFallbackToPlaintext=true, which needs tls=preferred")
	}
	return mode, nil
}

// missingCAFile is an error because the system's CAs aren't the one that was asked for.
func (t *DatabaseTLSConfig) missingCAFile() error {
	return fmt.Errorf("the environment variable %s, which database.tls.ca_file_env names, is empty or not set", t.CAFileEnv)
}

func (t *DatabaseTLSConfig) driverTLS(mode string) (*tls.Config, error) {
	switch mode {
	case tlsOff:
		return nil, nil
	case tlsSkipVerify, tlsPreferred:
		return &tls.Config{InsecureSkipVerify: true}, nil
	case tlsVerifyCA, tlsVerifyFull:
	default:
		return nil, fmt.Errorf("invalid TLS mode %q", mode)
	}

	// Without a CA file, the system's certificates are used. Without a server name, the driver uses the host.
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: t.ServerName}
	caFile := t.resolveCAFile()
	if caFile == "" && t.CAFileEnv != "" {
		return nil, t.missingCAFile()
	}
	if caFile != "" {
		caCert, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA file %q: %w", caFile, err)
		}
		tlsCfg.RootCAs = x509.NewCertPool()
		if !tlsCfg.RootCAs.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("failed to parse CA certificate from %q", caFile)
		}
	}

	// Load client certificate for mTLS
	certFile, keyFile := t.resolveCertFile(), t.resolveKeyFile()
	if certFile != "" && keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	} else if certFile != "" || keyFile != "" {
		return nil, errors.New("both cert_file and key_file must be specified for client certificate authentication")
	}
	return tlsCfg, nil
}

// TLSError adds what to do to an error from connecting, if TLS is the reason. Trying again won't solve that. For any other
// error, it returns nil.
func (d *DatabaseConfig) TLSError(err error) error {
	var (
		unverified       *tls.CertificateVerificationError
		unknownAuthority x509.UnknownAuthorityError
		otherName        x509.HostnameError
	)
	switch {
	case errors.Is(err, mysql.ErrNoTLS):
		// Every place that sets the mode has to change, or they disagree.
		var places []string
		driverConfig, dsnErr := mysql.ParseDSN(strings.TrimSpace(d.ConnectionString))
		if d.ConnectionString != "" && dsnErr == nil && driverConfig.TLSConfig != "" {
			places = append(places, "tls=false in database.dsn")
		}
		if d.myCnf != nil && d.myCnf.TLSMode != "" {
			places = append(places, "ssl-mode=DISABLED in my.cnf")
		}
		if d.TLS.Mode != "" || len(places) == 0 {
			places = append(places, "database.tls.mode to off")
		}
		return fmt.Errorf("%w. If the database isn't meant to have TLS, set %s", err, strings.Join(places, " and "))
	case !errors.As(err, &unverified):
		return nil
	case errors.As(err, &unknownAuthority):
		return fmt.Errorf("%w. If the database has its own CA, set database.tls.ca_file", err)
	case errors.As(err, &otherName):
		return fmt.Errorf("%w. If this is the right database, set database.tls.server_name to a name in its certificate", err)
	}
	return fmt.Errorf("%w. The database needs a valid certificate", err)
}

func (d *DatabaseConfig) validateTLS(result *ValidationResult) {
	switch d.TLS.Mode {
	case "", tlsOff, tlsSkipVerify, tlsVerifyCA, tlsVerifyFull:
	default:
		result.Errors = append(result.Errors, ValidationError{
			Field:   "database.tls.mode",
			Message: fmt.Sprintf("invalid TLS mode %q", d.TLS.Mode),
			Hint:    "valid values are: off, skip-verify, verify-ca, verify-full",
		})
		return
	}

	// Client cert and key must both be specified or neither
	if (d.TLS.resolveCertFile() == "") != (d.TLS.resolveKeyFile() == "") {
		result.Errors = append(result.Errors, ValidationError{
			Field:   "database.tls.cert_file",
			Message: "both cert_file and key_file must be specified for client certificate authentication",
			Hint:    "provide both cert_file and key_file, or neither",
		})
	}

	_, mode, err := d.resolve()
	if err != nil {
		field := "database.tls.mode"
		if strings.HasPrefix(err.Error(), "database.dsn") {
			field = "database.dsn"
		}
		if strings.HasPrefix(err.Error(), "database.dsn is invalid") && len(d.Databases) == 0 {
			return // the check of the database's name reports it
		}
		result.Errors = append(result.Errors, ValidationError{Field: field, Message: err.Error()})
		return
	}
	if strictMode(mode) == tlsVerifyFull && d.TLS.CAFileEnv != "" && d.TLS.resolveCAFile() == "" {
		result.Errors = append(result.Errors, ValidationError{Field: "database.tls.ca_file_env", Message: d.TLS.missingCAFile().Error()})
	}
	if message := map[string]string{
		tlsOff:        "the connection to the database has no TLS, so it isn't encrypted and the server's certificate isn't verified",
		tlsSkipVerify: "skip-verify mode does not verify server certificates",
		tlsPreferred:  "tls=preferred does not verify server certificates, and has no TLS if the database doesn't offer it",
	}[mode]; message != "" {
		result.Warnings = append(result.Warnings, ValidationWarning{
			Field:   "database.tls.mode",
			Message: message,
			Hint:    "use verify-full in production",
		})
	}
}
