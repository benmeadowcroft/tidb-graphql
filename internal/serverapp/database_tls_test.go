package serverapp

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"tidb-graphql/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	capabilityDatabase = 0x8
	capabilityTLS      = 0x800
)

// login is what a client sent to log in to a fakeTiDB.
type login struct {
	user, database string
	password       []byte // hashed with salt
	tls            bool
	certificates   int
}

const salt = "12345678123456789012"

func hashPassword(password string) []byte {
	once := sha1.Sum([]byte(password))
	twice := sha1.Sum(once[:])
	mask := sha1.Sum(append([]byte(salt), twice[:]...))
	for i := range once {
		once[i] ^= mask[i]
	}
	return once[:]
}

// fakeTiDB accepts any password. It has TLS if it has a certificate.
type fakeTiDB struct {
	host     string
	port     int
	logins   chan login
	listener net.Listener
}

func startFakeTiDB(t *testing.T, certificate *tls.Certificate) *fakeTiDB {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	address := listener.Addr().(*net.TCPAddr)
	db := &fakeTiDB{host: address.IP.String(), port: address.Port, logins: make(chan login, 100), listener: listener}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go db.serve(conn, certificate)
		}
	}()
	return db
}

// login is what connect sent, which is the same for both pools.
func (db *fakeTiDB) login(t *testing.T) login {
	t.Helper()
	var got [2]login
	for i := range got {
		select {
		case got[i] = <-db.logins:
		case <-time.After(5 * time.Second):
			t.Fatal("nobody logged in")
		}
	}
	assert.Equal(t, got[0], got[1], "both pools")
	return got[0]
}

func (db *fakeTiDB) serve(conn net.Conn, certificate *tls.Certificate) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	capabilities := uint32(0x88200 | capabilityDatabase) // protocol 4.1, plugins and long passwords
	if certificate != nil {
		capabilities |= capabilityTLS
	}
	hello := append([]byte{10}, "8.0.11-TiDB\x00\x01\x00\x00\x00"+salt[:8]+"\x00"...)
	hello = binary.LittleEndian.AppendUint16(hello, uint16(capabilities&0xffff))
	hello = append(hello, 45, 2, 0)
	hello = binary.LittleEndian.AppendUint16(hello, uint16(capabilities>>16))
	hello = append(hello, 21)
	hello = append(hello, make([]byte, 10)...)
	hello = append(hello, salt[8:]+"\x00mysql_native_password\x00"...)
	if writePacket(conn, 0, hello) != nil {
		return
	}
	sequence, answer, err := readPacket(conn)
	if err != nil {
		return
	}
	var got login
	if binary.LittleEndian.Uint32(answer)&capabilityTLS != 0 {
		secure := tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{*certificate}, ClientAuth: tls.RequestClientCert})
		if secure.Handshake() != nil {
			return
		}
		got.tls, got.certificates, conn = true, len(secure.ConnectionState().PeerCertificates), secure
		if sequence, answer, err = readPacket(conn); err != nil {
			return
		}
	}
	user, rest, _ := bytes.Cut(answer[32:], []byte{0})
	got.user, got.password = string(user), rest[1:1+int(rest[0])]
	if binary.LittleEndian.Uint32(answer)&capabilityDatabase != 0 {
		name, _, _ := bytes.Cut(rest[1+int(rest[0]):], []byte{0})
		got.database = string(name)
	}
	db.logins <- got
	for { // Everything succeeds.
		if writePacket(conn, sequence+1, []byte{0, 0, 0, 2, 0, 0, 0}) != nil {
			return
		}
		if sequence, _, err = readPacket(conn); err != nil {
			return
		}
	}
}

func writePacket(w io.Writer, sequence byte, body []byte) error {
	header := binary.LittleEndian.AppendUint32(nil, uint32(len(body)))
	header[3] = sequence
	_, err := w.Write(append(header, body...))
	return err
}

func readPacket(r io.Reader) (sequence byte, body []byte, err error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		return 0, nil, err
	}
	sequence, header[3] = header[3], 0
	body = make([]byte, binary.LittleEndian.Uint32(header))
	_, err = io.ReadFull(r, body)
	return sequence, body, err
}

// newCertificate signs itself, so its file is also its CA file.
func newCertificate(t *testing.T, name string) (certificate tls.Certificate, certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if ip := net.ParseIP(name); ip != nil {
		template.IPAddresses = []net.IP{ip}
	} else {
		template.DNSNames = []string{name}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	certificate, err = tls.LoadX509KeyPair(certFile, keyFile)
	require.NoError(t, err)
	return certificate, certFile, keyFile
}

// connect validates the settings and logs in with each pool, as the server does when it starts.
func connect(t *testing.T, cfg *config.Config) error {
	t.Helper()
	for _, e := range cfg.Validate().Errors {
		if strings.HasPrefix(e.Field, "database.") {
			return fmt.Errorf("%s: %s", e.Field, e.Message)
		}
	}
	dbs, err := connectDB(cfg, testLogger())
	if err != nil {
		return err
	}
	defer func() { _ = dbs.close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = dbs.requests.PingContext(ctx)
	schemaErr := dbs.schema.PingContext(ctx)
	assert.Equal(t, err == nil, schemaErr == nil, "both pools: %v, %v", err, schemaErr)
	return err
}

// Each mode, wherever it is set, with each kind of server.
func TestDatabaseTLSModes(t *testing.T) {
	good, goodCA, _ := newCertificate(t, "127.0.0.1")
	wrongName, wrongNameCA, _ := newCertificate(t, "tidb.example")
	const refused, noTLS = "certificate", "does not support TLS"
	for _, tt := range []struct {
		mode, dsn, mycnf string
		// What happens with a good certificate, one with an unknown CA, one for another name, and without TLS. Empty is success.
		good, unknown, wrong, none string
	}{
		{mode: "", unknown: refused, wrong: refused, none: noTLS},
		{mode: "off"}, {dsn: "false"}, {mycnf: "DISABLED"},
		{mode: "skip-verify", none: noTLS}, {dsn: "skip-verify", none: noTLS}, {mycnf: "REQUIRED", none: noTLS}, {mycnf: "PREFERRED", none: noTLS},
		{mode: "verify-ca", unknown: refused, wrong: refused, none: noTLS}, {mycnf: "VERIFY_CA", unknown: refused, wrong: refused, none: noTLS},
		{mode: "verify-full", unknown: refused, wrong: refused, none: noTLS}, {dsn: "true", unknown: refused, wrong: refused, none: noTLS},
		{mycnf: "VERIFY_IDENTITY", unknown: refused, wrong: refused, none: noTLS},
		{dsn: "preferred"},
	} {
		t.Run(fmt.Sprintf("mode=%s dsn=%s mycnf=%s", tt.mode, tt.dsn, tt.mycnf), func(t *testing.T) {
			t.Parallel()
			for _, server := range []struct {
				name        string
				certificate *tls.Certificate
				ca, want    string
			}{
				{"good certificate", &good, goodCA, tt.good}, {"unknown CA", &good, wrongNameCA, tt.unknown}, {"system CAs", &good, "", tt.unknown},
				{"wrong name", &wrongName, wrongNameCA, tt.wrong}, {"no TLS", nil, goodCA, tt.none},
			} {
				db := startFakeTiDB(t, server.certificate)
				err := connect(t, tlsConfig(t, db, tt.mode, tt.dsn, tt.mycnf, server.ca))
				if server.want != "" {
					assert.ErrorContains(t, err, server.want, server.name)
					continue
				}
				if assert.NoError(t, err, server.name) {
					off := tt.mode == "off" || tt.dsn == "false" || tt.mycnf == "DISABLED"
					assert.Equal(t, !off && server.certificate != nil, db.login(t).tls, server.name)
				}
			}
		})
	}
}

// tlsConfig puts each mode that isn't empty in its own place.
func tlsConfig(t *testing.T, db *fakeTiDB, mode, dsn, mycnf, caFile string) *config.Config {
	t.Helper()
	cfg := &config.Config{Database: config.DatabaseConfig{
		Host: db.host, Port: db.port, User: "u", Password: "p", Database: "shop", TLS: config.DatabaseTLSConfig{Mode: mode, CAFile: caFile},
	}}
	if dsn != "" {
		cfg.Database.ConnectionString = fmt.Sprintf("u:p@tcp(%s:%d)/shop?tls=%s", db.host, db.port, dsn)
	}
	if mycnf != "" {
		cfg.Database.MyCnfFile = filepath.Join(t.TempDir(), "my.cnf")
		require.NoError(t, os.WriteFile(cfg.Database.MyCnfFile, fmt.Appendf(nil, "[client]\nssl-mode=%s\ndatabase=shop\n", mycnf), 0o600))
	}
	return cfg
}

// Two places have to agree.
func TestDatabaseTLSModesFromTwoPlaces(t *testing.T) {
	good, ca, _ := newCertificate(t, "127.0.0.1")
	db := startFakeTiDB(t, &good)
	kinds := map[string]string{ // which ones mean the same
		"off": "off", "skip-verify": "skip", "verify-ca": "verify", "verify-full": "verify",
		"false": "off", "true": "verify", "preferred": "preferred",
		"DISABLED": "off", "REQUIRED": "skip", "PREFERRED": "skip", "VERIFY_CA": "verify", "VERIFY_IDENTITY": "verify",
	}
	for _, mode := range []string{"off", "skip-verify", "verify-ca", "verify-full"} {
		check := func(dsn, mycnf string) {
			err := connect(t, tlsConfig(t, db, mode, dsn, mycnf, ca))
			if kinds[mode] == kinds[dsn+mycnf] {
				if assert.NoError(t, err, "%s and %s%s", mode, dsn, mycnf) {
					assert.Equal(t, mode != "off", db.login(t).tls)
				}
				return
			}
			if assert.ErrorContains(t, err, "database.tls.mode", "%s and %s%s", mode, dsn, mycnf) {
				assert.ErrorContains(t, err, mode)
				assert.ErrorContains(t, err, dsn+mycnf)
			}
		}
		for _, dsn := range []string{"false", "skip-verify", "true", "preferred"} {
			check(dsn, "")
		}
		for _, mycnf := range []string{"DISABLED", "REQUIRED", "PREFERRED", "VERIFY_CA", "VERIFY_IDENTITY"} {
			check("", mycnf)
		}
	}
}

func TestDatabaseTLSFallbackInDSN(t *testing.T) {
	db := startFakeTiDB(t, nil)
	for _, tt := range []struct{ parameters, fails string }{
		{"tls=preferred", ""},
		{"tls=preferred&allowFallbackToPlaintext=true", ""},
		{"allowFallbackToPlaintext=true", "allowFallbackToPlaintext"},
		{"tls=true&allowFallbackToPlaintext=true", "allowFallbackToPlaintext"},
		{"tls=false&allowFallbackToPlaintext=true", "allowFallbackToPlaintext"},
		{"tls=skip-verify&allowFallbackToPlaintext=true", "allowFallbackToPlaintext"},
		{"tls=true&allowFallbackToPlaintext=false", "does not support TLS"},
		{"tls=false&tls=true", "does not support TLS"},
		{"tls=true&tls=false", ""},
	} {
		cfg := tlsConfig(t, db, "", "x", "", "")
		cfg.Database.ConnectionString = strings.Replace(cfg.Database.ConnectionString, "tls=x", tt.parameters, 1)
		if err := connect(t, cfg); tt.fails == "" {
			assert.NoError(t, err, tt.parameters)
		} else {
			assert.ErrorContains(t, err, tt.fails, tt.parameters)
		}
	}
}

// Nothing else in the settings changes the mode, and each part arrives as it was written.
func TestDatabaseTLSWithAnyLogin(t *testing.T) {
	good, ca, _ := newCertificate(t, "127.0.0.1")
	db := startFakeTiDB(t, &good)
	for _, text := range []string{"plain", "tls=false", "a&tls=false&b", "x?tls=skip-verify", "parseTime", "loc=", "p@ss:w/rd?", "%2F", "é ü"} {
		for _, withDSN := range []bool{false, true} {
			for _, roles := range []bool{false, true} {
				for _, several := range []bool{false, true} {
					where := fmt.Sprintf("%q, DSN %v, roles %v, several databases %v", text, withDSN, roles, several)
					cfg := tlsConfig(t, db, "", "", "", ca)
					cfg.Database.User, cfg.Database.Password, cfg.Database.Database = "u-"+strings.ReplaceAll(text, ":", ""), text, "d-"+text
					if withDSN {
						cfg.Database.ConnectionString = fmt.Sprintf("%s:%s@tcp(%s:%d)/%s", cfg.Database.User, text, db.host, db.port, url.PathEscape(cfg.Database.Database))
					}
					if several {
						cfg.Database.Databases = []config.DatabaseEntryConfig{{Name: cfg.Database.Database, Namespace: "shop"}, {Name: "auth", Namespace: "auth"}}
					}
					cfg.Server.Auth.DBRoleEnabled = roles
					if !assert.NoError(t, connect(t, cfg), where) {
						continue
					}
					want := login{user: cfg.Database.User, database: cfg.Database.Database, password: hashPassword(text), tls: true}
					if roles {
						want.database = ""
					}
					assert.Equal(t, want, db.login(t), where)
				}
			}
		}
	}
}

func TestDatabaseClientCertificate(t *testing.T) {
	good, ca, _ := newCertificate(t, "127.0.0.1")
	_, certFile, keyFile := newCertificate(t, "client")
	db := startFakeTiDB(t, &good)
	for _, dsn := range []string{"", "true"} {
		cfg := tlsConfig(t, db, "", dsn, "", ca)
		cfg.Database.TLS.CertFile, cfg.Database.TLS.KeyFile = certFile, keyFile
		require.NoError(t, connect(t, cfg))
		assert.Equal(t, 1, db.login(t).certificates)
	}
}

func TestDatabaseServerName(t *testing.T) {
	certificate, ca, _ := newCertificate(t, "tidb.example")
	db := startFakeTiDB(t, &certificate)
	for _, mode := range []string{"", "verify-ca", "verify-full"} {
		cfg := tlsConfig(t, db, mode, "", "", ca)
		cfg.Database.TLS.ServerName = "tidb.example"
		assert.NoError(t, connect(t, cfg), mode)
	}
}

// A server without the right TLS won't get it by waiting, but one that isn't up yet might come.
func TestWaitForDatabaseWithTLS(t *testing.T) {
	good, _, _ := newCertificate(t, "127.0.0.1")
	for _, tt := range []struct {
		certificate *tls.Certificate
		hint        string
	}{{nil, "set database.tls.mode to off"}, {&good, "set database.tls.ca_file"}} {
		db := startFakeTiDB(t, tt.certificate)
		for _, roles := range []bool{false, true} {
			for _, timeout := range []time.Duration{0, time.Minute} {
				cfg := tlsConfig(t, db, "", "", "", "")
				cfg.Server.Auth.DBRoleEnabled, cfg.Server.GraphQLTimeout = roles, time.Second
				cfg.Database.ConnectionTimeout, cfg.Database.ConnectionRetryInterval = timeout, time.Minute
				dbs, err := connectDB(cfg, testLogger())
				require.NoError(t, err)
				start := time.Now()
				err = waitForDatabase(context.Background(), cfg, testLogger(), dbs.requests, []string{"shop"})
				assert.ErrorContains(t, err, tt.hint)
				assert.Less(t, time.Since(start), 10*time.Second)
				_ = dbs.close()
			}
		}
	}

	late := startFakeTiDB(t, nil)
	address := fmt.Sprintf("%s:%d", late.host, late.port)
	require.NoError(t, late.listener.Close())
	up := make(chan net.Listener, 1)
	go func() {
		time.Sleep(200 * time.Millisecond)
		listener, err := net.Listen("tcp", address)
		up <- listener
		if err != nil {
			return
		}
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go late.serve(conn, nil)
		}
	}()
	defer func() {
		if listener := <-up; listener != nil {
			_ = listener.Close()
		}
	}()
	cfg := tlsConfig(t, late, "off", "", "", "")
	cfg.Database.ConnectionTimeout, cfg.Database.ConnectionRetryInterval = 10*time.Second, 50*time.Millisecond
	dbs, err := connectDB(cfg, testLogger())
	require.NoError(t, err)
	defer func() { _ = dbs.close() }()
	assert.NoError(t, waitForDatabase(context.Background(), cfg, testLogger(), dbs.requests, nil))
}
