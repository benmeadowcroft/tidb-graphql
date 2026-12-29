//go:build darwin || linux

// Command test-integration-local owns one disposable TiDB for one test run.
package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	image = "docker.io/pingcap/tidb:v8.5.5" // Match the integration job in container-and-platforms.yml.
	label = "tidb-graphql.integration=true"
)

func main() {
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGPIPE)
	// Keep catching signals throughout cleanup even if the parent exits first.
	ctx, cancel := context.WithCancel(signals)
	// just may itself be terminated without forwarding SIGTERM to the recipe.
	go func(parent int) {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(200 * time.Millisecond):
				if os.Getppid() != parent || parent == 1 {
					cancel()
					return
				}
			}
		}
	}(os.Getppid())
	err := run(ctx, os.Getenv("CONTAINER_TOOL"))
	if ctx.Err() != nil {
		if _, e := os.Stat("bin/tidb-graphql-test"); e == nil {
			fmt.Fprintln(os.Stderr, "Interrupted: check leftover bin/tidb-graphql-test before removing it.")
		}
		if err == nil {
			err = ctx.Err()
		}
	}
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Local integration:", err)
		stop()
		os.Exit(1)
	}
	stop()
}

// Keep draining CLI warnings even if the caller closes stderr. Passing the
// descriptor directly could let SIGPIPE kill create or rm partway through.
type engineDiagnostics struct{}

func (engineDiagnostics) Write(p []byte) (int, error) {
	_, _ = os.Stderr.Write(p)
	return len(p), nil
}

type engine string

func (e engine) command(ctx context.Context, args ...string) (string, error) {
	var out strings.Builder
	cmd := exec.Command(string(e), args...)
	cmd.Stdout = &out
	cmd.Stderr = engineDiagnostics{}
	err := execute(ctx, cmd)
	if err != nil {
		err = fmt.Errorf("%s %s: %w", e, args[0], err)
	}
	return strings.TrimSpace(out.String()), err
}

func (e engine) initMount(file string) string {
	mount := file + ":/init.sql:ro"
	switch filepath.Base(string(e)) {
	case "docker", "podman":
		// Relabel only this run's file for private SELinux access.
		mount += ",Z"
	}
	return mount
}

func run(ctx context.Context, tool string) (err error) {
	if tool == "" {
		return errors.New("no container engine found (install nerdctl, docker or podman)")
	}
	e := engine(tool)
	if err = checkConfig("/etc/tidb-graphql", "tests/integration"); err != nil {
		return err
	}
	if _, err = e.command(ctx, "info"); err != nil {
		return fmt.Errorf("check that the local engine is running: %w", err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp(home, ".tidb-graphql-test-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	var key [24]byte
	rand.Read(key[:])
	password := hex.EncodeToString(key[:])
	file := filepath.Join(dir, "init.sql")
	if err = os.WriteFile(file, []byte("ALTER USER 'root'@'%' IDENTIFIED BY '"+password+"';\n"), 0600); err != nil {
		return err
	}
	// A remapped container UID must be able to read the individual bind-mounted
	// file. Its 0700 parent keeps it private on the host, even with a strict umask.
	if err = os.Chmod(file, 0444); err != nil {
		return err
	}
	if _, err = e.command(ctx, "image", "inspect", image); err != nil {
		if _, err = e.command(ctx, "pull", image); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Do not interrupt create between allocation and receipt of the ID.
	create, cancel := context.WithTimeout(context.Background(), time.Minute)
	id, err := e.command(create, "create", "--label", label, "-p", "127.0.0.1::4000", "-v", e.initMount(file), image, "--initialize-sql-file=/init.sql")
	cancel()
	if b, decodeErr := hex.DecodeString(id); decodeErr != nil || len(b) != 32 {
		return errors.Join(err, fmt.Errorf("create returned no full ID. Check for leftovers with %s ps -a --filter label=%s", tool, label))
	}
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		if _, failure := e.command(cleanup, "rm", "-fv", id); failure != nil {
			err = errors.Join(err, fmt.Errorf("cleanup of %s failed: %w", id, failure))
		}
	}()
	if err != nil {
		return err
	}
	if _, err = fmt.Println("Local TiDB container", id); err != nil {
		return fmt.Errorf("report container: %w", err)
	}
	var port string
	if _, err = e.command(ctx, "start", id); err == nil {
		port, err = e.ready(ctx, id, password)
	}
	if err != nil {
		if ctx.Err() == nil {
			logs, done := context.WithTimeout(ctx, 5*time.Second)
			tail, logErr := e.command(logs, "logs", "--tail", "20", id)
			done()
			fmt.Fprintln(os.Stderr, tail)
			err = errors.Join(err, logErr)
		}
		return fmt.Errorf("wait for TiDB: %w", err)
	}
	if _, err = fmt.Println("Local TiDB ready on 127.0.0.1:" + port); err != nil {
		return fmt.Errorf("report readiness: %w", err)
	}
	return suite(ctx, testEnv(os.Environ(), dir, port, password))
}

func parsePort(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	n, numErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host != "127.0.0.1" || numErr != nil || n == 0 {
		return "", fmt.Errorf("expected one loopback port, got %q", addr)
	}
	return port, nil
}

func (e engine) ready(parent context.Context, id, password string) (string, error) {
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	addr, err := e.command(ctx, "port", id, "4000/tcp")
	if err != nil {
		return "", err
	}
	port, err := parsePort(addr)
	if err != nil {
		return "", err
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.Addr, cfg.DBName = "root", password, addr, "test"
	cfg.Timeout, cfg.ReadTimeout = 2*time.Second, 2*time.Second
	// The port can accept connections before TiDB speaks MySQL. Report the final error only.
	cfg.Logger = &mysql.NopLogger{}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return "", err
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	for {
		var one int
		if err = db.QueryRowContext(ctx, "SELECT 1").Scan(&one); err == nil && one == 1 {
			return port, nil
		}
		select {
		case <-ctx.Done():
			return "", errors.Join(ctx.Err(), err)
		case <-time.After(time.Second):
		}
		state, inspectErr := e.command(ctx, "inspect", "--format", "{{.State.Running}}", id)
		if inspectErr != nil {
			return "", inspectErr
		}
		if state != "true" {
			return "", fmt.Errorf("container exited before login: %w", err)
		}
	}
}

func checkConfig(dirs ...string) error {
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			name := strings.ToLower(entry.Name())
			if name == "tidb-graphql" || strings.HasPrefix(name, "tidb-graphql.") {
				return fmt.Errorf("server config could override local test settings: %s", filepath.Join(dir, entry.Name()))
			}
		}
	}
	return nil
}

func testEnv(base []string, home, port, password string) []string {
	var env []string
	for _, item := range base {
		k, _, _ := strings.Cut(item, "=")
		if strings.HasPrefix(k, "TIDB_") || strings.HasPrefix(k, "TIGQL_") {
			continue
		}
		switch k {
		case "UPDATE_SCHEMA_SNAPSHOT", "GOFLAGS", "GOENV", "HOME":
			continue
		}
		env = append(env, item)
	}
	return append(env, "HOME="+home, "GOENV=off",
		"TIDB_HOST=127.0.0.1", "TIDB_PORT="+port, "TIDB_USER=root",
		"TIDB_PASSWORD="+password, "TIDB_DATABASE=test", "TIDB_TLS_MODE=false")
}

func suite(ctx context.Context, env []string) error {
	cmd := exec.Command("go", "test", "-v", "-count=1", "-tags=integration", "./tests/integration/...")
	cmd.Env = env
	var results counts
	cmd.Stdout = io.MultiWriter(os.Stdout, &results)
	cmd.Stderr = cmd.Stdout
	if err := execute(ctx, cmd); err != nil {
		return fmt.Errorf("go test: %w", err)
	}
	fmt.Printf("Passed: %d, skipped: %d\n", results.passed, results.skipped)
	return results.check()
}

type counts struct {
	partial         string
	passed, skipped int
	unexpected      string
}

func (c *counts) Write(p []byte) (int, error) {
	lines := strings.Split(c.partial+string(p), "\n")
	c.partial = lines[len(lines)-1]
	for _, line := range lines[:len(lines)-1] {
		switch {
		case strings.HasPrefix(line, "--- PASS: "):
			c.passed++
		case strings.HasPrefix(line, "--- SKIP: "):
			c.skipped++
			if !strings.HasPrefix(line, "--- SKIP: TestAsOf") {
				c.unexpected = line
			}
		}
	}
	return len(p), nil
}

func (c counts) check() error {
	if c.unexpected != "" {
		return fmt.Errorf("unexpected skip: %s", c.unexpected)
	}
	if c.passed == 0 {
		return errors.New("no integration tests passed")
	}
	return nil
}
