//go:build darwin || linux

// Command test-integration-local owns one disposable TiDB for one test run. With --full, TiDB has its own TiKV and PD.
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

func main() {
	full, err := parseArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "Local integration:", err)
		os.Exit(2)
	}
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
	err = run(ctx, os.Getenv("CONTAINER_TOOL"), full)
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

func parseArgs(args []string) (full bool, err error) {
	switch {
	case len(args) == 0:
		return false, nil
	case len(args) == 1 && args[0] == "--full":
		return true, nil
	}
	return false, fmt.Errorf("expected --full or nothing, got %q", args)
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

func (e engine) mount(file, target string) string {
	mount := file + ":" + target + ":ro"
	switch filepath.Base(string(e)) {
	case "docker", "podman":
		// Relabel only this run's file for private SELinux access.
		mount += ",Z"
	}
	return mount
}

func run(ctx context.Context, tool string, full bool) (err error) {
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
	files := map[string]string{"init.sql": "ALTER USER 'root'@'%' IDENTIFIED BY '" + password + "';\n"}
	if full {
		files["tikv.toml"] = tikvConfig
	}
	for name, content := range files {
		file := filepath.Join(dir, name)
		if err = os.WriteFile(file, []byte(content), 0600); err != nil {
			return err
		}
		// A remapped container UID must be able to read the individual bind-mounted
		// file. Its 0700 parent keeps it private on the host, even with a strict umask.
		if err = os.Chmod(file, 0444); err != nil {
			return err
		}
	}
	specs := e.specs(dir, full)
	for _, spec := range specs {
		if _, err = e.command(ctx, "image", "inspect", spec.image); err != nil {
			fmt.Println("Pulling", spec.image)
			if _, err = e.command(ctx, "pull", spec.image); err != nil {
				return err
			}
		}
	}
	rand.Read(key[:])
	s := &stack{engine: e, runLabel: "tidb-graphql.integration.run=" + hex.EncodeToString(key[:8])}
	defer func() { err = errors.Join(err, s.remove()) }()
	if err = s.start(ctx, specs); err != nil {
		return err
	}
	port, err := s.ready(ctx, password, full)
	if err != nil {
		return fmt.Errorf("wait for TiDB: %w", s.explain(ctx, err, true))
	}
	if _, err = fmt.Println("Local TiDB ready on 127.0.0.1:" + port); err != nil {
		return fmt.Errorf("report readiness: %w", err)
	}
	suiteCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if full {
		go s.watch(suiteCtx, 5*time.Second, cancel)
	}
	if err = suite(suiteCtx, testEnv(os.Environ(), dir, port, password), full); err != nil {
		return s.explain(ctx, err, false)
	}
	return nil
}

func parsePort(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	n, numErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host != "127.0.0.1" || numErr != nil || n == 0 {
		return "", fmt.Errorf("expected one loopback port, got %q", addr)
	}
	return port, nil
}

// ready waits until the tests can log in. In a full stack TiDB must also have the safe point that @asOf needs. TiDB sets
// that when it starts, and then tries once a minute.
func (s *stack) ready(parent context.Context, password string, full bool) (string, error) {
	timeout, probe := time.Minute, "SELECT 1"
	if full {
		timeout, probe = 90*time.Second, "SELECT TRIM(variable_value) <> '' FROM mysql.tidb WHERE variable_name = 'tikv_gc_safe_point'"
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	addr, err := s.command(ctx, "port", s.containers[0].id, "4000/tcp")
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
		if err = db.QueryRowContext(ctx, probe).Scan(&one); err == nil && one == 1 {
			return port, nil
		}
		if err == nil || errors.Is(err, sql.ErrNoRows) {
			err = errors.New("TiDB has no tikv_gc_safe_point")
		}
		select {
		case <-ctx.Done():
			return "", errors.Join(ctx.Err(), err)
		case <-time.After(time.Second):
		}
		stopped, inspectErr := s.stopped(ctx)
		if inspectErr != nil {
			return "", inspectErr
		}
		if len(stopped) > 0 {
			return "", fmt.Errorf("container exited before TiDB was ready: %w", err)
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
		"TIDB_PASSWORD="+password, "TIDB_DATABASE=test", "TIDB_TLS_MODE=false", "TIDB_DISPOSABLE=true")
}

func suite(ctx context.Context, env []string, full bool) error {
	cmd := exec.Command("go", "test", "-v", "-count=1", "-tags=integration", "./tests/integration/...")
	cmd.Env = env
	var results counts
	cmd.Stdout = io.MultiWriter(os.Stdout, &results)
	cmd.Stderr = cmd.Stdout
	if err := execute(ctx, cmd); err != nil {
		return fmt.Errorf("go test: %w", err)
	}
	fmt.Printf("Passed: %d, skipped: %d\n", results.passed, results.skipped)
	return results.check(full)
}

type counts struct {
	partial         string
	passed, skipped int
	asOfPassed      int
	unexpected      string // the last skipped test that isn't TestAsOf*
}

func (c *counts) Write(p []byte) (int, error) {
	lines := strings.Split(c.partial+string(p), "\n")
	c.partial = lines[len(lines)-1]
	for _, line := range lines[:len(lines)-1] {
		switch {
		case strings.HasPrefix(line, "--- PASS: "):
			c.passed++
			if strings.HasPrefix(line, "--- PASS: TestAsOf") {
				c.asOfPassed++
			}
		case strings.HasPrefix(line, "--- SKIP: "):
			c.skipped++
			if !strings.HasPrefix(line, "--- SKIP: TestAsOf") {
				c.unexpected = line
			}
		}
	}
	return len(p), nil
}

// check reports a run that proves less than it should. Only a single TiDB, without TiKV, may skip TestAsOf*.
func (c counts) check(full bool) error {
	if full && (c.skipped > 0 || c.asOfPassed == 0) {
		return fmt.Errorf("every test must run on a full stack, but %d were skipped and %d TestAsOf* passed", c.skipped, c.asOfPassed)
	}
	if c.unexpected != "" {
		return fmt.Errorf("unexpected skip: %s", c.unexpected)
	}
	if c.passed == 0 {
		return errors.New("no integration tests passed")
	}
	return nil
}
