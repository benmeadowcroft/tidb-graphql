//go:build darwin || linux

package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestTestEnv(t *testing.T) {
	base := []string{"TIDB_HOST=wrong", "TIDB_USER_PREFIX=cloud", "TIGQL_DATABASE_DSN=bad", "TIGQL_SERVER_PORT=99", "UPDATE_SCHEMA_SNAPSHOT=1", "GOFLAGS=-run=none", "HOME=real", "GOENV=real", "GOCACHE=c", "GOMODCACHE=m", "PATH=p"}
	got := testEnv(base, "tmp", "5555", "pw")
	want := []string{"GOCACHE=c", "GOMODCACHE=m", "PATH=p", "HOME=tmp", "GOENV=off", "TIDB_HOST=127.0.0.1", "TIDB_PORT=5555", "TIDB_USER=root", "TIDB_PASSWORD=pw", "TIDB_DATABASE=test", "TIDB_TLS_MODE=false", "TIDB_DISPOSABLE=true"}
	if !slices.Equal(got, want) {
		t.Errorf("test environment: %v", got)
	}
}

func TestConfigGuard(t *testing.T) {
	for _, name := range []string{"tidb-graphql", "tidb-graphql.yaml", "tidb-graphql.toml", "tidb-graphql.json"} {
		dir := t.TempDir()
		if err := checkConfig(dir, filepath.Join(dir, "absent")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
		if checkConfig(dir) == nil {
			t.Errorf("allowed %s", name)
		}
	}
}

func TestParsePort(t *testing.T) {
	if port, err := parsePort("127.0.0.1:49153"); err != nil || port != "49153" {
		t.Fatalf("%s %v", port, err)
	}
	for _, s := range []string{"", "localhost:4000", "0.0.0.0:4000", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:abc", "127.0.0.1:22\n0.0.0.0:22"} {
		if _, err := parsePort(s); err == nil {
			t.Errorf("allowed %q", s)
		}
	}
}

func TestCounts(t *testing.T) {
	for _, tc := range []struct {
		output       string
		single, full bool // whether each mode accepts it
	}{
		{"PASS\n", false, false},
		{"    --- PASS: TestA/sub\n--- SKIP: TestAsOfOne\n", false, false},
		{"--- PASS: TestA\n--- SKIP: TestB\n", false, false},
		{"--- PASS: TestA\n--- SKIP: TestAsOfOne (0.00s)\n    --- SKIP: TestA/sub\n", true, false},
		{"--- PASS: TestAsOfOne (0.00s)\n--- SKIP: TestAsOfTwo (0.00s)\n", true, false},
		{"--- PASS: TestAsOfOne (0.00s)\n--- SKIP: TestB\n", false, false},
		{"--- PASS: TestA\n", true, false},
		{"--- PASS: TestA\n--- PASS: TestAsOfOne (0.00s)\n", true, true},
	} {
		var c counts
		for i := range tc.output {
			_, _ = c.Write([]byte{tc.output[i]})
		}
		if (c.check(false) == nil) != tc.single || (c.check(true) == nil) != tc.full {
			t.Errorf("wrong result for %q: %+v", tc.output, c)
		}
	}
}

func TestStopGroupAfterLeaderExit(t *testing.T) {
	// The group leader exits immediately, leaving a child that ignores TERM.
	path := filepath.Join(t.TempDir(), "pid")
	cmd := exec.Command("sh", "-c", `sh -c 'trap "" TERM; echo $$ > "$1"; exec sleep 30' sh "$1" &`, "sh", path)
	if err := execute(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	group := cmd.Process.Pid
	defer syscall.Kill(-group, syscall.SIGKILL)
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, _ := os.ReadFile(path)
		pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err == nil && syscall.Kill(pid, 0) == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("child did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stopGroup(group)
	deadline = time.Now().Add(3 * time.Second)
	for !errors.Is(syscall.Kill(-group, 0), syscall.ESRCH) {
		if time.Now().After(deadline) {
			t.Fatal("process group survived cancellation")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMount(t *testing.T) {
	for tool, want := range map[engine]string{
		"docker":          "/tmp/init.sql:/init.sql:ro,Z",
		"/usr/bin/podman": "/tmp/init.sql:/init.sql:ro,Z",
		"nerdctl":         "/tmp/init.sql:/init.sql:ro",
	} {
		if got := tool.mount("/tmp/init.sql", "/init.sql"); got != want {
			t.Errorf("%s mount: got %s, want %s", tool, got, want)
		}
	}
}

// Run the actual signal handlers in a subprocess so a regression cannot kill
// the test runner. A second signal during removal must not interrupt cleanup.
func TestInterruptedCleanup(t *testing.T) {
	if os.Getenv("PLAN006_TEST_CHILD") == "1" {
		os.Args = os.Args[:1]
		main()
		return
	}
	for _, scenario := range []string{"hangup", "closed-pipe", "merged-pipe"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			tool := filepath.Join(dir, "engine")
			const script = `#!/bin/sh
set -eu
case "$1" in
 create) echo 'create warning' >&2; printf '%064d\n' 1 ;;
 start) touch "$HOME/started"; kill -HUP "$PPID"; sleep 5 ;;
 rm)
   echo "cleanup warning" >&2
   kill -TERM "$PPID"
   echo "$2 $3" > "$HOME/removed" ;;
esac
`
			if err := os.WriteFile(tool, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestInterruptedCleanup$")
			cmd.Env = append(os.Environ(), "PLAN006_TEST_CHILD=1", "HOME="+dir, "CONTAINER_TOOL="+tool)
			if scenario != "hangup" {
				reader, writer, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				reader.Close()
				defer writer.Close()
				cmd.Stdout = writer
			}
			var stderr strings.Builder
			cmd.Stderr = &stderr
			if scenario == "merged-pipe" {
				cmd.Stderr = cmd.Stdout
			}
			err := cmd.Run()
			if err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 {
				t.Fatalf("expected controlled failure, got %v: %s", err, stderr.String())
			}
			_, started := os.Stat(filepath.Join(dir, "started"))
			if (started == nil) != (scenario == "hangup") {
				t.Fatalf("unexpected start for %s: %s", scenario, stderr.String())
			}
			b, err := os.ReadFile(filepath.Join(dir, "removed"))
			if err != nil || strings.TrimSpace(string(b)) != "-fv "+strings.Repeat("0", 63)+"1" {
				t.Fatalf("cleanup %q, %v: %s", b, err, stderr.String())
			}
			if files, _ := filepath.Glob(filepath.Join(dir, ".tidb-graphql-test-*")); len(files) != 0 {
				t.Errorf("temporary files remain: %v", files)
			}
		})
	}
}
