//go:build darwin || linux

package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseArgs(t *testing.T) {
	for _, tc := range []struct {
		args     []string
		full, ok bool
	}{
		{nil, false, true},
		{[]string{"--full"}, true, true},
		{[]string{"-full"}, false, false},
		{[]string{"--full", "--full"}, false, false},
		{[]string{""}, false, false},
	} {
		if full, err := parseArgs(tc.args); full != tc.full || (err == nil) != tc.ok {
			t.Errorf("%q: %v, %v", tc.args, full, err)
		}
	}
}

func TestSpecs(t *testing.T) {
	single := engine("nerdctl").specs("/tmp", false)
	want := []string{"-p", "127.0.0.1::4000", "-v", "/tmp/init.sql:/init.sql:ro", tidbImage, "--initialize-sql-file=/init.sql"}
	if len(single) != 1 || !slices.Equal(single[0].args(""), want) {
		t.Errorf("single TiDB: %q", single[0].args(""))
	}

	full := engine("docker").specs("/tmp", true)
	var names []string
	for i, spec := range full {
		names = append(names, spec.name)
		args := spec.args("abc")
		if !slices.Contains(args, spec.image) {
			t.Errorf("%s has no image: %q", spec.name, args)
		}
		// Only the first may publish a port, and the rest must join its network.
		if first := i == 0; slices.Contains(args, "-p") != first || slices.Contains(args, "container:abc") == first {
			t.Errorf("%s has the wrong network: %q", spec.name, args)
		}
		for _, arg := range args {
			if strings.Contains(arg, "0.0.0.0") {
				t.Errorf("%s listens everywhere: %s", spec.name, arg)
			}
		}
	}
	if !slices.Equal(names, []string{"pd", "tikv", "tidb"}) {
		t.Errorf("order: %q", names)
	}
	if tidb := full[2].args("abc"); !slices.Contains(tidb, "--status-host=127.0.0.1") {
		t.Errorf("TiDB's status address can be reached: %q", tidb)
	}
}

// fakeEngine runs a shell script as the container engine. Each command is added to the log that it returns.
func fakeEngine(t *testing.T, script string) (e engine, log func() []string) {
	t.Helper()
	dir := t.TempDir()
	tool := filepath.Join(dir, "engine")
	script = "#!/bin/sh\ncd '" + dir + "'\necho \"$*\" >> log\n" + script
	if err := os.WriteFile(tool, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return engine(tool), func() []string {
		b, _ := os.ReadFile(filepath.Join(dir, "log"))
		return strings.Split(strings.TrimSpace(string(b)), "\n")
	}
}

func testID(digit string) string { return strings.Repeat(digit, 64) }

func TestRemoveInReverse(t *testing.T) {
	e, log := fakeEngine(t, `case "$3" in b*) exit 1 ;; esac`)
	s := &stack{engine: e, runLabel: "run=1", containers: []container{{"pd", testID("a")}, {"tikv", testID("b")}, {"tidb", testID("c")}}}
	err := s.remove()
	if err == nil || !strings.Contains(err.Error(), "tikv") || !strings.Contains(err.Error(), "ps -a --filter label=run=1") {
		t.Errorf("wrong error: %v", err)
	}
	if want := []string{"rm -fv " + testID("c"), "rm -fv " + testID("b"), "rm -fv " + testID("a")}; !slices.Equal(log(), want) {
		t.Errorf("commands: %q", log())
	}
}

// If the engine doesn't return an ID, the container could still exist.
func TestLostContainer(t *testing.T) {
	defer func(d time.Duration) { recoveryTime = d }(recoveryTime)
	recoveryTime = 1500 * time.Millisecond
	list := `ps) echo ` + testID("a") + `; echo ` + testID("b") + ` ;;`
	for _, tc := range []struct {
		name, script string
		found        bool
		err          string // from removal
	}{
		{"no ID", `create) exit 1 ;; ` + list, true, ""},
		{"malformed ID", `create) echo abc ;; ` + list, true, ""},
		{"appears late", `create) exit 1 ;; ps) echo ` + testID("a") + `; if [ -e late ]; then echo ` + testID("b") + `; fi; touch late ;;`, true, ""},
		{"was never created", `create) exit 1 ;; ps) echo ` + testID("a") + ` ;;`, false, ""},
		{"listing fails", `create) exit 1 ;; ps) exit 1 ;;`, false, "look for a lost container"},
		{"removal fails", `create) exit 1 ;; rm) case "$3" in b*) exit 1 ;; esac ;; ` + list, true, "cleanup of a container"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, log := fakeEngine(t, `case "$1" in `+tc.script+` esac`)
			s := &stack{engine: e, runLabel: "run=1", containers: []container{{"pd", testID("a")}}}
			if _, err := s.create("tikv", nil); err == nil || !strings.Contains(err.Error(), "creating tikv returned no full ID") {
				t.Fatalf("create: %v", err)
			}
			err := s.remove()
			if (err == nil) != (tc.err == "") || err != nil && !strings.Contains(err.Error(), tc.err) {
				t.Errorf("wrong error: %v", err)
			}
			var removed []string
			for _, command := range log() {
				if strings.HasPrefix(command, "rm") {
					removed = append(removed, command)
				}
			}
			want := []string{"rm -fv " + testID("a")}
			if tc.found {
				want = []string{"rm -fv " + testID("b"), "rm -fv " + testID("a")}
			}
			if !slices.Equal(removed, want) {
				t.Errorf("removed %q", removed)
			}
			if create := log()[0]; create != "create --label "+label+" --label run=1" {
				t.Errorf("labels: %q", create)
			}
		})
	}
}

func TestStart(t *testing.T) {
	e, log := fakeEngine(t, `case "$1" in create) [ -e n ] && echo `+testID("b")+` || echo `+testID("a")+`; touch n ;; esac`)
	args := func(network string) []string { return []string{"on", "[" + network + "]"} }
	s := &stack{engine: e, runLabel: "run=1"}
	if err := s.start(context.Background(), []spec{{"pd", "", args}, {"tikv", "", args}}); err != nil {
		t.Fatal(err)
	}
	create := "create --label " + label + " --label run=1 on "
	if want := []string{create + "[]", "start " + testID("a"), create + "[" + testID("a") + "]", "start " + testID("b")}; !slices.Equal(log(), want) {
		t.Errorf("commands: %q", log())
	}
}

func TestWatch(t *testing.T) {
	// The second container stops after the first check. An inspection that fails is not a reason to stop.
	e, log := fakeEngine(t, `n=$(wc -l < log); [ $n -eq 1 ] && exit 1; case "$4" in b*) [ $n -gt 3 ] && echo false && exit ;; esac; echo true`)
	s := &stack{engine: e, containers: []container{{"pd", testID("a")}, {"tikv", testID("b")}}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stopped := false
	s.watch(ctx, time.Millisecond, func() { stopped = true })
	if !stopped || len(log()) != 5 {
		t.Errorf("stopped: %v after %q", stopped, log())
	}

	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	s.watch(ctx, time.Hour, func() { t.Error("stopped the suite after it had finished") })
}

func TestExplain(t *testing.T) {
	e, log := fakeEngine(t, `case "$1" in inspect) case "$4" in b*) echo false ;; *) echo true ;; esac ;; esac`)
	s := &stack{engine: e, containers: []container{{"pd", testID("a")}, {"tikv", testID("b")}}}
	err := s.explain(context.Background(), os.ErrInvalid, true)
	if err == nil || !strings.Contains(err.Error(), "invalid argument") || !strings.Contains(err.Error(), "tikv has stopped") || strings.Contains(err.Error(), "pd has") {
		t.Errorf("wrong error: %v", err)
	}
	if last := log()[len(log())-1]; last != "logs --tail 20 "+testID("b") || strings.Contains(strings.Join(log(), "\n"), "logs --tail 20 "+testID("a")) {
		t.Errorf("logs: %q", log())
	}
}
