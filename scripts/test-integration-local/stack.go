//go:build darwin || linux

package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	version   = "v8.5.5" // Match the integration job in container-and-platforms.yml.
	tidbImage = "docker.io/pingcap/tidb:" + version
	tikvImage = "docker.io/pingcap/tikv:" + version
	pdImage   = "docker.io/pingcap/pd:" + version
	label     = "tidb-graphql.integration=true"

	// By default TiKV's cache grows with the machine's memory, and TiKV sets aside at least 5 GB of disk.
	tikvConfig = `[storage]
reserve-space = "0MB"
[storage.block-cache]
capacity = "256MB"
`
)

// recoveryTime is how long to look for a container whose ID was lost.
var recoveryTime = 10 * time.Second

type container struct{ name, id string }

// stack is the containers of one run, in the order they were created.
type stack struct {
	engine
	runLabel   string // on this run's containers only
	containers []container
	lost       bool // a container might exist without its ID being known
}

// spec says how to create a container. The first one's ID is passed to the rest, which use its network.
type spec struct {
	name, image string
	args        func(network string) []string
}

func (e engine) specs(dir string, full bool) []spec {
	initSQL := []string{"-v", e.mount(filepath.Join(dir, "init.sql"), "/init.sql")}
	publish := []string{"-p", "127.0.0.1::4000"}
	tidb := []string{tidbImage, "--initialize-sql-file=/init.sql"}
	if !full {
		return []spec{{"tidb", tidbImage, func(string) []string { return slices.Concat(publish, initSQL, tidb) }}}
	}
	// Only SQL listens on an address that can be reached from outside the shared network.
	join := func(network string) []string { return []string{"--network", "container:" + network} }
	return []spec{
		{"pd", pdImage, func(string) []string {
			return slices.Concat(publish, []string{pdImage, "--name=pd", "--data-dir=/data/pd",
				"--client-urls=http://127.0.0.1:2379", "--peer-urls=http://127.0.0.1:2380"})
		}},
		{"tikv", tikvImage, func(network string) []string {
			return slices.Concat(join(network), []string{"-v", e.mount(filepath.Join(dir, "tikv.toml"), "/tikv.toml"),
				tikvImage, "--config=/tikv.toml", "--data-dir=/data/tikv", "--pd-endpoints=127.0.0.1:2379",
				"--addr=127.0.0.1:20160", "--status-addr=127.0.0.1:20180"})
		}},
		{"tidb", tidbImage, func(network string) []string {
			return slices.Concat(join(network), initSQL, tidb, []string{"--store=tikv", "--path=127.0.0.1:2379",
				"--advertise-address=127.0.0.1", "--status-host=127.0.0.1"})
		}},
	}
}

// start creates and starts the containers.
func (s *stack) start(ctx context.Context, specs []spec) error {
	for _, spec := range specs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		network := ""
		if len(s.containers) > 0 {
			network = s.containers[0].id
		}
		id, err := s.create(spec.name, spec.args(network))
		if err != nil {
			return err
		}
		if _, err = fmt.Println("Local", spec.name, "container", id); err != nil {
			return fmt.Errorf("report container: %w", err)
		}
		if _, err = s.command(ctx, "start", id); err != nil {
			return fmt.Errorf("start %s: %w", spec.name, err)
		}
	}
	return nil
}

func (s *stack) create(name string, args []string) (string, error) {
	// Do not interrupt create between allocation and receipt of the ID.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	id, err := s.command(ctx, append([]string{"create", "--label", label, "--label", s.runLabel}, args...)...)
	if !validID(id) {
		s.lost = true
		return "", errors.Join(err, fmt.Errorf("creating %s returned no full ID. %s", name, s.hint()))
	}
	s.containers = append(s.containers, container{name, id})
	return id, err
}

// remove removes every container, even if one fails. The first is last, because the others use its network.
func (s *stack) remove() error {
	var errs error
	if s.lost {
		errs = s.removeLost()
	}
	for _, c := range slices.Backward(s.containers) {
		errs = errors.Join(errs, s.removeOne(c.name, c.id))
	}
	if errs != nil {
		return fmt.Errorf("%w\n%s", errs, s.hint())
	}
	return nil
}

func (s *stack) removeOne(name, id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := s.command(ctx, "rm", "-fv", id); err != nil {
		return fmt.Errorf("cleanup of %s %s failed: %w", name, id, err)
	}
	return nil
}

// removeLost looks for a container whose ID wasn't returned. The engine might still be creating it.
func (s *stack) removeLost() error {
	ctx, cancel := context.WithTimeout(context.Background(), recoveryTime)
	defer cancel()
	for {
		out, err := s.command(ctx, "ps", "-aq", "--no-trunc", "--filter", "label="+s.runLabel)
		for _, id := range strings.Fields(out) {
			known := slices.ContainsFunc(s.containers, func(c container) bool { return c.id == id })
			if validID(id) && !known {
				return s.removeOne("a container", id)
			}
		}
		select {
		case <-ctx.Done():
			if err != nil {
				return fmt.Errorf("look for a lost container: %w", err)
			}
			return nil // creating it probably failed
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (s *stack) hint() string {
	return fmt.Sprintf("Check for leftovers with %s ps -a --filter label=%s", s.engine, s.runLabel)
}

// stopped returns the containers that aren't running.
func (s *stack) stopped(ctx context.Context) ([]container, error) {
	var stopped []container
	for _, c := range s.containers {
		state, err := s.command(ctx, "inspect", "--format", "{{.State.Running}}", c.id)
		if err != nil {
			return nil, err
		}
		if state != "true" {
			stopped = append(stopped, c)
		}
	}
	return stopped, nil
}

// watch calls stop once a container has stopped. Without TiKV, TiDB retries for so long that the suite takes minutes to fail.
func (s *stack) watch(ctx context.Context, every time.Duration, stop func()) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		if stopped, err := s.stopped(ctx); err == nil && len(stopped) > 0 {
			stop()
			return
		}
	}
}

// explain adds any containers that have stopped to an error, and prints the end of their logs. If none has stopped and
// all is set, it prints every log.
func (s *stack) explain(parent context.Context, err error, all bool) error {
	if parent.Err() != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	show, stateErr := s.stopped(ctx)
	err = errors.Join(err, stateErr)
	for _, c := range show {
		err = errors.Join(err, fmt.Errorf("%s has stopped. If its log shows no error, the engine might have run out of memory", c.name))
	}
	if len(show) == 0 && all {
		show = s.containers
	}
	for _, c := range show {
		tail, logErr := s.command(ctx, "logs", "--tail", "20", c.id)
		fmt.Fprintf(os.Stderr, "Last lines from %s:\n%s\n", c.name, tail)
		err = errors.Join(err, logErr)
	}
	return err
}

func validID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(b) == 32
}
