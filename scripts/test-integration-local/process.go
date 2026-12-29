//go:build darwin || linux

package main

import (
	"context"
	"errors"
	"os/exec"
	"syscall"
	"time"
)

// Keep terminal signals away from the CLI during create and cleanup. A test
// server can outlive go test and keep its output pipes open, so cancellation
// must address the process group independently of Wait.
func execute(ctx context.Context, cmd *exec.Cmd) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 3 * time.Second
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil || ctx.Err() != nil {
			stopGroup(cmd.Process.Pid)
		}
		return errors.Join(ctx.Err(), err)
	case <-ctx.Done():
		stopGroup(cmd.Process.Pid)
		return errors.Join(ctx.Err(), <-done)
	}
}

func stopGroup(pid int) {
	if err := syscall.Kill(-pid, syscall.SIGTERM); errors.Is(err, syscall.ESRCH) {
		return
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if errors.Is(syscall.Kill(-pid, 0), syscall.ESRCH) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}
