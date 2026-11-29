package codex

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// TestLive_CancelTurnInterruptsRealAppServerTurn is the protocol-level
// regression for the N0 incident: a long-running tool call must be interrupted
// by turn/interrupt, and the same thread must remain usable for the next turn.
//
// CC_CODEX_LIVE_HOME must point to a writable CODEX_HOME containing working
// credentials. The test is opt-in because it makes two real model calls.
func TestLive_CancelTurnInterruptsRealAppServerTurn(t *testing.T) {
	home := strings.TrimSpace(os.Getenv("CC_CODEX_LIVE_HOME"))
	if home == "" {
		t.Skip("CC_CODEX_LIVE_HOME not set")
	}
	bin, err := resolveCodexExecutable("")
	if err != nil {
		t.Skip("codex CLI not in PATH")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	workDir := t.TempDir()
	marker := filepath.Join(workDir, "block-started")
	blocker := filepath.Join(workDir, "block.sh")
	script := "#!/bin/sh\n" +
		"touch " + shellQuote(marker) + "\n" +
		"sleep 347\n"
	if err := os.WriteFile(blocker, []byte(script), 0o700); err != nil {
		t.Fatalf("write blocker: %v", err)
	}

	base := appServerConnBase{
		cliBin:    bin,
		url:       "stdio://",
		codexHome: home,
		workDir:   workDir,
		scope:     appServerScopeProcess,
	}
	session, err := newAppServerSession(ctx, base, workDir, "", "", "yolo", "", "", "", "", "", "", 0)
	if err != nil {
		t.Fatalf("start session: %v", err)
	}
	defer func() { _ = session.Close() }()

	if session.currentConn().pooled {
		t.Fatal("scope=process session unexpectedly used a pooled app-server")
	}
	threadID := session.CurrentSessionID()
	if threadID == "" {
		t.Fatal("empty thread id")
	}

	prompt := "Use the shell to run " + blocker +
		" exactly as written, wait for it to finish, then reply DONE. Do not use another command."
	if err := session.Send(prompt, "", nil, nil); err != nil {
		t.Fatalf("start long turn: %v", err)
	}
	if err := waitForFile(marker, 75*time.Second); err != nil {
		t.Fatalf("blocker never started, so cancellation could not be verified: %v", err)
	}
	t.Logf("long tool call started; pid=%d thread=%s", session.currentConn().pid(), threadID)

	if err := session.CancelTurn(); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	if err := waitForTurnEnd(session.Events(), 30*time.Second); err != nil {
		t.Fatalf("interrupted turn did not finish: %v", err)
	}
	if !session.Alive() {
		t.Fatal("session died after turn/interrupt")
	}
	if session.CurrentSessionID() != threadID {
		t.Fatalf("thread changed after interrupt: got %s want %s", session.CurrentSessionID(), threadID)
	}

	// The interrupted shell must not keep running after the turn has ended.
	deadline := time.Now().Add(10 * time.Second)
	for processReferences(blocker) && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if processReferences(blocker) {
		t.Fatalf("interrupted tool process still references %s", blocker)
	}

	if err := session.Send("Reply with exactly CANCEL-RECOVERY-OK and nothing else.", "", nil, nil); err != nil {
		t.Fatalf("start recovery turn: %v", err)
	}
	text, err := collectTurn(session.Events(), 90*time.Second)
	if err != nil {
		t.Fatalf("recovery turn failed: %v", err)
	}
	if !strings.Contains(text, "CANCEL-RECOVERY-OK") {
		t.Fatalf("recovery response = %q, want CANCEL-RECOVERY-OK", text)
	}
}

func waitForFile(path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return os.ErrDeadlineExceeded
}

func waitForTurnEnd(events <-chan core.Event, timeout time.Duration) error {
	deadline := time.After(timeout)
	for {
		select {
		case event := <-events:
			if event.Type == core.EventResult && event.Done {
				return nil
			}
			if event.Type == core.EventError && event.Error != nil {
				return event.Error
			}
		case <-deadline:
			return context.DeadlineExceeded
		}
	}
}

func processReferences(needle string) bool {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "cmdline"))
		if err != nil {
			continue
		}
		if strings.Contains(strings.ReplaceAll(string(raw), "\x00", " "), needle) {
			return true
		}
	}
	return false
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}
