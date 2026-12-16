package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multica-ai/multica/server/internal/cli"
)

func TestApplyConfigSetCodexHome(t *testing.T) {
	cwd := t.TempDir()
	t.Chdir(cwd)
	if err := os.Mkdir("codex-work", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("file", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(cwd, "codex-work")

	cfg := cli.CLIConfig{}
	if err := applyConfigSet(&cfg, "codex_home", "codex-work"); err != nil {
		t.Fatalf("set codex_home: %v", err)
	}
	if cfg.CodexHome != want {
		t.Fatalf("CodexHome = %q, want %q", cfg.CodexHome, want)
	}
	for _, invalid := range []string{"missing", "file"} {
		if err := applyConfigSet(&cfg, "codex_home", invalid); err == nil {
			t.Fatalf("codex_home accepted %q", invalid)
		}
		if cfg.CodexHome != want {
			t.Fatalf("CodexHome changed to %q after rejected value %q", cfg.CodexHome, invalid)
		}
	}

	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var reloaded cli.CLIConfig
	if err := json.Unmarshal(raw, &reloaded); err != nil {
		t.Fatal(err)
	}
	if reloaded.CodexHome != want {
		t.Fatalf("reloaded CodexHome = %q, want %q", reloaded.CodexHome, want)
	}

	if err := applyConfigSet(&cfg, "codex_home", ""); err != nil {
		t.Fatalf("clear codex_home: %v", err)
	}
	if cfg.CodexHome != "" {
		t.Fatalf("CodexHome = %q after clear", cfg.CodexHome)
	}
}

func TestApplyDaemonCodexHome(t *testing.T) {
	existing := t.TempDir()
	missing := filepath.Join(existing, "missing")
	for _, tc := range []struct {
		name       string
		env        string
		configured string
		want       string
		wantLog    string
	}{
		{name: "configured directory", configured: existing, want: existing, wantLog: "level=INFO"},
		{name: "environment wins", env: "/from/env", configured: existing, want: "/from/env"},
		{name: "not configured", want: ""},
		{name: "missing directory does not fall back to the default home", configured: missing, want: missing, wantLog: "level=ERROR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CODEX_HOME", tc.env)
			var logs bytes.Buffer
			if err := applyDaemonCodexHome(tc.configured, slog.New(slog.NewTextHandler(&logs, nil))); err != nil {
				t.Fatal(err)
			}
			if got := os.Getenv("CODEX_HOME"); got != tc.want {
				t.Fatalf("CODEX_HOME = %q, want %q", got, tc.want)
			}
			if tc.wantLog == "" && logs.Len() != 0 || !strings.Contains(logs.String(), tc.wantLog) {
				t.Fatalf("log = %q, want %q", logs.String(), tc.wantLog)
			}
		})
	}
}
