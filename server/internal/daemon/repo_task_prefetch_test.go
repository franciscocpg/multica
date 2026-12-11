package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRepoTaskPrefetchPolicyFromEnv(t *testing.T) {
	cases := []struct {
		raw  string
		want RepoTaskPrefetchPolicy
	}{
		{"", DefaultRepoTaskPrefetch},
		{"lazy", RepoTaskPrefetchLazy},
		{" EAGER ", RepoTaskPrefetchEager},
		{"off", DefaultRepoTaskPrefetch},
		{"true", DefaultRepoTaskPrefetch},
	}
	for _, tc := range cases {
		t.Setenv(repoTaskPrefetchEnv, tc.raw)
		if got := repoTaskPrefetchPolicyFromEnv(repoTaskPrefetchEnv, DefaultRepoTaskPrefetch); got != tc.want {
			t.Errorf("%s=%q: policy %q, want %q", repoTaskPrefetchEnv, tc.raw, got, tc.want)
		}
	}
	if DefaultRepoTaskPrefetch != RepoTaskPrefetchLazy {
		t.Fatalf("DefaultRepoTaskPrefetch = %q, want %q", DefaultRepoTaskPrefetch, RepoTaskPrefetchLazy)
	}
}

func TestLoadConfigRepoTaskPrefetch(t *testing.T) {
	stageFakeAgent(t)
	redirectTestHome(t, t.TempDir())
	t.Setenv("SHELL", filepath.Join(t.TempDir(), "missing-shell"))

	for raw, want := range map[string]RepoTaskPrefetchPolicy{
		"":      RepoTaskPrefetchLazy,
		"eager": RepoTaskPrefetchEager,
		"lazy":  RepoTaskPrefetchLazy,
		"never": RepoTaskPrefetchLazy,
	} {
		t.Setenv(repoTaskPrefetchEnv, raw)
		cfg, err := LoadConfig(Overrides{ServerURL: "http://localhost:0", WorkspacesRoot: t.TempDir()})
		if err != nil {
			t.Fatalf("LoadConfig with %s=%q: %v", repoTaskPrefetchEnv, raw, err)
		}
		if cfg.RepoTaskPrefetch != want {
			t.Errorf("%s=%q: RepoTaskPrefetch = %q, want %q", repoTaskPrefetchEnv, raw, cfg.RepoTaskPrefetch, want)
		}
	}
}

func TestRegisterTaskReposLazyClonesOnlyOnCheckout(t *testing.T) {
	t.Parallel()

	checkedOut := createDaemonTestRepo(t)
	untouched := createDaemonTestRepo(t)
	d := newRepoReadyTestDaemon(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(WorkspaceReposResponse{WorkspaceID: "ws-1", Repos: []RepoData{}, ReposVersion: "v1"})
	})
	d.workspaces["ws-1"] = newWorkspaceState("ws-1", nil, "", nil, nil)

	d.registerTaskRepos("ws-1", "task-lazy", []RepoData{{URL: checkedOut}, {URL: untouched}})
	d.waitBackgroundSyncs()

	for _, url := range []string{checkedOut, untouched} {
		if d.repoCache.Lookup("ws-1", url) != "" {
			t.Fatalf("lazy task prefetch cloned %s when the task started", url)
		}
		if d.resolveWorkspaceRepoURL("ws-1", url) != url {
			t.Fatalf("task repo %s is not allowed for checkout", url)
		}
	}

	if _, err := d.ensureRepoReady(context.Background(), "ws-1", checkedOut); err != nil {
		t.Fatalf("ensureRepoReady: %v", err)
	}
	if d.repoCache.Lookup("ws-1", checkedOut) == "" {
		t.Fatal("checkout did not clone the requested task repo")
	}
	if d.repoCache.Lookup("ws-1", untouched) != "" {
		t.Fatal("checkout of one task repo cloned another one")
	}
}

func TestEnsureRepoReadyKeepsCloningAfterCallerGivesUp(t *testing.T) {
	t.Parallel()

	var repoURL string
	d := newRepoReadyTestDaemon(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(WorkspaceReposResponse{WorkspaceID: "ws-1", Repos: []RepoData{{URL: repoURL}}, ReposVersion: "v1"})
	})
	repoURL, release := newGatedGitHTTPServer(t, createDaemonTestRepo(t))
	d.workspaces["ws-1"] = newWorkspaceState("ws-1", nil, "", nil, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := d.ensureRepoReady(ctx, "ws-1", repoURL); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ensureRepoReady error = %v, want the caller's deadline", err)
	}

	close(release)
	d.waitBackgroundSyncs()
	if d.repoCache.Lookup("ws-1", repoURL) == "" {
		t.Fatal("clone stopped when the checkout caller gave up")
	}
	path, err := d.ensureRepoReady(context.Background(), "ws-1", repoURL)
	if err != nil || path != repoURL {
		t.Fatalf("retried ensureRepoReady = %q, %v; want the cached repo", path, err)
	}
}

func newGatedGitHTTPServer(t *testing.T, sourceRepo string) (string, chan struct{}) {
	t.Helper()
	root := t.TempDir()
	if out, err := exec.Command("git", "clone", "--bare", sourceRepo, filepath.Join(root, "repo.git")).CombinedOutput(); err != nil {
		t.Fatalf("create served repo: %v\n%s", err, out)
	}
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	backend := &cgi.Handler{
		Path: gitPath,
		Args: []string{"http-backend"},
		Env:  []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1"},
	}
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		server.Close()
	})
	return strings.TrimSuffix(server.URL, "/") + "/repo.git", release
}
