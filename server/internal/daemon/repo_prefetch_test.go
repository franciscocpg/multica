package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/multica-ai/multica/server/internal/daemon/repocache"
)

const (
	prefetchCachedURL   = "https://example.com/team/cached.git"
	prefetchUncachedURL = "https://example.com/team/uncached.git"
)

type syncRecordingRepoCache struct {
	mu     sync.Mutex
	cached map[string]bool
	synced []string
}

func newSyncRecordingRepoCache(cachedURLs ...string) *syncRecordingRepoCache {
	c := &syncRecordingRepoCache{cached: make(map[string]bool)}
	for _, url := range cachedURLs {
		c.cached[url] = true
	}
	return c
}

func (c *syncRecordingRepoCache) Lookup(_, url string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cached[url] {
		return "/cache/" + url
	}
	return ""
}

func (c *syncRecordingRepoCache) BarePath(_, url string) string { return "/cache/" + url }

func (c *syncRecordingRepoCache) Sync(_ string, repos []repocache.RepoInfo) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, repo := range repos {
		c.synced = append(c.synced, repo.URL)
		c.cached[repo.URL] = true
	}
	return nil
}

func (c *syncRecordingRepoCache) WithRepoLock(_ string, fn func() error) error { return fn() }

func (c *syncRecordingRepoCache) CreateWorktree(repocache.WorktreeParams) (*repocache.WorktreeResult, error) {
	return nil, nil
}

func (c *syncRecordingRepoCache) syncedURLs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.synced...)
}

func repoURLs(repos []RepoData) []string {
	urls := make([]string, 0, len(repos))
	for _, repo := range repos {
		urls = append(urls, repo.URL)
	}
	return urls
}

func TestReposToPrefetchAtRegistration(t *testing.T) {
	t.Parallel()

	registry := []RepoData{
		{URL: prefetchCachedURL, Ref: "main"},
		{URL: prefetchUncachedURL},
	}
	cachedPath := func(url string) string {
		if url == prefetchCachedURL {
			return "/cache/cached.git"
		}
		return ""
	}

	cases := []struct {
		policy RepoPrefetchPolicy
		want   []string
	}{
		{RepoPrefetchEager, []string{prefetchCachedURL, prefetchUncachedURL}},
		{RepoPrefetchOff, []string{}},
		{RepoPrefetchAuto, []string{prefetchCachedURL}},
		{"", []string{prefetchCachedURL}},
		{"bogus", []string{prefetchCachedURL}},
	}
	for _, tc := range cases {
		got := repoURLs(reposToPrefetchAtRegistration(tc.policy, registry, cachedPath))
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("policy %q: prefetch %v, want %v", tc.policy, got, tc.want)
		}
	}
}

func TestReposToPrefetchAtRegistrationKeepsRepoData(t *testing.T) {
	t.Parallel()

	registry := []RepoData{{URL: prefetchCachedURL, Ref: "release", SparsePaths: []string{"docs"}}}
	got := reposToPrefetchAtRegistration(RepoPrefetchAuto, registry, func(string) string { return "/cache/cached.git" })
	if !reflect.DeepEqual(got, registry) {
		t.Fatalf("prefetch %+v, want %+v", got, registry)
	}
}

func TestReposToPrefetchAtRegistrationAutoWithNothingCached(t *testing.T) {
	t.Parallel()

	registry := []RepoData{{URL: prefetchCachedURL}, {URL: prefetchUncachedURL}}
	if got := reposToPrefetchAtRegistration(RepoPrefetchAuto, registry, func(string) string { return "" }); len(got) != 0 {
		t.Fatalf("prefetch %v, want nothing", repoURLs(got))
	}
}

func TestRepoPrefetchPolicyFromEnv(t *testing.T) {
	cases := []struct {
		raw  string
		want RepoPrefetchPolicy
	}{
		{"", DefaultRepoPrefetch},
		{"auto", RepoPrefetchAuto},
		{" EAGER ", RepoPrefetchEager},
		{"off", RepoPrefetchOff},
		{"lazy", DefaultRepoPrefetch},
		{"true", DefaultRepoPrefetch},
	}
	for _, tc := range cases {
		t.Setenv(repoPrefetchEnv, tc.raw)
		if got := repoPrefetchPolicyFromEnv(repoPrefetchEnv, DefaultRepoPrefetch); got != tc.want {
			t.Errorf("%s=%q: policy %q, want %q", repoPrefetchEnv, tc.raw, got, tc.want)
		}
	}
	if DefaultRepoPrefetch != RepoPrefetchAuto {
		t.Fatalf("DefaultRepoPrefetch = %q, want %q", DefaultRepoPrefetch, RepoPrefetchAuto)
	}
}

func TestLoadConfigRepoPrefetch(t *testing.T) {
	stageFakeAgent(t)
	redirectTestHome(t, t.TempDir())
	t.Setenv("SHELL", filepath.Join(t.TempDir(), "missing-shell"))

	for raw, want := range map[string]RepoPrefetchPolicy{
		"":      RepoPrefetchAuto,
		"eager": RepoPrefetchEager,
		"off":   RepoPrefetchOff,
		"never": RepoPrefetchAuto,
	} {
		t.Setenv(repoPrefetchEnv, raw)
		cfg, err := LoadConfig(Overrides{ServerURL: "http://localhost:0", WorkspacesRoot: t.TempDir()})
		if err != nil {
			t.Fatalf("LoadConfig with %s=%q: %v", repoPrefetchEnv, raw, err)
		}
		if cfg.RepoPrefetch != want {
			t.Errorf("%s=%q: RepoPrefetch = %q, want %q", repoPrefetchEnv, raw, cfg.RepoPrefetch, want)
		}
	}
}

func TestPrefetchRegisteredWorkspaceReposFollowsPolicy(t *testing.T) {
	t.Parallel()

	registry := []RepoData{{URL: prefetchCachedURL}, {URL: prefetchUncachedURL}}
	cases := []struct {
		policy RepoPrefetchPolicy
		want   []string
	}{
		{RepoPrefetchAuto, []string{prefetchCachedURL}},
		{RepoPrefetchEager, []string{prefetchCachedURL, prefetchUncachedURL}},
		{RepoPrefetchOff, nil},
	}
	for _, tc := range cases {
		cache := newSyncRecordingRepoCache(prefetchCachedURL)
		d := &Daemon{cfg: Config{RepoPrefetch: tc.policy}, repoCache: cache, logger: discardLogger()}

		d.prefetchRegisteredWorkspaceRepos("ws-1", registry)

		if got := cache.syncedURLs(); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("policy %q: synced %v, want %v", tc.policy, got, tc.want)
		}
	}
}

func TestPrefetchRegisteredWorkspaceReposAutoDoesNotCloneUncachedRepo(t *testing.T) {
	t.Parallel()

	cachedRepo := createDaemonTestRepo(t)
	uncachedRepo := createDaemonTestRepo(t)
	cache := repocache.New(t.TempDir(), discardLogger())
	if err := cache.Sync("ws-1", []repocache.RepoInfo{{URL: cachedRepo}}); err != nil {
		t.Fatalf("seed repo cache: %v", err)
	}
	d := &Daemon{cfg: Config{RepoPrefetch: RepoPrefetchAuto}, repoCache: cache, logger: discardLogger()}

	d.prefetchRegisteredWorkspaceRepos("ws-1", []RepoData{{URL: cachedRepo}, {URL: uncachedRepo}})

	if cache.Lookup("ws-1", cachedRepo) == "" {
		t.Fatal("cached repo disappeared after registration prefetch")
	}
	if path := cache.Lookup("ws-1", uncachedRepo); path != "" {
		t.Fatalf("auto prefetch cloned a repo this machine never used: %s", path)
	}
}

func TestEnsureRepoReadyMissSyncsOnlyRequestedRepo(t *testing.T) {
	t.Parallel()

	const otherURL = "https://example.com/team/other.git"
	d := newRepoReadyTestDaemon(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(WorkspaceReposResponse{
			WorkspaceID: "ws-1",
			Repos: []RepoData{
				{URL: otherURL},
				{URL: prefetchUncachedURL, Ref: "release", SparsePaths: []string{"docs"}},
				{URL: prefetchCachedURL},
			},
			ReposVersion: "v1",
		})
	})
	cache := newSyncRecordingRepoCache(prefetchCachedURL)
	d.repoCache = cache
	d.workspaces["ws-1"] = newWorkspaceState("ws-1", nil, "", nil, nil)

	got, err := d.ensureRepoReady(context.Background(), "ws-1", prefetchUncachedURL)
	if err != nil {
		t.Fatalf("ensureRepoReady: %v", err)
	}
	if got != prefetchUncachedURL {
		t.Fatalf("ensureRepoReady returned %q, want %q", got, prefetchUncachedURL)
	}
	if synced := cache.syncedURLs(); !reflect.DeepEqual(synced, []string{prefetchUncachedURL}) {
		t.Fatalf("synced %v, want only the requested repo", synced)
	}
}

func TestEnsureRepoReadyMissSyncsTaskOnlyRepo(t *testing.T) {
	t.Parallel()

	d := newRepoReadyTestDaemon(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(WorkspaceReposResponse{
			WorkspaceID:  "ws-1",
			Repos:        []RepoData{{URL: prefetchCachedURL}},
			ReposVersion: "v1",
		})
	})
	cache := newSyncRecordingRepoCache()
	d.repoCache = cache
	ws := newWorkspaceState("ws-1", nil, "", nil, nil)
	ws.taskRepoURLs = map[string]struct{}{prefetchUncachedURL: {}}
	d.workspaces["ws-1"] = ws

	if _, err := d.ensureRepoReady(context.Background(), "ws-1", prefetchUncachedURL); err != nil {
		t.Fatalf("ensureRepoReady: %v", err)
	}
	if synced := cache.syncedURLs(); !reflect.DeepEqual(synced, []string{prefetchUncachedURL}) {
		t.Fatalf("synced %v, want only the requested repo", synced)
	}
}

func TestWorkspaceRepoToSyncKeepsRegistryEntry(t *testing.T) {
	t.Parallel()

	entry := RepoData{URL: prefetchUncachedURL, Ref: "release", SparsePaths: []string{"docs"}}
	registry := []RepoData{{URL: prefetchCachedURL}, entry}
	if got := workspaceRepoToSync(registry, prefetchUncachedURL); !reflect.DeepEqual(got, entry) {
		t.Fatalf("workspaceRepoToSync = %+v, want %+v", got, entry)
	}
	if got := workspaceRepoToSync(registry, "https://example.com/team/task-only.git"); got.URL != "https://example.com/team/task-only.git" {
		t.Fatalf("workspaceRepoToSync for an unregistered URL = %+v, want the URL itself", got)
	}
}
