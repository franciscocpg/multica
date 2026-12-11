package repocache

import (
	"bytes"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

const seedingLogMessage = "repo cache: seeding from local cache"

func newSeedTestCache(t *testing.T) (*Cache, *networkTracker, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	cache := New(t.TempDir(), slog.New(slog.NewTextHandler(logs, nil)))
	tracker := newNetworkTracker(0)
	tracker.instrument(cache)
	return cache, tracker, logs
}

func syncOrFail(t *testing.T, cache *Cache, workspaceID string, repos ...string) {
	t.Helper()
	infos := make([]RepoInfo, 0, len(repos))
	for _, repo := range repos {
		infos = append(infos, RepoInfo{URL: repo})
	}
	if err := cache.Sync(workspaceID, infos); err != nil {
		t.Fatalf("Sync %s failed: %v", workspaceID, err)
	}
}

func cacheBranches(t *testing.T, barePath string) []string {
	t.Helper()
	out, err := runGitOutput("-C", barePath, "for-each-ref", "--format=%(refname)", "refs/heads/")
	if err != nil {
		t.Fatalf("list branches in %s: %v", barePath, err)
	}
	return strings.Fields(string(out))
}

func sharesObjectFile(t *testing.T, a, b string) bool {
	t.Helper()
	shared := false
	root := filepath.Join(a, "objects")
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || shared {
			return err
		}
		rel, err := filepath.Rel(a, path)
		if err != nil {
			return err
		}
		infoA, errA := os.Stat(path)
		infoB, errB := os.Stat(filepath.Join(b, rel))
		if errA == nil && errB == nil && os.SameFile(infoA, infoB) {
			shared = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return shared
}

func TestSyncSeedsFromSiblingWorkspaceCache(t *testing.T) {
	t.Parallel()
	sourceRepo := createTestRepo(t)
	cache, tracker, logs := newSeedTestCache(t)

	syncOrFail(t, cache, "ws-1", sourceRepo)
	siblingPath := cache.Lookup("ws-1", sourceRepo)
	runGitAuthored(t, siblingPath, "branch", "agent/other-workspace/1234", getRemoteDefaultBranch(siblingPath))
	addEmptyCommit(t, sourceRepo, "second")
	wantHead := gitHead(t, sourceRepo)

	syncOrFail(t, cache, "ws-2", sourceRepo)

	seededPath := cache.Lookup("ws-2", sourceRepo)
	if seededPath == "" {
		t.Fatal("ws-2 has no cache after seeding")
	}
	if got := tracker.clonesByURL[sourceRepo]; got != 1 {
		t.Fatalf("network clones = %d, want 1 (ws-2 must be seeded locally)", got)
	}
	if !strings.Contains(logs.String(), seedingLogMessage) {
		t.Fatalf("logs do not mention seeding:\n%s", logs.String())
	}
	if got := gitConfigGet(t, seededPath, "remote.origin.url"); got != sourceRepo {
		t.Fatalf("seeded origin = %q, want %q", got, sourceRepo)
	}
	if got := gitConfigGet(t, seededPath, "remote.origin.fetch"); got != modernFetchRefspec {
		t.Fatalf("seeded fetch refspec = %q, want %q", got, modernFetchRefspec)
	}
	if got := gitRefCommit(t, seededPath, getRemoteDefaultBranch(seededPath)); got != wantHead {
		t.Fatalf("seeded default branch = %s, want latest source commit %s", got, wantHead)
	}
	for _, branch := range cacheBranches(t, seededPath) {
		if strings.HasPrefix(branch, "refs/heads/agent/") {
			t.Fatalf("seeded cache inherited sibling branch %s", branch)
		}
	}
	if isPartialClone(seededPath) {
		t.Fatal("a cache seeded from a full sibling must not be partial")
	}
	if runtime.GOOS != "windows" && !sharesObjectFile(t, siblingPath, seededPath) {
		t.Fatal("seeded cache does not hardlink any object file from its sibling")
	}
}

func TestSyncClonesFromNetworkWithoutSiblingCache(t *testing.T) {
	t.Parallel()
	firstRepo := createTestRepo(t)
	secondRepo := createTestRepo(t)
	cache, tracker, logs := newSeedTestCache(t)

	syncOrFail(t, cache, "ws-1", firstRepo)
	syncOrFail(t, cache, "ws-2", secondRepo)

	if got := tracker.clonesByURL[firstRepo]; got != 1 {
		t.Fatalf("network clones of first repo = %d, want 1", got)
	}
	if got := tracker.clonesByURL[secondRepo]; got != 1 {
		t.Fatalf("network clones of second repo = %d, want 1", got)
	}
	if strings.Contains(logs.String(), seedingLogMessage) {
		t.Fatalf("seeding ran without a sibling cache of the same URL:\n%s", logs.String())
	}
}

func TestSyncSkipsBusySiblingCache(t *testing.T) {
	t.Parallel()
	sourceRepo := createTestRepo(t)
	cache, tracker, logs := newSeedTestCache(t)

	syncOrFail(t, cache, "ws-1", sourceRepo)
	siblingLock := cache.lockForRepo(cache.Lookup("ws-1", sourceRepo))
	siblingLock.Lock()
	syncOrFail(t, cache, "ws-2", sourceRepo)
	siblingLock.Unlock()

	if got := tracker.clonesByURL[sourceRepo]; got != 2 {
		t.Fatalf("network clones = %d, want 2 (a busy sibling must be skipped)", got)
	}
	if strings.Contains(logs.String(), seedingLogMessage) {
		t.Fatalf("seeding used a sibling whose repo lock was held:\n%s", logs.String())
	}
	if cache.Lookup("ws-2", sourceRepo) == "" {
		t.Fatal("ws-2 has no cache after the network clone")
	}
}

func TestSyncDiscardsSeededCacheWhenFetchFails(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	sourceRepo := filepath.Join(parent, "repo")
	if err := os.MkdirAll(sourceRepo, 0o755); err != nil {
		t.Fatalf("create source dir: %v", err)
	}
	createTestRepoAt(t, sourceRepo)
	cache, tracker, logs := newSeedTestCache(t)

	syncOrFail(t, cache, "ws-1", sourceRepo)
	if err := os.Rename(sourceRepo, filepath.Join(parent, "unreachable")); err != nil {
		t.Fatalf("make origin unreachable: %v", err)
	}

	if err := cache.Sync("ws-2", []RepoInfo{{URL: sourceRepo}}); err == nil {
		t.Fatal("Sync succeeded for a workspace that cannot fetch the origin")
	}

	if !strings.Contains(logs.String(), seedingLogMessage) {
		t.Fatalf("seeding was not attempted:\n%s", logs.String())
	}
	if got := cache.Lookup("ws-2", sourceRepo); got != "" {
		t.Fatalf("ws-2 kept a cache it could not fetch: %s", got)
	}
	if _, err := os.Stat(cache.BarePath("ws-2", sourceRepo)); !os.IsNotExist(err) {
		t.Fatalf("seeded directory was not removed: %v", err)
	}
	if got := tracker.clonesByURL[sourceRepo]; got != 2 {
		t.Fatalf("network clones = %d, want 2 (the network fallback must still run)", got)
	}
	if cache.Lookup("ws-1", sourceRepo) == "" {
		t.Fatal("the sibling cache was damaged by a failed seed")
	}
}

func TestSyncSeedsPartialCloneFromPartialSibling(t *testing.T) {
	t.Parallel()
	sourceRepo := createFilterableTestRepo(t)
	cache, tracker, _ := newSeedTestCache(t)
	cache.SetPartialClone(true)

	syncOrFail(t, cache, "ws-1", sourceRepo)
	if !isPartialClone(cache.Lookup("ws-1", sourceRepo)) {
		t.Fatal("sibling cache is not a partial clone; the filter was ignored")
	}
	cache.SetPartialClone(false)

	syncOrFail(t, cache, "ws-2", sourceRepo)

	seededPath := cache.Lookup("ws-2", sourceRepo)
	if got := tracker.clonesByURL[sourceRepo]; got != 1 {
		t.Fatalf("network clones = %d, want 1 (ws-2 must be seeded locally)", got)
	}
	if !isPartialClone(seededPath) {
		t.Fatal("cache seeded from a partial sibling is not configured as partial")
	}
	if got := gitConfigGet(t, seededPath, "remote.origin.partialclonefilter"); got != partialCloneFilter {
		t.Fatalf("partialclonefilter = %q, want %q", got, partialCloneFilter)
	}
	missing, err := runGitOutput("-C", seededPath, "rev-list", "--objects", "--missing=print", "--all")
	if err != nil {
		t.Fatalf("list missing objects: %v", err)
	}
	if !slices.ContainsFunc(strings.Fields(string(missing)), func(field string) bool { return strings.HasPrefix(field, "?") }) {
		t.Fatal("seeded cache has every blob; the test no longer exercises lazy fetching")
	}

	result, err := cache.CreateWorktree(WorktreeParams{
		WorkspaceID: "ws-2",
		RepoURL:     sourceRepo,
		WorkDir:     t.TempDir(),
		AgentName:   "Seeded",
		TaskID:      "b2c3d4e5-f6a7-8901-bcde-f12345678901",
	})
	if err != nil {
		t.Fatalf("CreateWorktree failed: %v", err)
	}
	assertCheckoutIsComplete(t, result.Path)
}

func TestSeedCloneArgsAvoidHardlinksOnWindows(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		goos          string
		wantNoHardlnk bool
	}{
		{goos: "linux", wantNoHardlnk: false},
		{goos: "darwin", wantNoHardlnk: false},
		{goos: "windows", wantNoHardlnk: true},
	} {
		args := seedCloneArgs(tt.goos, "source.git", "dest.git")
		if got := slices.Contains(args, "--no-hardlinks"); got != tt.wantNoHardlnk {
			t.Fatalf("seedCloneArgs(%q) --no-hardlinks = %v, want %v", tt.goos, got, tt.wantNoHardlnk)
		}
		if !slices.Contains(args, "--local") || !slices.Contains(args, "--bare") {
			t.Fatalf("seedCloneArgs(%q) = %v, want a bare local clone", tt.goos, args)
		}
		if src, dst := args[len(args)-2], args[len(args)-1]; src != "source.git" || dst != "dest.git" {
			t.Fatalf("seedCloneArgs(%q) operands = %q %q", tt.goos, src, dst)
		}
	}
}
