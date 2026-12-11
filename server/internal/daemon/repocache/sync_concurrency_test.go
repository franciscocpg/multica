package repocache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"
)

type networkTracker struct {
	mu             sync.Mutex
	active         int
	maxActive      int
	activeClones   map[string]int
	clonesByURL    map[string]int
	fetches        int
	overlapClones  []string
	operationDelay time.Duration
}

func newNetworkTracker(delay time.Duration) *networkTracker {
	return &networkTracker{
		activeClones:   map[string]int{},
		clonesByURL:    map[string]int{},
		operationDelay: delay,
	}
}

func (tr *networkTracker) begin() {
	tr.mu.Lock()
	tr.active++
	if tr.active > tr.maxActive {
		tr.maxActive = tr.active
	}
	tr.mu.Unlock()
	time.Sleep(tr.operationDelay)
}

func (tr *networkTracker) end() {
	tr.mu.Lock()
	tr.active--
	tr.mu.Unlock()
}

func (tr *networkTracker) instrument(c *Cache) {
	realClone := c.cloneBare
	realFetch := c.fetchBare
	c.cloneBare = func(ctx context.Context, url, dest string, partialClone bool, logger *slog.Logger) error {
		key := bareDirName(url)
		tr.mu.Lock()
		tr.activeClones[key]++
		tr.clonesByURL[url]++
		if tr.activeClones[key] > 1 {
			tr.overlapClones = append(tr.overlapClones, url)
		}
		tr.mu.Unlock()
		tr.begin()
		defer func() {
			tr.end()
			tr.mu.Lock()
			tr.activeClones[key]--
			tr.mu.Unlock()
		}()
		return realClone(ctx, url, dest, partialClone, logger)
	}
	c.fetchBare = func(ctx context.Context, barePath string) error {
		tr.mu.Lock()
		tr.fetches++
		tr.mu.Unlock()
		tr.begin()
		defer tr.end()
		return realFetch(ctx, barePath)
	}
}

func syncWorkspacesConcurrently(t *testing.T, c *Cache, workspaces []string, repos []RepoInfo) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make(chan error, len(workspaces))
	for i, ws := range workspaces {
		ordered := append(append([]RepoInfo{}, repos[i%len(repos):]...), repos[:i%len(repos)]...)
		wg.Add(1)
		go func(ws string, ordered []RepoInfo) {
			defer wg.Done()
			if err := c.Sync(ws, ordered); err != nil {
				errs <- fmt.Errorf("%s: %w", ws, err)
			}
		}(ws, ordered)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Sync failed: %v", err)
	}
}

func TestSyncLimitsConcurrentNetworkOperationsAcrossWorkspaces(t *testing.T) {
	t.Parallel()
	repos := []RepoInfo{
		{URL: createTestRepo(t)},
		{URL: createTestRepo(t)},
		{URL: createTestRepo(t)},
	}
	workspaces := []string{"ws-1", "ws-2", "ws-3", "ws-4", "ws-5", "ws-6"}

	cache := New(t.TempDir(), testLogger())
	cache.SetSyncConcurrency(2)
	tracker := newNetworkTracker(30 * time.Millisecond)
	tracker.instrument(cache)

	syncWorkspacesConcurrently(t, cache, workspaces, repos)

	for _, ws := range workspaces {
		for _, repo := range repos {
			if cache.Lookup(ws, repo.URL) == "" {
				t.Fatalf("%s has no cache for %s", ws, repo.URL)
			}
		}
	}
	if len(tracker.overlapClones) > 0 {
		t.Fatalf("the same URL was cloned concurrently: %v", tracker.overlapClones)
	}
	for _, repo := range repos {
		if got := tracker.clonesByURL[repo.URL]; got < 1 || got > len(workspaces) {
			t.Fatalf("network clones of %s = %d, want between 1 and %d", repo.URL, got, len(workspaces))
		}
	}

	fetchesBefore := tracker.fetches
	syncWorkspacesConcurrently(t, cache, workspaces, repos)

	if got, want := tracker.fetches-fetchesBefore, len(workspaces)*len(repos); got != want {
		t.Fatalf("fetches = %d, want %d", got, want)
	}
	if tracker.maxActive > 2 {
		t.Fatalf("max concurrent network operations = %d, want at most 2", tracker.maxActive)
	}
	if tracker.maxActive < 2 {
		t.Fatalf("max concurrent network operations = %d, want the limit of 2 to be used", tracker.maxActive)
	}
}

func TestSyncConcurrencyOfOneSerializesNetworkOperations(t *testing.T) {
	t.Parallel()
	repos := []RepoInfo{{URL: createTestRepo(t)}, {URL: createTestRepo(t)}}
	cache := New(t.TempDir(), testLogger())
	cache.SetSyncConcurrency(1)
	tracker := newNetworkTracker(10 * time.Millisecond)
	tracker.instrument(cache)

	syncWorkspacesConcurrently(t, cache, []string{"ws-1", "ws-2", "ws-3"}, repos)
	syncWorkspacesConcurrently(t, cache, []string{"ws-1", "ws-2", "ws-3"}, repos)

	if tracker.maxActive != 1 {
		t.Fatalf("max concurrent network operations = %d, want 1", tracker.maxActive)
	}
}

func TestSetSyncConcurrencyFallsBackToDefault(t *testing.T) {
	t.Parallel()
	cache := New(t.TempDir(), testLogger())
	for _, n := range []int{0, -3} {
		cache.SetSyncConcurrency(n)
		if got := cap(*cache.networkSlots.Load()); got != defaultSyncConcurrency {
			t.Fatalf("SetSyncConcurrency(%d) capacity = %d, want %d", n, got, defaultSyncConcurrency)
		}
	}
	cache.SetSyncConcurrency(5)
	if got := cap(*cache.networkSlots.Load()); got != 5 {
		t.Fatalf("SetSyncConcurrency(5) capacity = %d, want 5", got)
	}
}

func TestCloneLockIsSharedByEquivalentURLs(t *testing.T) {
	t.Parallel()
	cache := New(t.TempDir(), testLogger())
	plain := cache.cloneLockForURL("https://github.com/org/repo")
	if got := cache.cloneLockForURL("https://github.com/org/repo.git"); got != plain {
		t.Fatal("URLs with and without .git must share one clone lock")
	}
	if got := cache.cloneLockForURL("git@github.com:org/repo.git"); got != plain {
		t.Fatal("HTTPS and SSH URLs of one repository must share one clone lock")
	}
	if got := cache.cloneLockForURL("https://github.com/org/other"); got == plain {
		t.Fatal("different repositories must not share a clone lock")
	}
}

func TestSyncWaitingForNetworkSlotHonorsCancellation(t *testing.T) {
	t.Parallel()
	sourceRepo := createTestRepo(t)
	cache := New(t.TempDir(), testLogger())
	cache.SetSyncConcurrency(1)
	cloneCalled := make(chan struct{}, 1)
	cache.cloneBare = func(context.Context, string, string, bool, *slog.Logger) error {
		cloneCalled <- struct{}{}
		return errors.New("clone must not run while the only slot is taken")
	}

	release, err := cache.acquireNetworkSlot(context.Background())
	if err != nil {
		t.Fatalf("acquire slot: %v", err)
	}
	defer release()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = cache.SyncContext(ctx, "ws-1", []RepoInfo{{URL: sourceRepo}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SyncContext error = %v, want context deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("SyncContext returned after %s, want prompt return on cancellation", elapsed)
	}
	select {
	case <-cloneCalled:
		t.Fatal("clone ran without a network slot")
	default:
	}
	if _, err := os.Stat(cache.BarePath("ws-1", sourceRepo)); !os.IsNotExist(err) {
		t.Fatalf("bare cache exists after cancelled sync: %v", err)
	}

	unlock, err := cache.lockRepoURLContext(context.Background(), "ws-1", sourceRepo)
	if err != nil {
		t.Fatalf("repo lock still held after cancelled sync: %v", err)
	}
	unlock()
	cloneLock := cache.cloneLockForURL(sourceRepo)
	if err := cloneLock.LockContext(context.Background()); err != nil {
		t.Fatalf("clone lock still held after cancelled sync: %v", err)
	}
	cloneLock.Unlock()
}

func TestSyncWaitingForSameURLCloneHonorsCancellation(t *testing.T) {
	t.Parallel()
	sourceRepo := createTestRepo(t)
	cache := New(t.TempDir(), testLogger())
	cloneLock := cache.cloneLockForURL(sourceRepo)
	cloneLock.Lock()
	defer cloneLock.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- cache.SyncContext(ctx, "ws-2", []RepoInfo{{URL: sourceRepo}})
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("SyncContext error = %v, want context canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SyncContext kept waiting for the clone lock after cancellation")
	}
	if got := len(*cache.networkSlots.Load()); got != 0 {
		t.Fatalf("network slots in use after cancelled sync = %d, want 0", got)
	}
}
