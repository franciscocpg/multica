package repocache

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}

func newBackoffTestCache(t *testing.T) (*Cache, *fakeClock) {
	t.Helper()
	cache := newTestCacheQuiet(t)
	clock := newFakeClock()
	cache.now = clock.Now
	return cache, clock
}

func TestTransientFailureBackoffDoublesUpToOneHour(t *testing.T) {
	t.Parallel()
	cache, clock := newBackoffTestCache(t)
	const repoURL = "https://example.com/org/repo.git"
	transient := errors.New("git fetch: fatal: unable to access: Could not resolve host: example.com: exit status 128")

	want := []time.Duration{
		time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute,
		16 * time.Minute, 32 * time.Minute, time.Hour, time.Hour,
	}
	for i, delay := range want {
		failure := cache.recordNetworkFailure(repoURL, transient)
		if failure.permanent {
			t.Fatalf("attempt %d classified as permanent", i+1)
		}
		if got := failure.retryAt.Sub(clock.Now()); got != delay {
			t.Fatalf("attempt %d backoff = %s, want %s", i+1, got, delay)
		}
		clock.Advance(delay)
	}
}

func TestPermanentFailureClassification(t *testing.T) {
	t.Parallel()
	for _, text := range []string{
		"git clone --bare: remote: Repository not found.\nfatal: repository 'https://example.com/org/gone.git/' not found: exit status 128",
		"git clone --bare: fatal: repository 'https://example.com/org/gone.git/' not found: exit status 128",
		"git clone --bare: fatal: Authentication failed for 'https://example.com/org/repo.git/': exit status 128",
		"git clone --bare: fatal: could not read Username for 'https://example.com': terminal prompts disabled: exit status 128",
		"git fetch: fatal: unable to access 'https://example.com/org/repo.git/': The requested URL returned error: 403: exit status 128",
		"git fetch: fatal: unable to access 'https://example.com/org/repo.git/': The requested URL returned error: 401: exit status 128",
		"git clone --bare: git@example.com: Permission denied (publickey).\nfatal: Could not read from remote repository.: exit status 128",
		"git clone --bare: fatal: 'org/repo.git' does not appear to be a git repository: exit status 128",
	} {
		if !isPermanentGitFailure(errors.New(text)) {
			t.Errorf("classified as transient, want permanent: %q", text)
		}
	}
	for _, err := range []error{
		errors.New("git fetch: fatal: unable to access 'https://example.com/org/repo.git/': Could not resolve host: example.com: exit status 128"),
		errors.New("git clone --bare: error: RPC failed; curl 56 Recv failure: Connection reset by peer: exit status 128"),
		errors.New("git clone --bare: Receiving objects: 40% (403/1000): exit status 128"),
		errors.Join(errors.New("git clone --bare: remote: Repository not found"), stalledError(5*time.Minute)),
		exceededError(2 * time.Hour),
	} {
		if isPermanentGitFailure(err) {
			t.Errorf("classified as permanent, want transient: %v", err)
		}
	}
}

func TestPermanentFailureBacksOffSixHours(t *testing.T) {
	t.Parallel()
	cache, clock := newBackoffTestCache(t)
	const repoURL = "https://example.com/org/gone.git"
	failure := cache.recordNetworkFailure(repoURL, errors.New("remote: Repository not found."))
	if !failure.permanent {
		t.Fatal("repository not found was classified as transient")
	}
	if got := failure.retryAt.Sub(clock.Now()); got != 6*time.Hour {
		t.Fatalf("permanent backoff = %s, want 6h", got)
	}
}

func TestBackoffIsSharedByEquivalentURLs(t *testing.T) {
	t.Parallel()
	cache, _ := newBackoffTestCache(t)
	cache.recordNetworkFailure("git@example.com:org/repo.git", errors.New("Connection reset"))
	if err := cache.syncBackoff(context.Background(), "https://example.com/org/repo"); !errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("syncBackoff for equivalent URL = %v, want ErrSyncBackoff", err)
	}
}

func TestBackoffIsSeparateForDifferentURLCredentials(t *testing.T) {
	t.Parallel()
	cache, _ := newBackoffTestCache(t)
	denied := errors.New("fatal: Authentication failed for 'https://example.com/org/repo.git/'")
	cache.recordNetworkFailure("https://first:expired@example.com/org/repo.git", denied)

	if err := cache.syncBackoff(context.Background(), "https://first:expired@example.com/org/repo"); !errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("syncBackoff for the failing credentials = %v, want ErrSyncBackoff", err)
	}
	for _, repoURL := range []string{
		"https://second:valid@example.com/org/repo.git",
		"https://first:renewed@example.com/org/repo.git",
		"https://example.com/org/repo.git",
	} {
		if err := cache.syncBackoff(context.Background(), repoURL); err != nil {
			t.Errorf("failure of other credentials blocked %s: %v", repoURL, err)
		}
	}
}

func TestCancelledNetworkFailureIsNotRecorded(t *testing.T) {
	t.Parallel()
	cache, _ := newBackoffTestCache(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cache.handleNetworkFailure(ctx, "https://example.com/org/repo.git", "clone", slog.LevelError, context.Canceled)
	if err := cache.syncBackoff(context.Background(), "https://example.com/org/repo.git"); err != nil {
		t.Fatalf("cancelled clone put the URL in backoff: %v", err)
	}
}

func TestSyncSkipsRepositoryInBackoffWithoutRunningGit(t *testing.T) {
	cache, clock := newBackoffTestCache(t)
	const (
		workspaceID = "ws-backoff"
		repoURL     = "https://example.com/org/gone.git"
	)
	lastErr := errors.New("git clone --bare: remote: Repository not found.")
	cache.recordNetworkFailure(repoURL, lastErr)
	t.Setenv("PATH", t.TempDir())

	err := cache.Sync(workspaceID, []RepoInfo{{URL: repoURL}})
	if !errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("Sync error = %v, want ErrSyncBackoff", err)
	}
	if !errors.Is(err, lastErr) {
		t.Fatalf("Sync error = %v, want it to wrap the last git error", err)
	}
	var backoff *SyncBackoffError
	if !errors.As(err, &backoff) || !backoff.Permanent || !backoff.RetryAt.Equal(clock.Now().Add(6*time.Hour)) {
		t.Fatalf("Sync error = %#v, want a permanent backoff until +6h", err)
	}

	clock.Advance(6 * time.Hour)
	err = cache.Sync(workspaceID, []RepoInfo{{URL: repoURL}})
	if err == nil || errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("Sync after backoff error = %v, want a git attempt that fails without git on PATH", err)
	}
}

func TestCheckoutRequestRetriesPermanentFailureAfterOneMinute(t *testing.T) {
	t.Parallel()
	cache, clock := newBackoffTestCache(t)
	const workspaceID = "ws-checkout"
	repoURL := filepath.Join(t.TempDir(), "restored-repo")
	cache.recordNetworkFailure(repoURL, errors.New("remote: Repository not found."))
	createTestRepoAt(t, repoURL)
	repos := []RepoInfo{{URL: repoURL}}
	checkout := WithCheckoutRequest(context.Background(), repoURL)

	err := cache.SyncContext(checkout, workspaceID, repos)
	var backoff *SyncBackoffError
	if !errors.As(err, &backoff) || !backoff.Permanent || !backoff.RetryAt.Equal(clock.Now().Add(time.Minute)) {
		t.Fatalf("checkout right after the failure = %v, want a permanent backoff until +1m", err)
	}

	clock.Advance(time.Minute)
	if err := cache.SyncContext(context.Background(), workspaceID, repos); !errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("automatic sync after 1m = %v, want ErrSyncBackoff", err)
	}
	otherCheckout := WithCheckoutRequest(context.Background(), "https://example.com/org/other.git")
	if err := cache.SyncContext(otherCheckout, workspaceID, repos); !errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("checkout of another repository after 1m = %v, want ErrSyncBackoff", err)
	}
	if err := cache.SyncContext(checkout, workspaceID, repos); err != nil {
		t.Fatalf("checkout after 1m failed: %v", err)
	}
	if cache.Lookup(workspaceID, repoURL) == "" {
		t.Fatal("checkout after 1m did not cache the repository")
	}
	if err := cache.syncBackoff(context.Background(), repoURL); err != nil {
		t.Fatalf("successful checkout left the URL in backoff: %v", err)
	}
}

func TestSyncBacksOffFailingCloneAndResetsOnSuccess(t *testing.T) {
	t.Parallel()
	cache, clock := newBackoffTestCache(t)
	const workspaceID = "ws-reset"
	repoURL := filepath.Join(t.TempDir(), "later-repo")

	if err := cache.Sync(workspaceID, []RepoInfo{{URL: repoURL}}); err == nil || errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("first Sync error = %v, want a real clone failure", err)
	}
	err := cache.Sync(workspaceID, []RepoInfo{{URL: repoURL}})
	var backoff *SyncBackoffError
	if !errors.As(err, &backoff) || backoff.Permanent || !backoff.RetryAt.Equal(clock.Now().Add(time.Minute)) {
		t.Fatalf("second Sync error = %v, want a transient backoff until +1m", err)
	}

	clock.Advance(time.Minute)
	if err := os.MkdirAll(repoURL, 0o755); err != nil {
		t.Fatal(err)
	}
	createTestRepoAt(t, repoURL)
	if err := cache.Sync(workspaceID, []RepoInfo{{URL: repoURL}}); err != nil {
		t.Fatalf("Sync after the repository appeared failed: %v", err)
	}
	if err := cache.syncBackoff(context.Background(), repoURL); err != nil {
		t.Fatalf("successful clone left the URL in backoff: %v", err)
	}
	failure := cache.recordNetworkFailure(repoURL, errors.New("Connection reset"))
	if failure.attempts != 1 || failure.retryAt.Sub(clock.Now()) != time.Minute {
		t.Fatalf("failure after success = %+v, want the backoff to start over at 1m", failure)
	}
}

func TestChangedCATrustClearsBackoff(t *testing.T) {
	isolateGitConfig(t)
	cache, _ := newBackoffTestCache(t)
	const repoURL = "https://example.com/org/repo.git"
	cache.recordNetworkFailure(repoURL, errors.New("SSL certificate problem: self signed certificate"))

	if err := cache.SetExtraCACerts(""); err != nil {
		t.Fatal(err)
	}
	if err := cache.syncBackoff(context.Background(), repoURL); !errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("unchanged CA trust cleared the backoff: %v", err)
	}
	_, caPEM := newServerCert(t, "backoff-ca")
	if err := cache.SetExtraCACerts(caPEM); err != nil {
		t.Skipf("extra CA certificates unsupported here: %v", err)
	}
	if err := cache.syncBackoff(context.Background(), repoURL); err != nil {
		t.Fatalf("new CA trust kept the backoff: %v", err)
	}
}

func TestMissingRepositoryIsPermanentUnderNonEnglishLocale(t *testing.T) {
	t.Setenv("LANG", "pt_BR.UTF-8")
	t.Setenv("LC_ALL", "pt_BR.UTF-8")
	t.Setenv("LANGUAGE", "pt_BR")
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	cache, clock := newBackoffTestCache(t)
	const workspaceID = "ws-locale"
	repoURL := server.URL + "/private/repo.git"

	if err := cache.Sync(workspaceID, []RepoInfo{{URL: repoURL}}); err == nil || errors.Is(err, ErrSyncBackoff) {
		t.Fatalf("first Sync error = %v, want a missing repository failure", err)
	}
	err := cache.Sync(workspaceID, []RepoInfo{{URL: repoURL}})
	var backoff *SyncBackoffError
	if !errors.As(err, &backoff) || !backoff.Permanent || !backoff.RetryAt.Equal(clock.Now().Add(permanentFailureBackoff)) {
		t.Fatalf("second Sync error = %v, want a permanent backoff until +6h", err)
	}
}

func TestGitEnvForcesCLocale(t *testing.T) {
	t.Setenv("LC_ALL", "pt_BR.UTF-8")
	effective := ""
	for _, entry := range gitEnv() {
		if strings.HasPrefix(entry, "LC_ALL=") {
			effective = entry
		}
	}
	if effective != "LC_ALL=C" {
		t.Fatalf("last LC_ALL entry = %q, want LC_ALL=C", effective)
	}
}
