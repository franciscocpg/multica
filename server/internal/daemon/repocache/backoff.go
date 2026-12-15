package repocache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const (
	initialTransientBackoff = time.Minute
	maxTransientBackoff     = time.Hour
	permanentFailureBackoff = 6 * time.Hour
	checkoutRetryDelay      = time.Minute
)

var ErrSyncBackoff = errors.New("repository sync is backing off after a failure")

// SyncBackoffError is returned instead of running git when a URL failed
// recently and its retry time has not come yet. It matches ErrSyncBackoff with
// errors.Is and unwraps to the failure that started the backoff.
type SyncBackoffError struct {
	RetryAt   time.Time
	Permanent bool
	Err       error
}

func (e *SyncBackoffError) Error() string {
	return fmt.Sprintf("skipped repository after a %s failure; next attempt allowed at %s: %v",
		classification(e.Permanent), e.RetryAt.Format(time.RFC3339), e.Err)
}

func (e *SyncBackoffError) Is(target error) bool { return target == ErrSyncBackoff }

func (e *SyncBackoffError) Unwrap() error { return e.Err }

type checkoutRequestKey struct{}

func WithCheckoutRequest(ctx context.Context, repoURL string) context.Context {
	return context.WithValue(ctx, checkoutRequestKey{}, backoffKey(repoURL))
}

func IsCheckoutRequest(ctx context.Context, repoURL string) bool {
	requested, ok := ctx.Value(checkoutRequestKey{}).(string)
	return ok && requested == backoffKey(repoURL)
}

type urlFailure struct {
	attempts  int
	permanent bool
	failedAt  time.Time
	retryAt   time.Time
	lastErr   error
}

func classification(permanent bool) string {
	if permanent {
		return "permanent"
	}
	return "transient"
}

var permanentFailureMarkers = []string{
	"repository not found",
	"does not appear to be a git repository",
	"authentication failed",
	"could not read username",
	"could not read password",
	"permission denied",
	"access denied",
	"returned error: 401",
	"returned error: 403",
	"returned error: 404",
}

var missingRepositoryPattern = regexp.MustCompile(`repository '[^']*' not found`)

func isPermanentGitFailure(err error) bool {
	var timeout *gitTimeoutError
	if errors.As(err, &timeout) {
		return false
	}
	text := strings.ToLower(err.Error())
	for _, marker := range permanentFailureMarkers {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return missingRepositoryPattern.MatchString(text)
}

func transientBackoff(attempts int) time.Duration {
	delay := initialTransientBackoff
	for i := 1; i < attempts && delay < maxTransientBackoff; i++ {
		delay *= 2
	}
	return min(delay, maxTransientBackoff)
}

func backoffKey(repoURL string) string {
	return legacyBareDirName(repoURL) + "\x00" + httpCredentials(repoURL)
}

func httpCredentials(repoURL string) string {
	parsed, err := url.Parse(strings.TrimSpace(repoURL))
	if err != nil || parsed.User == nil || !strings.HasPrefix(strings.ToLower(parsed.Scheme), "http") {
		return ""
	}
	return parsed.User.String()
}

func (c *Cache) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *Cache) syncBackoff(ctx context.Context, repoURL string) error {
	c.failuresMu.Lock()
	defer c.failuresMu.Unlock()
	failure, ok := c.failures[backoffKey(repoURL)]
	if !ok {
		return nil
	}
	retryAt := failure.retryAt
	if IsCheckoutRequest(ctx, repoURL) {
		retryAt = failure.failedAt.Add(checkoutRetryDelay)
	}
	if !c.currentTime().Before(retryAt) {
		return nil
	}
	return &SyncBackoffError{RetryAt: retryAt, Permanent: failure.permanent, Err: failure.lastErr}
}

func (c *Cache) recordNetworkSuccess(repoURL string) {
	c.failuresMu.Lock()
	defer c.failuresMu.Unlock()
	delete(c.failures, backoffKey(repoURL))
}

func (c *Cache) clearNetworkFailures() {
	c.failuresMu.Lock()
	defer c.failuresMu.Unlock()
	clear(c.failures)
}

func (c *Cache) recordNetworkFailure(repoURL string, err error) urlFailure {
	c.failuresMu.Lock()
	defer c.failuresMu.Unlock()
	if c.failures == nil {
		c.failures = make(map[string]*urlFailure)
	}
	key := backoffKey(repoURL)
	failure, ok := c.failures[key]
	if !ok {
		failure = &urlFailure{}
		c.failures[key] = failure
	}
	failure.attempts++
	failure.permanent = isPermanentGitFailure(err)
	failure.lastErr = err
	delay := permanentFailureBackoff
	if !failure.permanent {
		delay = transientBackoff(failure.attempts)
	}
	failure.failedAt = c.currentTime()
	failure.retryAt = failure.failedAt.Add(delay)
	return *failure
}

func (c *Cache) handleNetworkFailure(ctx context.Context, repoURL, operation string, firstLevel slog.Level, err error) {
	if errors.Is(err, ErrSyncBackoff) {
		c.logger.Debug("repo cache: skipping repository in backoff", "url", repoURL, "error", err)
		return
	}
	if ctx.Err() != nil {
		c.logger.Log(context.Background(), firstLevel, "repo cache: "+operation+" failed", "url", repoURL, "error", err)
		return
	}
	failure := c.recordNetworkFailure(repoURL, err)
	if failure.attempts == 1 {
		c.logger.Log(context.Background(), firstLevel, "repo cache: "+operation+" failed", "url", repoURL, "error", err)
		c.logger.Info("repo cache: backing off repository",
			"url", repoURL,
			"failure", classification(failure.permanent),
			"retry_at", failure.retryAt.Format(time.RFC3339))
		return
	}
	c.logger.Warn("repo cache: "+operation+" still failing",
		"url", repoURL,
		"attempts", failure.attempts,
		"failure", classification(failure.permanent),
		"retry_at", failure.retryAt.Format(time.RFC3339),
		"error", err)
}
