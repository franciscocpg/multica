package repocache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/multica-ai/multica/server/internal/daemon/processtree"
)

const originRefPrefix = "refs/remotes/origin/"

var errSiblingCacheIncomplete = errors.New("sibling cache has no remote-tracking refs")

type gitRef struct {
	name string
	oid  string
}

type siblingCache struct {
	path       string
	partial    bool
	originRefs []gitRef
}

func (l *repoLock) tryLock() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held || l.foregroundWaiters > 0 {
		return false
	}
	l.held = true
	l.maintenance = false
	return true
}

func (c *Cache) seedFromSiblingContext(ctx context.Context, workspaceID, repoURL, dest string) bool {
	source, ok := c.copySiblingCacheContext(ctx, workspaceID, repoURL, dest)
	if !ok {
		return false
	}
	if err := c.adoptSeededCacheContext(ctx, repoURL, dest, source); err != nil {
		_ = os.RemoveAll(dest)
		c.logger.Warn("repo cache: seeded cache discarded, cloning from network", "url", repoURL, "path", dest, "source_path", source.path, "error", err)
		return false
	}
	return true
}

func (c *Cache) siblingCachePaths(workspaceID, repoURL, dest string) []string {
	entries, err := os.ReadDir(c.root)
	if err != nil {
		return nil
	}
	names := []string{bareDirName(repoURL)}
	if legacy := legacyBareDirName(repoURL); legacy != names[0] {
		names = append(names, legacy)
	}
	var paths []string
	for _, entry := range entries {
		if !entry.IsDir() || entry.Name() == workspaceID {
			continue
		}
		for _, name := range names {
			path := filepath.Join(c.root, entry.Name(), name)
			if path != dest && isBareRepo(path) {
				paths = append(paths, path)
			}
		}
	}
	return paths
}

func (c *Cache) copySiblingCacheContext(ctx context.Context, workspaceID, repoURL, dest string) (siblingCache, bool) {
	for _, sourcePath := range c.siblingCachePaths(workspaceID, repoURL, dest) {
		if ctx.Err() != nil {
			return siblingCache{}, false
		}
		sourceLock := c.lockForRepo(sourcePath)
		if !sourceLock.tryLock() {
			continue
		}
		source, err := c.copyLockedSiblingContext(ctx, repoURL, sourcePath, dest)
		sourceLock.Unlock()
		if err == nil {
			return source, true
		}
		if errors.Is(err, errSiblingCacheIncomplete) {
			continue
		}
		_ = os.RemoveAll(dest)
		c.logger.Warn("repo cache: seeding from local cache failed", "url", repoURL, "path", dest, "source_path", sourcePath, "error", err)
	}
	return siblingCache{}, false
}

func (c *Cache) copyLockedSiblingContext(ctx context.Context, repoURL, sourcePath, dest string) (siblingCache, error) {
	originRefs, err := readOriginRefsContext(ctx, sourcePath)
	if err != nil {
		return siblingCache{}, err
	}
	if len(originRefs) == 0 {
		return siblingCache{}, errSiblingCacheIncomplete
	}
	partial := isPartialCloneContext(ctx, sourcePath)
	c.logger.Info("repo cache: seeding from local cache", "url", repoURL, "path", dest, "source_path", sourcePath, "partial_clone", partial)
	if out, err := runGitCombinedOutputContext(ctx, seedCloneArgs(runtime.GOOS, sourcePath, dest)...); err != nil {
		return siblingCache{}, fmt.Errorf("git clone --bare --local: %s: %w", strings.TrimSpace(string(out)), err)
	}
	return siblingCache{path: sourcePath, partial: partial, originRefs: originRefs}, nil
}

func seedCloneArgs(goos, sourcePath, dest string) []string {
	args := []string{"clone", "--bare", "--local"}
	if goos == "windows" {
		args = append(args, "--no-hardlinks")
	}
	return append(args, sourcePath, dest)
}

func (c *Cache) adoptSeededCacheContext(ctx context.Context, repoURL, dest string, source siblingCache) error {
	if err := replaceSeededRefsContext(ctx, dest, source.originRefs); err != nil {
		return err
	}
	if err := setIsolatedCheckoutOriginContext(ctx, dest, repoURL); err != nil {
		return err
	}
	if err := setFetchRefspecContext(ctx, dest, modernFetchRefspec); err != nil {
		return err
	}
	if source.partial {
		if err := configurePromisorRemoteContext(ctx, dest); err != nil {
			return err
		}
	}
	if err := finishBareCloneContext(ctx, dest); err != nil {
		return err
	}
	return c.fetchFromNetworkContext(ctx, dest)
}

func readOriginRefsContext(ctx context.Context, repoPath string) ([]gitRef, error) {
	out, err := runGitOutputContext(ctx, "-C", repoPath, "for-each-ref", "--format=%(objectname) %(refname)", originRefPrefix)
	if err != nil {
		return nil, fmt.Errorf("list remote-tracking refs: %w", err)
	}
	var refs []gitRef
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		oid, name, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || name == originRefPrefix+"HEAD" {
			continue
		}
		refs = append(refs, gitRef{name: name, oid: oid})
	}
	return refs, nil
}

func replaceSeededRefsContext(ctx context.Context, dest string, originRefs []gitRef) error {
	out, err := runGitOutputContext(ctx, "-C", dest, "for-each-ref", "--format=%(refname)", "refs/heads/")
	if err != nil {
		return fmt.Errorf("list seeded branches: %w", err)
	}
	headRef := bareHeadBranchContext(ctx, dest)
	var commands strings.Builder
	for _, ref := range strings.Fields(string(out)) {
		if ref != headRef {
			fmt.Fprintf(&commands, "delete %s\n", ref)
		}
	}
	for _, ref := range originRefs {
		fmt.Fprintf(&commands, "update %s %s\n", ref.name, ref.oid)
		if headRef != "" && ref.name == originRefPrefix+strings.TrimPrefix(headRef, "refs/heads/") {
			fmt.Fprintf(&commands, "update %s %s\n", headRef, ref.oid)
		}
	}
	if out, err := runGitWithInputContext(ctx, commands.String(), "-C", dest, "update-ref", "--stdin"); err != nil {
		return fmt.Errorf("replace seeded refs: %s: %w", strings.TrimSpace(string(out)), err)
	}
	return nil
}

func runGitWithInputContext(parent context.Context, input string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(parent, repoCacheGitTimeout)
	defer cancel()

	cmd := newGitCommand(args...)
	cmd.Stdin = strings.NewReader(input)
	out, err := processtree.CombinedOutput(ctx, cmd, 5*time.Second)
	if ctx.Err() == context.DeadlineExceeded {
		return out, fmt.Errorf("git command timed out after %s: %w", repoCacheGitTimeout, ctx.Err())
	}
	return out, err
}
