package daemon

import (
	"context"
	"log/slog"
	"os"
	"strings"
)

type RepoPrefetchPolicy string

const (
	RepoPrefetchAuto  RepoPrefetchPolicy = "auto"
	RepoPrefetchEager RepoPrefetchPolicy = "eager"
	RepoPrefetchOff   RepoPrefetchPolicy = "off"
)

const repoPrefetchEnv = "MULTICA_REPO_PREFETCH"

func parseRepoPrefetchPolicy(raw string) (RepoPrefetchPolicy, bool) {
	switch policy := RepoPrefetchPolicy(strings.ToLower(strings.TrimSpace(raw))); policy {
	case RepoPrefetchAuto, RepoPrefetchEager, RepoPrefetchOff:
		return policy, true
	}
	return "", false
}

func repoPrefetchPolicyFromEnv(key string, fallback RepoPrefetchPolicy) RepoPrefetchPolicy {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	policy, ok := parseRepoPrefetchPolicy(raw)
	if !ok {
		slog.Warn("invalid repo prefetch policy; using default",
			"env", key, "value", raw, "default", string(fallback),
			"allowed", []string{string(RepoPrefetchAuto), string(RepoPrefetchEager), string(RepoPrefetchOff)})
		return fallback
	}
	return policy
}

func reposToPrefetchAtRegistration(policy RepoPrefetchPolicy, registry []RepoData, cachedPath func(url string) string) []RepoData {
	switch policy {
	case RepoPrefetchEager:
		return registry
	case RepoPrefetchOff:
		return nil
	}
	var alreadyCached []RepoData
	for _, repo := range registry {
		if cachedPath(repo.URL) != "" {
			alreadyCached = append(alreadyCached, repo)
		}
	}
	return alreadyCached
}

func (d *Daemon) prefetchRegisteredWorkspaceRepos(workspaceID string, registry []RepoData) {
	if d.repoCache == nil {
		return
	}
	repos := reposToPrefetchAtRegistration(d.cfg.RepoPrefetch, registry, func(url string) string {
		return d.repoCache.Lookup(workspaceID, url)
	})
	if len(repos) == 0 {
		return
	}
	d.syncWorkspaceRepos(workspaceID, repos)
}

func workspaceRepoToSync(registry []RepoData, registeredURL string) RepoData {
	for _, repo := range registry {
		if repo.URL == registeredURL {
			return repo
		}
	}
	return RepoData{URL: registeredURL}
}

type RepoTaskPrefetchPolicy string

const (
	RepoTaskPrefetchLazy  RepoTaskPrefetchPolicy = "lazy"
	RepoTaskPrefetchEager RepoTaskPrefetchPolicy = "eager"
)

const repoTaskPrefetchEnv = "MULTICA_REPO_TASK_PREFETCH"

func parseRepoTaskPrefetchPolicy(raw string) (RepoTaskPrefetchPolicy, bool) {
	switch policy := RepoTaskPrefetchPolicy(strings.ToLower(strings.TrimSpace(raw))); policy {
	case RepoTaskPrefetchLazy, RepoTaskPrefetchEager:
		return policy, true
	}
	return "", false
}

func repoTaskPrefetchPolicyFromEnv(key string, fallback RepoTaskPrefetchPolicy) RepoTaskPrefetchPolicy {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	policy, ok := parseRepoTaskPrefetchPolicy(raw)
	if !ok {
		slog.Warn("invalid task repo prefetch policy; using default",
			"env", key, "value", raw, "default", string(fallback),
			"allowed", []string{string(RepoTaskPrefetchLazy), string(RepoTaskPrefetchEager)})
		return fallback
	}
	return policy
}

func (d *Daemon) shouldPrefetchTaskRepos() bool {
	return d.cfg.RepoTaskPrefetch == RepoTaskPrefetchEager
}

func (d *Daemon) syncRepoDetachedFromCaller(ctx context.Context, workspaceID string, repo RepoData) error {
	done := make(chan error, 1)
	d.bgSyncs.Add(1)
	go func() {
		defer d.bgSyncs.Done()
		done <- d.syncWorkspaceReposContext(context.WithoutCancel(ctx), workspaceID, []RepoData{repo})
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
