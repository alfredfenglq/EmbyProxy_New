package storage

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdmin2FAConfigCRUDAndCorruption(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	if _, configured, err := store.GetAdmin2FAConfig(ctx); err != nil || configured {
		t.Fatalf("initial config = configured %v, err %v", configured, err)
	}
	want := Admin2FAConfig{Version: 1, Salt: "salt", Nonce: "nonce", Ciphertext: "cipher", EnrolledAt: 1234, LastUsedStep: 42}
	if err := store.SaveAdmin2FAConfig(ctx, want); err != nil {
		t.Fatal(err)
	}
	got, configured, err := store.GetAdmin2FAConfig(ctx)
	if err != nil || !configured || got != want {
		t.Fatalf("stored config = %+v, configured %v, err %v", got, configured, err)
	}
	if err := store.KV().Put(ctx, admin2FAConfigKey, "{broken"); err != nil {
		t.Fatal(err)
	}
	if _, configured, err := store.GetAdmin2FAConfig(ctx); err == nil || !configured {
		t.Fatalf("corrupt config = configured %v, err %v", configured, err)
	}
	if err := store.DeleteAdmin2FAConfig(ctx); err != nil {
		t.Fatal(err)
	}
	if _, configured, err := store.GetAdmin2FAConfig(ctx); err != nil || configured {
		t.Fatalf("deleted config = configured %v, err %v", configured, err)
	}
}

func TestDefaultSystemConfigDoesNotTrustProxyHeaders(t *testing.T) {
	if DefaultSystemConfig().TrustProxy {
		t.Fatal("TrustProxy default should be false")
	}
}

func TestGetNodeCachesMissingNodesWithinBound(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	for i := 0; i < negativeNodeCacheCapacity+100; i++ {
		name := "missing-" + strconv.Itoa(i)
		if node, err := store.GetNode(ctx, "admin", name); err != nil || node != nil {
			t.Fatalf("GetNode(%q) = node %v, err %v; want nil, nil", name, node, err)
		}
	}

	store.negativeNodeMu.Lock()
	defer store.negativeNodeMu.Unlock()
	if got := len(store.negativeNodeCache); got > negativeNodeCacheCapacity {
		t.Fatalf("negative node cache size = %d, want <= %d", got, negativeNodeCacheCapacity)
	}
	if got := len(store.negativeNodeCache); got == 0 {
		t.Fatal("negative node cache is empty after missing lookups")
	}
}

func TestNegativeNodeCacheHitKeepsOriginalExpiration(t *testing.T) {
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	key := "admin:first-missing"
	store.setNegativeNodeCache(key, nodeCacheTTL)
	store.setNegativeNodeCache("admin:second-missing", nodeCacheTTL)

	store.negativeNodeMu.Lock()
	element := store.negativeNodeCache[key]
	originalEntry := element.Value.(negativeNodeCacheEntry)
	store.negativeNodeMu.Unlock()

	if !store.getNegativeNodeCache(key) {
		t.Fatal("negative node cache lookup should hit")
	}

	store.negativeNodeMu.Lock()
	defer store.negativeNodeMu.Unlock()
	currentEntry := element.Value.(negativeNodeCacheEntry)
	if !currentEntry.exp.Equal(originalEntry.exp) {
		t.Fatalf("negative node cache expiration changed from %v to %v", originalEntry.exp, currentEntry.exp)
	}
	if store.negativeNodeOrder.Front() != element {
		t.Fatal("negative node cache hit should move the entry to the front")
	}
}

func TestSaveNodeInvalidatesMissingNodeCache(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	if node, err := store.GetNode(ctx, "admin", "new-node"); err != nil || node != nil {
		t.Fatalf("initial GetNode() = node %v, err %v; want nil, nil", node, err)
	}
	if err := store.SaveNode(ctx, "admin", Node{Name: "new-node", Target: "https://upstream.example"}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	node, err := store.GetNode(ctx, "admin", "new-node")
	if err != nil {
		t.Fatalf("GetNode() after SaveNode() error = %v", err)
	}
	if node == nil {
		t.Fatal("GetNode() after SaveNode() returned nil")
	}
}

func TestNodeCacheGenerationSkipsStaleLookupResult(t *testing.T) {
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	key := "admin:race-node"
	generation := store.nodeCacheGeneration()
	store.InvalidateNodeCache("admin", "race-node")
	if store.setNegativeNodeCacheIfGeneration(key, nodeCacheTTL, generation) {
		t.Fatal("stale lookup result should not be cached after invalidation")
	}
	if store.getNegativeNodeCache(key) {
		t.Fatal("stale negative cache entry should not be visible")
	}
}

func TestSystemConfigBackfillsImageDefaults(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	fallback := DefaultSystemConfig()
	if err := store.KV().Put(ctx, "system:config", map[string]any{"logLevel": "debug"}); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	got, err := store.GetSystemConfig(ctx, fallback)
	if err != nil {
		t.Fatalf("GetSystemConfig() error = %v", err)
	}
	if got.LogLevel != "debug" {
		t.Fatalf("LogLevel = %q, want debug", got.LogLevel)
	}
	if got.ImageProxyLimitEnabled != fallback.ImageProxyLimitEnabled || got.ImageProxyMaxConcurrent != fallback.ImageProxyMaxConcurrent || got.ImageProxyRequestIntervalMS != fallback.ImageProxyRequestIntervalMS || got.ImageCacheEnabled != fallback.ImageCacheEnabled || got.ImageCacheTTLDays != fallback.ImageCacheTTLDays {
		t.Fatalf("image settings = %+v, want defaults %+v", got, fallback)
	}
}

func TestSystemConfigCacheRefreshesOnSave(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	fallback := DefaultSystemConfig()
	first, err := store.GetSystemConfig(ctx, fallback)
	if err != nil {
		t.Fatalf("GetSystemConfig() error = %v", err)
	}
	if first.LogLevel != fallback.LogLevel {
		t.Fatalf("LogLevel = %q; want fallback %q", first.LogLevel, fallback.LogLevel)
	}

	next := fallback
	next.LogLevel = "debug"
	next.TrustProxy = !fallback.TrustProxy
	if err := store.SaveSystemConfig(ctx, next); err != nil {
		t.Fatalf("SaveSystemConfig() error = %v", err)
	}

	got, err := store.GetSystemConfig(ctx, fallback)
	if err != nil {
		t.Fatalf("GetSystemConfig() after save error = %v", err)
	}
	if got.LogLevel != next.LogLevel || got.TrustProxy != next.TrustProxy {
		t.Fatalf("GetSystemConfig() = %+v; want saved %+v", got, next)
	}
}

func TestTGConfigBackfillsReportEnabledForLegacyEnabledConfig(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	if err := store.KV().Put(ctx, "tg:config", map[string]any{
		"enabled": true,
		"token":   "token",
		"chat":    "chat",
	}); err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	got, err := store.GetTGConfig(ctx)
	if err != nil {
		t.Fatalf("GetTGConfig() error = %v", err)
	}
	if !got.ReportEnabled {
		t.Fatalf("ReportEnabled = false, want true for legacy enabled config")
	}
	if got.ServerRemark != "" {
		t.Fatalf("ServerRemark = %q, want empty for legacy config", got.ServerRemark)
	}
}

func TestTGConfigKeepsExplicitReportDisabled(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	if err := store.SaveTGConfig(ctx, TGConfig{
		Enabled:       true,
		Token:         "token",
		Chat:          "chat",
		ReportEnabled: false,
	}); err != nil {
		t.Fatalf("SaveTGConfig() error = %v", err)
	}

	got, err := store.GetTGConfig(ctx)
	if err != nil {
		t.Fatalf("GetTGConfig() error = %v", err)
	}
	if got.ReportEnabled {
		t.Fatalf("ReportEnabled = true, want false")
	}
}

func waitFlightWaiters(t *testing.T, s *Store, key string, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for s.cacheFlights.waiters(key) < want {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d waiters on flight %q (got %d)", want, key, s.cacheFlights.waiters(key))
		}
		runtime.Gosched()
	}
}

func TestGetNodeSingleflightCoalescesConcurrentMisses(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	if err := store.SaveNode(ctx, "admin", Node{Name: "alpha", Target: "https://upstream.example"}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}

	var queries atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	store.queryHook = func(q string) {
		if !strings.Contains(q, "FROM proxy_kv") {
			return
		}
		queries.Add(1)
		once.Do(func() { close(entered) })
		<-release
	}

	const workers = 12
	results := make([]*Node, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		idx := i
		go func() {
			defer wg.Done()
			node, err := store.GetNode(ctx, "admin", "alpha")
			if node != nil {
				node.LastPlayAt = int64(idx + 1)
			}
			results[idx] = node
			errs[idx] = err
		}()
	}

	<-entered
	waitFlightWaiters(t, store, "node:admin:alpha", workers-1)
	close(release)
	wg.Wait()
	store.queryHook = nil

	if got := queries.Load(); got != 1 {
		t.Fatalf("concurrent GetNode() DB queries = %d, want 1", got)
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d GetNode() error = %v", i, errs[i])
		}
		if results[i] == nil || results[i].Target != "https://upstream.example" {
			t.Fatalf("worker %d GetNode() = %+v, want Target https://upstream.example", i, results[i])
		}
		if results[i].LastPlayAt != int64(i+1) {
			t.Fatalf("worker %d LastPlayAt = %d, want %d", i, results[i].LastPlayAt, i+1)
		}
		for j := i + 1; j < workers; j++ {
			if results[i] == results[j] {
				t.Fatalf("workers %d and %d received identical *Node pointer", i, j)
			}
		}
	}
}

func TestSingleflightCallerCancelDoesNotFailPeerWaiter(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	if err := store.SaveNode(ctx, "admin", Node{Name: "beta", Target: "https://beta.example"}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	store.queryHook = func(q string) {
		if !strings.Contains(q, "FROM proxy_kv") {
			return
		}
		once.Do(func() { close(entered) })
		<-release
	}

	ctx1, cancel1 := context.WithCancel(ctx)
	defer cancel1()
	done1 := make(chan error, 1)
	go func() {
		_, err := store.GetNode(ctx1, "admin", "beta")
		done1 <- err
	}()

	<-entered

	type peerResult struct {
		node *Node
		err  error
	}
	done2 := make(chan peerResult, 1)
	go func() {
		node, err := store.GetNode(ctx, "admin", "beta")
		done2 <- peerResult{node: node, err: err}
	}()

	waitFlightWaiters(t, store, "node:admin:beta", 1)
	cancel1()

	select {
	case err := <-done1:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled initiator error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canceled initiator to return")
	}

	close(release)
	peer := <-done2
	store.queryHook = nil

	if peer.err != nil || peer.node == nil || peer.node.Target != "https://beta.example" {
		t.Fatalf("peer waiter GetNode() = %+v, %v; want https://beta.example, nil", peer.node, peer.err)
	}
}

func TestCacheLoadersSingleflightAndCloneIsolation(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	if err := store.SaveNode(ctx, "admin", Node{Name: "alpha", Target: "https://media.example.com:8443"}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	sysCfg := DefaultSystemConfig()
	sysCfg.LogLevel = "debug"
	if err := store.SaveSystemConfig(ctx, sysCfg); err != nil {
		t.Fatalf("SaveSystemConfig() error = %v", err)
	}
	if err := store.SaveTGConfig(ctx, TGConfig{Enabled: true, Token: "tok", Chat: "chat"}); err != nil {
		t.Fatalf("SaveTGConfig() error = %v", err)
	}

	const workers = 8

	t.Run("ListNodes", func(t *testing.T) {
		store.InvalidateNodeCache("admin", "alpha")
		var queries atomic.Int32
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		store.queryHook = func(q string) {
			if !strings.Contains(q, "FROM proxy_kv") {
				return
			}
			queries.Add(1)
			once.Do(func() { close(entered) })
			<-release
		}
		defer func() { store.queryHook = nil }()

		lists := make([][]Node, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			idx := i
			go func() {
				defer wg.Done()
				nodes, err := store.ListNodes(ctx, "admin")
				if len(nodes) > 0 {
					nodes[0].LastPlayAt = int64(idx + 1)
				}
				lists[idx] = nodes
				errs[idx] = err
			}()
		}
		<-entered
		waitFlightWaiters(t, store, "list:admin", workers-1)
		close(release)
		wg.Wait()

		if got := queries.Load(); got != 1 {
			t.Fatalf("ListNodes() DB queries = %d, want 1", got)
		}
		for i := 0; i < workers; i++ {
			if errs[i] != nil || len(lists[i]) != 1 || lists[i][0].LastPlayAt != int64(i+1) {
				t.Fatalf("worker %d ListNodes() = %+v, %v", i, lists[i], errs[i])
			}
		}
	})

	t.Run("GetHostIndex", func(t *testing.T) {
		store.InvalidateNodeCache("admin", "alpha")
		var queries atomic.Int32
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		store.queryHook = func(q string) {
			if !strings.Contains(q, "FROM proxy_kv") {
				return
			}
			queries.Add(1)
			once.Do(func() { close(entered) })
			<-release
		}
		defer func() { store.queryHook = nil }()

		maps := make([]map[string]HostMatch, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			idx := i
			go func() {
				defer wg.Done()
				hosts, err := store.GetHostIndex(ctx, "admin")
				if hosts != nil {
					hosts["local-"+strconv.Itoa(idx)] = HostMatch{Name: "local"}
				}
				maps[idx] = hosts
				errs[idx] = err
			}()
		}
		<-entered
		waitFlightWaiters(t, store, "hostidx:admin", workers-1)
		close(release)
		wg.Wait()

		if got := queries.Load(); got != 1 {
			t.Fatalf("GetHostIndex() DB queries = %d, want 1", got)
		}
		for i := 0; i < workers; i++ {
			if errs[i] != nil || len(maps[i]) != 2 || maps[i]["media.example.com:8443"].Name != "alpha" {
				t.Fatalf("worker %d GetHostIndex() = %+v, %v", i, maps[i], errs[i])
			}
		}
	})

	t.Run("GetSystemConfig", func(t *testing.T) {
		store.invalidateSystemConfigCache()
		var queries atomic.Int32
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		store.queryHook = func(q string) {
			if !strings.Contains(q, "FROM proxy_kv") {
				return
			}
			queries.Add(1)
			once.Do(func() { close(entered) })
			<-release
		}
		defer func() { store.queryHook = nil }()

		cfgs := make([]SystemConfig, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			idx := i
			go func() {
				defer wg.Done()
				cfgs[idx], errs[idx] = store.GetSystemConfig(ctx, DefaultSystemConfig())
			}()
		}
		<-entered
		waitFlightWaiters(t, store, "config:system", workers-1)
		close(release)
		wg.Wait()

		if got := queries.Load(); got != 1 {
			t.Fatalf("GetSystemConfig() DB queries = %d, want 1", got)
		}
		for i := 0; i < workers; i++ {
			if errs[i] != nil || cfgs[i].LogLevel != "debug" {
				t.Fatalf("worker %d GetSystemConfig() = %+v, %v", i, cfgs[i], errs[i])
			}
		}
	})

	t.Run("GetTGConfig", func(t *testing.T) {
		store.mu.Lock()
		store.tgConfigCache = tgConfigCacheEntry{}
		store.mu.Unlock()

		var queries atomic.Int32
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		store.queryHook = func(q string) {
			if !strings.Contains(q, "FROM proxy_kv") {
				return
			}
			queries.Add(1)
			once.Do(func() { close(entered) })
			<-release
		}
		defer func() { store.queryHook = nil }()

		cfgs := make([]TGConfig, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			idx := i
			go func() {
				defer wg.Done()
				cfgs[idx], errs[idx] = store.GetTGConfig(ctx)
			}()
		}
		<-entered
		waitFlightWaiters(t, store, "config:tg", workers-1)
		close(release)
		wg.Wait()

		if got := queries.Load(); got != 1 {
			t.Fatalf("GetTGConfig() DB queries = %d, want 1", got)
		}
		for i := 0; i < workers; i++ {
			if errs[i] != nil || !cfgs[i].Enabled || cfgs[i].Token != "tok" {
				t.Fatalf("worker %d GetTGConfig() = %+v, %v", i, cfgs[i], errs[i])
			}
		}
	})
}
