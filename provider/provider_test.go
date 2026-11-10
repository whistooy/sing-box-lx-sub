package provider

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/protocol/socks"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
)

var _ adapter.ProviderOutboundManager = (*mockOutboundManager)(nil)

type mockOutboundManager struct {
	adapter.OutboundManager
	access       sync.Mutex
	outbounds    map[string]adapter.Outbound
	cleanups     []func() error
	createOrder  []string
	replaceOrder []string
	replaceCount map[string]int
	failTags     map[string]error
}

func (m *mockOutboundManager) RegisterProviderCleanup(cleanup func() error) {
	m.access.Lock()
	defer m.access.Unlock()
	m.cleanups = append(m.cleanups, cleanup)
}

func (m *mockOutboundManager) Outbounds() []adapter.Outbound {
	m.access.Lock()
	defer m.access.Unlock()
	res := make([]adapter.Outbound, 0, len(m.outbounds))
	for _, o := range m.outbounds {
		res = append(res, o)
	}
	return res
}

func (m *mockOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	m.access.Lock()
	defer m.access.Unlock()
	o, ok := m.outbounds[tag]
	return o, ok
}

func (m *mockOutboundManager) Default() adapter.Outbound {
	return nil
}

func (m *mockOutboundManager) recordApply(isReplace bool, tag string, outboundType string, options any) error {
	m.access.Lock()
	defer m.access.Unlock()
	if err, fail := m.failTags[tag]; fail {
		return err
	}
	if isReplace {
		m.replaceOrder = append(m.replaceOrder, tag)
		if m.replaceCount == nil {
			m.replaceCount = make(map[string]int)
		}
		m.replaceCount[tag]++
	} else {
		m.createOrder = append(m.createOrder, tag)
	}
	m.outbounds[tag] = &mockOutbound{tag: tag, obType: outboundType, options: options}
	return nil
}

func (m *mockOutboundManager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	return m.recordApply(false, tag, outboundType, options)
}

func (m *mockOutboundManager) Replace(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	return m.recordApply(true, tag, outboundType, options)
}

func (m *mockOutboundManager) Remove(tag string) error {
	m.access.Lock()
	defer m.access.Unlock()
	delete(m.outbounds, tag)
	return nil
}

type mockOutbound struct {
	adapter.Outbound
	tag     string
	obType  string
	options any
}

func (m *mockOutbound) Tag() string  { return m.tag }
func (m *mockOutbound) Type() string { return m.obType }

func (m *mockOutbound) detour() string {
	if w, ok := m.options.(option.DialerOptionsWrapper); ok {
		return w.TakeDialerOptions().Detour
	}
	return ""
}

func TestProviderUpdateAndCacheBehavior(t *testing.T) {
	tmpDir := t.TempDir()
	cachePath := filepath.Join(tmpDir, "test.cache")

	var requestCount int32
	var failRequest atomic.Bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)
		if failRequest.Load() {
			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Subscription-Userinfo", "upload=1000; download=2000; total=100000; expire=1700000000")
		// Initial response: node1, node2
		if atomic.LoadInt32(&requestCount) == 1 {
			w.Write([]byte(`[
				{"type":"socks","tag":"node1","server":"127.0.0.1","server_port":1080},
				{"type":"socks","tag":"node2","server":"127.0.0.1","server_port":1081}
			]`))
		} else {
			// Updated response: node2, node3 (node1 removed)
			w.Write([]byte(`[
				{"type":"socks","tag":"node2","server":"127.0.0.1","server_port":1081},
				{"type":"socks","tag":"node3","server":"127.0.0.1","server_port":1082}
			]`))
		}
	}))
	defer server.Close()

	registry := outbound.NewRegistry()
	socks.RegisterOutbound(registry)
	ctx := service.ContextWith[option.OutboundOptionsRegistry](context.Background(), registry)

	logFactory := log.NewNOPFactory()
	obMgr := &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}

	p := newProvider(ctx, nil, logFactory, "sub1", "remote", server.URL, false, cachePath)
	p.outbound = obMgr

	// 1. Initial startup load (forceRemote = false, but cache is empty, so fetches from server)
	err := p.load(false)
	require.NoError(t, err)
	require.Len(t, p.Outbounds(), 2)
	require.Equal(t, "sub1/node1", p.Outbounds()[0].Tag())
	require.Equal(t, "sub1/node2", p.Outbounds()[1].Tag())
	require.FileExists(t, cachePath)

	// Verify cache file has Subscription-Userinfo header stored as comment
	cachedBytes, err := os.ReadFile(cachePath)
	require.NoError(t, err)
	require.Contains(t, string(cachedBytes), "# upload=1000;")

	// 2. Simulate manual update when server returns 500
	failRequest.Store(true)
	err = p.Update()
	require.Error(t, err, "Update should return error when server fails, rather than falling back to cache")
	// Nodes must remain unchanged
	require.Len(t, p.Outbounds(), 2)

	// 3. Successful manual update (server returns updated node list: node1 removed, node3 added)
	failRequest.Store(false)
	updateTimeBefore := time.Now()
	time.Sleep(10 * time.Millisecond) // ensure timestamp advances
	err = p.Update()
	require.NoError(t, err)

	// Verify node1 is removed from OutboundManager and node3 is registered
	require.Len(t, p.Outbounds(), 2)
	require.Equal(t, "sub1/node2", p.Outbounds()[0].Tag())
	require.Equal(t, "sub1/node3", p.Outbounds()[1].Tag())
	_, node1Exists := obMgr.Outbound("sub1/node1")
	require.False(t, node1Exists, "node1 should have been removed from OutboundManager")
	_, node3Exists := obMgr.Outbound("sub1/node3")
	require.True(t, node3Exists, "node3 should exist in OutboundManager")
	require.True(t, p.UpdatedAt().After(updateTimeBefore) || p.UpdatedAt().Equal(updateTimeBefore))

	// 4. Test core reboot simulation with existing cache file
	// Set the cache file modification time to 1 hour ago
	oneHourAgo := time.Now().Add(-1 * time.Hour)
	require.NoError(t, os.Chtimes(cachePath, oneHourAgo, oneHourAgo))

	p2 := newProvider(ctx, nil, logFactory, "sub1", "remote", server.URL, false, cachePath)
	p2.outbound = &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}
	err = p2.load(false) // reboot with cache
	require.NoError(t, err)
	require.Len(t, p2.Outbounds(), 2)
	// UpdatedAt should reflect the file mod time (1 hour ago), NOT time.Now()
	require.WithinDuration(t, oneHourAgo, p2.UpdatedAt(), 2*time.Second)
}

const sampleNodesJSON = `[{"type": "socks", "tag": "node1", "server": "1.1.1.1", "server_port": 1080}]`

func TestProviderShutdownTickerCancellation(t *testing.T) {
	tempDir := t.TempDir()
	cachePath := filepath.Join(tempDir, "sub.cache")

	var requestCount atomic.Int32
	tickSeen := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requestCount.Add(1) >= 2 {
			select {
			case tickSeen <- struct{}{}:
			default:
			}
		}
		w.Write([]byte(sampleNodesJSON))
	}))
	defer server.Close()

	ctx := newTestSocksContext()
	logFactory := log.NewNOPFactory()
	obMgr := &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}

	ctx = service.ContextWith[adapter.OutboundManager](ctx, obMgr)

	// Install provider with 20ms update interval
	err := Install(ctx, nil, logFactory, []option.Provider{
		{
			Type: "remote",
			Tag:  "sub1",
			Options: &option.ProviderRemoteOptions{
				URL:            server.URL,
				Path:           cachePath,
				UpdateInterval: badoption.Duration(20 * time.Millisecond),
			},
		},
	}, nil)
	require.NoError(t, err)
	require.Len(t, obMgr.cleanups, 1)

	// Wait deterministically for at least one ticker refresh beyond initial load.
	select {
	case <-tickSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for provider ticker refresh")
	}
	_, nodeLoaded := obMgr.Outbound("sub1/node1")
	require.True(t, nodeLoaded)

	// Simulate shutdown by triggering registered cleanups (cancels + joins ticker goroutine).
	for _, cleanup := range obMgr.cleanups {
		require.NoError(t, cleanup())
	}
	countAfterCleanup := requestCount.Load()

	// Ensure NO more requests are fired after shutdown cleanup returns.
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, countAfterCleanup, requestCount.Load(), "ticker should be stopped after shutdown cleanup")
}

func TestProviderAtomicCacheWriteWithDirectories(t *testing.T) {
	tempDir := t.TempDir()
	// Deep nested directory that does not exist yet
	cachePath := filepath.Join(tempDir, "deep", "nested", "providers", "sub.cache")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Subscription-Userinfo", "upload=100; download=200; total=1000")
		w.Write([]byte(sampleNodesJSON))
	}))
	defer server.Close()

	ctx := newTestSocksContext()
	logFactory := log.NewNOPFactory()

	p := newProvider(ctx, nil, logFactory, "sub1", "remote", server.URL, false, cachePath)
	p.outbound = &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}

	require.NoError(t, p.load(true))

	// Verify file was written to disk despite nested non-existent directory
	cached, err := os.ReadFile(cachePath)
	require.NoError(t, err)
	require.Contains(t, string(cached), "upload=100")
	require.Contains(t, string(cached), "node1")
}

func TestProviderInvalidHTTP200PreservesCache(t *testing.T) {
	tempDir := t.TempDir()
	cachePath := filepath.Join(tempDir, "sub.cache")

	var serveCorrupt atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serveCorrupt.Load() {
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("<html><body>maintenance page</body></html>"))
			return
		}
		w.Header().Set("Subscription-Userinfo", "upload=100; download=200; total=1000")
		w.Write([]byte(sampleNodesJSON))
	}))
	defer server.Close()

	ctx := newTestSocksContext()
	p := newProvider(ctx, nil, log.NewNOPFactory(), "sub1", "remote", server.URL, false, cachePath)
	p.outbound = &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}

	require.NoError(t, p.load(false))
	goodCache, err := os.ReadFile(cachePath)
	require.NoError(t, err)
	require.Contains(t, string(goodCache), "node1")

	serveCorrupt.Store(true)
	err = p.Update()
	require.Error(t, err)
	require.Len(t, p.Outbounds(), 1)

	afterCache, err := os.ReadFile(cachePath)
	require.NoError(t, err)
	require.Equal(t, goodCache, afterCache, "invalid HTTP 200 payload must not overwrite existing cache")
}

type mockHTTPTransport struct {
	base           *http.Transport
	closeIdleCalls *atomic.Int32
}

func (t *mockHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.base.RoundTrip(req)
}

func (t *mockHTTPTransport) CloseIdleConnections() {
	t.closeIdleCalls.Add(1)
	t.base.CloseIdleConnections()
}

func (t *mockHTTPTransport) Reset() {
	t.base.CloseIdleConnections()
}

type mockHTTPClientManager struct {
	resolveCalls   atomic.Int32
	closeIdleCalls atomic.Int32
}

func (m *mockHTTPClientManager) ResolveTransport(ctx context.Context, _ logger.ContextLogger, _ option.HTTPClientOptions) (adapter.HTTPTransport, error) {
	m.resolveCalls.Add(1)
	return &mockHTTPTransport{
		base:           &http.Transport{},
		closeIdleCalls: &m.closeIdleCalls,
	}, nil
}

func (m *mockHTTPClientManager) DefaultTransport() adapter.HTTPTransport { return nil }
func (m *mockHTTPClientManager) ResetNetwork()                           {}

func TestProviderHTTPTransportReusedAcrossRefreshes(t *testing.T) {
	tempDir := t.TempDir()
	cachePath := filepath.Join(tempDir, "sub.cache")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(sampleNodesJSON))
	}))
	defer server.Close()

	httpMgr := &mockHTTPClientManager{}
	ctx := service.ContextWith[adapter.HTTPClientManager](newTestSocksContext(), httpMgr)
	p := newProvider(ctx, nil, log.NewNOPFactory(), "sub1", "remote", server.URL, false, cachePath)
	p.outbound = &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}

	require.NoError(t, p.load(false))
	require.NoError(t, p.Update())
	require.NoError(t, p.Update())

	require.Equal(t, int32(1), httpMgr.resolveCalls.Load(), "ResolveTransport should be called once and cached across refreshes")
	require.Equal(t, int32(3), httpMgr.closeIdleCalls.Load(), "CloseIdleConnections should be called after each remote fetch")
}

func TestProviderInstallRequiresOutboundManager(t *testing.T) {
	err := Install(context.Background(), nil, log.NewNOPFactory(), []option.Provider{
		{
			Type:    "local",
			Tag:     "sub1",
			Options: &option.ProviderLocalOptions{Path: "missing.json"},
		},
	}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "outbound manager")
}

func TestProviderUsesReplaceForDynamicNodes(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "nodes.json")
	content := `[{"type":"socks","tag":"node1","server":"127.0.0.1","server_port":1080}]`
	err := os.WriteFile(filePath, []byte(content), 0644)
	require.NoError(t, err)

	ctx := newTestSocksContext()
	logger := log.NewNOPFactory()

	p := newProvider(ctx, nil, logger, "test-sub", "local", filePath, true, "")
	mockMgr := &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}
	p.outbound = mockMgr

	err = p.load(false)
	require.NoError(t, err)

	require.Equal(t, []string{"test-sub/node1"}, mockMgr.replaceOrder)
	require.Empty(t, mockMgr.createOrder, "dynamic provider nodes must use Replace, not Create")
}

func newTestSocksContext() context.Context {
	registry := outbound.NewRegistry()
	socks.RegisterOutbound(registry)
	return service.ContextWith[option.OutboundOptionsRegistry](context.Background(), registry)
}

func TestProviderDetourNormalizationIsolation(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "nodes.json")
	content := `{
		"outbounds": [
			{"type":"selector","tag":"auto-sel","outbounds":["relay"]},
			{"type":"urltest","tag":"auto-url","outbounds":["relay"]},
			{"type":"socks","tag":"from-selector","server":"127.0.0.1","server_port":1081,"detour":"auto-sel"},
			{"type":"socks","tag":"from-urltest","server":"127.0.0.1","server_port":1082,"detour":"auto-url"},
			{"type":"socks","tag":"from-excluded","server":"127.0.0.1","server_port":1083,"detour":"skip-me"},
			{"type":"socks","tag":"from-external","server":"127.0.0.1","server_port":1084,"detour":"other-sub/relay"},
			{"type":"socks","tag":"self-loop","server":"127.0.0.1","server_port":1085,"detour":"self-loop"},
			{"type":"socks","tag":"chained-raw","server":"127.0.0.1","server_port":1086,"detour":"relay"},
			{"type":"socks","tag":"chained-prefixed","server":"127.0.0.1","server_port":1087,"detour":"sub/relay"},
			{"type":"socks","tag":"skip-me","server":"127.0.0.1","server_port":1088},
			{"type":"socks","tag":"relay","server":"127.0.0.1","server_port":1089}
		]
	}`
	require.NoError(t, os.WriteFile(filePath, []byte(content), 0644))

	ctx := newTestSocksContext()
	p := newProvider(ctx, nil, log.NewNOPFactory(), "sub", "local", filePath, true, "")
	p.exclude = regexp.MustCompile(`^skip-me$`)
	mockMgr := &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}
	p.outbound = mockMgr

	require.NoError(t, p.load(false))

	// Subscription order is preserved in p.Outbounds().
	var gotOrder []string
	for _, o := range p.Outbounds() {
		gotOrder = append(gotOrder, o.Tag())
	}
	require.Equal(t, []string{
		"sub/from-selector",
		"sub/from-urltest",
		"sub/from-excluded",
		"sub/from-external",
		"sub/self-loop",
		"sub/chained-raw",
		"sub/chained-prefixed",
		"sub/relay",
	}, gotOrder)

	// Verify detour isolation and intra-provider rewriting.
	detourOf := func(tag string) string {
		o, ok := mockMgr.Outbound(tag)
		require.True(t, ok, "missing outbound %s", tag)
		return o.(*mockOutbound).detour()
	}
	require.Equal(t, "", detourOf("sub/from-selector"))
	require.Equal(t, "", detourOf("sub/from-urltest"))
	require.Equal(t, "", detourOf("sub/from-excluded"))
	require.Equal(t, "", detourOf("sub/from-external"))
	require.Equal(t, "", detourOf("sub/self-loop"))
	require.Equal(t, "sub/relay", detourOf("sub/chained-raw"))
	require.Equal(t, "sub/relay", detourOf("sub/chained-prefixed"))
	require.Equal(t, "", detourOf("sub/relay"))

	// Dependency sub/relay must be materialized before its dependents even though listed last.
	indexOf := func(tag string) int {
		for i, v := range mockMgr.replaceOrder {
			if v == tag {
				return i
			}
		}
		return -1
	}
	relayIdx := indexOf("sub/relay")
	require.GreaterOrEqual(t, relayIdx, 0)
	require.Less(t, relayIdx, indexOf("sub/chained-raw"))
	require.Less(t, relayIdx, indexOf("sub/chained-prefixed"))
}

func TestProviderDetourCycleBroken(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "cycle.json")
	content := `[
		{"type":"socks","tag":"nodeA","server":"127.0.0.1","server_port":1081,"detour":"nodeB"},
		{"type":"socks","tag":"nodeB","server":"127.0.0.1","server_port":1082,"detour":"nodeA"}
	]`
	require.NoError(t, os.WriteFile(filePath, []byte(content), 0644))

	ctx := newTestSocksContext()
	p := newProvider(ctx, nil, log.NewNOPFactory(), "sub", "local", filePath, true, "")
	mockMgr := &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}
	p.outbound = mockMgr

	require.NoError(t, p.load(false))
	require.Len(t, p.Outbounds(), 2)

	oA, ok := mockMgr.Outbound("sub/nodeA")
	require.True(t, ok)
	oB, ok := mockMgr.Outbound("sub/nodeB")
	require.True(t, ok)

	// DFS starts at nodeA -> nodeB -> back-edge to nodeA is cleared.
	require.Equal(t, "sub/nodeB", oA.(*mockOutbound).detour())
	require.Equal(t, "", oB.(*mockOutbound).detour())
	require.Equal(t, []string{"sub/nodeB", "sub/nodeA"}, mockMgr.replaceOrder)
}

func TestProviderDetourHotReloadInvalidation(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "reload.json")

	ctx := newTestSocksContext()
	p := newProvider(ctx, nil, log.NewNOPFactory(), "sub", "local", filePath, true, "")
	mockMgr := &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}
	p.outbound = mockMgr

	// 1. Initial load: nodeA detours to nodeB (port 1081).
	initial := `[
		{"type":"socks","tag":"nodeA","server":"127.0.0.1","server_port":1080,"detour":"nodeB"},
		{"type":"socks","tag":"nodeB","server":"127.0.0.1","server_port":1081}
	]`
	require.NoError(t, os.WriteFile(filePath, []byte(initial), 0644))
	require.NoError(t, p.load(false))
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeA"])
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeB"])
	oA, _ := mockMgr.Outbound("sub/nodeA")
	require.Equal(t, "sub/nodeB", oA.(*mockOutbound).detour())

	// 2. Identical reload: neither node should be recreated.
	require.NoError(t, p.load(false))
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeA"])
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeB"])

	// 3. Update nodeB port while nodeA JSON is unchanged: both must be recreated (nodeB first).
	mockMgr.replaceOrder = nil
	updatedDep := `[
		{"type":"socks","tag":"nodeA","server":"127.0.0.1","server_port":1080,"detour":"nodeB"},
		{"type":"socks","tag":"nodeB","server":"127.0.0.1","server_port":1082}
	]`
	require.NoError(t, os.WriteFile(filePath, []byte(updatedDep), 0644))
	require.NoError(t, p.load(false))
	require.Equal(t, 2, mockMgr.replaceCount["sub/nodeB"])
	require.Equal(t, 2, mockMgr.replaceCount["sub/nodeA"])
	require.Equal(t, []string{"sub/nodeB", "sub/nodeA"}, mockMgr.replaceOrder)
	oA, _ = mockMgr.Outbound("sub/nodeA")
	require.Equal(t, "sub/nodeB", oA.(*mockOutbound).detour())

	// 4. Remove nodeB while nodeA JSON still references it: nodeB removed, nodeA recreated with empty detour.
	removedDep := `[
		{"type":"socks","tag":"nodeA","server":"127.0.0.1","server_port":1080,"detour":"nodeB"}
	]`
	require.NoError(t, os.WriteFile(filePath, []byte(removedDep), 0644))
	require.NoError(t, p.load(false))
	_, hasB := mockMgr.Outbound("sub/nodeB")
	require.False(t, hasB)
	require.Equal(t, 3, mockMgr.replaceCount["sub/nodeA"])
	oA, _ = mockMgr.Outbound("sub/nodeA")
	require.Equal(t, "", oA.(*mockOutbound).detour())
}

func TestProviderDetourToFailedDependencyCleared(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "faildep.json")
	content := `[
		{"type":"socks","tag":"nodeA","server":"127.0.0.1","server_port":1080,"detour":"nodeB"},
		{"type":"socks","tag":"nodeB","server":"127.0.0.1","server_port":1081}
	]`
	require.NoError(t, os.WriteFile(filePath, []byte(content), 0644))

	ctx := newTestSocksContext()
	p := newProvider(ctx, nil, log.NewNOPFactory(), "sub", "local", filePath, true, "")
	mockMgr := &mockOutboundManager{
		outbounds: make(map[string]adapter.Outbound),
		failTags:  map[string]error{"sub/nodeB": errors.New("boom")},
	}
	p.outbound = mockMgr

	require.NoError(t, p.load(false))
	require.Len(t, p.Outbounds(), 1)
	require.Equal(t, "sub/nodeA", p.Outbounds()[0].Tag())
	oA, ok := mockMgr.Outbound("sub/nodeA")
	require.True(t, ok)
	require.Equal(t, "", oA.(*mockOutbound).detour())
}

func TestProviderFailedReplaceInvalidatesAppliedOptions(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "retry.json")

	ctx := newTestSocksContext()
	p := newProvider(ctx, nil, log.NewNOPFactory(), "sub", "local", filePath, true, "")
	mockMgr := &mockOutboundManager{
		outbounds: make(map[string]adapter.Outbound),
		failTags:  make(map[string]error),
	}
	p.outbound = mockMgr

	// 1. Initial load succeeds for both nodeA (detours to nodeB) and nodeB.
	initial := `[
		{"type":"socks","tag":"nodeA","server":"127.0.0.1","server_port":1080,"detour":"nodeB"},
		{"type":"socks","tag":"nodeB","server":"127.0.0.1","server_port":1081}
	]`
	require.NoError(t, os.WriteFile(filePath, []byte(initial), 0644))
	require.NoError(t, p.load(false))
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeA"])
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeB"])

	// 2. nodeB updates, triggering nodeA replacement, which transiently fails.
	mockMgr.failTags["sub/nodeA"] = errors.New("transient failure")
	updated := `[
		{"type":"socks","tag":"nodeA","server":"127.0.0.1","server_port":1080,"detour":"nodeB"},
		{"type":"socks","tag":"nodeB","server":"127.0.0.1","server_port":1082}
	]`
	require.NoError(t, os.WriteFile(filePath, []byte(updated), 0644))
	require.NoError(t, p.load(false))
	require.Equal(t, 2, mockMgr.replaceCount["sub/nodeB"])
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeA"])

	// 3. Next refresh with identical config must retry nodeA because appliedOptions was invalidated.
	delete(mockMgr.failTags, "sub/nodeA")
	require.NoError(t, p.load(false))
	require.Equal(t, 2, mockMgr.replaceCount["sub/nodeB"])
	require.Equal(t, 2, mockMgr.replaceCount["sub/nodeA"])
}

func TestProviderPrePassPreservesExternalDetour(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "chain.json")
	content := `[
		{"type":"socks","tag":"nodeA","server":"127.0.0.1","server_port":1080,"detour":"nodeB"},
		{"type":"socks","tag":"nodeB","server":"127.0.0.1","server_port":1081}
	]`
	require.NoError(t, os.WriteFile(filePath, []byte(content), 0644))

	ctx := newTestSocksContext()
	p := newProvider(ctx, nil, log.NewNOPFactory(), "sub", "local", filePath, true, "")
	mockMgr := &mockOutboundManager{outbounds: make(map[string]adapter.Outbound)}
	p.outbound = mockMgr
	p.prePass = func(ctx context.Context, providerTag string, nodes []option.Outbound) (context.Context, []option.Outbound, error) {
		out := make([]option.Outbound, len(nodes))
		for i, n := range nodes {
			cp := *n.Options.(*option.SOCKSOutboundOptions)
			cp.Detour = "Chain#0"
			n.Options = &cp
			out[i] = n
		}
		return ctx, out, nil
	}

	require.NoError(t, p.load(false))
	require.Len(t, p.Outbounds(), 2)
	for _, tag := range []string{"sub/nodeA", "sub/nodeB"} {
		o, ok := mockMgr.Outbound(tag)
		require.True(t, ok)
		require.Equal(t, "Chain#0", o.(*mockOutbound).detour())
	}

	// Identical reload must not recreate nodes.
	require.NoError(t, p.load(false))
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeA"])
	require.Equal(t, 1, mockMgr.replaceCount["sub/nodeB"])
}
