package outbound

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/stretchr/testify/require"
)

type dummyOutbound struct {
	adapter.Outbound
	tag             string
	access          sync.Mutex
	closed          bool
	started         bool
	startedStages   []adapter.StartStage
	startedAfterCls bool
	onStart         func()
	onClose         func()
	startErr        error
}

func (d *dummyOutbound) Type() string           { return C.TypeDirect }
func (d *dummyOutbound) Tag() string            { return d.tag }
func (d *dummyOutbound) Network() []string      { return []string{"tcp", "udp"} }
func (d *dummyOutbound) Dependencies() []string { return nil }
func (d *dummyOutbound) Close() error {
	d.access.Lock()
	d.closed = true
	onClose := d.onClose
	d.access.Unlock()
	if onClose != nil {
		onClose()
	}
	return nil
}
func (d *dummyOutbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	d.access.Lock()
	if d.closed {
		d.startedAfterCls = true
	}
	d.started = true
	d.startedStages = append(d.startedStages, stage)
	onStart := d.onStart
	startErr := d.startErr
	d.access.Unlock()
	if stage == adapter.StartStateStarted && onStart != nil {
		onStart()
	}
	if stage == adapter.StartStateStart && startErr != nil {
		return startErr
	}
	return nil
}

type dummyRegistry struct {
	adapter.OutboundRegistry
	creator func(tag string, obType string) (adapter.Outbound, error)
}

func (r *dummyRegistry) CreateOutbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) (adapter.Outbound, error) {
	if r.creator != nil {
		return r.creator(tag, outboundType)
	}
	return &dummyOutbound{tag: tag}, nil
}

func newTestManager(reg adapter.OutboundRegistry) (*Manager, context.Context, log.ContextLogger) {
	logger := log.NewNOPFactory().NewLogger("")
	return NewManager(logger, reg, nil, ""), context.Background(), logger
}

func testFallbackDirect(tag string) func() (adapter.Outbound, error) {
	return func() (adapter.Outbound, error) {
		return &dummyOutbound{tag: tag}, nil
	}
}

func TestManagerDefaultOutboundFallbackExemption(t *testing.T) {
	// 1. Only Helper-Direct exists -> Initialize must use fallback, not Helper-Direct
	mgrFallback, ctx, logger := newTestManager(&dummyRegistry{})
	require.NoError(t, mgrFallback.Create(ctx, nil, logger, adapter.ProviderFallbackTag, C.TypeDirect, nil))
	require.Nil(t, mgrFallback.firstOutbound)
	require.NoError(t, mgrFallback.Initialize(testFallbackDirect("fallback-direct")))
	require.NotNil(t, mgrFallback.Default())
	require.Equal(t, "fallback-direct", mgrFallback.Default().Tag())

	// 2. Helper-Direct created before a normal outbound -> normal outbound becomes default
	mgr, ctx, logger := newTestManager(&dummyRegistry{})
	require.NoError(t, mgr.Create(ctx, nil, logger, adapter.ProviderFallbackTag, C.TypeDirect, nil))
	require.Nil(t, mgr.firstOutbound)
	require.NoError(t, mgr.Create(ctx, nil, logger, "normal-outbound", C.TypeDirect, nil))
	require.NoError(t, mgr.Initialize(testFallbackDirect("fallback-direct")))
	require.NotNil(t, mgr.Default())
	require.Equal(t, "normal-outbound", mgr.Default().Tag())
}

func TestManagerReplace(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	firstNode := &dummyOutbound{tag: "node1"}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return firstNode, nil
	}

	err := mgr.Create(ctx, nil, logger, "node1", C.TypeDirect, nil)
	require.NoError(t, err)
	require.Len(t, mgr.Outbounds(), 1)
	require.Equal(t, firstNode, mgr.Outbounds()[0])

	// Replace with second node
	secondNode := &dummyOutbound{tag: "node1"}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return secondNode, nil
	}

	err = mgr.Replace(ctx, nil, logger, "node1", C.TypeDirect, nil)
	require.NoError(t, err)
	require.Len(t, mgr.Outbounds(), 1)
	require.Equal(t, secondNode, mgr.Outbounds()[0])
	require.True(t, firstNode.closed)

	// Remove second node
	err = mgr.Remove("node1")
	require.NoError(t, err)
	require.Empty(t, mgr.Outbounds())
	require.True(t, secondNode.closed)
}

func TestManagerProviderNodeDoesNotHijackDefault(t *testing.T) {
	// 1. Only a provider node exists -> Initialize must use fallback, not provider node
	mgrFallback, ctx, logger := newTestManager(&dummyRegistry{})
	require.NoError(t, mgrFallback.Replace(ctx, nil, logger, "provider/node-1", C.TypeDirect, nil))
	require.Nil(t, mgrFallback.firstOutbound)
	require.NoError(t, mgrFallback.Initialize(testFallbackDirect("fallback-direct")))
	require.NotNil(t, mgrFallback.Default())
	require.Equal(t, "fallback-direct", mgrFallback.Default().Tag())

	// 2. Provider node created via Replace before a normal outbound -> normal outbound becomes default
	mgr, ctx, logger := newTestManager(&dummyRegistry{})
	require.NoError(t, mgr.Replace(ctx, nil, logger, "provider/node-1", C.TypeDirect, nil))
	require.Nil(t, mgr.firstOutbound)
	require.NoError(t, mgr.Create(ctx, nil, logger, "direct", C.TypeDirect, nil))
	require.NoError(t, mgr.Initialize(testFallbackDirect("fallback-direct")))
	require.NotNil(t, mgr.Default())
	require.Equal(t, "direct", mgr.Default().Tag())
}

func TestManagerSlashTagCanBeDefault(t *testing.T) {
	mgr, ctx, logger := newTestManager(&dummyRegistry{})

	// Static outbound with a slash in tag MUST become default when defaultTag is empty
	require.NoError(t, mgr.Create(ctx, nil, logger, "node/1", C.TypeDirect, nil))
	require.NoError(t, mgr.Initialize(testFallbackDirect("fallback-direct")))
	require.NotNil(t, mgr.Default())
	require.Equal(t, "node/1", mgr.Default().Tag())
}

func TestManagerStartupDynamicNodeScopeCleanup(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	node1Cleaned := false
	node1 := &dummyOutbound{tag: "sub/node-1"}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return node1, nil
	}

	// 1. Create dynamic provider node at startup (stage 0) via Replace
	err := mgr.Replace(ctx, nil, logger, "sub/node-1", C.TypeDirect, nil)
	require.NoError(t, err)

	// 2. Initialize and start manager
	err = mgr.Initialize(func() (adapter.Outbound, error) { return &dummyOutbound{tag: "direct"}, nil })
	require.NoError(t, err)
	parentScope := adapter.NewScope(ctx, logger)
	defer parentScope.Close()

	err = mgr.Start(adapter.StartStateStart, parentScope)
	require.NoError(t, err)
	err = mgr.Start(adapter.StartStateStarted, parentScope)
	require.NoError(t, err)

	// Add a cleanup to node1's dynamic scope to verify it gets closed
	scope := mgr.dynamicScopes["sub/node-1"]
	require.NotNil(t, scope)
	scope.Add(func() error {
		node1Cleaned = true
		return nil
	})

	// 3. Replace node1 at runtime
	node2 := &dummyOutbound{tag: "sub/node-1"}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return node2, nil
	}

	err = mgr.Replace(ctx, nil, logger, "sub/node-1", C.TypeDirect, nil)
	require.NoError(t, err)

	// Verify node1's scope was closed and executed its cleanup
	require.True(t, node1Cleaned)
	require.True(t, node1.closed)
}

func TestManagerReplaceAfterClose(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	err := mgr.Initialize(testFallbackDirect("direct"))
	require.NoError(t, err)
	parentScope := adapter.NewScope(ctx, logger)
	err = mgr.Start(adapter.StartStateStart, parentScope)
	require.NoError(t, err)
	err = mgr.Start(adapter.StartStateStarted, parentScope)
	require.NoError(t, err)

	// Close dynamic scopes (simulates shutdown)
	err = mgr.closeDynamicScopes()
	require.NoError(t, err)

	created := false
	node := &dummyOutbound{tag: "sub/node-1"}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		created = true
		return node, nil
	}

	// Replace should be rejected immediately before creation
	err = mgr.Replace(ctx, nil, logger, "sub/node-1", C.TypeDirect, nil)
	require.ErrorIs(t, err, os.ErrClosed)
	require.False(t, created)

	// Create should also be rejected and close created outbound
	nodeCreate := &dummyOutbound{tag: "sub/node-2"}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return nodeCreate, nil
	}
	err = mgr.Create(ctx, nil, logger, "sub/node-2", C.TypeDirect, nil)
	require.ErrorIs(t, err, os.ErrClosed)
	require.True(t, nodeCreate.closed)
}

func TestManagerTargetScopeNilParent(t *testing.T) {
	mgr, ctx, logger := newTestManager(&dummyRegistry{})
	require.NoError(t, mgr.Replace(ctx, nil, logger, "sub/node-1", C.TypeDirect, nil))

	// targetScope with nil defaultScope should not panic
	scope := mgr.targetScope(nil, "sub/node-1")
	require.NotNil(t, scope)
	require.NotNil(t, scope.Context())
	_ = scope.Close()
}

func TestManagerStageRace(t *testing.T) {
	for iteration := 0; iteration < 50; iteration++ {
		reg := &dummyRegistry{}
		mgr, ctx, logger := newTestManager(reg)
		reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
			return &dummyOutbound{tag: tag}, nil
		}
		if err := mgr.Create(ctx, nil, logger, "sub/node", C.TypeDirect, nil); err != nil {
			t.Fatal(err)
		}
		if err := mgr.Initialize(testFallbackDirect("direct")); err != nil {
			t.Fatal(err)
		}
		scope := adapter.NewScope(ctx, logger)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = mgr.Start(adapter.StartStateStart, scope)
		}()
		go func() {
			defer wg.Done()
			_ = mgr.Replace(ctx, nil, logger, "sub/node", C.TypeDirect, nil)
		}()
		wg.Wait()
		_ = scope.Close()
	}
}

func TestOutboundsSnapshotAliasRace(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return &dummyOutbound{tag: tag}, nil
	}
	if err := mgr.Create(ctx, nil, logger, "sub/node", C.TypeDirect, nil); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 5000; i++ {
			for _, outbound := range mgr.Outbounds() {
				_ = outbound.Tag()
			}
		}
	}()
	close(start)
	for i := 0; i < 500; i++ {
		if err := mgr.Replace(ctx, nil, logger, "sub/node", C.TypeDirect, nil); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
}

func TestManagerCreateReentrantStartAfterStarted(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	require.NoError(t, mgr.Initialize(testFallbackDirect("direct")))
	scope := adapter.NewScope(ctx, logger)
	defer scope.Close()
	require.NoError(t, mgr.Start(adapter.StartStateStart, scope))
	require.NoError(t, mgr.Start(adapter.StartStateStarted, scope))

	var lookedUp bool
	node := &dummyOutbound{
		tag: "dyn-reentrant",
		onStart: func() {
			ob, ok := mgr.Outbound("direct")
			require.True(t, ok)
			require.NotNil(t, ob)
			lookedUp = true
		},
	}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return node, nil
	}

	require.NoError(t, mgr.Create(ctx, nil, logger, "dyn-reentrant", C.TypeDirect, nil))
	require.True(t, node.started)
	require.True(t, lookedUp)
}

func TestManagerFailedCreateClearsDefaultAndClosesUnlocked(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	scope := adapter.NewScope(ctx, logger)
	defer scope.Close()
	require.NoError(t, mgr.Start(adapter.StartStateStart, scope))
	require.NoError(t, mgr.Start(adapter.StartStateStarted, scope))

	var closeSawUnlocked bool
	startBoom := errors.New("start failed")
	node := &dummyOutbound{
		tag:      "first-node",
		startErr: startBoom,
		onClose: func() {
			_ = mgr.Outbounds()
			closeSawUnlocked = true
		},
	}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return node, nil
	}

	err := mgr.Create(ctx, nil, logger, "first-node", C.TypeDirect, nil)
	require.ErrorIs(t, err, startBoom)
	require.True(t, node.closed)
	require.True(t, closeSawUnlocked)
	require.Nil(t, mgr.firstOutbound)
	require.Nil(t, mgr.Default())
	require.Empty(t, mgr.Outbounds())
}

func TestManagerCloseCallbacksRunUnlocked(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	require.NoError(t, mgr.closeDynamicScopes())

	var cleanupSawUnlocked bool
	mgr.RegisterProviderCleanup(func() error {
		_ = mgr.Outbounds()
		cleanupSawUnlocked = true
		return nil
	})
	require.True(t, cleanupSawUnlocked)

	var closedCreateSawUnlocked bool
	node := &dummyOutbound{
		tag: "after-close",
		onClose: func() {
			_ = mgr.Outbounds()
			closedCreateSawUnlocked = true
		},
	}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return node, nil
	}
	err := mgr.Create(ctx, nil, logger, "after-close", C.TypeDirect, nil)
	require.ErrorIs(t, err, os.ErrClosed)
	require.True(t, node.closed)
	require.True(t, closedCreateSawUnlocked)
}

type scopeRecordingOutbound struct {
	adapter.Outbound
	tag          string
	onScopeClose func()
}

func (o *scopeRecordingOutbound) Type() string           { return C.TypeDirect }
func (o *scopeRecordingOutbound) Tag() string            { return o.tag }
func (o *scopeRecordingOutbound) Network() []string      { return []string{"tcp", "udp"} }
func (o *scopeRecordingOutbound) Dependencies() []string { return nil }
func (o *scopeRecordingOutbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage == adapter.StartStateInitialize && o.onScopeClose != nil {
		scope.Add(func() error {
			o.onScopeClose()
			return nil
		})
	}
	return nil
}

func TestManagerDynamicCleanupRunsBeforeStaticTeardown(t *testing.T) {
	var order []string
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)
	staticWithCleanup := &scopeRecordingOutbound{tag: "static", onScopeClose: func() { order = append(order, "static-scope") }}
	dynWithCleanup := &scopeRecordingOutbound{tag: "sub/node-1", onScopeClose: func() { order = append(order, "dynamic-scope") }}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		if tag == "static" {
			return staticWithCleanup, nil
		}
		return dynWithCleanup, nil
	}
	require.NoError(t, mgr.Create(ctx, nil, logger, "static", C.TypeDirect, nil))
	require.NoError(t, mgr.Replace(ctx, nil, logger, "sub/node-1", C.TypeDirect, nil))
	require.NoError(t, mgr.Initialize(testFallbackDirect("fallback")))
	mgr.RegisterProviderCleanup(func() error {
		order = append(order, "provider-cleanup")
		return nil
	})

	scope := adapter.NewScope(ctx, logger)
	require.NoError(t, mgr.Start(adapter.StartStateInitialize, scope))
	require.NoError(t, scope.Close())

	require.Equal(t, []string{"provider-cleanup", "dynamic-scope", "static-scope"}, order)
}

func TestManagerMidStartupReplaceUpdatesSortedOutbounds(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	oldNode := &dummyOutbound{tag: "sub/node-1"}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return oldNode, nil
	}
	require.NoError(t, mgr.Replace(ctx, nil, logger, "sub/node-1", C.TypeDirect, nil))
	require.NoError(t, mgr.Initialize(testFallbackDirect("direct")))

	scope := adapter.NewScope(ctx, logger)
	defer scope.Close()
	require.NoError(t, mgr.Start(adapter.StartStateInitialize, scope))
	require.NoError(t, mgr.Start(adapter.StartStateStart, scope))

	// Replace mid-startup (between StartStateStart and StartStatePostStart).
	newNode := &dummyOutbound{tag: "sub/node-1"}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return newNode, nil
	}
	require.NoError(t, mgr.Replace(ctx, nil, logger, "sub/node-1", C.TypeDirect, nil))
	require.True(t, oldNode.closed)

	require.NoError(t, mgr.Start(adapter.StartStatePostStart, scope))
	require.NoError(t, mgr.Start(adapter.StartStateStarted, scope))

	require.False(t, oldNode.startedAfterCls, "closed old outbound must never be started by later stages")
	require.Equal(t, adapter.ListStartStages, newNode.startedStages, "replacement must complete all lifecycle stages in order")
}

func TestManagerCreatePublishesAfterStart(t *testing.T) {
	reg := &dummyRegistry{}
	mgr, ctx, logger := newTestManager(reg)

	require.NoError(t, mgr.Initialize(testFallbackDirect("direct")))
	scope := adapter.NewScope(ctx, logger)
	defer scope.Close()
	require.NoError(t, mgr.Start(adapter.StartStateStart, scope))
	require.NoError(t, mgr.Start(adapter.StartStateStarted, scope))

	var visibleDuringStart bool
	node := &dummyOutbound{
		tag: "late-node",
		onStart: func() {
			_, visibleDuringStart = mgr.Outbound("late-node")
		},
	}
	reg.creator = func(tag string, obType string) (adapter.Outbound, error) {
		return node, nil
	}

	require.NoError(t, mgr.Create(ctx, nil, logger, "late-node", C.TypeDirect, nil))
	require.False(t, visibleDuringStart, "unstarted outbound must not be published before lifecycle start finishes")
	ob, ok := mgr.Outbound("late-node")
	require.True(t, ok)
	require.Equal(t, node, ob)
}
