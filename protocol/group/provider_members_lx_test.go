package group

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
)

type testStubOutbound struct {
	adapter.Outbound
	tag string
}

func (o *testStubOutbound) Tag() string            { return o.tag }
func (o *testStubOutbound) Network() []string      { return []string{N.NetworkTCP, N.NetworkUDP} }
func (o *testStubOutbound) Dependencies() []string { return nil }

type testStubProvider struct {
	tag       string
	outbounds []adapter.Outbound
}

func (p *testStubProvider) Type() string                  { return "remote" }
func (p *testStubProvider) Tag() string                   { return p.tag }
func (p *testStubProvider) Outbounds() []adapter.Outbound { return p.outbounds }
func (p *testStubProvider) Update() error                 { return nil }
func (p *testStubProvider) UpdatedAt() time.Time          { return time.Now() }

type testStubCloser struct {
	closed atomic.Bool
}

func (c *testStubCloser) Close() error {
	c.closed.Store(true)
	return nil
}

type testStubProviderManager struct {
	access    sync.Mutex
	providers map[string]*testStubProvider
	nextID    uint64
	callbacks map[uint64]adapter.ProviderUpdateCallback
}

func (m *testStubProviderManager) Providers() []adapter.Provider {
	m.access.Lock()
	defer m.access.Unlock()
	res := make([]adapter.Provider, 0, len(m.providers))
	for _, p := range m.providers {
		res = append(res, p)
	}
	return res
}

func (m *testStubProviderManager) Get(tag string) (adapter.Provider, bool) {
	m.access.Lock()
	defer m.access.Unlock()
	p, ok := m.providers[tag]
	if !ok {
		return nil, false
	}
	return p, true
}

func (m *testStubProviderManager) RegisterCallback(cb adapter.ProviderUpdateCallback) func() {
	m.access.Lock()
	if m.callbacks == nil {
		m.callbacks = make(map[uint64]adapter.ProviderUpdateCallback)
	}
	m.nextID++
	id := m.nextID
	m.callbacks[id] = cb
	m.access.Unlock()
	return func() {
		m.access.Lock()
		delete(m.callbacks, id)
		m.access.Unlock()
	}
}

func (m *testStubProviderManager) NotifyUpdated(tag string) {
	m.access.Lock()
	cbs := make([]adapter.ProviderUpdateCallback, 0, len(m.callbacks))
	for _, cb := range m.callbacks {
		cbs = append(cbs, cb)
	}
	m.access.Unlock()
	for _, cb := range cbs {
		cb(tag)
	}
}

func newTestURLTestGroup(t *testing.T, mgr adapter.OutboundManager, outbounds []adapter.Outbound) *URLTestGroup {
	t.Helper()
	ctx := service.ContextWithPtr(context.Background(), urltest.NewHistoryStorage())
	group, err := NewURLTestGroup(ctx, mgr, log.NewNOPFactory().NewLogger(""), outbounds, "", 0, 0, 0, false)
	require.NoError(t, err)
	return group
}

func newTestURLTest(t *testing.T, mgr adapter.OutboundManager, pm adapter.ProviderManager, tag string, options option.URLTestOutboundOptions) (*URLTest, *adapter.Scope) {
	t.Helper()
	ctx := service.ContextWithPtr(context.Background(), urltest.NewHistoryStorage())
	if mgr != nil {
		ctx = service.ContextWith[adapter.OutboundManager](ctx, mgr)
	}
	if pm != nil {
		ctx = service.ContextWith[adapter.ProviderManager](ctx, pm)
	}
	logger := log.NewNOPFactory().NewLogger("")
	ob, err := NewURLTest(ctx, nil, logger, tag, options)
	require.NoError(t, err)
	ut := ob.(*URLTest)
	scope := adapter.NewScope(ctx, logger)
	require.NoError(t, ut.Start(adapter.StartStateStart, scope))
	return ut, scope
}

func TestProviderTrackerInactive(t *testing.T) {
	ctx := context.Background()
	tracker := newProviderTracker(ctx, []string{"direct"}, nil, false)
	if tracker != nil {
		t.Fatalf("expected nil tracker when no providers configured, got %+v", tracker)
	}
	if tracker.All() != nil {
		t.Fatalf("expected nil All() on nil tracker, got %v", tracker.All())
	}
}

func TestProviderTrackerEmptyFallback(t *testing.T) {
	mgr := &testStubProviderManager{
		providers: map[string]*testStubProvider{
			"empty-p": {tag: "empty-p", outbounds: nil},
		},
	}
	ctx := service.ContextWith[adapter.ProviderManager](context.Background(), mgr)
	tracker := newProviderTracker(ctx, nil, []string{"empty-p"}, false)

	all := tracker.All()
	expected := []string{adapter.ProviderFallbackTag}
	if !slices.Equal(all, expected) {
		t.Fatalf("expected %v, got %v", expected, all)
	}

	// Non-existent provider should not inject Helper-Direct
	trackerMissing := newProviderTracker(ctx, nil, []string{"nonexistent"}, false)
	if len(trackerMissing.All()) != 0 {
		t.Fatalf("expected empty tags for missing provider, got %v", trackerMissing.All())
	}

	// use_all_providers with 0 providers in manager should not inject Helper-Direct
	mgrEmpty := &testStubProviderManager{providers: map[string]*testStubProvider{}}
	ctxEmpty := service.ContextWith[adapter.ProviderManager](context.Background(), mgrEmpty)
	trackerAllEmpty := newProviderTracker(ctxEmpty, nil, nil, true)
	if len(trackerAllEmpty.All()) != 0 {
		t.Fatalf("expected empty tags for use_all_providers with 0 providers, got %v", trackerAllEmpty.All())
	}
}

func TestProviderTrackerDynamicUpdates(t *testing.T) {
	p := &testStubProvider{
		tag: "sub1",
		outbounds: []adapter.Outbound{
			&testStubOutbound{tag: "node-a"},
			&testStubOutbound{tag: "node-b"},
		},
	}
	mgr := &testStubProviderManager{
		providers: map[string]*testStubProvider{"sub1": p},
	}
	ctx := service.ContextWith[adapter.ProviderManager](context.Background(), mgr)
	tracker := newProviderTracker(ctx, []string{"static1"}, []string{"sub1"}, false)

	initial := tracker.All()
	if !slices.Equal(initial, []string{"static1", "node-a", "node-b"}) {
		t.Fatalf("unexpected initial tags: %v", initial)
	}

	var updated bool
	tracker.Start(nil, func() {
		updated = true
	})

	// Simulate provider update: node-a dropped, node-c added
	mgr.access.Lock()
	p.outbounds = []adapter.Outbound{
		&testStubOutbound{tag: "node-b"},
		&testStubOutbound{tag: "node-c"},
	}
	mgr.access.Unlock()

	mgr.NotifyUpdated("sub1")

	if !updated {
		t.Fatal("expected update callback to be invoked")
	}

	current := tracker.All()
	if !slices.Equal(current, []string{"static1", "node-b", "node-c"}) {
		t.Fatalf("unexpected updated tags: %v", current)
	}
}

func TestProviderTrackerDeduplication(t *testing.T) {
	p := &testStubProvider{
		tag: "sub1",
		outbounds: []adapter.Outbound{
			&testStubOutbound{tag: "node-a"},
			&testStubOutbound{tag: "node-b"},
		},
	}
	mgr := &testStubProviderManager{
		providers: map[string]*testStubProvider{"sub1": p},
	}
	ctx := service.ContextWith[adapter.ProviderManager](context.Background(), mgr)
	// staticTags already contains node-a
	tracker := newProviderTracker(ctx, []string{"node-a"}, []string{"sub1"}, false)

	all := tracker.All()
	if !slices.Equal(all, []string{"node-a", "node-b"}) {
		t.Fatalf("expected deduplicated [node-a, node-b], got %v", all)
	}
}

func TestProviderTrackerNodeReplacement(t *testing.T) {
	nodeA1 := &testStubOutbound{tag: "node-a"}
	p := &testStubProvider{
		tag:       "sub1",
		outbounds: []adapter.Outbound{nodeA1},
	}
	mgr := &testStubProviderManager{
		providers: map[string]*testStubProvider{"sub1": p},
	}
	ctx := service.ContextWith[adapter.ProviderManager](context.Background(), mgr)
	tracker := newProviderTracker(ctx, nil, []string{"sub1"}, false)

	scope := adapter.NewScope(ctx, log.NewNOPFactory().NewLogger(""))

	var updateCount atomic.Int32
	tracker.Start(scope, func() {
		updateCount.Add(1)
	})

	out, ok := tracker.Outbound("node-a")
	if !ok || out != nodeA1 {
		t.Fatalf("expected nodeA1, got %v", out)
	}

	// Now replace node-a with a new instance
	nodeA2 := &testStubOutbound{tag: "node-a"}
	mgr.access.Lock()
	p.outbounds = []adapter.Outbound{nodeA2}
	mgr.access.Unlock()

	mgr.NotifyUpdated("sub1")
	require.Equal(t, int32(1), updateCount.Load())

	out2, ok2 := tracker.Outbound("node-a")
	if !ok2 || out2 != nodeA2 {
		t.Fatalf("expected nodeA2 after replacement, got %v", out2)
	}

	// Closing the scope must unregister the callback so future updates do not fire.
	require.NoError(t, scope.Close())
	mgr.NotifyUpdated("sub1")
	require.Equal(t, int32(1), updateCount.Load())
}

func TestURLTestConcurrentUpdateAndSelect(t *testing.T) {
	nodeA1 := &testStubOutbound{tag: "node-a"}
	nodeA2 := &testStubOutbound{tag: "node-a"}
	nodeB := &testStubOutbound{tag: "node-b"}

	initial := []adapter.Outbound{nodeA1, nodeB}
	group := newTestURLTestGroup(t, nil, initial)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	// Concurrently read outbounds and run Select
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				obs := group.getOutbounds()
				if len(obs) != 2 {
					t.Errorf("expected 2 outbounds, got %d", len(obs))
					return
				}
				selected, _ := group.Select(N.NetworkTCP)
				if selected == nil {
					t.Errorf("expected non-nil Select result")
					return
				}
			}
		}()
	}

	// Concurrently update outbounds with identical tags but different instances
	wg.Add(1)
	go func() {
		defer wg.Done()
		flip := false
		for ctx.Err() == nil {
			var newOuts []adapter.Outbound
			if flip {
				newOuts = []adapter.Outbound{nodeA1, nodeB}
			} else {
				newOuts = []adapter.Outbound{nodeA2, nodeB}
			}
			flip = !flip
			group.updateOutbounds(newOuts)
		}
	}()

	wg.Wait()
}

func TestURLTestSelectionStateRace(t *testing.T) {
	nodeA1 := &testStubOutbound{tag: "node-a"}
	nodeA2 := &testStubOutbound{tag: "node-a"}
	initial := []adapter.Outbound{nodeA1}
	group := newTestURLTestGroup(t, nil, initial)
	group.selectedOutboundTCP.Store(nodeA1)

	start := make(chan struct{})
	var wg sync.WaitGroup
	// Reader 1: Select concurrent with updateOutbounds
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 5000; i++ {
			_, _ = group.Select(N.NetworkTCP)
		}
	}()
	// Reader 2: performSelectionUpdate concurrent with updateOutbounds (R1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 5000; i++ {
			group.performSelectionUpdate(false)
		}
	}()
	close(start)
	for i := 0; i < 5000; i++ {
		if i%2 == 0 {
			group.updateOutbounds([]adapter.Outbound{nodeA2})
		} else {
			group.updateOutbounds([]adapter.Outbound{nodeA1})
		}
	}
	wg.Wait()
}

type testStubOutboundManager struct {
	adapter.OutboundManager
	access sync.RWMutex
	byTag  map[string]adapter.Outbound
}

func (m *testStubOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	m.access.RLock()
	defer m.access.RUnlock()
	ob, ok := m.byTag[tag]
	return ob, ok
}

func TestURLTestRoundRobinConcurrentShrinkAndHeal(t *testing.T) {
	n1 := &testStubOutbound{tag: "n1"}
	n2 := &testStubOutbound{tag: "n2"}
	n3 := &testStubOutbound{tag: "n3"}
	n4 := &testStubOutbound{tag: "n4"}
	full := []adapter.Outbound{n1, n2, n3, n4}
	shrunk := []adapter.Outbound{n1}
	mgr := &testStubOutboundManager{
		byTag: map[string]adapter.Outbound{"n1": n1, "n2": n2, "n3": n3, "n4": n4},
	}

	ut, scope := newTestURLTest(t, mgr, nil, "rr", option.URLTestOutboundOptions{
		Outbounds: []string{"n1", "n2", "n3", "n4"},
		Mode:      C.URLTestModeBalancer,
	})
	defer scope.Close()
	group := ut.group
	group.seedPool()

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 2000; i++ {
			group.rrFillOnAlive(nil, "n2")
			group.rrFillOnAlive(nil, "n4")
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 2000; i++ {
			_ = ut.rrCandidateBatch(map[string]bool{}, 2)
			_ = ut.rrHasCandidate()
			_ = ut.rrLap()
		}
	}()
	close(start)
	for i := 0; i < 2000; i++ {
		if i%2 == 0 {
			group.updateOutbounds(shrunk)
		} else {
			group.updateOutbounds(full)
		}
	}
	wg.Wait()
}

func TestSelectorProviderDynamicLifecycle(t *testing.T) {
	nodeA1 := &testStubOutbound{tag: "sub1/a"}
	nodeA2 := &testStubOutbound{tag: "sub1/a"}
	nodeB := &testStubOutbound{tag: "sub1/b"}
	nodeC := &testStubOutbound{tag: "sub1/c"}

	p := &testStubProvider{
		tag:       "sub1",
		outbounds: []adapter.Outbound{nodeA1, nodeB},
	}
	pm := &testStubProviderManager{
		providers: map[string]*testStubProvider{"sub1": p},
	}
	om := &testStubOutboundManager{
		byTag: map[string]adapter.Outbound{
			"sub1/a": nodeA1,
			"sub1/b": nodeB,
		},
	}
	ctx := service.ContextWith[adapter.OutboundManager](context.Background(), om)
	ctx = service.ContextWith[adapter.ProviderManager](ctx, pm)
	logger := log.NewNOPFactory().NewLogger("")

	ob, err := NewSelector(ctx, nil, logger, "sel", option.SelectorOutboundOptions{
		Providers:                 []string{"sub1"},
		InterruptExistConnections: true,
	})
	require.NoError(t, err)
	sel := ob.(*Selector)

	// Before Start, References returns first tag from All().
	refs, _ := sel.References()
	require.Equal(t, []string{"sub1/a"}, refs)

	scope := adapter.NewScope(ctx, logger)
	require.NoError(t, sel.Start(adapter.StartStateStart, scope))
	require.Same(t, nodeA1, sel.Selected(N.NetworkTCP))

	// Simulate a provider refresh occurring between NewSelector and StartStateStarted:
	// StartStateStarted must catch up without waiting for another NotifyUpdated.
	pm.access.Lock()
	p.outbounds = []adapter.Outbound{nodeA2, nodeB}
	pm.access.Unlock()
	om.access.Lock()
	om.byTag["sub1/a"] = nodeA2
	om.access.Unlock()

	closerPreStart := &testStubCloser{}
	sel.AttachConnection(closerPreStart)
	require.NoError(t, sel.Start(adapter.StartStateStarted, scope))
	require.Same(t, nodeA2, sel.Selected(N.NetworkTCP))
	require.True(t, closerPreStart.closed.Load())

	// Same-tag pointer swap via NotifyUpdated repoints selection and interrupts connections.
	nodeA3 := &testStubOutbound{tag: "sub1/a"}
	pm.access.Lock()
	p.outbounds = []adapter.Outbound{nodeA3, nodeB}
	pm.access.Unlock()
	om.access.Lock()
	om.byTag["sub1/a"] = nodeA3
	om.access.Unlock()

	closerSwap := &testStubCloser{}
	sel.AttachConnection(closerSwap)
	pm.NotifyUpdated("sub1")
	require.Same(t, nodeA3, sel.Selected(N.NetworkTCP))
	require.True(t, closerSwap.closed.Load())

	// Removing the currently selected node falls back to all[0] and rejects the removed tag.
	pm.access.Lock()
	p.outbounds = []adapter.Outbound{nodeB, nodeC}
	pm.access.Unlock()
	om.access.Lock()
	delete(om.byTag, "sub1/a")
	om.byTag["sub1/c"] = nodeC
	om.access.Unlock()

	closerRemove := &testStubCloser{}
	sel.AttachConnection(closerRemove)
	pm.NotifyUpdated("sub1")
	require.Same(t, nodeB, sel.Selected(N.NetworkTCP))
	require.True(t, closerRemove.closed.Load())
	require.False(t, sel.SelectOutbound("sub1/a"))
	require.True(t, sel.SelectOutbound("sub1/c"))
	require.Same(t, nodeC, sel.Selected(N.NetworkTCP))

	// Closing the scope unregisters the callback.
	require.NoError(t, scope.Close())
	pm.access.Lock()
	p.outbounds = []adapter.Outbound{nodeB}
	pm.access.Unlock()
	pm.NotifyUpdated("sub1")
	require.Same(t, nodeC, sel.Selected(N.NetworkTCP))
}

func TestURLTestGroupUpdateOutboundsStartedAndClosed(t *testing.T) {
	nodeA1 := &testStubOutbound{tag: "sub1/a"}
	nodeA2 := &testStubOutbound{tag: "sub1/a"}
	nodeB := &testStubOutbound{tag: "sub1/b"}
	nodeC := &testStubOutbound{tag: "sub1/c"}

	group := newTestURLTestGroup(t, nil, []adapter.Outbound{nodeA1, nodeB})
	group.history.StoreURLTestHistory("sub1/a", &adapter.URLTestHistory{Time: time.Now(), Delay: 50})
	group.history.StoreURLTestHistory("sub1/b", &adapter.URLTestHistory{Time: time.Now(), Delay: 80})
	group.selectedOutboundTCP.Store(nodeA1)
	group.selectedOutboundUDP.Store(nodeA1)
	group.started.Store(true)

	// Same-tag pointer replacement repoints TCP/UDP and interrupts existing connections.
	closerReplace := &testStubCloser{}
	group.interruptGroup.Add(closerReplace, false)
	group.updateOutbounds([]adapter.Outbound{nodeA2, nodeB})
	require.Same(t, nodeA2, group.selectedOutboundTCP.Load())
	require.Same(t, nodeA2, group.selectedOutboundUDP.Load())
	require.True(t, closerReplace.closed.Load())

	// Removing selected node triggers interrupt and performUpdateCheck re-selection to nodeB.
	closerRemove := &testStubCloser{}
	group.interruptGroup.Add(closerRemove, false)
	group.updateOutbounds([]adapter.Outbound{nodeB})
	require.Same(t, nodeB, group.selectedOutboundTCP.Load())
	require.Same(t, nodeB, group.selectedOutboundUDP.Load())
	require.True(t, closerRemove.closed.Load())

	// After Close(), updateOutbounds is a no-op (does not mutate snapshot or interrupt).
	require.NoError(t, group.Close())
	closerClosed := &testStubCloser{}
	group.interruptGroup.Add(closerClosed, false)
	group.updateOutbounds([]adapter.Outbound{nodeC})
	require.Equal(t, []adapter.Outbound{nodeB}, group.getOutbounds())
	require.False(t, closerClosed.closed.Load())
}

func TestURLTestFailoverConcurrentShrink(t *testing.T) {
	n1 := &testStubOutbound{tag: "n1"}
	n2 := &testStubOutbound{tag: "n2"}
	n3 := &testStubOutbound{tag: "n3"}
	n4 := &testStubOutbound{tag: "n4"}
	full := []adapter.Outbound{n1, n2, n3, n4}
	shrunk := []adapter.Outbound{n1}
	mgr := &testStubOutboundManager{
		byTag: map[string]adapter.Outbound{"n1": n1, "n2": n2, "n3": n3, "n4": n4},
	}

	ut, scope := newTestURLTest(t, mgr, nil, "fo", option.URLTestOutboundOptions{
		Outbounds: []string{"n1", "n2", "n3", "n4"},
		Mode:      C.URLTestModeFailover,
	})
	defer scope.Close()
	group := ut.group
	policy, ok := group.pol().(*orderedPolicy)
	require.True(t, ok)

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 2000; i++ {
			cur := policy.current()
			_ = policy.below(cur)
			_ = policy.below(n2)
			_ = ut.Selected(N.NetworkTCP)
			_, _ = ut.References()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 2000; i++ {
			group.performSelectionUpdate(false)
		}
	}()
	close(start)
	for i := 0; i < 2000; i++ {
		if i%2 == 0 {
			group.updateOutbounds(shrunk)
		} else {
			group.updateOutbounds(full)
		}
	}
	wg.Wait()
}

func TestOptionsOutboundsNotAliased(t *testing.T) {
	pm := &testStubProviderManager{
		providers: map[string]*testStubProvider{
			"prov": {
				tag:       "prov",
				outbounds: []adapter.Outbound{&testStubOutbound{tag: "prov/n1"}},
			},
		},
	}
	ctx := service.ContextWith[adapter.ProviderManager](context.Background(), pm)
	logger := log.NewNOPFactory().NewLogger("")

	origSel := make([]string, 1, 4)
	origSel[0] = "static"
	_, err := NewSelector(ctx, nil, logger, "sel", option.SelectorOutboundOptions{
		Outbounds: origSel,
		Providers: []string{"prov"},
	})
	require.NoError(t, err)
	require.Equal(t, "", origSel[:cap(origSel)][1])

	origUT := make([]string, 1, 4)
	origUT[0] = "static"
	_, err = NewURLTest(ctx, nil, logger, "ut", option.URLTestOutboundOptions{
		Outbounds: origUT,
		Providers: []string{"prov"},
	})
	require.NoError(t, err)
	require.Equal(t, "", origUT[:cap(origUT)][1])
}

func TestProviderStaticTagOverlapAndDuplicateValidation(t *testing.T) {
	provNode1 := &testStubOutbound{tag: "prov/n1"}
	provNode2 := &testStubOutbound{tag: "prov/n2"}
	staticNode1 := &testStubOutbound{tag: "prov/n1"}
	pm := &testStubProviderManager{
		providers: map[string]*testStubProvider{
			"prov": {
				tag:       "prov",
				outbounds: []adapter.Outbound{provNode1, provNode2},
			},
		},
	}
	ctx := service.ContextWith[adapter.ProviderManager](context.Background(), pm)
	logger := log.NewNOPFactory().NewLogger("")

	// Static tag overlapping a provider node must deduplicate without failing.
	selOb, err := NewSelector(ctx, nil, logger, "sel", option.SelectorOutboundOptions{
		Outbounds: []string{"prov/n1"},
		Providers: []string{"prov"},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"prov/n1", "prov/n2"}, selOb.(*Selector).All())

	utOb, err := NewURLTest(ctx, nil, logger, "ut", option.URLTestOutboundOptions{
		Outbounds: []string{"prov/n1"},
		Providers: []string{"prov"},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"prov/n1", "prov/n2"}, utOb.(*URLTest).All())

	// AllOutbounds must also deduplicate static+provider overlap.
	tracker := newProviderTracker(ctx, []string{"prov/n1"}, []string{"prov"}, false)
	mgr := &testStubOutboundManager{
		byTag: map[string]adapter.Outbound{"prov/n1": staticNode1, "prov/n2": provNode2},
	}
	require.Equal(t, []adapter.Outbound{staticNode1, provNode2}, tracker.AllOutbounds(mgr))

	// Duplicate static tags must still be rejected.
	_, err = NewSelector(ctx, nil, logger, "sel-dup", option.SelectorOutboundOptions{
		Outbounds: []string{"dup", "dup"},
		Providers: []string{"prov"},
	})
	require.Error(t, err)

	_, err = NewURLTest(ctx, nil, logger, "ut-dup", option.URLTestOutboundOptions{
		Outbounds: []string{"dup", "dup"},
		Providers: []string{"prov"},
	})
	require.Error(t, err)
}
