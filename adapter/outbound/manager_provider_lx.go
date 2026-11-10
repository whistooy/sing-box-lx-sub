package outbound

import (
	"context"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	E "github.com/sagernet/sing/common/exceptions"
)

// lx: sub — file-isolated dynamic provider outbound management

var _ adapter.ProviderOutboundManager = (*Manager)(nil)

type managerProviderState struct {
	startAccess              sync.RWMutex
	startedStages            uint8
	dynamicScopes            map[string]*adapter.Scope
	dynamicTags              map[string]struct{}
	dynamicCleanupRegistered bool
	dynamicClosed            bool
	providerCleanups         []func() error
}

var dynamicScopeLogger = log.NewNOPFactory().NewLogger("outbound/dynamic")

func closeOutboundResources(scope *adapter.Scope, outbound adapter.Outbound) {
	if scope != nil {
		_ = scope.Close()
	}
	if closer, ok := outbound.(io.Closer); ok {
		_ = closer.Close()
	}
}

// beginStart serializes Manager.Start against concurrent dynamic mutations and
// returns a defer cleanup that records stage completion and appends
// closeDynamicScopes last on scope so LIFO teardown cancels providers and
// closes dynamic outbounds before endpoints and static outbounds.
func (m *Manager) beginStart(stage adapter.StartStage, scope *adapter.Scope) func() {
	m.startAccess.Lock()
	return func() {
		registerCleanup := false
		m.access.Lock()
		if scope == nil || scope.Context().Err() == nil {
			m.startedStages |= 1 << stage
		}
		if !m.dynamicCleanupRegistered && scope != nil && (stage == adapter.StartStateInitialize || stage == adapter.StartStateStart) {
			m.dynamicCleanupRegistered = true
			registerCleanup = true
		}
		m.access.Unlock()
		m.startAccess.Unlock()
		if registerCleanup {
			scope.Add(m.closeDynamicScopes)
		}
	}
}

func (m *Manager) stagesForDynamicStartLocked() []adapter.StartStage {
	if m.startedStages == 0 {
		return nil
	}
	if m.startedStages&(1<<adapter.StartStateStarted) != 0 {
		return adapter.ListStartStages
	}
	stages := make([]adapter.StartStage, 0, len(adapter.ListStartStages))
	for _, s := range adapter.ListStartStages {
		if m.startedStages&(1<<s) != 0 {
			stages = append(stages, s)
		}
	}
	return stages
}

// lx: sub — dynamic provider node identification without tag-string heuristics
func (m *Manager) isDynamicTagLocked(tag string) bool {
	if tag == adapter.ProviderFallbackTag {
		return true
	}
	_, ok := m.dynamicTags[tag]
	return ok
}

func (m *Manager) isDynamicTag(tag string) bool {
	m.access.RLock()
	defer m.access.RUnlock()
	return m.isDynamicTagLocked(tag)
}

func (m *Manager) targetScope(defaultScope *adapter.Scope, tag string) *adapter.Scope {
	if m.isDynamicTag(tag) {
		return m.getOrAllocateDynamicScope(tag, defaultScope, nil)
	}
	return defaultScope
}

func (m *Manager) getOrAllocateDynamicScope(tag string, parentScope *adapter.Scope, logger log.ContextLogger) *adapter.Scope {
	m.access.Lock()
	defer m.access.Unlock()
	if scope, ok := m.dynamicScopes[tag]; ok {
		return scope
	}
	parentCtx := context.Background()
	if parentScope != nil {
		parentCtx = parentScope.Context()
	}
	scopeLogger := logger
	if scopeLogger == nil {
		scopeLogger = dynamicScopeLogger
	}
	scope := adapter.NewScope(parentCtx, scopeLogger)
	if m.dynamicScopes == nil {
		m.dynamicScopes = make(map[string]*adapter.Scope)
	}
	m.dynamicScopes[tag] = scope
	return scope
}

func (m *Manager) startDynamicLifecycle(ctx context.Context, logger log.ContextLogger, outbound adapter.Outbound, outboundType string, tag string, stages []adapter.StartStage) (*adapter.Scope, error) {
	if len(stages) == 0 {
		return nil, nil
	}
	lifecycle, isLifecycle := outbound.(adapter.Lifecycle)
	if !isLifecycle {
		return nil, nil
	}
	scope := adapter.NewScope(ctx, logger)
	for _, s := range stages {
		if err := scope.Start("outbound/"+outboundType+"["+tag+"]", lifecycle, s); err != nil {
			_ = scope.Close()
			return nil, err
		}
	}
	return scope, nil
}

// addOutboundDynamic publishes a newly created outbound. When the manager has
// already started, the outbound runs its lifecycle stages in its own scope
// before being atomically published so callers never observe an unstarted node.
func (m *Manager) addOutboundDynamic(ctx context.Context, logger log.ContextLogger, tag string, outboundType string, outbound adapter.Outbound) error {
	m.startAccess.RLock()
	m.access.RLock()
	if m.dynamicClosed {
		m.access.RUnlock()
		m.startAccess.RUnlock()
		closeOutboundResources(nil, outbound)
		return os.ErrClosed
	}
	if _, loaded := m.outboundByTag[tag]; loaded {
		m.access.RUnlock()
		m.startAccess.RUnlock()
		closeOutboundResources(nil, outbound)
		return E.New("duplicate outbound tag: ", tag)
	}
	stages := m.stagesForDynamicStartLocked()
	m.access.RUnlock()

	newScope, err := m.startDynamicLifecycle(ctx, logger, outbound, outboundType, tag, stages)
	if err != nil {
		m.startAccess.RUnlock()
		closeOutboundResources(nil, outbound)
		return err
	}

	m.access.Lock()
	if m.dynamicClosed {
		m.access.Unlock()
		m.startAccess.RUnlock()
		closeOutboundResources(newScope, outbound)
		return os.ErrClosed
	}
	if _, loaded := m.outboundByTag[tag]; loaded {
		m.access.Unlock()
		m.startAccess.RUnlock()
		closeOutboundResources(newScope, outbound)
		return E.New("duplicate outbound tag: ", tag)
	}
	m.outbounds = append(slices.Clone(m.outbounds), outbound)
	m.outboundByTag[tag] = outbound
	if m.sortedOutbounds != nil {
		m.sortedOutbounds = append(slices.Clone(m.sortedOutbounds), outbound)
	}
	if len(stages) > 0 {
		if m.dynamicTags == nil {
			m.dynamicTags = make(map[string]struct{})
		}
		m.dynamicTags[tag] = struct{}{}
	}
	if newScope != nil {
		if m.dynamicScopes == nil {
			m.dynamicScopes = make(map[string]*adapter.Scope)
		}
		m.dynamicScopes[tag] = newScope
	}
	if m.firstOutbound == nil && !m.isDynamicTagLocked(tag) {
		m.firstOutbound = outbound
	}
	m.access.Unlock()
	m.startAccess.RUnlock()
	return nil
}

// Replace builds and starts the new dynamic outbound in its own scope before atomically
// publishing it. If creation or start fails, the existing outbound is untouched.
func (m *Manager) Replace(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	if tag == "" {
		return os.ErrInvalid
	}
	m.access.RLock()
	if m.dynamicClosed {
		m.access.RUnlock()
		return os.ErrClosed
	}
	m.access.RUnlock()

	outbound, err := m.registry.CreateOutbound(ctx, router, logger, tag, outboundType, options)
	if err != nil {
		return err
	}

	m.startAccess.RLock()
	m.access.RLock()
	if m.dynamicClosed {
		m.access.RUnlock()
		m.startAccess.RUnlock()
		closeOutboundResources(nil, outbound)
		return os.ErrClosed
	}
	stages := m.stagesForDynamicStartLocked()
	m.access.RUnlock()

	newScope, err := m.startDynamicLifecycle(ctx, logger, outbound, outboundType, tag, stages)
	if err != nil {
		m.startAccess.RUnlock()
		closeOutboundResources(nil, outbound)
		return err
	}

	m.access.Lock()
	if m.dynamicClosed {
		m.access.Unlock()
		m.startAccess.RUnlock()
		closeOutboundResources(newScope, outbound)
		return os.ErrClosed
	}
	old, hadOld := m.outboundByTag[tag]
	oldScope := m.dynamicScopes[tag]
	m.outboundByTag[tag] = outbound
	if m.dynamicTags == nil {
		m.dynamicTags = make(map[string]struct{})
	}
	m.dynamicTags[tag] = struct{}{}
	if newScope != nil {
		if m.dynamicScopes == nil {
			m.dynamicScopes = make(map[string]*adapter.Scope)
		}
		m.dynamicScopes[tag] = newScope
	} else {
		delete(m.dynamicScopes, tag)
	}
	if hadOld {
		next := slices.Clone(m.outbounds)
		if idx := slices.Index(next, old); idx >= 0 {
			next[idx] = outbound
		}
		m.outbounds = next
		if m.firstOutbound == old {
			m.firstOutbound = outbound
		}
		if m.defaultOutbound == old {
			m.defaultOutbound = outbound
		}
	} else {
		m.outbounds = append(slices.Clone(m.outbounds), outbound)
		if m.defaultTag != "" && tag == m.defaultTag {
			m.defaultOutbound = outbound
		}
	}
	if m.sortedOutbounds != nil {
		nextSorted := slices.Clone(m.sortedOutbounds)
		if hadOld {
			if idx := slices.Index(nextSorted, old); idx >= 0 {
				nextSorted[idx] = outbound
			} else {
				nextSorted = append(nextSorted, outbound)
			}
		} else {
			nextSorted = append(nextSorted, outbound)
		}
		m.sortedOutbounds = nextSorted
	}
	m.access.Unlock()
	m.startAccess.RUnlock()

	// Clean up old scope and closer outside the lock
	closeOutboundResources(oldScope, old)
	return nil
}

func (m *Manager) firstStaticOutboundLocked() adapter.Outbound {
	for _, o := range m.outbounds {
		if _, isEndpoint := o.(adapter.Endpoint); !isEndpoint && !m.isDynamicTagLocked(o.Tag()) {
			return o
		}
	}
	return nil
}

// Remove cleans up a dynamic outbound and closes its lifecycle scope and resources.
func (m *Manager) Remove(tag string) error {
	m.startAccess.RLock()
	m.access.Lock()
	old, loaded := m.outboundByTag[tag]
	if !loaded {
		m.access.Unlock()
		m.startAccess.RUnlock()
		return nil
	}
	delete(m.outboundByTag, tag)
	delete(m.dynamicTags, tag)
	oldScope := m.dynamicScopes[tag]
	delete(m.dynamicScopes, tag)
	m.outbounds = slices.DeleteFunc(slices.Clone(m.outbounds), func(item adapter.Outbound) bool { return item == old })
	if m.sortedOutbounds != nil {
		m.sortedOutbounds = slices.DeleteFunc(slices.Clone(m.sortedOutbounds), func(item adapter.Outbound) bool { return item == old })
	}
	if m.firstOutbound == old {
		m.firstOutbound = m.firstStaticOutboundLocked()
	}
	if m.defaultOutbound == old {
		m.defaultOutbound = m.firstStaticOutboundLocked()
	}
	m.access.Unlock()
	m.startAccess.RUnlock()

	closeOutboundResources(oldScope, old)
	return nil
}

func (m *Manager) RegisterProviderCleanup(cleanup func() error) {
	m.access.Lock()
	closed := m.dynamicClosed
	if !closed {
		m.providerCleanups = append(m.providerCleanups, cleanup)
	}
	m.access.Unlock()
	if closed {
		_ = cleanup()
	}
}

func (m *Manager) closeDynamicScopes() error {
	m.access.Lock()
	m.dynamicClosed = true
	scopes := m.dynamicScopes
	m.dynamicScopes = make(map[string]*adapter.Scope)
	cleanups := m.providerCleanups
	m.providerCleanups = nil
	m.access.Unlock()
	var errs []error
	for _, cleanup := range cleanups {
		if err := cleanup(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, s := range scopes {
		if err := s.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return E.Errors(errs...)
}
