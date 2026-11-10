package group

// lx: sub — dynamic provider member tracking for Selector and URLTest groups

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/service"
)

// providerTracker tracks dynamic outbounds contributed by config providers
// (all providers when useAllProviders is set, or specific named provider tags).
type providerTracker struct {
	ctx             context.Context
	staticTags      []string
	providerTags    []string
	useAllProviders bool

	access          sync.RWMutex
	cachedTags      []string
	cachedOutbounds map[string]adapter.Outbound
}

func newProviderTracker(ctx context.Context, staticTags []string, providerTags []string, useAllProviders bool) *providerTracker {
	if !useAllProviders && len(providerTags) == 0 {
		return nil
	}
	t := &providerTracker{
		ctx:             ctx,
		staticTags:      slices.Clone(staticTags),
		providerTags:    slices.Clone(providerTags),
		useAllProviders: useAllProviders,
		cachedOutbounds: make(map[string]adapter.Outbound),
	}
	t.refresh()
	return t
}

func (t *providerTracker) refresh() bool {
	if t == nil {
		return false
	}
	manager := service.FromContext[adapter.ProviderManager](t.ctx)
	if manager == nil {
		return false
	}
	var (
		tags             []string
		outbounds        = make(map[string]adapter.Outbound)
		resolvedProvider bool
	)
	appendProvider := func(p adapter.Provider) {
		resolvedProvider = true
		for _, detour := range p.Outbounds() {
			tag := detour.Tag()
			if _, exists := outbounds[tag]; !exists {
				tags = append(tags, tag)
				outbounds[tag] = detour
			}
		}
	}
	if t.useAllProviders {
		for _, p := range manager.Providers() {
			appendProvider(p)
		}
	} else {
		for _, tag := range t.providerTags {
			if p, loaded := manager.Get(tag); loaded {
				appendProvider(p)
			}
		}
	}
	// A configured provider that currently yields no nodes gets Helper-Direct so
	// the group does not fail startup; a missing provider tag does not.
	if len(tags) == 0 && len(t.staticTags) == 0 && resolvedProvider {
		tags = []string{adapter.ProviderFallbackTag}
		if om := service.FromContext[adapter.OutboundManager](t.ctx); om != nil {
			if fallback, loaded := om.Outbound(adapter.ProviderFallbackTag); loaded {
				outbounds[adapter.ProviderFallbackTag] = fallback
			}
		}
	}
	t.access.Lock()
	changed := !slices.Equal(t.cachedTags, tags) || !maps.Equal(t.cachedOutbounds, outbounds)
	t.cachedTags = tags
	t.cachedOutbounds = outbounds
	t.access.Unlock()
	return changed
}

func (t *providerTracker) Start(scope *adapter.Scope, onUpdate func()) {
	if t == nil {
		return
	}
	manager := service.FromContext[adapter.ProviderManager](t.ctx)
	if manager == nil {
		return
	}
	unregister := manager.RegisterCallback(func(providerTag string) {
		if !t.useAllProviders && !slices.Contains(t.providerTags, providerTag) {
			return
		}
		t.refresh()
		if onUpdate != nil {
			onUpdate()
		}
	})
	if scope != nil && unregister != nil {
		scope.Add(func() error {
			unregister()
			return nil
		})
	}
	if t.refresh() && onUpdate != nil {
		onUpdate()
	}
}

// All returns staticTags plus currently resolved provider tags (deduplicated against staticTags).
func (t *providerTracker) All() []string {
	if t == nil {
		return nil
	}
	t.access.RLock()
	defer t.access.RUnlock()
	if len(t.staticTags) == 0 {
		return slices.Clone(t.cachedTags)
	}
	tags := make([]string, 0, len(t.staticTags)+len(t.cachedTags))
	tags = append(tags, t.staticTags...)
	for _, tag := range t.cachedTags {
		if !slices.Contains(t.staticTags, tag) {
			tags = append(tags, tag)
		}
	}
	return tags
}

// Outbound returns the resolved provider outbound for a tag if tracked,
// falling back to OutboundManager when present in context.
func (t *providerTracker) Outbound(tag string) (adapter.Outbound, bool) {
	if t == nil {
		return nil, false
	}
	t.access.RLock()
	detour, loaded := t.cachedOutbounds[tag]
	t.access.RUnlock()
	if !loaded {
		if om := service.FromContext[adapter.OutboundManager](t.ctx); om != nil {
			return om.Outbound(tag)
		}
	}
	return detour, loaded
}

// AllOutbounds returns static outbounds from OutboundManager plus deduplicated provider outbounds.
func (t *providerTracker) AllOutbounds(outboundManager adapter.OutboundManager) []adapter.Outbound {
	if t == nil {
		return nil
	}
	outbounds := make([]adapter.Outbound, 0, len(t.staticTags))
	if outboundManager != nil {
		for _, tag := range t.staticTags {
			if detour, loaded := outboundManager.Outbound(tag); loaded {
				outbounds = append(outbounds, detour)
			}
		}
	}
	type cachedEntry struct {
		tag    string
		detour adapter.Outbound
	}
	t.access.RLock()
	cached := make([]cachedEntry, 0, len(t.cachedTags))
	for _, tag := range t.cachedTags {
		if slices.Contains(t.staticTags, tag) {
			continue
		}
		cached = append(cached, cachedEntry{tag: tag, detour: t.cachedOutbounds[tag]})
	}
	t.access.RUnlock()
	for _, item := range cached {
		if item.detour != nil {
			outbounds = append(outbounds, item.detour)
		} else if outboundManager != nil {
			if detour, loaded := outboundManager.Outbound(item.tag); loaded {
				outbounds = append(outbounds, detour)
			}
		}
	}
	return outbounds
}

// --- Selector provider integration ---

func (s *Selector) initProviderTracker(ctx context.Context, options option.SelectorOutboundOptions) {
	s.providerTracker = newProviderTracker(ctx, options.Outbounds, options.Providers, options.UseAllProviders)
	if s.providerTracker != nil {
		s.tags = s.providerTracker.All()
	}
}

func (s *Selector) startProviderTracker(scope *adapter.Scope) {
	if s.providerTracker == nil {
		return
	}
	s.providerTracker.Start(scope, func() {
		current := s.selected.Load()
		all := s.All()
		if len(all) == 0 {
			return
		}
		if current == nil || !slices.Contains(all, current.Tag()) {
			s.SelectOutbound(all[0])
			return
		}
		if newOutbound, loaded := s.providerTracker.Outbound(current.Tag()); loaded && newOutbound != current {
			s.SelectOutbound(current.Tag())
		}
	})
}

func (s *Selector) resolveOutbound(tag string) (adapter.Outbound, bool) {
	if s.providerTracker == nil {
		detour, loaded := s.outbounds[tag]
		return detour, loaded
	}
	if !slices.Contains(s.All(), tag) {
		return nil, false
	}
	if detour, loaded := s.providerTracker.Outbound(tag); loaded {
		return detour, true
	}
	detour, loaded := s.outbounds[tag]
	return detour, loaded
}

// --- URLTest / URLTestGroup provider integration ---

func (s *URLTest) initProviderTracker(ctx context.Context, options option.URLTestOutboundOptions) {
	s.providerTracker = newProviderTracker(ctx, options.Outbounds, options.Providers, options.UseAllProviders)
	if s.providerTracker != nil {
		s.tags = s.providerTracker.All()
	}
}

func (s *URLTest) startProviderTracker(scope *adapter.Scope) {
	if s.providerTracker != nil {
		s.providerTracker.Start(scope, func() {
			s.updateGroup()
		})
	}
}

func (g *URLTestGroup) getOutbounds() []adapter.Outbound {
	if p := g.outboundsSnapshot.Load(); p != nil {
		return *p
	}
	return g.outbounds
}

func (s *URLTest) updateGroup() {
	if s.group == nil || s.providerTracker == nil {
		return
	}
	s.group.updateOutbounds(s.providerTracker.AllOutbounds(s.outbound))
}

func (g *URLTestGroup) updateOutbounds(newOutbounds []adapter.Outbound) {
	if g.closed.Load() {
		return
	}
	g.updateAccess.Lock()
	if g.closed.Load() {
		g.updateAccess.Unlock()
		return
	}
	current := g.getOutbounds()
	// Compare instance pointers: if all outbound pointers are identical and in the same
	// order, no nodes were added, removed, or replaced. If any node was replaced with a
	// new instance (even under an identical tag), slices.Equal returns false so we update.
	if slices.Equal(current, newOutbounds) {
		g.updateAccess.Unlock()
		return
	}
	snapshot := slices.Clone(newOutbounds)
	g.outboundsSnapshot.Store(&snapshot)

	repoint := func(slot *common.TypedValue[adapter.Outbound]) bool {
		selected := slot.Load()
		if selected == nil {
			return false
		}
		if idx := slices.IndexFunc(snapshot, func(o adapter.Outbound) bool { return o.Tag() == selected.Tag() }); idx >= 0 {
			slot.Store(snapshot[idx])
			return snapshot[idx] != selected
		}
		slot.Store(nil)
		return true
	}
	instanceChanged := repoint(&g.selectedOutboundTCP)
	if repoint(&g.selectedOutboundUDP) {
		instanceChanged = true
	}
	hasBalancer := g.balancer != nil
	active := g.started.Load() && !g.closed.Load()
	g.updateAccess.Unlock()

	if hasBalancer {
		g.rebuildPool()
	}
	if !active {
		return
	}
	if instanceChanged {
		g.interruptGroup.Interrupt(g.interruptExternalConnections)
	}
	if !hasBalancer {
		if g.performUpdateCheck() {
			g.history.NotifyUpdated()
		}
	}
}
