package box

// lx: sub — run upstream applyLXOptions on provider nodes at load and hot reload

import (
	"context"
	"slices"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/lxsniffguard"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	sbprovider "github.com/sagernet/sing-box/provider"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/service"
)

type overlayRegistry struct {
	parent   service.Registry
	override service.Registry
}

func (r *overlayRegistry) Register(serviceType any, s any) any {
	return r.override.Register(serviceType, s)
}

func (r *overlayRegistry) Get(serviceType any) any {
	if s := r.override.Get(serviceType); s != nil {
		return s
	}
	if r.parent != nil {
		return r.parent.Get(serviceType)
	}
	return nil
}

func (r *overlayRegistry) Clone() service.Registry {
	return &overlayRegistry{
		parent:   r.parent,
		override: r.override.Clone(),
	}
}

func installProviders(ctx context.Context, router adapter.Router, logFactory log.Factory, rawOptions option.Options, providers []option.Provider) error {
	return sbprovider.Install(ctx, router, logFactory, providers, newProviderPrePass(ctx, rawOptions, logFactory.NewLogger("lx")))
}

// newProviderPrePass returns a provider.NodePrePass that runs upstream's
// applyLXOptions over a synthetic option.Options containing the static config
// plus one provider's candidate nodes expanded into matching groups.
// rawOptions must be captured before applyLXOptions runs in box.New.
func newProviderPrePass(boxCtx context.Context, rawOptions option.Options, logger log.Logger) sbprovider.NodePrePass {
	base := option.Options{
		LX:           rawOptions.LX,
		Experimental: rawOptions.Experimental,
		Endpoints:    rawOptions.Endpoints,
		Outbounds:    rawOptions.Outbounds,
	}
	hasChain := slices.ContainsFunc(base.Outbounds, func(o option.Outbound) bool {
		return o.Type == C.TypeChain
	})
	boxResolved := service.PtrFromContext[option.LXResolved](boxCtx)
	hasSniffGuard := lxsniffguard.FromContext(boxCtx) != nil
	nopLogger := log.NewNOPFactory().Logger()

	return func(ctx context.Context, providerTag string, nodes []option.Outbound) (context.Context, []option.Outbound, error) {
		if len(nodes) == 0 {
			return ctx, nodes, nil
		}
		usedByGroup := false
		for _, o := range base.Outbounds {
			if groupUsesProvider(o.Options, providerTag) {
				usedByGroup = true
				break
			}
		}
		if !(hasChain && usedByGroup) && !hasSniffGuard && !anyNodeHasDetour(nodes) {
			return ctx, nodes, nil
		}

		nodeTags := make([]string, len(nodes))
		for i, n := range nodes {
			nodeTags[i] = n.Tag
		}
		synth := base
		outbounds := make([]option.Outbound, len(base.Outbounds), len(base.Outbounds)+len(nodes))
		copy(outbounds, base.Outbounds)
		if usedByGroup {
			for i := range outbounds {
				outbounds[i].Options = expandGroupProvider(outbounds[i].Options, providerTag, nodeTags)
			}
		}
		offset := len(outbounds)
		outbounds = append(outbounds, nodes...)
		synth.Outbounds = outbounds

		synthCtx := service.ContextWithRegistry(context.Background(), &overlayRegistry{
			parent:   service.RegistryFromContext(ctx),
			override: service.NewRegistry(),
		})
		synthCtx, err := applyLXOptions(synthCtx, &synth, nopLogger)
		if err != nil {
			return nil, nil, err
		}
		rewritten, err := extractRewrittenNodes(synth.Outbounds, offset, nodeTags)
		if err != nil {
			return nil, nil, err
		}
		if err := checkProviderChainRing(synth.Outbounds, rewritten, providerTag); err != nil {
			return nil, nil, err
		}

		if effective := service.FromContext[*option.LXEffectiveConfig](synthCtx); effective != nil && logger != nil {
			for _, tag := range nodeTags {
				var loggedReasons map[string]bool
				for _, ch := range effective.Changes(tag) {
					if ch.By.Type != option.LXChangeByMTUAlign || ch.By.Reason == "" || loggedReasons[ch.By.Reason] {
						continue
					}
					if loggedReasons == nil {
						loggedReasons = make(map[string]bool)
					}
					loggedReasons[ch.By.Reason] = true
					logger.Info("mtu_align: ", ch.By.Reason)
				}
			}
		}

		synthResolved := service.PtrFromContext[option.LXResolved](synthCtx)
		guard := lxsniffguard.FromContext(synthCtx)
		if synthResolved == nil && guard == nil {
			return ctx, rewritten, nil
		}
		override := service.NewRegistry()
		if synthResolved != nil {
			if boxResolved != nil && boxResolved.DetourLogged != nil {
				synthResolved.DetourLogged = boxResolved.DetourLogged
			}
			overrideCtx := service.ContextWithRegistry(context.Background(), override)
			service.MustRegisterPtr(overrideCtx, synthResolved)
		}
		nodeCtx := service.ContextWithRegistry(ctx, &overlayRegistry{
			parent:   service.RegistryFromContext(ctx),
			override: override,
		})
		if guard != nil {
			nodeCtx = lxsniffguard.ContextWith(nodeCtx, guard)
		}
		return nodeCtx, rewritten, nil
	}
}

func extractRewrittenNodes(allOutbounds []option.Outbound, offset int, nodeTags []string) ([]option.Outbound, error) {
	if offset+len(nodeTags) <= len(allOutbounds) {
		candidate := allOutbounds[offset : offset+len(nodeTags)]
		aligned := true
		for i, tag := range nodeTags {
			if candidate[i].Tag != tag {
				aligned = false
				break
			}
		}
		if aligned {
			return candidate, nil
		}
	}
	byTag := make(map[string]option.Outbound, len(allOutbounds))
	for _, o := range allOutbounds {
		byTag[o.Tag] = o
	}
	rewritten := make([]option.Outbound, len(nodeTags))
	for i, tag := range nodeTags {
		o, ok := byTag[tag]
		if !ok {
			return nil, E.New("provider pre-pass dropped outbound: ", tag)
		}
		rewritten[i] = o
	}
	return rewritten, nil
}

func groupUsesProvider(options any, providerTag string) bool {
	switch g := options.(type) {
	case *option.SelectorOutboundOptions:
		return g.UseAllProviders || slices.Contains(g.Providers, providerTag)
	case *option.URLTestOutboundOptions:
		return g.UseAllProviders || slices.Contains(g.Providers, providerTag)
	}
	return false
}

func expandGroupProvider(options any, providerTag string, nodeTags []string) any {
	switch g := options.(type) {
	case *option.SelectorOutboundOptions:
		if g.UseAllProviders || slices.Contains(g.Providers, providerTag) {
			cp := *g
			cp.Outbounds = appendUniqueTags(g.Outbounds, nodeTags)
			return &cp
		}
	case *option.URLTestOutboundOptions:
		if g.UseAllProviders || slices.Contains(g.Providers, providerTag) {
			cp := *g
			cp.Outbounds = appendUniqueTags(g.Outbounds, nodeTags)
			return &cp
		}
	}
	return options
}

func appendUniqueTags(base, extra []string) []string {
	out := slices.Clone(base)
	for _, tag := range extra {
		if !slices.Contains(out, tag) {
			out = append(out, tag)
		}
	}
	return out
}

func anyNodeHasDetour(nodes []option.Outbound) bool {
	for _, n := range nodes {
		if w, ok := n.Options.(option.DialerOptionsWrapper); ok && w.TakeDialerOptions().Detour != "" {
			return true
		}
	}
	return false
}

// checkProviderChainRing rejects a provider placed on both position 0 and a
// higher position of the same chain (upstream delegates same-chain rings to
// outboundManager.Initialize, which only inspects static group.Outbounds).
func checkProviderChainRing(allOutbounds []option.Outbound, rewritten []option.Outbound, providerTag string) error {
	var nodesByDetour map[string]map[string]bool
	var detourOrder []string
	for _, node := range rewritten {
		w, ok := node.Options.(option.DialerOptionsWrapper)
		if !ok {
			continue
		}
		detour := w.TakeDialerOptions().Detour
		if detour == "" {
			continue
		}
		if nodesByDetour == nil {
			nodesByDetour = make(map[string]map[string]bool)
		}
		if nodesByDetour[detour] == nil {
			nodesByDetour[detour] = make(map[string]bool)
			detourOrder = append(detourOrder, detour)
		}
		nodesByDetour[detour][node.Tag] = true
	}
	if len(detourOrder) == 0 {
		return nil
	}
	hops := make(map[string]*option.ChainHopOutboundOptions)
	groups := make(map[string][]string)
	for _, o := range allOutbounds {
		switch opts := o.Options.(type) {
		case *option.ChainHopOutboundOptions:
			hops[o.Tag] = opts
		case *option.SelectorOutboundOptions:
			groups[o.Tag] = opts.Outbounds
		case *option.URLTestOutboundOptions:
			groups[o.Tag] = opts.Outbounds
		}
	}
	for _, detour := range detourOrder {
		hop := hops[detour]
		if hop == nil {
			continue
		}
		targets := nodesByDetour[detour]
		seen := make(map[string]bool)
		var reaches func(string) bool
		reaches = func(tag string) bool {
			if targets[tag] {
				return true
			}
			if seen[tag] {
				return false
			}
			seen[tag] = true
			if h := hops[tag]; h != nil {
				return reaches(h.Outbound) || (h.Below != "" && reaches(h.Below))
			}
			for _, m := range groups[tag] {
				if reaches(m) {
					return true
				}
			}
			return false
		}
		if reaches(detour) {
			return E.New("chain ", hop.Chain, ": provider ", providerTag, " creates a circular dependency via ", detour)
		}
	}
	return nil
}
