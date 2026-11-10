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

		synthCtx := newPrePassContext(ctx)
		synthCtx, err := applyLXOptions(synthCtx, &synth, nopLogger)
		if err != nil {
			return nil, nil, err
		}
		rewritten := synth.Outbounds[offset : offset+len(nodes)]
		if err := checkProviderChainRing(synth.Outbounds, rewritten, providerTag); err != nil {
			return nil, nil, err
		}

		if effective := service.FromContext[*option.LXEffectiveConfig](synthCtx); effective != nil && logger != nil {
			for _, tag := range nodeTags {
				for _, ch := range effective.Changes(tag) {
					if ch.By.Type == option.LXChangeByMTUAlign && ch.Field != "disable_path_mtu_discovery" && ch.By.Reason != "" {
						logger.Info("mtu_align: ", ch.By.Reason)
					}
				}
			}
		}

		override := service.NewRegistry()
		overrideCtx := service.ContextWithRegistry(context.Background(), override)
		hasOverride := false
		if synthResolved := service.PtrFromContext[option.LXResolved](synthCtx); synthResolved != nil {
			if boxResolved != nil && boxResolved.DetourLogged != nil {
				synthResolved.DetourLogged = boxResolved.DetourLogged
			}
			service.ContextWithPtr(overrideCtx, synthResolved)
			hasOverride = true
		}
		if guard := lxsniffguard.FromContext(synthCtx); guard != nil {
			lxsniffguard.ContextWith(overrideCtx, guard)
			hasOverride = true
		}
		if !hasOverride {
			return ctx, rewritten, nil
		}
		return service.ContextWithRegistry(ctx, &overlayRegistry{
			parent:   service.RegistryFromContext(ctx),
			override: override,
		}), rewritten, nil
	}
}

func newPrePassContext(ctx context.Context) context.Context {
	synthCtx := service.ContextWithDefaultRegistry(context.Background())
	if r := service.FromContext[option.OutboundOptionsRegistry](ctx); r != nil {
		service.MustRegister[option.OutboundOptionsRegistry](synthCtx, r)
	}
	if r := service.FromContext[option.EndpointOptionsRegistry](ctx); r != nil {
		service.MustRegister[option.EndpointOptionsRegistry](synthCtx, r)
	}
	if r := service.FromContext[adapter.OutboundRegistry](ctx); r != nil {
		service.MustRegister[adapter.OutboundRegistry](synthCtx, r)
	}
	if r := service.FromContext[adapter.EndpointRegistry](ctx); r != nil {
		service.MustRegister[adapter.EndpointRegistry](synthCtx, r)
	}
	return synthCtx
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
	var hops map[string]*option.ChainHopOutboundOptions
	var groups map[string][]string
	checkedHops := make(map[string]bool)
	for _, node := range rewritten {
		w, ok := node.Options.(option.DialerOptionsWrapper)
		if !ok {
			continue
		}
		detour := w.TakeDialerOptions().Detour
		if detour == "" || checkedHops[detour] {
			continue
		}
		if hops == nil {
			hops = make(map[string]*option.ChainHopOutboundOptions)
			groups = make(map[string][]string)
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
		}
		hop := hops[detour]
		if hop == nil {
			checkedHops[detour] = true
			continue
		}
		checkedHops[detour] = true
		seen := make(map[string]bool)
		var reaches func(string) bool
		reaches = func(tag string) bool {
			if tag == node.Tag {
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
