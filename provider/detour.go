package provider

// lx: sub — intra-provider detour isolation and topological apply ordering

import (
	"slices"

	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
)

type parsedProviderNode struct {
	ob      option.Outbound
	fullTag string
	raw     []byte
	detour  string
}

func clearNodeDetour(node *parsedProviderNode) {
	if w, ok := node.ob.Options.(option.DialerOptionsWrapper); ok {
		dialerOpts := w.TakeDialerOptions()
		if dialerOpts.Detour != "" {
			dialerOpts.Detour = ""
			w.ReplaceDialerOptions(dialerOpts)
		}
	}
	node.detour = ""
}

// normalizeProviderDetours isolates a provider's outbound detours to surviving
// nodes within the same provider: intra-provider references are rewritten to
// "<providerTag>/<tag>", while references to stripped groups, filtered-out
// nodes, self, or external tags are cleared.
func normalizeProviderDetours(candidates []parsedProviderNode) {
	targets := make(map[string]string, len(candidates)*2)
	for i := range candidates {
		targets[candidates[i].fullTag] = candidates[i].fullTag
	}
	for i := range candidates {
		targets[candidates[i].ob.Tag] = candidates[i].fullTag
	}
	for i := range candidates {
		w, ok := candidates[i].ob.Options.(option.DialerOptionsWrapper)
		if !ok {
			continue
		}
		dialerOpts := w.TakeDialerOptions()
		if dialerOpts.Detour == "" {
			continue
		}
		resolved := targets[dialerOpts.Detour]
		if resolved == candidates[i].fullTag {
			resolved = ""
		}
		if resolved != dialerOpts.Detour {
			dialerOpts.Detour = resolved
			w.ReplaceDialerOptions(dialerOpts)
		}
		candidates[i].detour = resolved
	}
}

// orderProviderNodes returns candidate indices ordered with detour dependencies
// before dependents. Any circular detour chain is broken by clearing the
// back-edge detour so dialing cannot recurse infinitely.
func orderProviderNodes(candidates []parsedProviderNode, logger log.ContextLogger) []int {
	byTag := make(map[string]int, len(candidates))
	for i := range candidates {
		byTag[candidates[i].fullTag] = i
	}
	state := make([]uint8, len(candidates))
	ordered := make([]int, 0, len(candidates))
	var visit func(int)
	visit = func(idx int) {
		if state[idx] == 2 {
			return
		}
		state[idx] = 1
		if dep := candidates[idx].detour; dep != "" {
			if depIdx, ok := byTag[dep]; ok {
				if state[depIdx] == 1 {
					if logger != nil {
						logger.Warn("clear circular detour on provider node ", candidates[idx].ob.Tag, " -> ", dep)
					}
					clearNodeDetour(&candidates[idx])
				} else if state[depIdx] == 0 {
					visit(depIdx)
				}
			}
		}
		state[idx] = 2
		ordered = append(ordered, idx)
	}
	for i := range candidates {
		if state[i] == 0 {
			visit(i)
		}
	}
	return ordered
}

func appliedOptionsKey(raw []byte, resolvedDetour string) []byte {
	return slices.Concat(raw, []byte{0}, []byte(resolvedDetour))
}
