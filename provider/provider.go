// Package provider implements built-in config providers (remote/local). It
// reuses the core outbound manager to materialize provider nodes as regular
// outbounds, then exposes them to groups and the Clash API.
//
// lx: sub — built-in config providers implementation
package provider

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	singjson "github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/filemanager"
)

var _ adapter.ProviderManager = (*providerManager)(nil)

type providerManager struct {
	access         sync.Mutex
	providers      []adapter.Provider
	providerByTag  map[string]adapter.Provider
	callbackAccess sync.Mutex
	nextCallbackID uint64
	callbacks      map[uint64]adapter.ProviderUpdateCallback
}

func newProviderManager() *providerManager {
	return &providerManager{
		providerByTag: make(map[string]adapter.Provider),
		callbacks:     make(map[uint64]adapter.ProviderUpdateCallback),
	}
}

func (m *providerManager) Providers() []adapter.Provider {
	m.access.Lock()
	defer m.access.Unlock()
	return slices.Clone(m.providers)
}

func (m *providerManager) Get(tag string) (adapter.Provider, bool) {
	m.access.Lock()
	defer m.access.Unlock()
	p, loaded := m.providerByTag[tag]
	return p, loaded
}

func (m *providerManager) RegisterCallback(cb adapter.ProviderUpdateCallback) func() {
	m.callbackAccess.Lock()
	m.nextCallbackID++
	id := m.nextCallbackID
	m.callbacks[id] = cb
	m.callbackAccess.Unlock()
	return func() {
		m.callbackAccess.Lock()
		delete(m.callbacks, id)
		m.callbackAccess.Unlock()
	}
}

func (m *providerManager) NotifyUpdated(providerTag string) {
	m.callbackAccess.Lock()
	cbs := make([]adapter.ProviderUpdateCallback, 0, len(m.callbacks))
	for _, cb := range m.callbacks {
		cbs = append(cbs, cb)
	}
	m.callbackAccess.Unlock()
	for _, cb := range cbs {
		cb(providerTag)
	}
}

func (m *providerManager) add(p adapter.Provider) error {
	m.access.Lock()
	defer m.access.Unlock()
	tag := p.Tag()
	if _, loaded := m.providerByTag[tag]; loaded {
		return E.New("provider already exists: ", tag)
	}
	m.providers = append(m.providers, p)
	m.providerByTag[tag] = p
	return nil
}

// NodePrePass transforms a provider's candidate outbounds through the core's
// config pre-pass (chain detour rewrite, path-MTU alignment, detour-strip
// classification, etc.) and returns the outbound build context and rewritten
// outbounds in the same order.
type NodePrePass func(ctx context.Context, providerTag string, nodes []option.Outbound) (context.Context, []option.Outbound, error)

// Install builds the provider manager, registers it in the context (so groups
// and the Clash API can resolve providers), and creates the configured
// providers. It is called by box.New after the outbound manager exists so
// provider nodes can be materialized as outbounds before the config
// outbounds/groups are built.
func Install(ctx context.Context, router adapter.Router, logFactory log.Factory, providers []option.Provider, prePass NodePrePass) (err error) {
	if len(providers) == 0 {
		return nil
	}
	om := service.FromContext[adapter.OutboundManager](ctx)
	if om == nil {
		return E.New("missing outbound manager in context")
	}
	providerCtx, cancelProviders := context.WithCancel(ctx)
	var tickerWG sync.WaitGroup
	defer func() {
		if err != nil {
			cancelProviders()
			tickerWG.Wait()
		}
	}()
	if pom, ok := om.(adapter.ProviderOutboundManager); ok {
		pom.RegisterProviderCleanup(func() error {
			cancelProviders()
			tickerWG.Wait()
			return nil
		})
	}
	manager := newProviderManager()
	service.MustRegister[adapter.ProviderManager](ctx, manager)
	if _, loaded := om.Outbound(adapter.ProviderFallbackTag); !loaded {
		if err := om.Create(ctx, router, logFactory.NewLogger("provider"), adapter.ProviderFallbackTag, C.TypeDirect, &option.DirectOutboundOptions{}); err != nil {
			return E.Cause(err, "install provider fallback outbound")
		}
	}
	for _, providerOptions := range providers {
		if providerOptions.Tag == "" {
			return E.New("provider missing tag")
		}
		if _, loaded := manager.Get(providerOptions.Tag); loaded {
			return E.New("initialize provider[", providerOptions.Tag, "] ", providerOptions.Type, ": provider already exists")
		}
		p, err := createProvider(providerCtx, router, logFactory, providerOptions, prePass, &tickerWG)
		if err != nil {
			return E.Cause(err, "initialize provider[", providerOptions.Tag, "] ", providerOptions.Type)
		}
		if err := manager.add(p); err != nil {
			return E.Cause(err, "initialize provider[", providerOptions.Tag, "] ", providerOptions.Type)
		}
	}
	return nil
}

func optionsValue[T any](raw any) (T, error) {
	var zero T
	if raw == nil {
		return zero, nil
	}
	if v, ok := raw.(*T); ok {
		if v == nil {
			return zero, nil
		}
		return *v, nil
	}
	if v, ok := raw.(T); ok {
		return v, nil
	}
	return zero, E.New("invalid provider options type")
}

func createProvider(ctx context.Context, router adapter.Router, logFactory log.Factory, spec option.Provider, prePass NodePrePass, tickerWG *sync.WaitGroup) (adapter.Provider, error) {
	switch spec.Type {
	case "remote":
		options, err := optionsValue[option.ProviderRemoteOptions](spec.Options)
		if err != nil {
			return nil, err
		}
		p := newProvider(ctx, router, logFactory, spec.Tag, "remote", options.URL, false, options.Path)
		p.prePass = prePass
		p.ua = options.UserAgent
		p.interval = time.Duration(options.UpdateInterval)
		if err := p.setFilters(options.Include, options.Exclude); err != nil {
			return nil, err
		}
		if options.HTTPClient != nil {
			p.httpOptions = *options.HTTPClient
		}
		if options.Detour != "" && p.httpOptions.Detour == "" {
			p.httpOptions.Detour = options.Detour
		}
		if err := p.load(false); err != nil {
			p.logger.Warn("initial provider load failed (will retry on refresh): ", err)
		}
		p.startTicker(tickerWG)
		return p, nil
	case "local":
		options, err := optionsValue[option.ProviderLocalOptions](spec.Options)
		if err != nil {
			return nil, err
		}
		p := newProvider(ctx, router, logFactory, spec.Tag, "local", options.Path, true, "")
		p.prePass = prePass
		if err := p.setFilters(options.Include, options.Exclude); err != nil {
			return nil, err
		}
		if err := p.load(false); err != nil {
			p.logger.Warn("initial provider read failed: ", err)
		}
		return p, nil
	default:
		return nil, E.New("provider type not found: '" + spec.Type + "'")
	}
}

type builtinProvider struct {
	ctx            context.Context
	router         adapter.Router
	logger         log.ContextLogger
	outbound       adapter.OutboundManager
	tag            string
	ptype          string
	source         string
	isFile         bool
	cachePath      string
	ua             string
	interval       time.Duration
	include        *regexp.Regexp
	exclude        *regexp.Regexp
	httpOptions    option.HTTPClientOptions
	httpClient     *http.Client
	prePass        NodePrePass
	loadLock       sync.Mutex
	access         sync.RWMutex
	outbounds      []adapter.Outbound
	appliedOptions map[string][]byte
	updatedAt      time.Time
	subInfo        adapter.SubscriptionInfo
}

func defaultCachePath(ctx context.Context, tag string) string {
	fileName := "sing-box-provider-" + sanitizeTag(tag) + ".cache"
	if tmpDir := os.Getenv("TMPDIR"); tmpDir != "" {
		return filepath.Join(tmpDir, fileName)
	}
	return filemanager.BasePath(ctx, fileName)
}

func newProvider(ctx context.Context, router adapter.Router, logFactory log.Factory, tag, ptype, source string, isFile bool, cachePath string) *builtinProvider {
	if isFile {
		source = filemanager.BasePath(ctx, source)
	} else if cachePath != "" {
		cachePath = filemanager.BasePath(ctx, cachePath)
	} else {
		cachePath = defaultCachePath(ctx, tag)
	}
	return &builtinProvider{
		ctx:            ctx,
		router:         router,
		logger:         logFactory.NewLogger("provider/" + tag),
		outbound:       service.FromContext[adapter.OutboundManager](ctx),
		tag:            tag,
		ptype:          ptype,
		source:         source,
		isFile:         isFile,
		cachePath:      cachePath,
		appliedOptions: make(map[string][]byte),
	}
}

func (p *builtinProvider) setFilters(include, exclude string) error {
	var err error
	if include != "" {
		p.include, err = regexp.Compile(include)
		if err != nil {
			return E.Cause(err, "invalid include regex")
		}
	}
	if exclude != "" {
		p.exclude, err = regexp.Compile(exclude)
		if err != nil {
			return E.Cause(err, "invalid exclude regex")
		}
	}
	return nil
}

func (p *builtinProvider) Type() string { return p.ptype }
func (p *builtinProvider) Tag() string  { return p.tag }

func (p *builtinProvider) Outbounds() []adapter.Outbound {
	p.access.RLock()
	defer p.access.RUnlock()
	return slices.Clone(p.outbounds)
}

func (p *builtinProvider) UpdatedAt() time.Time {
	p.access.RLock()
	defer p.access.RUnlock()
	return p.updatedAt
}

func (p *builtinProvider) SubscriptionInfo() adapter.SubscriptionInfo {
	p.access.RLock()
	defer p.access.RUnlock()
	return p.subInfo
}

func (p *builtinProvider) Update() error { return p.load(true) }

// startTicker re-fetches the provider on its configured interval until the
// owning instance context is cancelled (reload/shutdown).
func (p *builtinProvider) startTicker(wg *sync.WaitGroup) {
	if p.interval <= 0 {
		return
	}
	if wg != nil {
		wg.Add(1)
	}
	go func() {
		if wg != nil {
			defer wg.Done()
		}
		ticker := time.NewTicker(p.interval)
		defer ticker.Stop()
		for {
			select {
			case <-p.ctx.Done():
				return
			case <-ticker.C:
				if err := p.load(true); err != nil {
					if p.ctx.Err() != nil {
						return
					}
					p.logger.Warn("provider refresh failed: ", err)
				}
			}
		}
	}()
}

func (p *builtinProvider) read(forceRemote bool) (body []byte, userInfo string, fromCache bool, err error) {
	if p.isFile {
		body, err = os.ReadFile(p.source)
		return body, "", false, err
	}
	// Fast path on startup: if cache already exists, load it immediately
	// to avoid blocking core startup with network HTTP roundtrips.
	if !forceRemote && p.cachePath != "" {
		if cached, cerr := os.ReadFile(p.cachePath); cerr == nil && len(cached) > 0 {
			return cached, "", true, nil
		}
	}
	body, userInfo, err = p.fetchRemote()
	if err != nil {
		return nil, "", false, err
	}
	return body, userInfo, false, nil
}

func (p *builtinProvider) writeCache(body []byte, userInfo string) {
	if p.isFile || p.cachePath == "" {
		return
	}
	cacheData := body
	if userInfo != "" && !bytes.HasPrefix(bytes.TrimSpace(body), []byte("#")) {
		cacheData = append([]byte("# "+userInfo+"\n"), body...)
	}
	dir := filepath.Dir(p.cachePath)
	if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
		p.logger.Warn("create provider cache dir: ", mkErr)
		return
	}
	tmpPath := p.cachePath + ".tmp"
	if werr := os.WriteFile(tmpPath, cacheData, 0o600); werr != nil {
		p.logger.Warn("write provider cache: ", werr)
		return
	}
	if rerr := os.Rename(tmpPath, p.cachePath); rerr != nil {
		_ = os.Remove(tmpPath)
		p.logger.Warn("rename provider cache: ", rerr)
	}
}

func (p *builtinProvider) fetchRemote() ([]byte, string, error) {
	req, err := http.NewRequestWithContext(p.ctx, http.MethodGet, p.source, nil)
	if err != nil {
		return nil, "", err
	}
	userAgent := p.ua
	if userAgent == "" {
		userAgent = "sing-box/" + C.Version
	}
	req.Header.Set("User-Agent", userAgent)

	client := p.httpClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
		httpClientManager := service.FromContext[adapter.HTTPClientManager](p.ctx)
		if httpClientManager != nil {
			transport, err := httpClientManager.ResolveTransport(p.ctx, p.logger, p.httpOptions)
			if err != nil {
				return nil, "", E.Cause(err, "resolve transport")
			}
			client.Transport = transport
		}
		p.httpClient = client
	}
	defer client.CloseIdleConnections()

	resp, err := client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, "", E.New("provider fetch status ", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, "", err
	}
	return body, resp.Header.Get("Subscription-Userinfo"), nil
}

func (p *builtinProvider) load(forceRemote bool) error {
	p.loadLock.Lock()
	defer p.loadLock.Unlock()

	if err := p.ctx.Err(); err != nil {
		return err
	}
	content, userInfoHeader, fromCache, err := p.read(forceRemote)
	if err != nil {
		return err
	}
	if err := p.ctx.Err(); err != nil {
		return err
	}
	nodes, err := parseNodes(content)
	if err != nil {
		return E.Cause(err, "provider ", p.tag)
	}
	if !fromCache {
		p.writeCache(content, userInfoHeader)
	}
	subInfo, hasSubInfo := parseUserInfo(content, userInfoHeader)

	p.access.RLock()
	oldTags := make([]string, 0, len(p.outbounds))
	for _, o := range p.outbounds {
		oldTags = append(oldTags, o.Tag())
	}
	p.access.RUnlock()

	candidates := make([]parsedProviderNode, 0, len(nodes))
	indexByFullTag := make(map[string]int, len(nodes))
	for _, node := range nodes {
		if p.include != nil && !p.include.MatchString(node.Tag) {
			continue
		}
		if p.exclude != nil && p.exclude.MatchString(node.Tag) {
			continue
		}
		var ob option.Outbound
		if err := singjson.UnmarshalContext(p.ctx, node.Raw, &ob); err != nil {
			p.logger.Warn("skip provider node (unmarshal): ", err)
			continue
		}
		if ob.Tag == "" || ob.Type == "" {
			continue
		}
		fullTag := p.tag + "/" + ob.Tag
		parsed := parsedProviderNode{
			ob:      ob,
			fullTag: fullTag,
			raw:     node.Raw,
		}
		if idx, dup := indexByFullTag[fullTag]; dup {
			candidates[idx] = parsed
		} else {
			indexByFullTag[fullTag] = len(candidates)
			candidates = append(candidates, parsed)
		}
	}

	normalizeProviderDetours(candidates)

	nodeCtx := p.ctx
	if p.prePass != nil && len(candidates) > 0 {
		rawOutbounds := make([]option.Outbound, len(candidates))
		for i, c := range candidates {
			rawOutbounds[i] = option.Outbound{
				Type:    c.ob.Type,
				Tag:     c.fullTag,
				Options: c.ob.Options,
			}
		}
		var rewritten []option.Outbound
		nodeCtx, rewritten, err = p.prePass(p.ctx, p.tag, rawOutbounds)
		if err != nil {
			return E.Cause(err, "provider ", p.tag)
		}
		for i := range candidates {
			candidates[i].ob.Options = rewritten[i].Options
			if w, ok := candidates[i].ob.Options.(option.DialerOptionsWrapper); ok {
				candidates[i].detour = w.TakeDialerOptions().Detour
			} else {
				candidates[i].detour = ""
			}
		}
	}

	ordered := orderProviderNodes(candidates, p.logger)

	pom, hasPOM := p.outbound.(adapter.ProviderOutboundManager)
	newByTag := make(map[string]adapter.Outbound, len(candidates))
	replacedTags := make(map[string]bool)
	for _, idx := range ordered {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		node := &candidates[idx]
		if node.detour != "" {
			if _, isIntra := indexByFullTag[node.detour]; isIntra {
				if _, ok := newByTag[node.detour]; !ok {
					p.logger.Warn("clear unavailable detour on provider node ", node.ob.Tag, " -> ", node.detour)
					clearNodeDetour(node)
				}
			}
		}
		appliedKey := appliedOptionsKey(node.raw, node.detour)
		prevRaw, hadPrev := p.appliedOptions[node.fullTag]
		if hadPrev && bytes.Equal(prevRaw, appliedKey) && !replacedTags[node.detour] {
			if o, loaded := p.outbound.Outbound(node.fullTag); loaded {
				newByTag[node.fullTag] = o
				continue
			}
		}

		createCtx := adapter.WithContext(nodeCtx, &adapter.InboundContext{
			Outbound: node.fullTag,
		})
		var createErr error
		if hasPOM {
			createErr = pom.Replace(createCtx, p.router, p.logger, node.fullTag, node.ob.Type, node.ob.Options)
		} else {
			createErr = p.outbound.Create(createCtx, p.router, p.logger, node.fullTag, node.ob.Type, node.ob.Options)
		}
		if createErr != nil {
			p.logger.Warn("skip provider node ", node.ob.Tag, ": ", createErr)
			delete(p.appliedOptions, node.fullTag)
			// Retain existing working node if replacement failed
			if hadPrev {
				if o, loaded := p.outbound.Outbound(node.fullTag); loaded {
					newByTag[node.fullTag] = o
				}
			}
			continue
		}
		if o, ok := p.outbound.Outbound(node.fullTag); ok {
			newByTag[node.fullTag] = o
			p.appliedOptions[node.fullTag] = appliedKey
			replacedTags[node.fullTag] = true
		}
	}

	if err := p.ctx.Err(); err != nil {
		return err
	}

	newOutbounds := make([]adapter.Outbound, 0, len(candidates))
	for _, node := range candidates {
		if o, ok := newByTag[node.fullTag]; ok {
			newOutbounds = append(newOutbounds, o)
		}
	}

	// Remove vanished nodes from OutboundManager
	if hasPOM {
		for _, oldTag := range oldTags {
			if _, stillPresent := newByTag[oldTag]; !stillPresent {
				_ = pom.Remove(oldTag)
				delete(p.appliedOptions, oldTag)
			}
		}
	}

	updatedAt := time.Now()
	if p.isFile {
		if fi, err := os.Stat(p.source); err == nil {
			updatedAt = fi.ModTime()
		}
	} else if fromCache {
		if fi, err := os.Stat(p.cachePath); err == nil {
			updatedAt = fi.ModTime()
		}
	}

	if err := p.ctx.Err(); err != nil {
		return err
	}

	p.access.Lock()
	p.outbounds = newOutbounds
	p.updatedAt = updatedAt
	if hasSubInfo {
		p.subInfo = subInfo
	}
	p.access.Unlock()

	manager := service.FromContext[adapter.ProviderManager](p.ctx)
	if manager != nil {
		manager.NotifyUpdated(p.tag)
	}
	return nil
}
