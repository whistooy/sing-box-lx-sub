package clashapi

// lx: sub — Clash proxy provider handlers and info representation

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/render"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/protocol/group"
	"github.com/sagernet/sing/common/json/badjson"
	"github.com/sagernet/sing/service"
)

func proxyProviderRouterLx(server *Server) http.Handler {
	r := chi.NewRouter()
	r.Get("/", getProvidersLx(server))

	r.Route("/{name}", func(r chi.Router) {
		r.Use(parseProviderName, findProviderByNameLx(server))
		r.Get("/", getProviderLx(server))
		r.Put("/", updateProviderLx)
		r.Get("/healthcheck", healthCheckProviderLx(server))
		r.Get("/{proxyName}/healthcheck", getProviderProxyDelay(server))
	})
	return r
}

func providerManager(server *Server) adapter.ProviderManager {
	if server == nil || server.ctx == nil {
		return nil
	}
	return service.FromContext[adapter.ProviderManager](server.ctx)
}

func getProvidersLx(server *Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		manager := providerManager(server)
		if manager == nil {
			render.JSON(w, r, render.M{
				"providers": render.M{},
			})
			return
		}
		providerMap := make(render.M)
		for _, p := range manager.Providers() {
			providerMap[p.Tag()] = providerInfo(server, p)
		}
		render.JSON(w, r, render.M{"providers": providerMap})
	}
}

func getProviderLx(server *Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		provider := r.Context().Value(CtxKeyProvider).(adapter.Provider)
		render.JSON(w, r, providerInfo(server, provider))
	}
}

func updateProviderLx(w http.ResponseWriter, r *http.Request) {
	provider := r.Context().Value(CtxKeyProvider).(adapter.Provider)
	if err := provider.Update(); err != nil {
		render.Status(r, http.StatusServiceUnavailable)
		render.JSON(w, r, newError(err.Error()))
		return
	}
	render.NoContent(w, r)
}

func healthCheckProviderLx(server *Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		provider := r.Context().Value(CtxKeyProvider).(adapter.Provider)
		query := r.URL.Query()
		url := query.Get("url")
		timeout := 5000
		if t, err := strconv.Atoi(query.Get("timeout")); err == nil && t > 0 {
			timeout = t
		}
		outbounds := provider.Outbounds()
		if len(outbounds) > 0 {
			baseCtx := server.ctx
			if baseCtx == nil {
				baseCtx = r.Context()
			}
			ctx, cancel := context.WithTimeout(baseCtx, time.Millisecond*time.Duration(timeout))
			go func() {
				defer cancel()
				group.URLTestOutbounds(ctx, server.outbound, server.urlTestHistory, server.logger, outbounds, url, 0, true)
			}()
		}
		render.NoContent(w, r)
	}
}

func getProviderProxyDelay(server *Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		proxyName := getEscapeParam(r, "proxyName")
		detour, loaded := server.outbound.Outbound(proxyName)
		if !loaded {
			providerName, _ := r.Context().Value(CtxKeyProviderName).(string)
			if providerName != "" {
				detour, loaded = server.outbound.Outbound(providerName + "/" + proxyName)
			}
		}
		if !loaded {
			render.Status(r, http.StatusNotFound)
			render.JSON(w, r, ErrNotFound)
			return
		}
		getProxyDelay(server)(w, r.WithContext(context.WithValue(r.Context(), CtxKeyProxy, detour)))
	}
}

func findProviderByNameLx(server *Server) func(next http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			name, _ := r.Context().Value(CtxKeyProviderName).(string)
			manager := providerManager(server)
			if manager == nil {
				render.Status(r, http.StatusNotFound)
				render.JSON(w, r, ErrNotFound)
				return
			}
			provider, exist := manager.Get(name)
			if !exist {
				render.Status(r, http.StatusNotFound)
				render.JSON(w, r, ErrNotFound)
				return
			}
			ctx := context.WithValue(r.Context(), CtxKeyProvider, provider)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func providerInfo(server *Server, p adapter.Provider) map[string]any {
	outbounds := p.Outbounds()
	proxies := make([]*badjson.JSONObject, 0, len(outbounds))
	for _, detour := range outbounds {
		proxies = append(proxies, proxyInfo(server, detour))
	}
	info := map[string]any{
		"type":        "Proxy",
		"vehicleType": providerVehicle(p.Type()),
		"name":        p.Tag(),
		"proxies":     proxies,
		"updatedAt":   p.UpdatedAt(),
	}
	if sub, ok := p.(adapter.ProviderSubscriptionInfo); ok {
		info["subscriptionInfo"] = sub.SubscriptionInfo()
	}
	return info
}

func providerVehicle(providerType string) string {
	switch providerType {
	case "remote":
		return "HTTP"
	case "local":
		return "File"
	default:
		return "Compatible"
	}
}
