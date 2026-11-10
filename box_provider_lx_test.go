package box

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/certificate"
	"github.com/sagernet/sing-box/adapter/endpoint"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/adapter/outbound"
	boxservice "github.com/sagernet/sing-box/adapter/service"
	"github.com/sagernet/sing-box/dns"
	"github.com/sagernet/sing-box/dns/transport/local"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/protocol/chain"
	"github.com/sagernet/sing-box/protocol/direct"
	"github.com/sagernet/sing-box/protocol/group"
	"github.com/sagernet/sing-box/protocol/hysteria2"
	"github.com/sagernet/sing-box/protocol/masque"
	"github.com/sagernet/sing-box/protocol/socks"
	"github.com/sagernet/sing-box/protocol/tuic"
	"github.com/sagernet/sing-box/protocol/vless"
	"github.com/sagernet/sing/common/json"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"
	"github.com/stretchr/testify/require"
)

func newProviderChainTestContext() context.Context {
	inboundRegistry := inbound.NewRegistry()
	outboundRegistry := outbound.NewRegistry()
	direct.RegisterOutbound(outboundRegistry)
	socks.RegisterOutbound(outboundRegistry)
	group.RegisterSelector(outboundRegistry)
	group.RegisterURLTest(outboundRegistry)
	chain.RegisterOutbound(outboundRegistry)
	masque.RegisterOutbound(outboundRegistry)
	hysteria2.RegisterOutbound(outboundRegistry)
	tuic.RegisterOutbound(outboundRegistry)
	vless.RegisterOutbound(outboundRegistry)
	endpointRegistry := endpoint.NewRegistry()
	dnsRegistry := dns.NewTransportRegistry()
	local.RegisterTransport(dnsRegistry)
	serviceRegistry := boxservice.NewRegistry()
	certRegistry := certificate.NewRegistry()
	return Context(context.Background(), inboundRegistry, outboundRegistry, endpointRegistry, dnsRegistry, serviceRegistry, certRegistry)
}

func applyTestLXOptions(t *testing.T, cfgJSON string) (context.Context, option.Options, error) {
	t.Helper()
	ctx := newProviderChainTestContext()
	var opts option.Options
	require.NoError(t, json.UnmarshalContext(ctx, []byte(cfgJSON), &opts))
	rawOpts := opts
	ctx, err := applyLXOptions(ctx, &opts, log.NewNOPFactory().Logger())
	return ctx, rawOpts, err
}

func TestProviderChainNestedSelectorAndMTUAlign(t *testing.T) {
	cfgJSON := `{
		"outbounds": [
			{"type": "masque", "tag": "entry-masque", "server": "198.51.100.1", "server_port": 443, "private_key": "AA==", "public_key": "AA==", "ip": "172.16.0.2", "mtu": 1280},
			{"type": "selector", "tag": "entry-group", "outbounds": ["entry-masque"]},
			{"type": "selector", "tag": "sub-group", "providers": ["sub"], "outbounds": []},
			{"type": "selector", "tag": "exit-group", "outbounds": ["sub-group"]},
			{"type": "chain", "tag": "Chain", "outbounds": ["entry-group", "exit-group"]},
			{"type": "direct", "tag": "direct"}
		]
	}`
	ctx, rawOpts, err := applyTestLXOptions(t, cfgJSON)
	require.NoError(t, err)

	// Attach a parent service after applyLXOptions to verify overlayRegistry
	// transparently reads later-registered box services without mutating parent.
	type lateService struct{ marker string }
	service.MustRegisterPtr(ctx, &lateService{marker: "ok"})

	prePass := newProviderPrePass(ctx, rawOpts, log.NewNOPFactory().Logger())

	var hy2Ob, tuicOb, vlessOb option.Outbound
	require.NoError(t, json.UnmarshalContext(ctx, []byte(`{"type":"hysteria2","tag":"sub/exit-hy2","server":"203.0.113.10","server_port":443,"password":"secret","tls":{"enabled":true,"server_name":"example.com"}}`), &hy2Ob))
	require.NoError(t, json.UnmarshalContext(ctx, []byte(`{"type":"tuic","tag":"sub/exit-tuic","server":"203.0.113.10","server_port":443,"uuid":"00000000-0000-0000-0000-000000000000","password":"secret","tls":{"enabled":true,"server_name":"example.com"}}`), &tuicOb))
	require.NoError(t, json.UnmarshalContext(ctx, []byte(`{"type":"vless","tag":"sub/exit-vless","server":"203.0.113.10","server_port":443,"uuid":"00000000-0000-0000-0000-000000000000","tls":{"enabled":true,"server_name":"example.com","record_fragment":false}}`), &vlessOb))

	nodeCtx, rewritten, err := prePass(ctx, "sub", []option.Outbound{hy2Ob, tuicOb, vlessOb})
	require.NoError(t, err)
	require.Len(t, rewritten, 3)

	// 1. All provider exit nodes receive detour: "Chain#0".
	hy2Opts := rewritten[0].Options.(*option.Hysteria2OutboundOptions)
	tuicOpts := rewritten[1].Options.(*option.TUICOutboundOptions)
	vlessOpts := rewritten[2].Options.(*option.VLESSOutboundOptions)
	require.Equal(t, "Chain#0", hy2Opts.Detour)
	require.Equal(t, "Chain#0", tuicOpts.Detour)
	require.Equal(t, "Chain#0", vlessOpts.Detour)

	// 2. lx.detour.mtu_align clamps QUIC initial_packet_size over MASQUE (hy2 uses Chrome parrot profile 1250, tuic 1280 - 28 = 1252) and disables PMTUD.
	require.Equal(t, 1250, hy2Opts.InitialPacketSize)
	require.True(t, hy2Opts.DisablePathMTUDiscovery)
	require.Equal(t, 1252, tuicOpts.InitialPacketSize)
	require.True(t, tuicOpts.DisablePathMTUDiscovery)

	// 3. nodeCtx carries isolated LXResolved with DetourNodes + DetourRecordFragmentSet,
	// without mutating boxCtx's LXResolved, while still reading parent services.
	nodeResolved := service.PtrFromContext[option.LXResolved](nodeCtx)
	require.NotNil(t, nodeResolved)
	require.True(t, nodeResolved.DetourNodes["sub/exit-hy2"])
	require.True(t, nodeResolved.DetourNodes["sub/exit-tuic"])
	require.True(t, nodeResolved.DetourNodes["sub/exit-vless"])
	require.True(t, nodeResolved.DetourRecordFragmentSet["sub/exit-vless"])
	require.False(t, nodeResolved.DetourRecordFragmentSet["sub/exit-hy2"])

	boxResolved := service.PtrFromContext[option.LXResolved](ctx)
	require.False(t, boxResolved.DetourNodes["sub/exit-hy2"], "box LXResolved must not be mutated")
	require.Same(t, boxResolved.DetourLogged, nodeResolved.DetourLogged)
	require.Equal(t, "ok", service.PtrFromContext[lateService](nodeCtx).marker)

	// 4. Static rawOptions group must remain unmutated.
	require.Empty(t, rawOpts.Outbounds[2].Options.(*option.SelectorOutboundOptions).Outbounds)
}

func TestProviderChainUseAllProvidersAndRewrite(t *testing.T) {
	cfgJSON := `{
		"outbounds": [
			{"type": "masque", "tag": "entry-masque", "server": "198.51.100.1", "server_port": 443, "private_key": "AA==", "public_key": "AA==", "ip": "172.16.0.2", "mtu": 1280},
			{"type": "urltest", "tag": "ExitAll", "use_all_providers": true, "outbounds": []},
			{"type": "chain", "tag": "Chain", "outbounds": ["entry-masque", "ExitAll"], "rewrite": {"hysteria2": {"up_mbps": 42}}},
			{"type": "direct", "tag": "direct"}
		]
	}`
	ctx, rawOpts, err := applyTestLXOptions(t, cfgJSON)
	require.NoError(t, err)

	prePass := newProviderPrePass(ctx, rawOpts, log.NewNOPFactory().Logger())

	var hy2Ob option.Outbound
	require.NoError(t, json.UnmarshalContext(ctx, []byte(`{"type":"hysteria2","tag":"sub/hy2","server":"203.0.113.20","server_port":443,"password":"p","tls":{"enabled":true,"server_name":"example.com"}}`), &hy2Ob))

	_, rewritten, err := prePass(ctx, "sub", []option.Outbound{hy2Ob})
	require.NoError(t, err)
	hy2Opts := rewritten[0].Options.(*option.Hysteria2OutboundOptions)
	require.Equal(t, "Chain#0", hy2Opts.Detour)
	require.Equal(t, 42, hy2Opts.UpMbps)
	require.Equal(t, 1250, hy2Opts.InitialPacketSize)
	require.True(t, hy2Opts.DisablePathMTUDiscovery)
}

func TestProviderChainConflictsAndRing(t *testing.T) {
	t.Run("two chains conflict (K1)", func(t *testing.T) {
		cfgJSON := `{
			"outbounds": [
				{"type": "direct", "tag": "entry1"},
				{"type": "direct", "tag": "entry2"},
				{"type": "selector", "tag": "shared-exit", "providers": ["sub"], "outbounds": []},
				{"type": "chain", "tag": "ChainA", "outbounds": ["entry1", "shared-exit"]},
				{"type": "chain", "tag": "ChainB", "outbounds": ["entry2", "shared-exit"]}
			]
		}`
		_, _, err := applyTestLXOptions(t, cfgJSON)
		require.Error(t, err, "static shared-exit in two chains already caught by K1")

		// Separate groups referencing the same provider in two chains: caught when provider loads.
		cfgJSON2 := `{
			"outbounds": [
				{"type": "direct", "tag": "entry1"},
				{"type": "direct", "tag": "entry2"},
				{"type": "selector", "tag": "exitA", "providers": ["sub"], "outbounds": []},
				{"type": "selector", "tag": "exitB", "providers": ["sub"], "outbounds": []},
				{"type": "chain", "tag": "ChainA", "outbounds": ["entry1", "exitA"]},
				{"type": "chain", "tag": "ChainB", "outbounds": ["entry2", "exitB"]}
			]
		}`
		ctx, rawOpts, err := applyTestLXOptions(t, cfgJSON2)
		require.NoError(t, err)

		prePass := newProviderPrePass(ctx, rawOpts, log.NewNOPFactory().Logger())
		var node option.Outbound
		require.NoError(t, json.UnmarshalContext(ctx, []byte(`{"type":"socks","tag":"sub/n1","server":"127.0.0.1","server_port":1080}`), &node))
		_, _, err = prePass(ctx, "sub", []option.Outbound{node})
		require.Error(t, err)
		require.Contains(t, err.Error(), "one node or group has one path")
	})

	t.Run("same-chain entry and exit ring", func(t *testing.T) {
		cfgJSON := `{
			"outbounds": [
				{"type": "selector", "tag": "entry", "providers": ["sub"], "outbounds": []},
				{"type": "selector", "tag": "exit", "providers": ["sub"], "outbounds": []},
				{"type": "chain", "tag": "Chain", "outbounds": ["entry", "exit"]}
			]
		}`
		ctx, rawOpts, err := applyTestLXOptions(t, cfgJSON)
		require.NoError(t, err)

		prePass := newProviderPrePass(ctx, rawOpts, log.NewNOPFactory().Logger())
		var node option.Outbound
		require.NoError(t, json.UnmarshalContext(ctx, []byte(`{"type":"socks","tag":"sub/n1","server":"127.0.0.1","server_port":1080}`), &node))
		_, _, err = prePass(ctx, "sub", []option.Outbound{node})
		require.Error(t, err)
		require.Contains(t, err.Error(), "circular dependency")
	})

	t.Run("same-chain ring via explicit second provider tag", func(t *testing.T) {
		// Entry references sub/n2 explicitly while exit uses providers:["sub"].
		// Both sub/n1 and sub/n2 receive detour "Chain#0"; checking n1 first must not
		// cache Chain#0 as clean and skip n2's circular dependency.
		allOutbounds := []option.Outbound{
			{Type: "selector", Tag: "entry", Options: &option.SelectorOutboundOptions{Outbounds: []string{"sub/n2"}}},
			{Type: "selector", Tag: "exit", Options: &option.SelectorOutboundOptions{Outbounds: []string{"sub/n1", "sub/n2"}}},
			{Type: "chain-hop", Tag: "Chain#0", Options: &option.ChainHopOutboundOptions{Chain: "Chain", Position: 0, Outbound: "entry"}},
			{Type: "socks", Tag: "sub/n1", Options: &option.SOCKSOutboundOptions{DialerOptions: option.DialerOptions{Detour: "Chain#0"}}},
			{Type: "socks", Tag: "sub/n2", Options: &option.SOCKSOutboundOptions{DialerOptions: option.DialerOptions{Detour: "Chain#0"}}},
		}
		err := checkProviderChainRing(allOutbounds, allOutbounds[3:], "sub")
		require.Error(t, err)
		require.Contains(t, err.Error(), "circular dependency")
	})

	t.Run("no false positive when entry uses non-detoured provider node", func(t *testing.T) {
		allOutbounds := []option.Outbound{
			{Type: "selector", Tag: "entry", Options: &option.SelectorOutboundOptions{Outbounds: []string{"sub/n1"}}},
			{Type: "chain-hop", Tag: "Chain#0", Options: &option.ChainHopOutboundOptions{Chain: "Chain", Position: 0, Outbound: "entry"}},
			{Type: "socks", Tag: "sub/n1", Options: &option.SOCKSOutboundOptions{}},
			{Type: "socks", Tag: "sub/n2", Options: &option.SOCKSOutboundOptions{DialerOptions: option.DialerOptions{Detour: "Chain#0"}}},
		}
		err := checkProviderChainRing(allOutbounds, allOutbounds[2:], "sub")
		require.NoError(t, err)
	})
}

type captureInfoLogger struct {
	log.Logger
	infos []string
}

func (l *captureInfoLogger) Info(args ...any) {
	l.infos = append(l.infos, fmt.Sprint(args...))
}

func TestProviderPrePassMTUAlignLogsOncePerNode(t *testing.T) {
	cfgJSON := `{
		"outbounds": [
			{"type": "masque", "tag": "entry-masque", "server": "198.51.100.1", "server_port": 443, "private_key": "AA==", "public_key": "AA==", "ip": "172.16.0.2", "mtu": 1270},
			{"type": "selector", "tag": "exit-group", "providers": ["sub"], "outbounds": []},
			{"type": "chain", "tag": "Chain", "outbounds": ["entry-masque", "exit-group"]},
			{"type": "direct", "tag": "direct"}
		]
	}`
	ctx, rawOpts, err := applyTestLXOptions(t, cfgJSON)
	require.NoError(t, err)

	capLogger := &captureInfoLogger{Logger: log.NewNOPFactory().Logger()}
	prePass := newProviderPrePass(ctx, rawOpts, capLogger)

	// MTU 1270 over MASQUE (limit 1242 < Chrome parrot 1250) sets initial_packet_size=1242,
	// disable_path_mtu_discovery=true, AND disable_chrome_parrot=true on hysteria2.
	var hy2Ob option.Outbound
	require.NoError(t, json.UnmarshalContext(ctx, []byte(`{"type":"hysteria2","tag":"sub/hy2","server":"203.0.113.10","server_port":443,"password":"p","tls":{"enabled":true,"server_name":"example.com"}}`), &hy2Ob))

	_, rewritten, err := prePass(ctx, "sub", []option.Outbound{hy2Ob})
	require.NoError(t, err)
	hy2Opts := rewritten[0].Options.(*option.Hysteria2OutboundOptions)
	require.Equal(t, 1242, hy2Opts.InitialPacketSize)
	require.True(t, hy2Opts.DisablePathMTUDiscovery)
	require.True(t, hy2Opts.DisableChromeParrot)
	require.Len(t, capLogger.infos, 1, "mtu_align must log once per node even with multiple changed fields")
}

func TestExtractRewrittenNodesFallbackOnReorder(t *testing.T) {
	all := []option.Outbound{
		{Tag: "extra-prepended"},
		{Tag: "sub/n2"},
		{Tag: "sub/n1"},
	}
	rewritten, err := extractRewrittenNodes(all, 1, []string{"sub/n1", "sub/n2"})
	require.NoError(t, err)
	require.Len(t, rewritten, 2)
	require.Equal(t, "sub/n1", rewritten[0].Tag)
	require.Equal(t, "sub/n2", rewritten[1].Tag)
}

func startTestEchoServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 64)
				n, err := c.Read(buf)
				if err != nil {
					return
				}
				_, _ = c.Write(append([]byte("pong:"), buf[:n]...))
			}(conn)
		}
	}()
	return ln.Addr().String()
}

func startTestSOCKS5Proxy(t *testing.T) (addr string, hits *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	hits = &atomic.Int32{}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go handleTestSOCKS5(conn, hits)
		}
	}()
	return ln.Addr().String(), hits
}

func handleTestSOCKS5(c net.Conn, hits *atomic.Int32) {
	defer c.Close()
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(c, hdr); err != nil || hdr[0] != 5 {
		return
	}
	methods := make([]byte, hdr[1])
	if _, err := io.ReadFull(c, methods); err != nil {
		return
	}
	if _, err := c.Write([]byte{5, 0}); err != nil {
		return
	}
	req := make([]byte, 4)
	if _, err := io.ReadFull(c, req); err != nil || req[0] != 5 || req[1] != 1 {
		return
	}
	var host string
	switch req[3] {
	case 1:
		ip := make([]byte, 4)
		if _, err := io.ReadFull(c, ip); err != nil {
			return
		}
		host = net.IP(ip).String()
	case 3:
		lb := make([]byte, 1)
		if _, err := io.ReadFull(c, lb); err != nil {
			return
		}
		dom := make([]byte, lb[0])
		if _, err := io.ReadFull(c, dom); err != nil {
			return
		}
		host = string(dom)
	case 4:
		ip := make([]byte, 16)
		if _, err := io.ReadFull(c, ip); err != nil {
			return
		}
		host = net.IP(ip).String()
	default:
		return
	}
	portBuf := make([]byte, 2)
	if _, err := io.ReadFull(c, portBuf); err != nil {
		return
	}
	port := binary.BigEndian.Uint16(portBuf)
	target, err := net.DialTimeout("tcp", net.JoinHostPort(host, fmt.Sprintf("%d", port)), 5*time.Second)
	if err != nil {
		_, _ = c.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	defer target.Close()
	hits.Add(1)
	if _, err := c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0}); err != nil {
		return
	}
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(target, c)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(c, target)
		done <- struct{}{}
	}()
	<-done
}

func TestProviderChainHotReloadEndToEndDial(t *testing.T) {
	echoAddr := startTestEchoServer(t)
	entryAddr, entryHits := startTestSOCKS5Proxy(t)
	exit1Addr, exit1Hits := startTestSOCKS5Proxy(t)
	exit2Addr, exit2Hits := startTestSOCKS5Proxy(t)

	_, entryPortStr, err := net.SplitHostPort(entryAddr)
	require.NoError(t, err)
	_, exit1PortStr, err := net.SplitHostPort(exit1Addr)
	require.NoError(t, err)
	_, exit2PortStr, err := net.SplitHostPort(exit2Addr)
	require.NoError(t, err)

	tmpDir := t.TempDir()
	providerFile := filepath.Join(tmpDir, "test.json")
	require.NoError(t, os.WriteFile(providerFile, []byte(fmt.Sprintf(`[
		{"type":"socks","tag":"exit1","server":"127.0.0.1","server_port":%s}
	]`, exit1PortStr)), 0o600))

	cfgJSON := fmt.Sprintf(`{
		"log": {"level": "error"},
		"providers": [
			{"type": "local", "tag": "sub", "path": %q}
		],
		"outbounds": [
			{"type": "socks", "tag": "entry-socks", "server": "127.0.0.1", "server_port": %s},
			{"type": "selector", "tag": "entry-group", "outbounds": ["entry-socks"]},
			{"type": "selector", "tag": "sub-group", "providers": ["sub"], "outbounds": []},
			{"type": "selector", "tag": "exit-group", "outbounds": ["sub-group"]},
			{"type": "chain", "tag": "Chain", "outbounds": ["entry-group", "exit-group"]},
			{"type": "direct", "tag": "direct"}
		]
	}`, providerFile, entryPortStr)

	ctx := newProviderChainTestContext()
	var opts option.Options
	require.NoError(t, json.UnmarshalContext(ctx, []byte(cfgJSON), &opts))

	instance, err := New(Options{Context: ctx, Options: opts})
	require.NoError(t, err)
	require.NoError(t, instance.Start())
	defer instance.Close()

	dialChain := func(payload string) string {
		t.Helper()
		chainOb, ok := instance.Outbound().Outbound("Chain")
		require.True(t, ok)
		dialCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, err := chainOb.DialContext(dialCtx, "tcp", M.ParseSocksaddr(echoAddr))
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.Write([]byte(payload))
		require.NoError(t, err)
		buf := make([]byte, 64)
		n, err := conn.Read(buf)
		require.NoError(t, err)
		return string(buf[:n])
	}

	// 1. Initial dial must traverse entry-group -> exit1 -> echo (no bypass!).
	require.Equal(t, "pong:hello-1", dialChain("hello-1"))
	require.Equal(t, int32(1), entryHits.Load(), "Chain must dial through entry-group, not bypass it")
	require.Equal(t, int32(1), exit1Hits.Load())
	require.Equal(t, int32(0), exit2Hits.Load())

	// 2. Hot-reload provider with a brand new exit2 node (exit1 removed).
	require.NoError(t, os.WriteFile(providerFile, []byte(fmt.Sprintf(`[
		{"type":"socks","tag":"exit2","server":"127.0.0.1","server_port":%s}
	]`, exit2PortStr)), 0o600))
	pm := service.FromContext[adapter.ProviderManager](ctx)
	require.NotNil(t, pm)
	p, ok := pm.Get("sub")
	require.True(t, ok)
	require.NoError(t, p.Update())

	// Dial after hot reload must STILL traverse entry-group -> exit2 -> echo!
	require.Equal(t, "pong:hello-2", dialChain("hello-2"))
	require.Equal(t, int32(2), entryHits.Load(), "Hot-reloaded provider node must still route through entry-group")
	require.Equal(t, int32(1), exit1Hits.Load())
	require.Equal(t, int32(1), exit2Hits.Load())
}

func TestProviderChainEmptyAtStartupThenHotReload(t *testing.T) {
	echoAddr := startTestEchoServer(t)
	entryAddr, entryHits := startTestSOCKS5Proxy(t)
	exitAddr, exitHits := startTestSOCKS5Proxy(t)

	_, entryPortStr, err := net.SplitHostPort(entryAddr)
	require.NoError(t, err)
	_, exitPortStr, err := net.SplitHostPort(exitAddr)
	require.NoError(t, err)

	tmpDir := t.TempDir()
	providerFile := filepath.Join(tmpDir, "missing-initially.json")

	cfgJSON := fmt.Sprintf(`{
		"log": {"level": "error"},
		"providers": [
			{"type": "local", "tag": "late", "path": %q}
		],
		"outbounds": [
			{"type": "socks", "tag": "entry-socks", "server": "127.0.0.1", "server_port": %s},
			{"type": "selector", "tag": "entry-group", "outbounds": ["entry-socks"]},
			{"type": "selector", "tag": "late-sel", "providers": ["late"], "outbounds": []},
			{"type": "selector", "tag": "exit-group", "outbounds": ["late-sel"]},
			{"type": "chain", "tag": "Chain", "outbounds": ["entry-group", "exit-group"]},
			{"type": "direct", "tag": "direct"}
		]
	}`, providerFile, entryPortStr)

	ctx := newProviderChainTestContext()
	var opts option.Options
	require.NoError(t, json.UnmarshalContext(ctx, []byte(cfgJSON), &opts))

	instance, err := New(Options{Context: ctx, Options: opts})
	require.NoError(t, err)
	require.NoError(t, instance.Start())
	defer instance.Close()

	// Populate provider file after startup and hot-reload.
	require.NoError(t, os.WriteFile(providerFile, []byte(fmt.Sprintf(`[
		{"type":"socks","tag":"exit1","server":"127.0.0.1","server_port":%s}
	]`, exitPortStr)), 0o600))
	p, ok := service.FromContext[adapter.ProviderManager](ctx).Get("late")
	require.True(t, ok)
	require.NoError(t, p.Update())

	chainOb, ok := instance.Outbound().Outbound("Chain")
	require.True(t, ok)
	dialCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := chainOb.DialContext(dialCtx, "tcp", M.ParseSocksaddr(echoAddr))
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("late-hello"))
	require.NoError(t, err)
	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "pong:late-hello", string(buf[:n]))
	require.Equal(t, int32(1), entryHits.Load())
	require.Equal(t, int32(1), exitHits.Load())
}
