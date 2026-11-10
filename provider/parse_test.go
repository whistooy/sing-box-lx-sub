package provider

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/option"
	singjson "github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/stretchr/testify/require"
)

func TestStripLeadingComments(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "hash comment",
			input:    "# upload=100; download=200\n[{\"type\":\"vmess\"}]",
			expected: "[{\"type\":\"vmess\"}]",
		},
		{
			name:     "slash comment",
			input:    "// clash config\n[{\"type\":\"vless\"}]",
			expected: "[{\"type\":\"vless\"}]",
		},
		{
			name:     "multiple comments and whitespace",
			input:    "  # first comment\n  // second comment\n\n[{\"type\":\"shadowsocks\"}]",
			expected: "[{\"type\":\"shadowsocks\"}]",
		},
		{
			name:     "no comments",
			input:    "[{\"type\":\"trojan\"}]",
			expected: "[{\"type\":\"trojan\"}]",
		},
		{
			name:     "only comments",
			input:    "# comment 1\n// comment 2\n",
			expected: "",
		},
		{
			name:     "leading blank lines before comment",
			input:    "\n  \n# upload=500; download=1500\n[{\"type\":\"vmess\"}]",
			expected: "[{\"type\":\"vmess\"}]",
		},
		{
			name:     "blank lines between comments",
			input:    "\n# comment 1\n\n  // comment 2\n\n[{\"type\":\"vless\"}]",
			expected: "[{\"type\":\"vless\"}]",
		},
		{
			name:     "only whitespace",
			input:    "   \n\t\n",
			expected: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := string(stripLeadingComments([]byte(tc.input)))
			if got != tc.expected {
				t.Fatalf("expected %q, got %q", tc.expected, got)
			}
		})
	}
}

func TestParseUserInfo(t *testing.T) {
	t.Run("from header", func(t *testing.T) {
		header := "upload=1024; download=2048; total=1048576; expire=1700000000"
		info, ok := parseUserInfo(nil, header)
		if !ok {
			t.Fatal("expected ok=true")
		}
		if info.Upload != 1024 || info.Download != 2048 || info.Total != 1048576 || info.Expire != 1700000000 {
			t.Fatalf("unexpected info: %+v", info)
		}
	})

	t.Run("from leading comment", func(t *testing.T) {
		body := []byte("# upload=500, download=1500, total=5000\n[{\"type\":\"direct\"}]")
		info, ok := parseUserInfo(body, "")
		if !ok {
			t.Fatal("expected ok=true")
		}
		if info.Upload != 500 || info.Download != 1500 || info.Total != 5000 {
			t.Fatalf("unexpected info: %+v", info)
		}
	})

	t.Run("from leading comment after blank lines", func(t *testing.T) {
		body := []byte("\n  \n# upload=500, download=1500, total=5000\n[{\"type\":\"direct\"}]")
		info, ok := parseUserInfo(body, "")
		if !ok {
			t.Fatal("expected ok=true")
		}
		if info.Upload != 500 || info.Download != 1500 || info.Total != 5000 {
			t.Fatalf("unexpected info: %+v", info)
		}
	})

	t.Run("empty", func(t *testing.T) {
		_, ok := parseUserInfo([]byte("no info here"), "")
		if ok {
			t.Fatal("expected ok=false")
		}
	})
}

func TestIsDummyNode(t *testing.T) {
	dummies := []struct {
		tag    string
		server string
	}{
		{"剩余流量: 100GB", "1.1.1.1"},
		{"套餐到期: 2026-12-31", "1.1.1.1"},
		{"官网：https://example.com", "1.1.1.1"},
		{"Notice: maintenance", "1.1.1.1"},
		{"HK-01", "g00gle.com"},
		{"HK-02", "traffic.reset.com"},
	}

	for _, d := range dummies {
		if !isDummyNode(d.tag, d.server) {
			t.Errorf("expected dummy for tag=%q server=%q", d.tag, d.server)
		}
	}

	reals := []struct {
		tag    string
		server string
	}{
		{"HK-01", "hk01.example.com"},
		{"US-Node", "104.16.1.1"},
		{"JP-Tokyo", "jp.node.net"},
	}

	for _, r := range reals {
		if isDummyNode(r.tag, r.server) {
			t.Errorf("unexpected dummy for tag=%q server=%q", r.tag, r.server)
		}
	}
}

func TestSanitizeTag(t *testing.T) {
	cases := []struct {
		input    string
		expected string
	}{
		{"HK 01: Fast / Stable", "HK_01__Fast___Stable"},
		{"Node-1_US", "Node-1_US"},
		{"A+B=C", "A_B_C"},
	}

	for _, tc := range cases {
		got := sanitizeTag(tc.input)
		if got != tc.expected {
			t.Errorf("sanitizeTag(%q) = %q, want %q", tc.input, got, tc.expected)
		}
	}
}

func TestParseNodes(t *testing.T) {
	t.Run("json array with dummy and valid nodes", func(t *testing.T) {
		body := []byte(`[
			{"type": "shadowsocks", "tag": "HK-Fast", "server": "1.2.3.4", "server_port": 8388, "method": "aes-128-gcm", "password": "pass"},
			{"type": "direct", "tag": "direct-node"},
			{"type": "shadowsocks", "tag": "剩余流量 50GB", "server": "1.2.3.4", "server_port": 8388, "method": "aes-128-gcm", "password": "pass"}
		]`)
		nodes, err := parseNodes(body)
		if err != nil {
			t.Fatalf("parseNodes failed: %v", err)
		}
		if len(nodes) != 1 {
			t.Fatalf("expected 1 node, got %d", len(nodes))
		}
		if nodes[0].Tag != "HK-Fast" || len(nodes[0].Raw) == 0 {
			t.Fatalf("expected HK-Fast with raw JSON, got %+v", nodes[0])
		}
	})

	t.Run("object wrapper with outbounds field", func(t *testing.T) {
		body := []byte(`{
			"outbounds": [
				{"type": "vless", "tag": "US-Vless", "server": "1.2.3.4", "server_port": 443, "uuid": "00000000-0000-0000-0000-000000000000"},
				{"type": "selector", "tag": "select", "outbounds": ["US-Vless"]},
				{"type": "urltest", "tag": "auto", "outbounds": ["US-Vless"]},
				{"type": "loadbalance", "tag": "lb", "outbounds": ["US-Vless"]},
				{"type": "chain", "tag": "ch", "outbounds": ["US-Vless"]},
				{"type": "chain-hop", "tag": "ch#0", "chain": "ch", "outbound": "US-Vless"}
			]
		}`)
		nodes, err := parseNodes(body)
		if err != nil {
			t.Fatalf("parseNodes failed: %v", err)
		}
		if len(nodes) != 1 {
			t.Fatalf("expected 1 node, got %d", len(nodes))
		}
		if nodes[0].Tag != "US-Vless" || len(nodes[0].Raw) == 0 {
			t.Fatalf("expected US-Vless with raw JSON, got %+v", nodes[0])
		}
	})

	t.Run("base64 json subscription content", func(t *testing.T) {
		raw := `[{"type": "trojan", "tag": "Node-Trojan", "server": "1.2.3.4", "server_port": 443, "password": "pass"}]`
		encoded := base64.StdEncoding.EncodeToString([]byte(raw))
		nodes, err := parseNodes([]byte(encoded))
		if err != nil {
			t.Fatalf("parseNodes base64 failed: %v", err)
		}
		if len(nodes) != 1 {
			t.Fatalf("expected 1 node, got %d", len(nodes))
		}
		if nodes[0].Tag != "Node-Trojan" || len(nodes[0].Raw) == 0 {
			t.Fatalf("expected Node-Trojan with raw JSON, got %+v", nodes[0])
		}
	})

	t.Run("leading blank lines and metadata comment", func(t *testing.T) {
		body := []byte("\n  \n# upload=500; download=1500; total=5000\n[{\"type\":\"socks\",\"tag\":\"SG-01\",\"server\":\"1.2.3.4\",\"server_port\":1080}]")
		nodes, err := parseNodes(body)
		require.NoError(t, err)
		require.Len(t, nodes, 1)
		require.Equal(t, "SG-01", nodes[0].Tag)
		info, ok := parseUserInfo(body, "")
		require.True(t, ok)
		require.Equal(t, int64(500), info.Upload)
		require.Equal(t, int64(1500), info.Download)
		require.Equal(t, int64(5000), info.Total)
	})

	t.Run("empty body returns error", func(t *testing.T) {
		_, err := parseNodes([]byte(""))
		if err == nil {
			t.Fatal("expected error on empty body")
		}
	})
}

func TestSubscriptionInfoMarshalJSON(t *testing.T) {
	t.Run("zero value marshals to empty object", func(t *testing.T) {
		raw, err := json.Marshal(adapter.SubscriptionInfo{})
		require.NoError(t, err)
		require.Equal(t, "{}", string(raw))
	})

	t.Run("dual-cased keys", func(t *testing.T) {
		info := adapter.SubscriptionInfo{
			Upload:   1024,
			Download: 2048,
			Total:    1048576,
			Expire:   1700000000,
		}
		raw, err := json.Marshal(info)
		require.NoError(t, err)

		var got map[string]int64
		require.NoError(t, json.Unmarshal(raw, &got))
		require.Equal(t, map[string]int64{
			"Upload":   1024,
			"Download": 2048,
			"Total":    1048576,
			"Expire":   1700000000,
			"upload":   1024,
			"download": 2048,
			"total":    1048576,
			"expire":   1700000000,
		}, got)
	})
}

func TestProviderOptionsJSONRoundTrip(t *testing.T) {
	ctx := context.Background()

	t.Run("local provider", func(t *testing.T) {
		input := `{"type":"local","tag":"loc","path":"nodes.json","include":"HK","exclude":"Test"}`
		var p option.Provider
		require.NoError(t, singjson.UnmarshalContext(ctx, []byte(input), &p))
		require.Equal(t, "local", p.Type)
		require.Equal(t, "loc", p.Tag)
		opts, ok := p.Options.(*option.ProviderLocalOptions)
		require.True(t, ok)
		require.Equal(t, "nodes.json", opts.Path)
		require.Equal(t, "HK", opts.Include)
		require.Equal(t, "Test", opts.Exclude)

		encoded, err := singjson.MarshalContext(ctx, &p)
		require.NoError(t, err)
		var roundTripped option.Provider
		require.NoError(t, singjson.UnmarshalContext(ctx, encoded, &roundTripped))
		require.Equal(t, p, roundTripped)
	})

	t.Run("remote provider", func(t *testing.T) {
		input := `{"type":"remote","tag":"sub","url":"https://example.com/sub","path":"sub.cache","user_agent":"custom-ua","update_interval":"1h","include":"US","exclude":"Exp","detour":"proxy"}`
		var p option.Provider
		require.NoError(t, singjson.UnmarshalContext(ctx, []byte(input), &p))
		require.Equal(t, "remote", p.Type)
		require.Equal(t, "sub", p.Tag)
		opts, ok := p.Options.(*option.ProviderRemoteOptions)
		require.True(t, ok)
		require.Equal(t, "https://example.com/sub", opts.URL)
		require.Equal(t, "sub.cache", opts.Path)
		require.Equal(t, "custom-ua", opts.UserAgent)
		require.Equal(t, badoption.Duration(time.Hour), opts.UpdateInterval)
		require.Equal(t, "US", opts.Include)
		require.Equal(t, "Exp", opts.Exclude)
		require.Equal(t, "proxy", opts.Detour)

		encoded, err := singjson.MarshalContext(ctx, &p)
		require.NoError(t, err)
		var roundTripped option.Provider
		require.NoError(t, singjson.UnmarshalContext(ctx, encoded, &roundTripped))
		require.Equal(t, p, roundTripped)
	})

	t.Run("unknown provider type", func(t *testing.T) {
		var p option.Provider
		err := singjson.UnmarshalContext(ctx, []byte(`{"type":"ftp","tag":"bad"}`), &p)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unknown provider type")
	})
}
