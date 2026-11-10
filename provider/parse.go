package provider

// lx: sub — subscription parser for sing-box JSON format

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"

	"github.com/sagernet/sing-box/adapter"
	E "github.com/sagernet/sing/common/exceptions"
)

var dummyNodeRegex = regexp.MustCompile(`(?i)剩余流量|过期时间|到期时间|重置时间|套餐到期|官方网站|官网|客服|群组|公告|Notice|Traffic|Expire|Reset|g00gle\.com`)

// isIgnoredNodeType returns true for meta groups or non-proxy outbound types.
func isIgnoredNodeType(t string) bool {
	switch strings.ToLower(t) {
	case "selector", "urltest", "loadbalance", "chain", "chain-hop", "direct", "block", "dns", "pass":
		return true
	default:
		return false
	}
}

// isDummyNode returns true if the tag or server indicates an announcement/traffic placeholder.
func isDummyNode(tag, server string) bool {
	return dummyNodeRegex.MatchString(tag) || dummyNodeRegex.MatchString(server)
}

// stripLeadingComments removes leading '#' and '//' comment lines (metadata
// headers such as "# upload=...; download=..."), so base64 / json / text
// parsers operate directly on payload bodies.
func stripLeadingComments(content []byte) []byte {
	for len(content) > 0 {
		idx := bytes.IndexByte(content, '\n')
		line := content
		if idx != -1 {
			line = content[:idx]
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 && !bytes.HasPrefix(trimmed, []byte("#")) && !bytes.HasPrefix(trimmed, []byte("//")) {
			break
		}
		if idx == -1 {
			return nil
		}
		content = content[idx+1:]
	}
	return bytes.TrimSpace(content)
}

type rawProviderNode struct {
	Tag string
	Raw json.RawMessage
}

// parseNodes normalizes a provider JSON body into raw sing-box outbound objects.
func parseNodes(content []byte) ([]rawProviderNode, error) {
	cleaned := stripLeadingComments(content)
	if len(cleaned) == 0 {
		return nil, E.New("empty provider content")
	}

	// Try base64 decoding if the body does not start with JSON characters
	if !bytes.HasPrefix(cleaned, []byte("{")) && !bytes.HasPrefix(cleaned, []byte("[")) {
		if decoded, err := base64.StdEncoding.DecodeString(string(cleaned)); err == nil && len(decoded) > 0 {
			cleaned = stripLeadingComments(decoded)
		} else if decoded, err := base64.RawStdEncoding.DecodeString(string(cleaned)); err == nil && len(decoded) > 0 {
			cleaned = stripLeadingComments(decoded)
		}
	}

	var rawList []json.RawMessage

	// 1. Try JSON array: [ {"type": "vless", ...}, ... ]
	if err := json.Unmarshal(cleaned, &rawList); err != nil {
		// 2. Try JSON object: { "outbounds": [ ... ] }
		var wrapper struct {
			Outbounds []json.RawMessage `json:"outbounds"`
		}
		if errWrap := json.Unmarshal(cleaned, &wrapper); errWrap == nil && len(wrapper.Outbounds) > 0 {
			rawList = wrapper.Outbounds
		} else {
			return nil, E.Cause(err, "provider body is not valid sing-box JSON outbounds")
		}
	}

	nodes := make([]rawProviderNode, 0, len(rawList))
	for _, raw := range rawList {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		var meta struct {
			Type   string `json:"type"`
			Tag    string `json:"tag"`
			Server string `json:"server"`
		}
		if err := json.Unmarshal(trimmed, &meta); err != nil {
			continue
		}
		if meta.Type == "" || isIgnoredNodeType(meta.Type) {
			continue
		}
		if isDummyNode(meta.Tag, meta.Server) {
			continue
		}
		nodes = append(nodes, rawProviderNode{Tag: meta.Tag, Raw: trimmed})
	}

	if len(nodes) == 0 {
		return nil, E.New("no valid outbound nodes parsed from provider JSON")
	}
	return nodes, nil
}

// parseUserInfo extracts upload/download/total/expire (in bytes) from the
// Subscription-Userinfo header or the leading "# ..." body comment.
func parseUserInfo(body []byte, header string) (adapter.SubscriptionInfo, bool) {
	raw := header
	if raw == "" {
		rem := body
		for len(rem) > 0 {
			var line []byte
			idx := bytes.IndexByte(rem, '\n')
			if idx != -1 {
				line = rem[:idx]
				rem = rem[idx+1:]
			} else {
				line = rem
				rem = nil
			}
			line = bytes.TrimSpace(line)
			if len(line) == 0 {
				continue
			}
			if bytes.HasPrefix(line, []byte("#")) {
				raw = string(line)
			}
			break
		}
	}
	if raw == "" {
		return adapter.SubscriptionInfo{}, false
	}
	var info adapter.SubscriptionInfo
	found := false
	for _, part := range strings.FieldsFunc(raw, func(r rune) bool {
		return r == ';' || r == ',' || r == '#' || r == '/' || r == '\n' || r == ' '
	}) {
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(key)) {
		case "upload":
			info.Upload, found = n, true
		case "download":
			info.Download, found = n, true
		case "total":
			info.Total, found = n, true
		case "expire":
			info.Expire, found = n, true
		}
	}
	return info, found
}

func sanitizeTag(tag string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, tag)
}
