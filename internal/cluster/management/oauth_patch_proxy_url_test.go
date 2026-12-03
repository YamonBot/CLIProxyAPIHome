package management

import (
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPIHome/internal/cliproxy/auth"
)

// proxy_url is a top-level Auth record field (upstream CLIProxyAPI Auth.ProxyURL,
// issue #1508), not a metadata entry: the fields patch must write the record
// field so the persisted auth_json carries it and nodes honor the egress pin.
func TestApplyOAuthProxyURLPatchSetsTopLevelRecordField(t *testing.T) {
	auth := &coreauth.Auth{ID: "codex-auth", Provider: "codex"}
	fields := mustRawFields(t, `{"proxy_url":"socks5://cliproxy-warp:40000"}`)

	changed, errPatch := applyOAuthProxyURLPatch(auth, fields)
	if errPatch != nil {
		t.Fatalf("applyOAuthProxyURLPatch returned error: %v", errPatch)
	}
	if !changed {
		t.Fatalf("applyOAuthProxyURLPatch changed = false, want true")
	}
	if auth.ProxyURL != "socks5://cliproxy-warp:40000" {
		t.Fatalf("ProxyURL = %q, want the socks5 override", auth.ProxyURL)
	}
	if _, exists := fields["proxy_url"]; exists {
		t.Fatalf("proxy_url must be removed from the patch body so it does not leak into metadata")
	}
}

func TestApplyOAuthProxyURLPatchClearsAndIsIdempotent(t *testing.T) {
	auth := &coreauth.Auth{ID: "codex-auth", Provider: "codex", ProxyURL: "socks5://cliproxy-warp:40000"}
	fields := mustRawFields(t, `{"proxy_url":""}`)
	changed, errPatch := applyOAuthProxyURLPatch(auth, fields)
	if errPatch != nil || !changed || auth.ProxyURL != "" {
		t.Fatalf("clear failed: changed=%v err=%v proxy=%q", changed, errPatch, auth.ProxyURL)
	}

	fields = mustRawFields(t, `{"proxy_url":""}`)
	changed, errPatch = applyOAuthProxyURLPatch(auth, fields)
	if errPatch != nil || changed {
		t.Fatalf("clearing again must be a no-op: changed=%v err=%v", changed, errPatch)
	}

	fields = mustRawFields(t, `{"other":true}`)
	changed, _ = applyOAuthProxyURLPatch(auth, fields)
	if changed {
		t.Fatalf("patch without proxy_url must report unchanged")
	}
}

func TestApplyOAuthProxyURLPatchRejectsNonString(t *testing.T) {
	auth := &coreauth.Auth{ID: "codex-auth", Provider: "codex"}
	fields := mustRawFields(t, `{"proxy_url":123}`)
	if _, errPatch := applyOAuthProxyURLPatch(auth, fields); errPatch == nil {
		t.Fatalf("non-string proxy_url must be rejected")
	}
	if auth.ProxyURL != "" {
		t.Fatalf("rejected patch must not mutate ProxyURL, got %q", auth.ProxyURL)
	}
}
