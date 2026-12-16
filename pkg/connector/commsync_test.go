package connector

import (
	"encoding/base64"
	"testing"

	appbsky "github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/api/chat"
)

func fakeJWT(scope string) string {
	enc := base64.RawURLEncoding
	header := enc.EncodeToString([]byte(`{"alg":"ES256K","typ":"at+jwt"}`))
	payload := enc.EncodeToString([]byte(`{"scope":"` + scope + `","sub":"did:plc:abc","exp":4102444800}`))
	return header + "." + payload + ".c2ln"
}

func TestCommSyncCheckScope(t *testing.T) {
	if err := commsyncCheckScope(fakeJWT("com.atproto.appPassPrivileged")); err != nil {
		t.Fatalf("a privileged app password must pass, got %v", err)
	}
	if err := commsyncCheckScope(fakeJWT("com.atproto.appPass")); err == nil || err.Error() != ErrCommSyncNoDMAccess.Error() {
		t.Fatalf("an app password without DM access must be refused, got %v", err)
	}
	if err := commsyncCheckScope(fakeJWT("com.atproto.access")); err == nil || err.Error() != ErrCommSyncMainPassword.Error() {
		t.Fatalf("the account password must be refused, got %v", err)
	}
	if err := commsyncCheckScope("not a jwt"); err != nil {
		t.Fatalf("an unreadable token passes to the chat check, got %v", err)
	}
}

func link(start, end int64, uri string) *appbsky.RichtextFacet {
	return &appbsky.RichtextFacet{
		Index:    &appbsky.RichtextFacet_ByteSlice{ByteStart: start, ByteEnd: end},
		Features: []*appbsky.RichtextFacet_Features_Elem{{RichtextFacet_Link: &appbsky.RichtextFacet_Link{Uri: uri}}},
	}
}

func TestExpandLinkFacets(t *testing.T) {
	text := "see example.com/a/very... ok"
	got := expandLinkFacets(text, []*appbsky.RichtextFacet{link(4, 25, "https://example.com/a/very/long/path")})
	if got != "see https://example.com/a/very/long/path ok" {
		t.Fatalf("got %q", got)
	}
	if got := expandLinkFacets("café x", []*appbsky.RichtextFacet{link(0, 99, "https://x")}); got != "café x" {
		t.Fatalf("an out-of-range facet must be skipped, got %q", got)
	}
}

func TestEmbeddedPostLink(t *testing.T) {
	msg := &chat.ConvoDefs_MessageView{Text: "look", Embed: &chat.ConvoDefs_MessageView_Embed{
		EmbedRecord_View: &appbsky.EmbedRecord_View{Record: &appbsky.EmbedRecord_View_Record{
			EmbedRecord_ViewRecord: &appbsky.EmbedRecord_ViewRecord{Uri: "at://did:plc:abc/app.bsky.feed.post/3kxyz"},
		}},
	}}
	if got := commsyncBodyOf(msg); got != "look\nhttps://bsky.app/profile/did:plc:abc/post/3kxyz" {
		t.Fatalf("got %q", got)
	}
}

func TestLoginIDMatchesGhostID(t *testing.T) {
	did := "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	login := makeUserLoginID(did)
	user, err := makeUserIDFromString(did)
	if err != nil {
		t.Fatal(err)
	}
	if string(login) != string(user) || string(login) != "plc-ewvi7nxzyoun6zhxrhs64oiz" {
		t.Fatalf("login %q, user %q", login, user)
	}
	if parseUserLoginID(login) != did {
		t.Fatalf("round trip gave %q", parseUserLoginID(login))
	}
}
