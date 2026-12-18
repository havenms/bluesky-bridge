package connector

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/xrpc"
)

func TestJudgeFailureLeavesAConversationOutAfterTheLimit(t *testing.T) {
	failures := map[string]int{}
	permanent := errNoRoom
	for i := 1; i < ConvoFailureLimit; i++ {
		if judgeFailure(failures, "c1", permanent) != convoKept {
			t.Fatalf("pass %d: a conversation must be kept before the limit", i)
		}
	}
	if judgeFailure(failures, "c1", permanent) != convoLeftOut {
		t.Fatal("the conversation must be left out at the limit")
	}
	if _, ok := failures["c1"]; ok {
		t.Fatal("a conversation that was left out starts a new count")
	}
}

func TestJudgeFailureNeverCountsAServerOutage(t *testing.T) {
	failures := map[string]int{}
	outage := &xrpc.Error{StatusCode: http.StatusBadGateway, Wrapped: errors.New("bad gateway")}
	for i := 0; i < ConvoFailureLimit*3; i++ {
		if judgeFailure(failures, "c1", outage) != convoKept {
			t.Fatal("a server outage must never leave a conversation out")
		}
	}
	if failures["c1"] != 0 {
		t.Fatalf("a server outage must not count, got %d", failures["c1"])
	}
}

func TestPassTrackerKeepsOneConversationApart(t *testing.T) {
	tr := newPassTracker()
	tr.start("a")
	tr.finish("a")
	tr.start("b")
	tr.start("c")
	tr.fail("c", errors.New("refused"))
	if err := tr.result("a"); err != nil {
		t.Fatalf("a finished backfill passes, got %v", err)
	}
	if err := tr.result("b"); err == nil {
		t.Fatal("a backfill that did not finish keeps its conversation")
	}
	if err := tr.result("c"); err == nil {
		t.Fatal("a failed backfill keeps its conversation")
	}
	if err := tr.result("d"); err != nil {
		t.Fatalf("a conversation with no backfill passes, got %v", err)
	}
}

func TestLogEventGuardSkipsAfterTheLimit(t *testing.T) {
	var g logEventGuard
	for i := 1; i < LogEventFailureLimit; i++ {
		if g.skip("c1/r1", false) {
			t.Fatalf("poll %d: the event must be read again before the limit", i)
		}
	}
	if !g.skip("c1/r1", false) {
		t.Fatal("the event must be skipped at the limit")
	}
	// A new event starts a new count; an event that went through clears it.
	g.skip("c1/r2", false)
	g.ok("c1/r2")
	if g.skip("c1/r2", false) {
		t.Fatal("an event that went through starts a new count")
	}
	// A server outage never skips.
	var h logEventGuard
	for i := 0; i < LogEventFailureLimit*3; i++ {
		if h.skip("c1/r1", true) {
			t.Fatal("a server outage must never skip an event")
		}
	}
}

func TestLogEventKeyOf(t *testing.T) {
	evt := &chat.ConvoGetLog_Output_Logs_Elem{ConvoDefs_LogCreateMessage: &chat.ConvoDefs_LogCreateMessage{ConvoId: "c1", Rev: "r9"}}
	if logEventKeyOf(evt) != "c1/r9" || logEventConvoOf(evt) != "c1" {
		t.Fatalf("got %q %q", logEventKeyOf(evt), logEventConvoOf(evt))
	}
	if logEventKeyOf(&chat.ConvoGetLog_Output_Logs_Elem{}) != "" {
		t.Fatal("an event that is not a message has no key")
	}
}

func TestIsTransientError(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{context.DeadlineExceeded, true},
		{&net.OpError{Op: "dial", Err: errors.New("refused")}, true},
		{&xrpc.Error{StatusCode: 429, Wrapped: errors.New("slow down")}, true},
		{&xrpc.Error{StatusCode: 503, Wrapped: errors.New("down")}, true},
		{&xrpc.Error{StatusCode: 400, Wrapped: errors.New("InvalidConvo")}, false},
		{fmt.Errorf("resync: %w", errNoRoom), false},
		{errors.New("convert failed"), false},
	}
	for _, c := range cases {
		if got := isTransientError(c.err); got != c.want {
			t.Errorf("isTransientError(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

func TestCommSyncIsPublic(t *testing.T) {
	for _, s := range []string{
		"127.0.0.1", "10.0.0.5", "172.18.0.3", "192.168.1.1", "169.254.169.254",
		"100.64.1.1", "0.0.0.0", "::1", "fd00::1", "fe80::1", "::ffff:127.0.0.1", "::ffff:10.0.0.1",
	} {
		if commsyncIsPublic(netip.MustParseAddr(s)) {
			t.Errorf("%s must not be public", s)
		}
	}
	for _, s := range []string{"8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"} {
		if !commsyncIsPublic(netip.MustParseAddr(s)) {
			t.Errorf("%s must be public", s)
		}
	}
}

func TestCommSyncPDSOf(t *testing.T) {
	cases := map[string]string{
		"https://morel.us-east.host.bsky.network":  "https://morel.us-east.host.bsky.network",
		"https://pds.northwind.example/":           "https://pds.northwind.example",
		"https://pds.northwind.example:8443":       "https://pds.northwind.example:8443",
		"http://bridges-synapse:8008":              "",
		"http://169.254.169.254":                   "",
		"https://169.254.169.254":                  "",
		"https://10.0.0.5":                         "",
		"https://user:pw@pds.northwind.example":    "",
		"https://pds.northwind.example/xrpc":       "",
		"https://pds.northwind.example/?next=evil": "",
		"bridges-postgres:5432":                    "",
		"":                                         "",
	}
	for in, want := range cases {
		if got := commsyncPDSOf(in); got != want {
			t.Errorf("commsyncPDSOf(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPublicClientRefusesAnInternalAddress(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("the request must never reach a loopback server")
	}))
	defer srv.Close()
	_, err := commsyncPublicClient().Get(srv.URL)
	if err == nil || !errors.Is(err, errNotPublic) {
		t.Fatalf("a loopback address must be refused at the dial, got %v", err)
	}
}

// recordingTransport records the requests that reach the network.
type recordingTransport struct{ reqs []*http.Request }

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.reqs = append(r.reqs, req)
	return &http.Response{StatusCode: 200, Body: http.NoBody, Request: req}, nil
}

func TestSessionPutsTheCurrentTokenAndPDS(t *testing.T) {
	rec := &recordingTransport{}
	s := &commsyncSession{base: rec}
	s.set("https://old.pds.example", "token-1")
	s.set("https://new.pds.example", "token-2")
	s.set("http://bridges-synapse:8008", "token-3") // a PDS the bridge may not use

	req, _ := http.NewRequest(http.MethodGet, "https://old.pds.example/xrpc/chat.bsky.convo.getLog", nil)
	req.Header.Set("Authorization", "Bearer token-1")
	if _, err := s.RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	got := rec.reqs[0]
	if got.Header.Get("Authorization") != "Bearer token-3" {
		t.Fatalf("the newest token must go, got %q", got.Header.Get("Authorization"))
	}
	if got.URL.Host != "new.pds.example" || got.URL.Scheme != "https" {
		t.Fatalf("the newest allowed PDS must be used, got %s", got.URL)
	}
	if req.Header.Get("Authorization") != "Bearer token-1" {
		t.Fatal("the caller's request must not change")
	}

	// An avatar: no Authorization and no xrpc path. It passes unchanged.
	avatar, _ := http.NewRequest(http.MethodGet, "https://cdn.bsky.app/img/avatar/plain/did/cid@jpeg", nil)
	if _, err := s.RoundTrip(avatar); err != nil {
		t.Fatal(err)
	}
	if got := rec.reqs[1]; got.URL.Host != "cdn.bsky.app" || got.Header.Get("Authorization") != "" {
		t.Fatalf("an avatar must pass unchanged, got %s %q", got.URL, got.Header.Get("Authorization"))
	}
	if !strings.HasPrefix(s.accessToken(), "token-3") {
		t.Fatal("the access token reads the newest value")
	}
}
