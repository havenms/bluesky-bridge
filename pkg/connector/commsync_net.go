// mautrix-bluesky - A Matrix-Bluesky puppeting bridge.
// Copyright (C) 2026 Haven Media Solutions (CommSync patch)
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

// The network side of the CommSync patch: where the bridge may connect,
// and the session that the clients of one login share.
//
// A person picks their PDS: the DID document of their handle names it.
// The bridge sits on the internal `bridges` network, so an address that
// the person picks must never reach an internal service. Every client
// that talks to an address from a DID document (the sign-in, the clients
// of a login, the handle lookup, the avatars) dials through
// commsyncPublicDialer: the dialer refuses any address that is not a
// public unicast address, AFTER the name resolves, so a DNS answer that
// changes between a check and the connect cannot pass. A PDS address must
// also be https.
//
// The session: the access token and the PDS address change on a token
// refresh, while the poll, the catch-up pass, and the portal goroutines
// make requests. The xrpc clients keep the values they got at load time,
// and never see a write. commsyncSession, the transport of the two
// clients, puts the current token and the current PDS on each request.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
)

// commsyncEntryway signs in every account that Bluesky hosts.
const commsyncEntryway = "https://bsky.social"

// errNotPublic is the error of a dial to an address that is not public.
var errNotPublic = errors.New("the address is not a public address")

// commsyncBlockedPrefixes are the ranges that are not public, next to
// what netip already reports (loopback, private, link-local, multicast,
// unspecified).
var commsyncBlockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),      // "this network"
	netip.MustParsePrefix("100.64.0.0/10"),  // carrier-grade NAT
	netip.MustParsePrefix("192.0.0.0/24"),   // IETF protocol assignments
	netip.MustParsePrefix("198.18.0.0/15"),  // benchmark tests
	netip.MustParsePrefix("240.0.0.0/4"),    // reserved
	netip.MustParsePrefix("64:ff9b:1::/48"), // local-use NAT64
	netip.MustParsePrefix("fc00::/7"),       // unique local
	netip.MustParsePrefix("2001:db8::/32"),  // documentation
	netip.MustParsePrefix("100::/64"),       // discard
	netip.MustParsePrefix("2001::/23"),      // IETF protocol assignments
	netip.MustParsePrefix("255.255.255.255/32"),
}

// commsyncIsPublic is true for a public unicast address.
func commsyncIsPublic(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() || !addr.IsGlobalUnicast() || addr.IsPrivate() ||
		addr.IsLoopback() || addr.IsLinkLocalUnicast() || addr.IsMulticast() || addr.IsUnspecified() {
		return false
	}
	for _, p := range commsyncBlockedPrefixes {
		if p.Contains(addr) {
			return false
		}
	}
	return true
}

// commsyncDialControl refuses a connect to an address that is not public.
// The dialer calls it with the resolved address of each attempt.
func commsyncDialControl(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || !commsyncIsPublic(addr) {
		return fmt.Errorf("%w: %s", errNotPublic, host)
	}
	return nil
}

// commsyncPublicTransport is an HTTP transport that dials public
// addresses only. It reads no proxy from the environment: a proxy is an
// internal address, and the bridge has none.
func commsyncPublicTransport() *http.Transport {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second, Control: commsyncDialControl}
	return &http.Transport{
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// commsyncPublicClient is an HTTP client that dials public addresses only.
func commsyncPublicClient() *http.Client {
	return &http.Client{Transport: commsyncPublicTransport(), Timeout: 30 * time.Second}
}

// commsyncDirectory resolves handles and DIDs with the public-only client:
// a handle's `/.well-known/atproto-did` and a did:web document are on a
// host that the person picks.
var commsyncDirectory = func() identity.Directory {
	base := identity.BaseDirectory{
		PLCURL:     identity.DefaultPLCURL,
		HTTPClient: http.Client{Transport: commsyncPublicTransport(), Timeout: 10 * time.Second},
		Resolver: net.Resolver{
			Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
				d := net.Dialer{Timeout: 3 * time.Second}
				return d.DialContext(ctx, network, address)
			},
		},
		TryAuthoritativeDNS:   true,
		SkipDNSDomainSuffixes: []string{".bsky.social"},
	}
	return identity.NewCacheDirectory(&base, 10_000, 24*time.Hour, 2*time.Minute, 5*time.Minute)
}()

// commsyncPDSOf is a PDS address the bridge may use: an https URL with a
// host and no user info, path, query, or fragment. Else "". The dialer
// still checks the address that the host resolves to.
func commsyncPDSOf(endpoint string) string {
	u, err := url.Parse(strings.TrimRight(endpoint, "/"))
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil ||
		u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return ""
	}
	if addr, err := netip.ParseAddr(u.Hostname()); err == nil && !commsyncIsPublic(addr) {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// commsyncSession is the transport of the two xrpc clients of a login. It
// puts the current access token and the current PDS on each xrpc request,
// so a token refresh writes no field that another goroutine reads.
// A request with no Authorization header (an avatar) and a request that
// is not an xrpc call pass unchanged.
type commsyncSession struct {
	base   http.RoundTripper
	access atomic.Pointer[string]
	pds    atomic.Pointer[url.URL]
}

func newCommSyncSession(host, access string) *commsyncSession {
	s := &commsyncSession{base: commsyncPublicTransport()}
	s.set(host, access)
	return s
}

// set publishes a new token, and a new PDS when host is a PDS the bridge
// may use.
func (s *commsyncSession) set(host, access string) {
	s.access.Store(&access)
	if pds := commsyncPDSOf(host); pds != "" {
		u, _ := url.Parse(pds)
		s.pds.Store(u)
	}
}

func (s *commsyncSession) accessToken() string {
	if tok := s.access.Load(); tok != nil {
		return *tok
	}
	return ""
}

func (s *commsyncSession) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.HasPrefix(req.URL.Path, "/xrpc/") {
		return s.base.RoundTrip(req)
	}
	out := req.Clone(req.Context())
	if out.Header.Get("Authorization") != "" {
		if tok := s.accessToken(); tok != "" {
			out.Header.Set("Authorization", "Bearer "+tok)
		}
	}
	if pds := s.pds.Load(); pds != nil {
		out.URL.Scheme = pds.Scheme
		out.URL.Host = pds.Host
		out.Host = ""
	}
	return s.base.RoundTrip(out)
}
