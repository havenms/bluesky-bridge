// mautrix-bluesky - A Matrix-Bluesky puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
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

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/xrpc"
	"github.com/lestrrat-go/jwx/v2/jwt"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"
)

func (b *BlueskyConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	meta := login.Metadata.(*UserLoginMetadata)
	// CommSync: the clients keep a COPY of the session, which nothing
	// writes after this. The session transport puts the current token and
	// PDS on each request (commsync_net.go), and dials public addresses
	// only.
	var auth *xrpc.AuthInfo
	var access string
	if meta.Auth != nil {
		authCopy := *meta.Auth
		auth = &authCopy
		access = authCopy.AccessJwt
	}
	session := newCommSyncSession(meta.Host, access)
	host := commsyncPDSOf(meta.Host)
	if host == "" {
		host = commsyncEntryway
	}
	x := &xrpc.Client{
		Client:    &http.Client{Transport: session, Timeout: 30 * time.Second},
		Host:      host,
		Auth:      auth,
		UserAgent: &mautrix.DefaultUserAgent,
	}
	chatX := &xrpc.Client{
		Client:    x.Client,
		Host:      x.Host,
		Auth:      x.Auth,
		UserAgent: x.UserAgent,
		Headers: map[string]string{
			"Atproto-Proxy": "did:web:api.bsky.chat#bsky_chat",
		},
	}
	login.Client = &BlueskyClient{
		UserLogin: login,
		Main:      b,
		XRPC:      x,
		ChatRPC:   chatX,
		session:   session,
	}
	return nil
}

type BlueskyClient struct {
	UserLogin *bridgev2.UserLogin
	Main      *BlueskyConnector
	XRPC      *xrpc.Client
	ChatRPC   *xrpc.Client

	stopPolling atomic.Pointer[context.CancelFunc]

	// CommSync: the current access token and PDS of the clients
	// (commsync_net.go).
	session *commsyncSession
	// CommSync: metaLock guards every read and write of the login
	// metadata and its Save. The poll, the catch-up pass, the backfills,
	// and the token refresh run on different goroutines.
	metaLock sync.Mutex

	// CommSync: the catch-up pass (commsync_catchup.go). `stopped` is the
	// first write of Disconnect; no pass or poll starts after it.
	stopped        atomic.Bool
	catchUpLock    sync.Mutex
	catchUpRunning bool
	catchUpAgain   bool
	// catchUpRetry is the one timer of a retry after a pass that kept
	// conversations (catchUpLock). Disconnect stops it.
	catchUpRetry *time.Timer
	// catchUpFailures counts, per conversation, the passes in a row that
	// failed for that conversation. Only the running pass reads or writes
	// it; one pass runs at a time.
	catchUpFailures map[string]int
	pass            atomic.Pointer[passTracker]
	// logGuard counts the polls in a row that failed at the same log event.
	logGuard logEventGuard
}

var _ bridgev2.NetworkAPI = (*BlueskyClient)(nil)

func (b *BlueskyClient) Connect(ctx context.Context) {
	b.stopped.Store(false)
	b.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnecting})
	err := b.refreshToken(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to refresh token")
		b.UserLogin.BridgeState.Send(b.tokenErrorState(err))
		return
	}
	// CommSync: every connect (the start and each reconnect) runs a
	// catch-up pass from the watermark. It replaces the upstream inbox
	// fetch, which read the first 20 conversations only.
	b.requestCatchUp("connect")
	go b.startPolling()
}

// tokenErrorState is the bridge state of a failed token refresh. A token
// that Bluesky refused for good (an app password that was revoked, a
// refresh token that expired) needs a new sign-in; anything else is
// retried by the bridge (`unknown_error_auto_reconnect`).
func (b *BlueskyClient) tokenErrorState(err error) status.BridgeState {
	switch xrpcErrorName(err) {
	case "ExpiredToken", "InvalidToken", "AuthenticationRequired", "AccountTakedown", "AccountDeactivated":
		return status.BridgeState{StateEvent: status.StateBadCredentials, Error: "bsky-token-invalid"}
	}
	if code := xrpcStatusOf(err); code == 401 {
		return status.BridgeState{StateEvent: status.StateBadCredentials, Error: "bsky-token-invalid"}
	}
	return status.BridgeState{StateEvent: status.StateUnknownError, Error: "bsky-token-refresh-failed"}
}

func (b *BlueskyClient) refreshToken(ctx context.Context) error {
	// The client is dumb and doesn't know how to use the refresh token itself,
	// so make a new client that has the refresh token in the access token slot.
	// CommSync: the refresh reads the session under metaLock, and uses a
	// client of its own: the session transport of the login clients would
	// put the access token in place of the refresh token.
	var current xrpc.AuthInfo
	var host string
	b.withMeta(func(meta *UserLoginMetadata) {
		if meta.Auth != nil {
			current = *meta.Auth
		}
		host = meta.Host
	})
	if pds := commsyncPDSOf(host); pds != "" {
		host = pds
	} else {
		host = commsyncEntryway
	}
	refreshClient := &xrpc.Client{
		Client: commsyncPublicClient(),
		Auth: &xrpc.AuthInfo{
			AccessJwt:  current.RefreshJwt,
			RefreshJwt: current.RefreshJwt,
			Handle:     current.Handle,
			Did:        current.Did,
		},
		Host:      host,
		UserAgent: b.XRPC.UserAgent,
		Headers:   b.XRPC.Headers,
	}
	resp, err := atproto.ServerRefreshSession(ctx, refreshClient)
	if err != nil {
		return err
	}
	// TODO check account status in response
	if resp.Did != current.Did {
		return fmt.Errorf("DID changed from %s to %s", current.Did, resp.Did)
	}
	log := zerolog.Ctx(ctx)
	newHost := ""
	if resp.DidDoc != nil {
		ident, err := parseDIDDoc(resp.DidDoc)
		if err != nil {
			log.Warn().Err(err).Msg("Failed to parse DID doc")
		} else if ident != nil {
			// CommSync: only an https PDS on a public address.
			newHost = commsyncPDSOf(ident.PDSEndpoint())
			if newHost == "" && ident.PDSEndpoint() != "" {
				log.Warn().Msg("The DID document names a PDS that the bridge may not use; keeping the old one")
			}
		}
	}
	err = b.saveMeta(ctx, func(meta *UserLoginMetadata) bool {
		next := current
		next.RefreshJwt = resp.RefreshJwt
		next.AccessJwt = resp.AccessJwt
		if resp.Handle != current.Handle {
			log.Debug().
				Str("old_handle", current.Handle).
				Str("new_handle", resp.Handle).
				Msg("Handle changed")
			next.Handle = resp.Handle
			b.UserLogin.RemoteName = resp.Handle
			b.UserLogin.RemoteProfile.Username = resp.Handle
		}
		// A new struct: a Save on another goroutine never reads a half
		// written session.
		meta.Auth = &next
		if newHost != "" && meta.Host != newHost {
			log.Debug().
				Str("old_pds", meta.Host).
				Str("new_pds", newHost).
				Msg("PDS endpoint changed")
			meta.Host = newHost
		}
		b.session.set(meta.Host, next.AccessJwt)
		return true
	})
	if err != nil {
		return fmt.Errorf("failed to save refreshed login: %w", err)
	}
	return nil
}

// withMeta runs fn with the login metadata under metaLock.
func (b *BlueskyClient) withMeta(fn func(meta *UserLoginMetadata)) {
	b.metaLock.Lock()
	defer b.metaLock.Unlock()
	fn(b.UserLogin.Metadata.(*UserLoginMetadata))
}

// saveMeta changes the login metadata and saves the login, both under
// metaLock. fn returns false when it changed nothing; then nothing is
// saved.
func (b *BlueskyClient) saveMeta(ctx context.Context, fn func(meta *UserLoginMetadata) bool) error {
	b.metaLock.Lock()
	defer b.metaLock.Unlock()
	if !fn(b.UserLogin.Metadata.(*UserLoginMetadata)) {
		return nil
	}
	return b.UserLogin.Save(ctx)
}

const PollInterval = 5 * time.Second

func (b *BlueskyClient) nextAccessTokenExpiry() time.Time {
	parsedJWT, err := jwt.Parse([]byte(b.session.accessToken()), jwt.WithVerify(false))
	if err != nil {
		return time.Now().Add(10 * time.Minute)
	}
	return parsedJWT.Expiration()
}

func (b *BlueskyClient) fetchInbox(ctx context.Context) error {
	const limit = 20
	// TODO support paginating list
	chats, err := chat.ConvoListConvos(ctx, b.ChatRPC, "", limit, "", "")
	if err != nil {
		return err
	}
	for _, chatInfo := range chats.Convos {
		var latestMessageTS time.Time
		if chatInfo.LastMessage != nil {
			if chatInfo.LastMessage.ConvoDefs_MessageView != nil {
				latestMessageTS, _ = syntax.ParseDatetimeTime(chatInfo.LastMessage.ConvoDefs_MessageView.SentAt)
			} else if chatInfo.LastMessage.ConvoDefs_DeletedMessageView != nil {
				latestMessageTS, _ = syntax.ParseDatetimeTime(chatInfo.LastMessage.ConvoDefs_DeletedMessageView.SentAt)
			}
		}
		b.UserLogin.QueueRemoteEvent(&simplevent.ChatResync{
			EventMeta: simplevent.EventMeta{
				Type: bridgev2.RemoteEventChatResync,
				LogContext: func(c zerolog.Context) zerolog.Context {
					return c.Str("chat_id", chatInfo.Id)
				},
				PortalKey:    b.makePortalKey(chatInfo.Id),
				CreatePortal: true,
			},
			ChatInfo:            b.wrapChatInfo(ctx, chatInfo),
			LatestMessageTS:     latestMessageTS,
			BundledBackfillData: chatInfo,
		})
	}
	return nil
}

func (b *BlueskyClient) startPolling() {
	ctx, cancel := context.WithCancel(context.Background())
	oldCancel := b.stopPolling.Swap(&cancel)
	if oldCancel != nil {
		(*oldCancel)()
	}
	log := b.UserLogin.Log.With().Str("action", "bluesky polling").Logger()
	ctx = log.WithContext(ctx)
	log.Info().Time("next_token_expiry", b.nextAccessTokenExpiry()).Msg("Starting polling")
	ticker := time.NewTicker(PollInterval)
	safetyTicker := time.NewTicker(CatchUpSafetyInterval)
	defer safetyTicker.Stop()
	expiryTimer := time.NewTimer(time.Until(b.nextAccessTokenExpiry()) - 2*time.Minute)
	defer func() {
		ticker.Stop()
		log.Debug().Msg("Stopped polling")
	}()
	ctxDone := ctx.Done()
	isErroring := true
	for {
		err := b.pollOnce(ctx)
		if err != nil {
			isErroring = true
			log.Err(err).Msg("Failed to poll for messages")
			b.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateTransientDisconnect,
				Error:      "bsky-poll-failed",
			})
			// TODO sleep with backoff
		} else if isErroring {
			isErroring = false
			b.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
			// CommSync: the poll came back after an error. Whatever the
			// gap held is read from the watermark.
			b.requestCatchUp("poll recovered")
		}
		select {
		case <-safetyTicker.C:
			b.requestCatchUp("safety timer")
			continue
		case <-ticker.C:
		case <-expiryTimer.C:
			err = b.refreshToken(ctx)
			if err != nil {
				log.Err(err).Msg("Failed to refresh token")
				expiryTimer.Reset(30 * time.Second)
				b.UserLogin.BridgeState.Send(b.tokenErrorState(err))
			} else {
				nextExpiry := b.nextAccessTokenExpiry()
				log.Debug().Time("next_expiry", nextExpiry).Msg("Refreshed token")
				expiryTimer.Reset(time.Until(nextExpiry) - 2*time.Minute)
				b.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
			}
		case <-ctxDone:
			return
		}
	}
}

// pollOnce reads the chat log from the saved cursor until it is empty.
//
// CommSync: the cursor moves only past events that the bridge handled
// (portal_event_buffer 0 makes QueueRemoteEvent wait for the handler).
// An event that failed stops the page; the next poll reads it again,
// and the message id drops what was already stored. An event that fails
// in LogEventFailureLimit polls in a row, for a reason that is not a
// server outage, is skipped: the poll goes on with the other
// conversations, and a catch-up pass reads the conversation of that event
// again (logEventGuard). A cursor that Bluesky refuses is dropped, and
// the catch-up pass reads the gap and sets a new cursor.
func (b *BlueskyClient) pollOnce(ctx context.Context) error {
	log := zerolog.Ctx(ctx)
	for page := 0; ; page++ {
		if b.stopped.Load() {
			return nil
		}
		var cursor string
		var invalid bool
		b.withMeta(func(meta *UserLoginMetadata) {
			cursor, invalid = meta.Cursor, meta.CursorInvalid
		})
		if invalid {
			// The catch-up pass sets a new cursor; wait for it.
			return nil
		}
		resp, err := chat.ConvoGetLog(ctx, b.ChatRPC, cursor)
		if err != nil {
			if cursor != "" && xrpcStatusOf(err) == 400 {
				log.Warn().Str("error_name", xrpcErrorName(err)).Msg("Bluesky refused the log cursor, catching up from the watermark")
				serr := b.saveMeta(ctx, func(meta *UserLoginMetadata) bool {
					if meta.Cursor != cursor {
						// A catch-up pass set a new cursor meanwhile.
						return false
					}
					meta.Cursor = ""
					meta.CursorInvalid = true
					return true
				})
				if serr != nil {
					log.Err(serr).Msg("Failed to save the dropped cursor")
				}
				b.requestCatchUp("log cursor refused")
				return nil
			}
			return err
		}
		for _, evt := range resp.Logs {
			err := b.HandleEvent(ctx, evt)
			if err == nil {
				b.logGuard.ok(logEventKeyOf(evt))
				continue
			}
			if !b.logGuard.skip(logEventKeyOf(evt), isTransientError(err)) {
				return err
			}
			log.Warn().Err(err).Str("convo_id", logEventConvoOf(evt)).
				Msg("A log event failed in every recent poll; the poll skips it, and a catch-up pass reads its conversation again")
			b.requestCatchUp("log event skipped")
		}
		if resp.Cursor == nil || *resp.Cursor == cursor {
			return nil
		}
		next := *resp.Cursor
		if err := b.saveMeta(ctx, func(meta *UserLoginMetadata) bool {
			if meta.Cursor != cursor || meta.CursorInvalid {
				// A refused cursor or a catch-up pass changed it meanwhile.
				return false
			}
			meta.Cursor = next
			return true
		}); err != nil {
			log.Err(err).Msg("Failed to save updated polling cursor")
			return err
		}
		if len(resp.Logs) == 0 {
			return nil
		}
	}
}

func (b *BlueskyClient) Disconnect() {
	// CommSync: the stop flag is the first write of a teardown.
	b.stopped.Store(true)
	b.catchUpLock.Lock()
	if b.catchUpRetry != nil {
		b.catchUpRetry.Stop()
		b.catchUpRetry = nil
	}
	b.catchUpLock.Unlock()
	stop := b.stopPolling.Swap(nil)
	if stop != nil {
		(*stop)()
	}
}

func (b *BlueskyClient) IsLoggedIn() bool {
	return b.XRPC.Auth != nil
}

func (b *BlueskyClient) LogoutRemote(ctx context.Context) {
	if b.XRPC.Auth != nil {
		err := atproto.ServerDeleteSession(ctx, b.XRPC)
		if err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to delete session")
		}
	}
}

func (b *BlueskyClient) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	return b.IsLoggedIn() && string(parseUserID(userID)) == b.XRPC.Auth.Did
}
