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

// The catch-up pass: no message is missed after any gap.
//
// The live stream is chat.bsky.convo.getLog from the saved cursor. The
// catch-up pass is the guarantee behind it:
//
//  1. A watermark per login (UserLoginMetadata.Watermark): the START
//     time of the last full, successful pass. Never a count or a window.
//  2. Three triggers: every Connect (start and reconnect), every
//     recovery of the getLog poll after an error, and a slow safety
//     timer (CatchUpSafetyInterval).
//  3. A pass pages chat.bsky.convo.listConvos until a whole page is
//     older than the watermark. Each changed conversation gets a
//     ChatResync, whose forward backfill (FetchMessages) pages
//     chat.bsky.convo.getMessages back to the newest message the bridge
//     already holds, with no cap. The watermark moves only after every
//     resync and every backfill of the pass finished.
//  4. One pass per login at a time. A trigger during a pass runs one
//     more pass after it. Disconnect sets the stop flag first.
//  5. One conversation never stops the others. The pass resyncs every
//     changed conversation and keeps the ones that failed: the resync
//     failed, the backfill failed or did not finish, or the conversation
//     still has no room after its resync. The watermark waits for a kept
//     conversation, and the pass runs again after CatchUpRetrySoon. A
//     conversation that fails for a reason of its own in
//     ConvoFailureLimit passes in a row is left out with a warning, so
//     the watermark can move. A failure that is a server outage (the
//     homeserver or Bluesky is down, a rate limit) never counts toward
//     that limit: the conversation waits for the servers.
//  6. A refused getLog cursor comes back from the conversation list of
//     the pass, also when a conversation failed and also when the login
//     has no conversation: the live log never waits for the watermark.
//
// The bridge database drops a message it already holds (by message id,
// with aggressive deduplication), so a pass after a crash is safe.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/xrpc"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/simplevent"
)

// CatchUpSafetyInterval is the slow safety timer of the catch-up pass.
const CatchUpSafetyInterval = 30 * time.Minute

// watermarkSkew is subtracted from the watermark when a pass compares a
// conversation's last activity with it: a clock between our box and
// Bluesky that differs by a few minutes must not skip a conversation.
const watermarkSkew = 10 * time.Minute

// listPageSize is the page size of listConvos and getMessages (the
// lexicon maximum).
const listPageSize = 100

// ConvoFailureLimit is how many passes in a row one conversation may fail
// for a reason of its own before a pass leaves it out.
const ConvoFailureLimit = 3

// CatchUpRetrySoon is the wait before the next pass when a pass kept
// conversations that failed.
const CatchUpRetrySoon = time.Minute

// errNoRoom is the failure of a conversation that has no room after its
// resync: its messages cannot reach the homeserver yet.
var errNoRoom = errors.New("the conversation has no room")

// pagePause paces two page requests of one pass. Bluesky limits a
// session that reads fast; a pass never stops early, it only waits.
var pagePause = 250 * time.Millisecond

// passTracker counts, per conversation, the forward backfills that a
// pass started and the ones that finished, and keeps the error of one
// that failed. A conversation passes only when the two counts match and
// no backfill failed.
type passTracker struct {
	mu     sync.Mutex
	convos map[string]*convoBackfill
}

type convoBackfill struct {
	started, finished int
	err               error
}

func newPassTracker() *passTracker {
	return &passTracker{convos: map[string]*convoBackfill{}}
}

func (t *passTracker) of(convoID string) *convoBackfill {
	c := t.convos[convoID]
	if c == nil {
		c = &convoBackfill{}
		t.convos[convoID] = c
	}
	return c
}

func (t *passTracker) start(convoID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.of(convoID).started++
}

func (t *passTracker) finish(convoID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.of(convoID).finished++
}

func (t *passTracker) fail(convoID string, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.of(convoID).err = err
}

// result is nil when every backfill of the conversation finished.
func (t *passTracker) result(convoID string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	c := t.convos[convoID]
	switch {
	case c == nil:
		return nil
	case c.err != nil:
		return fmt.Errorf("backfill: %w", c.err)
	case c.started != c.finished:
		return fmt.Errorf("a backfill did not finish (%d of %d)", c.finished, c.started)
	}
	return nil
}

// convoVerdict says what a pass does with one conversation that failed.
type convoVerdict int

const (
	// convoKept: the watermark waits for it, and the next pass tries again.
	convoKept convoVerdict = iota
	// convoLeftOut: it failed in ConvoFailureLimit passes in a row; the
	// pass leaves it out.
	convoLeftOut
)

// judgeFailure counts one failed pass of a conversation in failures and
// says what the pass does with it. A server outage never counts. PURE.
func judgeFailure(failures map[string]int, convoID string, err error) convoVerdict {
	if isTransientError(err) {
		return convoKept
	}
	failures[convoID]++
	if failures[convoID] >= ConvoFailureLimit {
		delete(failures, convoID)
		return convoLeftOut
	}
	return convoKept
}

// requestCatchUp starts a pass, or marks one more pass when a pass runs.
func (b *BlueskyClient) requestCatchUp(reason string) {
	if b.stopped.Load() {
		return
	}
	b.catchUpLock.Lock()
	if b.catchUpRunning {
		b.catchUpAgain = true
		b.catchUpLock.Unlock()
		return
	}
	b.catchUpRunning = true
	b.catchUpLock.Unlock()
	go b.runCatchUps(reason)
}

// scheduleCatchUpRetry starts one more pass after CatchUpRetrySoon. It
// keeps one timer per login: a second call before the timer fires
// changes nothing.
func (b *BlueskyClient) scheduleCatchUpRetry() {
	if b.stopped.Load() {
		return
	}
	b.catchUpLock.Lock()
	defer b.catchUpLock.Unlock()
	if b.catchUpRetry != nil {
		return
	}
	b.catchUpRetry = time.AfterFunc(CatchUpRetrySoon, func() {
		b.catchUpLock.Lock()
		b.catchUpRetry = nil
		b.catchUpLock.Unlock()
		b.requestCatchUp("retry of kept conversations")
	})
}

func (b *BlueskyClient) runCatchUps(reason string) {
	log := b.UserLogin.Log.With().Str("action", "bluesky catch-up").Logger()
	ctx := log.WithContext(b.Main.Bridge.BackgroundCtx)
	for {
		if b.stopped.Load() {
			break
		}
		err := b.catchUpOnce(ctx, reason)
		if err != nil {
			// The watermark stays where it was. The next trigger, at the
			// latest the safety timer, reads the same range again.
			log.Err(err).Str("reason", reason).Msg("Catch-up pass failed")
		}
		b.catchUpLock.Lock()
		if !b.catchUpAgain || b.stopped.Load() {
			b.catchUpRunning = false
			b.catchUpLock.Unlock()
			break
		}
		b.catchUpAgain = false
		b.catchUpLock.Unlock()
		reason = "trigger during the last pass"
	}
}

// lastActivityOf is the sent time of a conversation's last message, or
// the zero time when the conversation shows none.
func lastActivityOf(convo *chat.ConvoDefs_ConvoView) time.Time {
	if convo.LastMessage == nil {
		return time.Time{}
	}
	var sentAt string
	if convo.LastMessage.ConvoDefs_MessageView != nil {
		sentAt = convo.LastMessage.ConvoDefs_MessageView.SentAt
	} else if convo.LastMessage.ConvoDefs_DeletedMessageView != nil {
		sentAt = convo.LastMessage.ConvoDefs_DeletedMessageView.SentAt
	}
	ts, _ := syntax.ParseDatetimeTime(sentAt)
	return ts
}

func (b *BlueskyClient) catchUpOnce(ctx context.Context, reason string) error {
	log := zerolog.Ctx(ctx)
	start := time.Now()
	var since time.Time
	b.withMeta(func(meta *UserLoginMetadata) {
		if meta.Watermark > 0 {
			since = time.UnixMilli(meta.Watermark).Add(-watermarkSkew)
		}
	})
	tracker := newPassTracker()
	b.pass.Store(tracker)
	defer b.pass.CompareAndSwap(tracker, nil)

	list := func(cursor string) (resp *chat.ConvoListConvos_Output, err error) {
		err = withRetry(ctx, func() (err error) {
			resp, err = chat.ConvoListConvos(ctx, b.ChatRPC, cursor, listPageSize, "", "")
			return
		})
		return
	}
	changed, maxRev, err := changedConvosSince(ctx, list, since, b.stopped.Load)
	if err != nil {
		return err
	}
	// A getLog cursor that Bluesky refused is replaced by the newest
	// conversation rev of the list ("" for a login with no conversation:
	// getLog then starts from now). The list holds every conversation
	// that changed before that rev, and the watermark covers a
	// conversation that fails below, so the live log comes back now and
	// never waits for the whole pass.
	if err := b.saveMeta(ctx, func(meta *UserLoginMetadata) bool {
		if !meta.CursorInvalid {
			return false
		}
		meta.Cursor = maxRev
		meta.CursorInvalid = false
		return true
	}); err != nil {
		return fmt.Errorf("save the log cursor: %w", err)
	}
	if b.catchUpFailures == nil {
		b.catchUpFailures = map[string]int{}
	}
	resynced, kept, leftOut := 0, 0, 0
	var keptErr error
	for _, convo := range changed {
		if b.stopped.Load() {
			return errors.New("stopped")
		}
		err := b.resyncConvo(ctx, tracker, convo)
		if err == nil {
			delete(b.catchUpFailures, convo.Id)
			resynced++
			continue
		}
		if judgeFailure(b.catchUpFailures, convo.Id, err) == convoLeftOut {
			log.Warn().Err(err).Str("chat_id", convo.Id).Int("passes", ConvoFailureLimit).
				Msg("A conversation failed in every recent catch-up pass; this pass leaves it out")
			leftOut++
			continue
		}
		log.Debug().Err(err).Str("chat_id", convo.Id).Msg("A conversation failed; the next pass tries it again")
		kept++
		keptErr = err
	}
	if kept > 0 {
		// The watermark waits for the kept conversations.
		b.scheduleCatchUpRetry()
		return fmt.Errorf("%d conversations kept for the next pass: %w", kept, keptErr)
	}
	if b.stopped.Load() {
		return errors.New("stopped")
	}
	if err := b.saveMeta(ctx, func(meta *UserLoginMetadata) bool {
		meta.Watermark = start.UnixMilli()
		return true
	}); err != nil {
		return fmt.Errorf("save watermark: %w", err)
	}
	log.Info().
		Str("reason", reason).
		Int("resynced", resynced).
		Int("left_out", leftOut).
		Time("watermark", start).
		Dur("took", time.Since(start)).
		Msg("Catch-up pass finished")
	return nil
}

// resyncConvo resyncs one conversation and checks that everything of it
// reached the homeserver: the resync, its room, and its backfills.
func (b *BlueskyClient) resyncConvo(ctx context.Context, tracker *passTracker, convo *chat.ConvoDefs_ConvoView) error {
	res := b.UserLogin.QueueRemoteEvent(b.chatResyncOf(ctx, convo, lastActivityOf(convo)))
	if !res.Success && !res.Ignored {
		return fmt.Errorf("resync conversation: %w", resultErr(res))
	}
	portal, err := b.Main.Bridge.GetExistingPortalByKey(ctx, b.makePortalKey(convo.Id))
	if err != nil {
		return fmt.Errorf("read the portal: %w", err)
	}
	if portal == nil || portal.MXID == "" {
		return errNoRoom
	}
	return tracker.result(convo.Id)
}

func (b *BlueskyClient) chatResyncOf(ctx context.Context, convo *chat.ConvoDefs_ConvoView, last time.Time) *simplevent.ChatResync {
	return &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventChatResync,
			LogContext: func(c zerolog.Context) zerolog.Context {
				return c.Str("chat_id", convo.Id)
			},
			PortalKey:    b.makePortalKey(convo.Id),
			CreatePortal: true,
		},
		ChatInfo:            b.wrapChatInfo(ctx, convo),
		LatestMessageTS:     last,
		BundledBackfillData: convo,
	}
}

func resultErr(res bridgev2.EventHandlingResult) error {
	if res.Error != nil {
		return res.Error
	}
	return errors.New("event not handled")
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// retryAttempts bounds one request's retries. A request that still fails
// fails the pass; the watermark stays, and the next trigger reads the
// same range again. So a bound here never loses a message.
const retryAttempts = 8

// withRetry runs fn again after a rate limit (429) or a server error
// (5xx), with a backoff from 2 s to 60 s, or the reset time Bluesky gave.
func withRetry(ctx context.Context, fn func() error) error {
	backoff := 2 * time.Second
	var err error
	for attempt := 0; attempt < retryAttempts; attempt++ {
		err = fn()
		if err == nil {
			return nil
		}
		var xerr *xrpc.Error
		if !errors.As(err, &xerr) || (xerr.StatusCode != http.StatusTooManyRequests && xerr.StatusCode < 500) {
			return err
		}
		wait := backoff
		if xerr.Ratelimit != nil && !xerr.Ratelimit.Reset.IsZero() {
			wait = max(time.Until(xerr.Ratelimit.Reset), time.Second)
		}
		wait = min(wait, time.Minute)
		if serr := sleepCtx(ctx, wait); serr != nil {
			return serr
		}
		backoff = min(backoff*2, time.Minute)
	}
	return err
}

// xrpcErrorName is the atproto error name of err ("ExpiredToken"), or "".
func xrpcErrorName(err error) string {
	var xe *xrpc.XRPCError
	if errors.As(err, &xe) {
		return xe.ErrStr
	}
	return ""
}

// xrpcStatusOf is the HTTP status of an xrpc error, or 0.
func xrpcStatusOf(err error) int {
	var xerr *xrpc.Error
	if errors.As(err, &xerr) {
		return xerr.StatusCode
	}
	return 0
}

// changedConvosSince pages the conversation list until a whole page is
// older than `since` (all of it when `since` is zero), and returns every
// conversation whose last message is at or after `since`, or that shows
// no last message. It also returns the newest conversation rev it saw.
// It never stops early: only a failed request or a stop ends it.
func changedConvosSince(
	ctx context.Context,
	list func(cursor string) (*chat.ConvoListConvos_Output, error),
	since time.Time,
	stopped func() bool,
) ([]*chat.ConvoDefs_ConvoView, string, error) {
	var changed []*chat.ConvoDefs_ConvoView
	var cursor, maxRev string
	for {
		if stopped() {
			return nil, "", errors.New("stopped")
		}
		resp, err := list(cursor)
		if err != nil {
			return nil, "", fmt.Errorf("list conversations: %w", err)
		}
		pageIsOld := !since.IsZero() && len(resp.Convos) > 0
		for _, convo := range resp.Convos {
			if convo.Rev > maxRev {
				maxRev = convo.Rev
			}
			last := lastActivityOf(convo)
			if !since.IsZero() && !last.IsZero() && last.Before(since) {
				continue
			}
			pageIsOld = false
			changed = append(changed, convo)
		}
		if pageIsOld || resp.Cursor == nil || *resp.Cursor == "" || *resp.Cursor == cursor {
			return changed, maxRev, nil
		}
		cursor = *resp.Cursor
		if err := sleepCtx(ctx, pagePause); err != nil {
			return nil, "", err
		}
	}
}

// isTransientError is true for a failure of the servers, not of one
// conversation: a network error, a timeout, a rate limit, or a server
// error of Bluesky or of the homeserver.
func isTransientError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	if code := xrpcStatusOf(err); code == http.StatusTooManyRequests || code >= 500 {
		return true
	}
	var httpErr mautrix.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.Response == nil || httpErr.Response.StatusCode == http.StatusTooManyRequests || httpErr.Response.StatusCode >= 500
	}
	var respErr mautrix.RespError
	if errors.As(err, &respErr) {
		return respErr.StatusCode == http.StatusTooManyRequests || respErr.StatusCode >= 500
	}
	return false
}

// LogEventFailureLimit is how many polls in a row one log event may fail
// before the poll skips it.
const LogEventFailureLimit = 3

// logEventGuard counts the polls in a row that failed at the same log
// event. The poll goroutine uses it; a lock keeps an old poll goroutine
// that still ends safe.
type logEventGuard struct {
	mu    sync.Mutex
	key   string
	fails int
}

// ok clears the count when the event that failed before went through.
func (g *logEventGuard) ok(key string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.key == key {
		g.key, g.fails = "", 0
	}
}

// skip counts one failure of the event, and is true when the poll skips
// it: it failed in LogEventFailureLimit polls in a row, for a reason that
// is not a server outage. A server outage stops every conversation the
// same way, so the poll waits for the servers instead.
func (g *logEventGuard) skip(key string, transient bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if transient {
		return false
	}
	if g.key != key {
		g.key, g.fails = key, 0
	}
	g.fails++
	if g.fails < LogEventFailureLimit {
		return false
	}
	g.key, g.fails = "", 0
	return true
}

// logEventKeyOf names one log event: its conversation and its rev.
func logEventKeyOf(evt *chat.ConvoGetLog_Output_Logs_Elem) string {
	if m := evt.ConvoDefs_LogCreateMessage; m != nil {
		return m.ConvoId + "/" + m.Rev
	}
	return ""
}

// logEventConvoOf is the conversation id of one log event, or "".
func logEventConvoOf(evt *chat.ConvoGetLog_Output_Logs_Elem) string {
	if m := evt.ConvoDefs_LogCreateMessage; m != nil {
		return m.ConvoId
	}
	return ""
}
