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
//
// The bridge database drops a message it already holds (by message id,
// with aggressive deduplication), so a pass after a crash is safe.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/xrpc"
	"github.com/rs/zerolog"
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

// pagePause paces two page requests of one pass. Bluesky limits a
// session that reads fast; a pass never stops early, it only waits.
var pagePause = 250 * time.Millisecond

// passTracker counts the forward backfills that a pass started and the
// ones that finished. A pass succeeds only when the two counts match and
// no backfill failed.
type passTracker struct {
	started  atomic.Int64
	finished atomic.Int64
	failed   atomic.Bool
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
	meta := b.UserLogin.Metadata.(*UserLoginMetadata)
	var since time.Time
	if meta.Watermark > 0 {
		since = time.UnixMilli(meta.Watermark).Add(-watermarkSkew)
	}
	tracker := &passTracker{}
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
	resynced := 0
	for _, convo := range changed {
		if b.stopped.Load() {
			return errors.New("stopped")
		}
		res := b.UserLogin.QueueRemoteEvent(b.chatResyncOf(ctx, convo, lastActivityOf(convo)))
		if !res.Success && !res.Ignored {
			return fmt.Errorf("resync conversation: %w", resultErr(res))
		}
		resynced++
	}
	if tracker.failed.Load() || tracker.started.Load() != tracker.finished.Load() {
		return fmt.Errorf("a conversation backfill did not finish (%d of %d)",
			tracker.finished.Load(), tracker.started.Load())
	}
	if b.stopped.Load() {
		return errors.New("stopped")
	}
	meta.Watermark = start.UnixMilli()
	// A getLog cursor that Bluesky refused is replaced by the newest
	// conversation rev of this pass: the log continues from there, and
	// this pass already read everything before it.
	if meta.Cursor == "" && meta.CursorInvalid && maxRev != "" {
		meta.Cursor = maxRev
		meta.CursorInvalid = false
	}
	if err := b.UserLogin.Save(ctx); err != nil {
		return fmt.Errorf("save watermark: %w", err)
	}
	log.Info().
		Str("reason", reason).
		Int("resynced", resynced).
		Time("watermark", start).
		Dur("took", time.Since(start)).
		Msg("Catch-up pass finished")
	return nil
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
