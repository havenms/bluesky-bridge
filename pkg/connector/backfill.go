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
	"slices"
	"time"

	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
)

var _ bridgev2.BackfillingNetworkAPI = (*BlueskyClient)(nil)

// FetchMessages is the forward backfill of one conversation.
//
// CommSync: it pages chat.bsky.convo.getMessages (newest first) back to
// the anchor, the newest message the bridge already holds, with no cap.
// With no anchor (a new conversation) it reads up to params.Count
// messages (backfill.max_initial_messages). A catch-up pass counts each
// call and its completion per conversation (passTracker): a call that
// fails or never completes keeps that conversation for the next pass.
func (b *BlueskyClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if !params.Forward {
		return nil, fmt.Errorf("backward backfill is not yet supported")
	}
	convoID := parsePortalID(params.Portal.ID)
	tracker := b.pass.Load()
	if tracker != nil {
		tracker.start(convoID)
	}
	resp, err := b.fetchForward(ctx, params)
	if err != nil {
		if tracker != nil {
			tracker.fail(convoID, err)
		}
		return nil, err
	}
	if tracker != nil {
		resp.CompleteCallback = func() { tracker.finish(convoID) }
	}
	return resp, nil
}

func (b *BlueskyClient) fetchForward(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	log := zerolog.Ctx(ctx)
	convoID := parsePortalID(params.Portal.ID)
	var anchorID string
	if params.AnchorMessage != nil {
		_, anchorID = parseMessageID(params.AnchorMessage.ID)
	}
	var since time.Time
	b.withMeta(func(meta *UserLoginMetadata) {
		if meta.Watermark > 0 {
			since = time.UnixMilli(meta.Watermark).Add(-watermarkSkew)
		}
	})
	get := func(cursor string) (page *chat.ConvoGetMessages_Output, err error) {
		err = withRetry(ctx, func() (err error) {
			page, err = chat.ConvoGetMessages(ctx, b.ChatRPC, convoID, cursor, listPageSize)
			return
		})
		return
	}
	var anchorTS time.Time
	if params.AnchorMessage != nil {
		anchorTS = params.AnchorMessage.Timestamp
	}
	views, err := messagesBackTo(ctx, get, pageStop{
		anchorID:  anchorID,
		anchorTS:  anchorTS,
		hasAnchor: params.AnchorMessage != nil,
		since:     since,
		count:     params.Count,
	})
	if err != nil {
		return nil, err
	}
	collected := make([]*bridgev2.BackfillMessage, 0, len(views))
	for _, msg := range views {
		sender, sentAt, msgID, msgData, err := b.parseMessageDetails(msg.ConvoDefs_MessageView, msg.ConvoDefs_DeletedMessageView)
		if err != nil {
			log.Err(err).Msg("Failed to parse message details")
			continue
		}
		data, err := convertMessage(ctx, params.Portal, params.Portal.Bridge.Bot, msgData)
		if err != nil {
			log.Err(err).Msg("Failed to convert message")
			continue
		}
		collected = append(collected, &bridgev2.BackfillMessage{
			ConvertedMessage: data,
			Sender:           sender,
			ID:               makeMessageID(params.Portal.ID, msgID),
			Timestamp:        sentAt,
			StreamOrder:      sentAt.UnixMilli(),
		})
	}
	slices.Reverse(collected)
	chatInfo, ok := params.BundledData.(*chat.ConvoDefs_ConvoView)
	return &bridgev2.FetchMessagesResponse{
		Messages: collected,
		Forward:  true,
		MarkRead: ok && chatInfo != nil && chatInfo.UnreadCount == 0,
		// Messages from the live log can share the range: drop each one
		// the database already holds, by id.
		AggressiveDeduplication: true,
	}, nil
}

// pageStop says where messagesBackTo stops.
type pageStop struct {
	// The newest message the bridge holds, when it holds one.
	hasAnchor bool
	anchorID  string
	anchorTS  time.Time
	// With no anchor: at least count messages, and every message at or
	// after since (the login's watermark, minus the skew).
	since time.Time
	count int
}

// messagesBackTo pages a conversation (newest first) and returns its
// messages newest first, back to the stop. With an anchor it stops at
// the anchor's id, or at the first message older than the anchor, with
// no cap. It never stops early otherwise: only a failed request ends it.
func messagesBackTo(
	ctx context.Context,
	get func(cursor string) (*chat.ConvoGetMessages_Output, error),
	stop pageStop,
) ([]*chat.ConvoGetMessages_Output_Messages_Elem, error) {
	var out []*chat.ConvoGetMessages_Output_Messages_Elem
	cursor := ""
	for {
		page, err := get(cursor)
		if err != nil {
			return nil, err
		}
		for _, msg := range page.Messages {
			id, sentAt := messageIDAndTime(msg)
			if stop.hasAnchor && (id == stop.anchorID || (!sentAt.IsZero() && sentAt.Before(stop.anchorTS))) {
				return out, nil
			}
			out = append(out, msg)
			if !stop.hasAnchor && stop.count > 0 && len(out) >= stop.count &&
				(stop.since.IsZero() || (!sentAt.IsZero() && sentAt.Before(stop.since))) {
				return out, nil
			}
		}
		if page.Cursor == nil || *page.Cursor == "" || *page.Cursor == cursor || len(page.Messages) == 0 {
			return out, nil
		}
		cursor = *page.Cursor
		if err := sleepCtx(ctx, pagePause); err != nil {
			return nil, err
		}
	}
}

func messageIDAndTime(msg *chat.ConvoGetMessages_Output_Messages_Elem) (string, time.Time) {
	var id, sentAt string
	switch {
	case msg.ConvoDefs_MessageView != nil:
		id, sentAt = msg.ConvoDefs_MessageView.Id, msg.ConvoDefs_MessageView.SentAt
	case msg.ConvoDefs_DeletedMessageView != nil:
		id, sentAt = msg.ConvoDefs_DeletedMessageView.Id, msg.ConvoDefs_DeletedMessageView.SentAt
	}
	ts, _ := syntax.ParseDatetimeTime(sentAt)
	return id, ts
}
