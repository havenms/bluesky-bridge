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
// call and its completion (passTracker): a call that fails or never
// completes keeps the watermark where it was.
func (b *BlueskyClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if !params.Forward {
		return nil, fmt.Errorf("backward backfill is not yet supported")
	}
	tracker := b.pass.Load()
	if tracker != nil {
		tracker.started.Add(1)
	}
	resp, err := b.fetchForward(ctx, params)
	if err != nil {
		if tracker != nil {
			tracker.failed.Store(true)
		}
		return nil, err
	}
	if tracker != nil {
		resp.CompleteCallback = func() { tracker.finished.Add(1) }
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
	if meta, ok := b.UserLogin.Metadata.(*UserLoginMetadata); ok && meta.Watermark > 0 {
		since = time.UnixMilli(meta.Watermark).Add(-watermarkSkew)
	}
	var collected []*bridgev2.BackfillMessage
	cursor := ""
	reachedAnchor := false
	for !reachedAnchor {
		var page *chat.ConvoGetMessages_Output
		err := withRetry(ctx, func() (err error) {
			page, err = chat.ConvoGetMessages(ctx, b.ChatRPC, convoID, cursor, listPageSize)
			return
		})
		if err != nil {
			return nil, err
		}
		for _, msg := range page.Messages {
			sender, sentAt, msgID, msgData, err := b.parseMessageDetails(msg.ConvoDefs_MessageView, msg.ConvoDefs_DeletedMessageView)
			if err != nil {
				log.Err(err).Msg("Failed to parse message details")
				continue
			}
			if params.AnchorMessage != nil && (msgID == anchorID || sentAt.Before(params.AnchorMessage.Timestamp)) {
				reachedAnchor = true
				break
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
			// A conversation with no stored message: at least Count
			// messages, and every message since the watermark. So a
			// conversation that began during a gap comes in whole.
			if params.AnchorMessage == nil && params.Count > 0 && len(collected) >= params.Count &&
				(since.IsZero() || sentAt.Before(since)) {
				reachedAnchor = true
				break
			}
		}
		if reachedAnchor || page.Cursor == nil || *page.Cursor == "" || *page.Cursor == cursor || len(page.Messages) == 0 {
			break
		}
		cursor = *page.Cursor
		if err := sleepCtx(ctx, pagePause); err != nil {
			return nil, err
		}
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
