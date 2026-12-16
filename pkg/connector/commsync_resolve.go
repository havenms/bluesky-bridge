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

import (
	"context"
	"fmt"
	"strings"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
)

var _ bridgev2.IdentifierResolvingNetworkAPI = (*BlueskyClient)(nil)

// ResolveIdentifier finds a person by handle ("hana.bsky.social", with or
// without "@"), by DID, or by the user id of a ghost ("plc-<id>").
//
// CommSync: with createChat, it opens the conversation with
// chat.bsky.convo.getConvoForMembers, which sends nothing to the person.
// The first message that the person sees is the first message we send.
func (b *BlueskyClient) ResolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	did, err := b.didOf(ctx, identifier)
	if err != nil {
		return nil, err
	}
	userID, err := makeUserIDFromString(did)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", bridgev2.ErrResolveIdentifierTryNext, err)
	}
	ghost, err := b.Main.Bridge.GetGhostByID(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("failed to get ghost: %w", err)
	}
	resp := &bridgev2.ResolveIdentifierResponse{Ghost: ghost, UserID: userID}
	if !createChat {
		return resp, nil
	}
	var convo *chat.ConvoGetConvoForMembers_Output
	err = withRetry(ctx, func() (err error) {
		convo, err = chat.ConvoGetConvoForMembers(ctx, b.ChatRPC, []string{did})
		return
	})
	if err != nil {
		return nil, fmt.Errorf("failed to open the conversation: %w", err)
	}
	resp.Chat = &bridgev2.CreateChatResponse{
		PortalKey:  b.makePortalKey(convo.Convo.Id),
		PortalInfo: b.wrapChatInfo(ctx, convo.Convo),
	}
	for _, member := range convo.Convo.Members {
		if member.Did == did {
			resp.UserInfo = &bridgev2.UserInfo{
				Identifiers: []string{member.Did, fmt.Sprintf("bluesky:%s", member.Handle)},
				Name:        ptr.Ptr(b.Main.Config.FormatDisplayname(ptr.Val(member.DisplayName), member.Handle, member.Did)),
				Avatar:      b.wrapAvatar(ptr.Val(member.Avatar)),
			}
		}
	}
	return resp, nil
}

func (b *BlueskyClient) didOf(ctx context.Context, identifier string) (string, error) {
	id := strings.TrimPrefix(strings.TrimSpace(identifier), "@")
	if strings.HasPrefix(id, "did:") {
		if _, err := syntax.ParseDID(id); err != nil {
			return "", fmt.Errorf("%w: %s", bridgev2.ErrResolveIdentifierTryNext, err)
		}
		return id, nil
	}
	if strings.HasPrefix(id, "plc-") || strings.HasPrefix(id, "web-") {
		return string(parseUserID(makeUserIDFromParts(id))), nil
	}
	handle, err := syntax.ParseHandle(id)
	if err != nil {
		return "", fmt.Errorf("%w: not a Bluesky handle", bridgev2.ErrResolveIdentifierTryNext)
	}
	out, err := atproto.IdentityResolveHandle(ctx, b.XRPC, handle.Normalize().String())
	if err != nil {
		return "", fmt.Errorf("%w: handle not found", bridgev2.ErrResolveIdentifierTryNext)
	}
	return out.Did, nil
}
