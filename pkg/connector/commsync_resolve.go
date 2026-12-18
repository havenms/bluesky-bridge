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
	appbsky "github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
)

var (
	_ bridgev2.IdentifierResolvingNetworkAPI = (*BlueskyClient)(nil)
	_ bridgev2.UserSearchingNetworkAPI       = (*BlueskyClient)(nil)
)

// searchLimit is the most people one search returns.
const searchLimit = 10

// SearchUsers finds people by name or handle with Bluesky's typeahead
// (app.bsky.actor.searchActorsTypeahead), the search of the Bluesky app's
// new-chat screen. A handle or a DID resolves the one person first.
func (b *BlueskyClient) SearchUsers(ctx context.Context, query string) ([]*bridgev2.ResolveIdentifierResponse, error) {
	q := strings.TrimPrefix(strings.TrimSpace(query), "@")
	if q == "" {
		return nil, nil
	}
	// The exact hit carries no profile, and a ghost the bridge has not met
	// has no name. Read the profile, so the top result shows the name,
	// handle, and picture, never a bare id. When the profile read fails,
	// the typeahead entry of the same person, which carries the profile,
	// takes the top place instead.
	exact, err := b.ResolveIdentifier(ctx, q, false)
	if err != nil {
		exact = nil
	}
	if exact != nil {
		exact.UserInfo = b.profileInfoOf(ctx, string(parseUserID(exact.UserID)))
	}
	var found *appbsky.ActorSearchActorsTypeahead_Output
	err = withRetry(ctx, func() (err error) {
		found, err = appbsky.ActorSearchActorsTypeahead(ctx, b.XRPC, searchLimit, q, "")
		return
	})
	if err != nil {
		if exact != nil {
			return []*bridgev2.ResolveIdentifierResponse{exact}, nil
		}
		return nil, fmt.Errorf("search failed: %w", err)
	}
	var out []*bridgev2.ResolveIdentifierResponse
	seen := map[string]bool{}
	if exact != nil && exact.UserInfo != nil {
		out = append(out, exact)
		seen[string(exact.UserID)] = true
	}
	for _, actor := range found.Actors {
		userID, err := makeUserIDFromString(actor.Did)
		if err != nil || seen[string(userID)] {
			continue
		}
		seen[string(userID)] = true
		ghost, err := b.Main.Bridge.GetGhostByID(ctx, userID)
		if err != nil {
			return nil, fmt.Errorf("failed to get ghost: %w", err)
		}
		hit := &bridgev2.ResolveIdentifierResponse{
			Ghost:  ghost,
			UserID: userID,
			UserInfo: &bridgev2.UserInfo{
				Identifiers: []string{actor.Did, fmt.Sprintf("bluesky:%s", actor.Handle)},
				Name:        ptr.Ptr(b.Main.Config.FormatDisplayname(ptr.Val(actor.DisplayName), actor.Handle, actor.Did)),
				Avatar:      b.wrapAvatar(ptr.Val(actor.Avatar)),
			},
		}
		if exact != nil && userID == exact.UserID {
			// The exact person, with the profile the typeahead gave: first.
			out = append([]*bridgev2.ResolveIdentifierResponse{hit}, out...)
		} else {
			out = append(out, hit)
		}
		if len(out) >= searchLimit {
			break
		}
	}
	if exact != nil && !seen[string(exact.UserID)] {
		// No profile anywhere: the exact hit still comes first.
		out = append([]*bridgev2.ResolveIdentifierResponse{exact}, out...)
	}
	return out, nil
}

// profileInfoOf is the public profile of one DID as bridge user info, or
// nil when Bluesky did not answer.
func (b *BlueskyClient) profileInfoOf(ctx context.Context, did string) *bridgev2.UserInfo {
	var prof *appbsky.ActorDefs_ProfileViewDetailed
	err := withRetry(ctx, func() (err error) {
		prof, err = appbsky.ActorGetProfile(ctx, b.XRPC, did)
		return
	})
	if err != nil || prof == nil {
		return nil
	}
	return &bridgev2.UserInfo{
		Identifiers: []string{prof.Did, fmt.Sprintf("bluesky:%s", prof.Handle)},
		Name:        ptr.Ptr(b.Main.Config.FormatDisplayname(ptr.Val(prof.DisplayName), prof.Handle, prof.Did)),
		Avatar:      b.wrapAvatar(ptr.Val(prof.Avatar)),
	}
}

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
