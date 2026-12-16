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
	"slices"
	"strings"

	appbsky "github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

// expandLinkFacets writes the full address of each link facet in place
// of the text it covers, when the text is a shortened form of it. Facet
// offsets are UTF-8 byte offsets. A facet out of range is skipped.
func expandLinkFacets(text string, facets []*appbsky.RichtextFacet) string {
	type span struct {
		start, end int
		uri        string
	}
	var spans []span
	for _, f := range facets {
		if f == nil || f.Index == nil {
			continue
		}
		start, end := int(f.Index.ByteStart), int(f.Index.ByteEnd)
		if start < 0 || end > len(text) || start >= end {
			continue
		}
		for _, feat := range f.Features {
			if feat == nil || feat.RichtextFacet_Link == nil {
				continue
			}
			uri := feat.RichtextFacet_Link.Uri
			shown := text[start:end]
			if uri == "" || shown == uri {
				continue
			}
			bare := strings.TrimPrefix(strings.TrimPrefix(uri, "https://"), "http://")
			short := strings.TrimSuffix(strings.TrimSuffix(shown, "..."), "…")
			if !strings.HasPrefix(bare, short) && !strings.HasPrefix(uri, short) {
				// The text is a label, not a short form: keep it and
				// add the address after it.
				spans = append(spans, span{start, end, shown + " (" + uri + ")"})
			} else {
				spans = append(spans, span{start, end, uri})
			}
		}
	}
	if len(spans) == 0 {
		return text
	}
	slices.SortFunc(spans, func(a, b span) int { return b.start - a.start })
	lastStart := len(text) + 1
	for _, s := range spans {
		if s.end > lastStart {
			continue
		}
		text = text[:s.start] + s.uri + text[s.end:]
		lastStart = s.start
	}
	return text
}

// embeddedPostLink is the bsky.app link of a post shared in a message, or "".
func embeddedPostLink(msg *chat.ConvoDefs_MessageView) string {
	if msg.Embed == nil || msg.Embed.EmbedRecord_View == nil || msg.Embed.EmbedRecord_View.Record == nil {
		return ""
	}
	rec := msg.Embed.EmbedRecord_View.Record
	var uri string
	switch {
	case rec.EmbedRecord_ViewRecord != nil:
		uri = rec.EmbedRecord_ViewRecord.Uri
	case rec.EmbedRecord_ViewNotFound != nil:
		uri = rec.EmbedRecord_ViewNotFound.Uri
	case rec.EmbedRecord_ViewBlocked != nil:
		uri = rec.EmbedRecord_ViewBlocked.Uri
	case rec.EmbedRecord_ViewDetached != nil:
		uri = rec.EmbedRecord_ViewDetached.Uri
	default:
		return ""
	}
	aturi, err := syntax.ParseATURI(uri)
	if err != nil {
		return ""
	}
	if aturi.Collection().String() != "app.bsky.feed.post" || aturi.RecordKey() == "" {
		return ""
	}
	return "https://bsky.app/profile/" + aturi.Authority().String() + "/post/" + aturi.RecordKey().String()
}
