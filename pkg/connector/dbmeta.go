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
	"github.com/bluesky-social/indigo/xrpc"
	"maunium.net/go/mautrix/bridgev2/database"
)

func (b *BlueskyConnector) GetDBMetaTypes() database.MetaTypes {
	return database.MetaTypes{
		Portal:   nil,
		Ghost:    nil,
		Message:  nil,
		Reaction: nil,
		UserLogin: func() any {
			return &UserLoginMetadata{}
		},
	}
}

type UserLoginMetadata struct {
	Auth   *xrpc.AuthInfo `json:"auth"`
	Host   string         `json:"host"`
	Cursor string         `json:"cursor"`

	// CommSync: the start time (Unix ms) of the last full, successful
	// catch-up pass (commsync_catchup.go). Zero: no pass finished yet.
	Watermark int64 `json:"commsync_watermark_ms,omitempty"`
	// CommSync: Bluesky refused Cursor. The poll waits until a catch-up
	// pass sets a new one.
	CursorInvalid bool `json:"commsync_cursor_invalid,omitempty"`
}
