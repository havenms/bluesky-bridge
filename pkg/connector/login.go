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
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/xrpc"
	"github.com/lestrrat-go/jwx/v2/jwt"
	"github.com/rs/zerolog"
	"go.mau.fi/util/l10n"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/status"
)

var loginFlows = []bridgev2.LoginFlow{{
	Name:        msgFlowPasswordName.Message(),
	Description: msgFlowPasswordDescription.Message(),
	ID:          "password",
}}

func (b *BlueskyConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return loginFlows
}

func (b *BlueskyConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	if flowID != "password" {
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
	return &PasswordLogin{User: user}, nil
}

type PasswordLogin struct {
	User *bridgev2.User
}

var _ bridgev2.LoginProcessUserInput = (*PasswordLogin)(nil)

func (p *PasswordLogin) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	return &bridgev2.LoginStep{
		Type:   bridgev2.LoginStepTypeUserInput,
		StepID: "fi.mau.bluesky.password",
		UserInputParams: &bridgev2.LoginUserInputParams{
			// CommSync: no server field. The server is found from the
			// handle (commsyncHostOf).
			Fields: []bridgev2.LoginInputDataField{{
				Type:           bridgev2.LoginInputFieldTypeUsername,
				ID:             "username",
				Name:           msgFieldUsernameName.Message(),
				Description:    msgFieldUsernameDescription.Message(),
				Placeholder:    l10n.Unlocalized("alice.bsky.social"),
				AutofillDomain: "bsky.app",
			}, {
				Type:           bridgev2.LoginInputFieldTypePassword,
				ID:             "password",
				Name:           msgFieldPasswordName.Message(),
				Description:    msgFieldPasswordDescription.Message(),
				AutofillDomain: "bsky.app",
			}},
		},
	}, nil
}

func (p *PasswordLogin) Cancel() {}

func parseDIDDoc(doc *any) (*identity.Identity, error) {
	docBytes, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal DID doc: %w", err)
	}
	var parsedDoc identity.DIDDocument
	err = json.Unmarshal(docBytes, &parsedDoc)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal DID doc: %w", err)
	}
	ident := identity.ParseIdentity(&parsedDoc)
	return &ident, nil
}

func (p *PasswordLogin) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	identifier := strings.TrimPrefix(strings.TrimSpace(input["username"]), "@")
	// CommSync: the step has no server field, and a `domain` value that
	// a caller sends anyway is not read. The server comes from the handle.
	host := commsyncHostOf(ctx, identifier)
	cli := &xrpc.Client{
		// CommSync: a client that dials public addresses only
		// (commsync_net.go): the host comes from the person's handle.
		Client:    commsyncPublicClient(),
		Host:      host,
		UserAgent: &mautrix.DefaultUserAgent,
	}
	resp, err := atproto.ServerCreateSession(ctx, cli, &atproto.ServerCreateSession_Input{
		AuthFactorToken: nil,
		Identifier:      identifier,
		Password:        input["password"],
	})
	if err != nil {
		// CommSync: the error text never holds the password; only the
		// error name and the status are logged.
		zerolog.Ctx(ctx).Debug().Str("error_name", xrpcErrorName(err)).Int("status", xrpcStatusOf(err)).Msg("Bluesky refused the sign-in")
		switch {
		case xrpcStatusOf(err) == 429:
			return nil, ErrCommSyncRateLimited
		case xrpcErrorName(err) == "AuthFactorTokenRequired":
			// Only a main password asks for an email code. An app
			// password never does.
			return nil, ErrCommSyncMainPassword
		case xrpcStatusOf(err) == 401 || xrpcErrorName(err) == "AuthenticationRequired":
			// The same step again: the person checks what they typed.
			step, _ := p.Start(ctx)
			step.Instructions = l10n.Unlocalized("Incorrect handle or app password")
			return step, nil
		}
		return nil, fmt.Errorf("failed to create session: %w", err)
	}
	// CommSync: only an app password with access to direct messages. A
	// main password, or an app password without that box, is signed out
	// again at once and never stored.
	if scopeErr := commsyncCheckScope(resp.AccessJwt); scopeErr != nil {
		dropCli := &xrpc.Client{Client: cli.Client, Host: cli.Host, UserAgent: cli.UserAgent, Auth: &xrpc.AuthInfo{
			AccessJwt: resp.RefreshJwt, RefreshJwt: resp.RefreshJwt, Handle: resp.Handle, Did: resp.Did,
		}}
		if derr := atproto.ServerDeleteSession(ctx, dropCli); derr != nil {
			zerolog.Ctx(ctx).Warn().Str("error_name", xrpcErrorName(derr)).Msg("Failed to delete the refused session")
		}
		return nil, scopeErr
	}
	ident, err := parseDIDDoc(resp.DidDoc)
	if err != nil {
		return nil, err
	}
	// CommSync: only an https PDS on a public address; else the host
	// that took the sign-in.
	pdsEndpoint := commsyncPDSOf(ident.PDSEndpoint())
	if pdsEndpoint == "" {
		pdsEndpoint = cli.Host
	} else {
		zerolog.Ctx(ctx).Debug().Str("new_pds", pdsEndpoint).Msg("Login response contained PDS endpoint")
	}
	ul, err := p.User.NewLogin(ctx, &database.UserLogin{
		ID:         makeUserLoginID(resp.Did),
		RemoteName: resp.Handle,
		RemoteProfile: status.RemoteProfile{
			Email:    ptr.Val(resp.Email),
			Username: resp.Handle,
		},
		Metadata: &UserLoginMetadata{
			Host: pdsEndpoint,
			Auth: &xrpc.AuthInfo{
				AccessJwt:  resp.AccessJwt,
				RefreshJwt: resp.RefreshJwt,
				Handle:     resp.Handle,
				Did:        resp.Did,
			},
		},
	}, &bridgev2.NewLoginParams{
		DeleteOnConflict: true,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to save new login: %w", err)
	}
	ul.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnecting})
	go func(ctx context.Context) {
		bc := ul.Client.(*BlueskyClient)
		// CommSync: the first catch-up pass reads every conversation.
		bc.requestCatchUp("login")
		bc.startPolling()
	}(context.WithoutCancel(ctx))
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeComplete,
		StepID:       "fi.mau.bluesky.complete",
		Instructions: msgStepCompleteInstructions.Render(l10n.Params{"handle": resp.Handle}),
		CompleteParams: &bridgev2.LoginCompleteParams{
			UserLoginID: ul.ID,
			UserLogin:   ul,
		},
	}, nil
}

// CommSync sign-in errors. The errcodes are the contract with the
// CommSync server (apps/server/src/providers/bluesky/manifest.ts).
var (
	ErrCommSyncMainPassword = bridgev2.RespError{
		ErrCode:    "FI.MAU.BLUESKY.NOT_APP_PASSWORD",
		Err:        "Use an app password with access to direct messages, not the account password",
		StatusCode: http.StatusForbidden,
	}
	ErrCommSyncNoDMAccess = bridgev2.RespError{
		ErrCode:    "FI.MAU.BLUESKY.APP_PASSWORD_NO_DM",
		Err:        "This app password has no access to direct messages",
		StatusCode: http.StatusForbidden,
	}
	ErrCommSyncRateLimited = bridgev2.RespError{
		ErrCode:    "FI.MAU.BLUESKY.RATE_LIMITED",
		Err:        "Bluesky rate limited the sign-in",
		StatusCode: http.StatusTooManyRequests,
	}
)

// commsyncCheckScope reads the scope of a new session's access token.
// The PDS gives `com.atproto.appPassPrivileged` to an app password with
// direct-message access, `com.atproto.appPass` to one without, and
// `com.atproto.access` to the account password. An unknown scope passes;
// the first chat call then shows whether it works.
func commsyncCheckScope(accessJwt string) error {
	tok, err := jwt.Parse([]byte(accessJwt), jwt.WithVerify(false), jwt.WithValidate(false))
	if err != nil {
		return nil
	}
	raw, ok := tok.Get("scope")
	if !ok {
		return nil
	}
	switch raw {
	case "com.atproto.access":
		return ErrCommSyncMainPassword
	case "com.atproto.appPass":
		return ErrCommSyncNoDMAccess
	}
	return nil
}

// commsyncHostOf is the PDS of a handle, or the bsky.social entryway for
// an email address, a handle that does not resolve, or a PDS that the
// bridge may not use (not https, or not a public address:
// commsyncPDSOf). The entryway signs in every account that Bluesky
// hosts. The handle lookup itself dials public addresses only
// (commsyncDirectory).
func commsyncHostOf(ctx context.Context, identifier string) string {
	handle, err := syntax.ParseHandle(identifier)
	if err != nil {
		return commsyncEntryway
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ident, err := commsyncDirectory.LookupHandle(lookupCtx, handle)
	if err != nil || ident == nil {
		return commsyncEntryway
	}
	if pds := commsyncPDSOf(ident.PDSEndpoint()); pds != "" {
		return pds
	}
	return commsyncEntryway
}
