package daemon

import "encoding/json"

// ProtocolVersion identifies the framing version. Bump when wire format changes.
const ProtocolVersion = 1

// SocketName is the Unix socket basename inside the store directory.
const SocketName = "daemon.sock"

// PIDName is the daemon PID file basename inside the store directory.
const PIDName = "daemon.pid"

// Request is the first line a client sends on a new connection.
type Request struct {
	V          int             `json:"v"`
	CLIVersion string          `json:"cli_version"`
	Method     string          `json:"method"`
	Params     json.RawMessage `json:"params,omitempty"`
	Stream     bool            `json:"stream,omitempty"`
}

// Envelope is the final frame in every response (success or error). This mirrors
// the envelope shape used by internal/out so both direct and forwarded responses
// carry the same JSON structure.
type Envelope struct {
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data,omitempty"`
	Error   *string         `json:"error"`
}

// StreamFrame is an intermediate frame delivered on streaming methods. The
// final response is always an Envelope; stream frames come before it.
type StreamFrame struct {
	Stream string          `json:"stream"`
	Data   json.RawMessage `json:"data,omitempty"`
}

// Method names. Keep them flat and namespaced with dots.
const (
	MethodAuthStatus          = "auth.status"
	MethodAuthLogout          = "auth.logout"
	MethodSendText            = "send.text"
	MethodSendFile            = "send.file"
	MethodSyncRun             = "sync.run"
	MethodHistoryBackfill     = "history.backfill"
	MethodMediaDownload       = "media.download"
	MethodContactsRefresh     = "contacts.refresh"
	MethodContactsSearch      = "contacts.search"
	MethodContactsShow        = "contacts.show"
	MethodContactsAliasSet    = "contacts.alias.set"
	MethodContactsAliasRemove = "contacts.alias.rm"
	MethodContactsTagAdd      = "contacts.tags.add"
	MethodContactsTagRemove   = "contacts.tags.rm"
	MethodGroupsRefresh       = "groups.refresh"
	MethodGroupsList          = "groups.list"
	MethodGroupsInfo          = "groups.info"
	MethodGroupsRename        = "groups.rename"
	MethodGroupsParticipants  = "groups.participants"
	MethodGroupsInviteGet     = "groups.invite.get"
	MethodGroupsInviteRevoke  = "groups.invite.revoke"
	MethodGroupsJoin          = "groups.join"
	MethodGroupsLeave         = "groups.leave"
	MethodMessagesList        = "messages.list"
	MethodMessagesSearch      = "messages.search"
	MethodMessagesShow        = "messages.show"
	MethodMessagesContext     = "messages.context"
	MethodChatsList           = "chats.list"
	MethodChatsShow           = "chats.show"
)
