package daemon

import (
	"time"

	"github.com/steipete/wacli/internal/store"
)

// -- send --

type SendTextParams struct {
	To      string `json:"to"`
	Message string `json:"message"`
}

type SendTextResult struct {
	Sent bool   `json:"sent"`
	To   string `json:"to"`
	ID   string `json:"id"`
}

type SendFileParams struct {
	To       string `json:"to"`
	FilePath string `json:"file_path"`
	Filename string `json:"filename,omitempty"`
	Caption  string `json:"caption,omitempty"`
	Mime     string `json:"mime,omitempty"`
}

type SendFileResult struct {
	Sent bool              `json:"sent"`
	To   string            `json:"to"`
	ID   string            `json:"id"`
	File map[string]string `json:"file"`
}

// -- auth --

type AuthStatusResult struct {
	Authenticated bool `json:"authenticated"`
}

type AuthLogoutResult struct {
	LoggedOut bool `json:"logged_out"`
}

// -- sync --

type SyncRunParams struct {
	Mode            string        `json:"mode"`
	IdleExit        time.Duration `json:"idle_exit"`
	MaxReconnect    time.Duration `json:"max_reconnect"`
	DownloadMedia   bool          `json:"download_media"`
	RefreshContacts bool          `json:"refresh_contacts"`
	RefreshGroups   bool          `json:"refresh_groups"`
}

type SyncRunResult struct {
	Synced         bool  `json:"synced"`
	MessagesStored int64 `json:"messages_stored"`
}

// -- history --

type HistoryBackfillParams struct {
	Chat     string        `json:"chat"`
	Count    int           `json:"count"`
	Requests int           `json:"requests"`
	Wait     time.Duration `json:"wait"`
	IdleExit time.Duration `json:"idle_exit"`
}

type HistoryBackfillResult struct {
	ChatJID        string `json:"chat"`
	RequestsSent   int    `json:"requests_sent"`
	ResponsesSeen  int    `json:"responses_seen"`
	MessagesAdded  int64  `json:"messages_added"`
	MessagesSynced int64  `json:"messages_synced"`
}

// -- media --

type MediaDownloadParams struct {
	Chat   string `json:"chat"`
	ID     string `json:"id"`
	Output string `json:"output,omitempty"`
}

type MediaDownloadResult struct {
	Chat         string `json:"chat"`
	ID           string `json:"id"`
	Path         string `json:"path"`
	Bytes        int64  `json:"bytes"`
	MediaType    string `json:"media_type"`
	MimeType     string `json:"mime_type"`
	Downloaded   bool   `json:"downloaded"`
	DownloadedAt string `json:"downloaded_at"`
}

// -- contacts --

type ContactsRefreshResult struct {
	Contacts int `json:"contacts"`
}

type ContactsSearchParams struct {
	Query string `json:"query"`
	Limit int    `json:"limit"`
}

type ContactsSearchResult struct {
	Contacts []store.Contact `json:"contacts"`
}

type ContactsShowParams struct {
	JID string `json:"jid"`
}

type ContactsAliasSetParams struct {
	JID   string `json:"jid"`
	Alias string `json:"alias"`
}

type ContactsAliasRemoveParams struct {
	JID string `json:"jid"`
}

type ContactsTagParams struct {
	JID string `json:"jid"`
	Tag string `json:"tag"`
}

// -- groups --

type GroupsRefreshResult struct {
	Groups int `json:"groups"`
}

type GroupsListParams struct {
	Query string `json:"query"`
	Limit int    `json:"limit"`
}

type GroupsListResult struct {
	Groups []store.Group `json:"groups"`
}

type GroupsInfoParams struct {
	JID string `json:"jid"`
}

type GroupsRenameParams struct {
	JID  string `json:"jid"`
	Name string `json:"name"`
}

type GroupsRenameResult struct {
	JID  string `json:"jid"`
	Name string `json:"name"`
}

type GroupsParticipantsParams struct {
	Action string   `json:"action"`
	JID    string   `json:"jid"`
	Users  []string `json:"users"`
}

type GroupsInviteParams struct {
	JID string `json:"jid"`
}

type GroupsInviteResult struct {
	JID     string `json:"jid"`
	Link    string `json:"link"`
	Revoked bool   `json:"revoked,omitempty"`
}

type GroupsJoinParams struct {
	Code string `json:"code"`
}

type GroupsJoinResult struct {
	JID    string `json:"jid"`
	Joined bool   `json:"joined"`
}

type GroupsLeaveParams struct {
	JID string `json:"jid"`
}

type GroupsLeaveResult struct {
	JID  string `json:"jid"`
	Left bool   `json:"left"`
}

// -- messages / chats (DB reads) --

type MessagesListParams struct {
	Chat   string `json:"chat"`
	Limit  int    `json:"limit"`
	After  string `json:"after,omitempty"`
	Before string `json:"before,omitempty"`
}

type MessagesListResult struct {
	Messages []store.Message `json:"messages"`
	FTS      bool            `json:"fts"`
}

type MessagesSearchParams struct {
	Query  string `json:"query"`
	Chat   string `json:"chat"`
	From   string `json:"from"`
	Limit  int    `json:"limit"`
	After  string `json:"after,omitempty"`
	Before string `json:"before,omitempty"`
	Type   string `json:"type,omitempty"`
}

type MessagesSearchResult struct {
	Messages []store.Message `json:"messages"`
	FTS      bool            `json:"fts"`
}

type MessagesShowParams struct {
	Chat string `json:"chat"`
	ID   string `json:"id"`
}

type MessagesContextParams struct {
	Chat   string `json:"chat"`
	ID     string `json:"id"`
	Before int    `json:"before"`
	After  int    `json:"after"`
}

type ChatsListParams struct {
	Query string `json:"query"`
	Limit int    `json:"limit"`
}

type ChatsListResult struct {
	Chats []store.Chat `json:"chats"`
}

type ChatsShowParams struct {
	JID string `json:"jid"`
}
