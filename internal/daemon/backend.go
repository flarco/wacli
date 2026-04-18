package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	appPkg "github.com/steipete/wacli/internal/app"
	"github.com/steipete/wacli/internal/lock"
	"github.com/steipete/wacli/internal/store"
	"github.com/steipete/wacli/internal/wa"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

// Backend is the uniform interface the cmd/wacli layer uses for both local
// (direct-App) and daemon-forwarded execution. Every method corresponds to one
// RPC method, but the shapes are the wacli-native types (not the daemon param
// structs) so callers don't need to marshal/unmarshal.
type Backend interface {
	// auth
	AuthStatus(ctx context.Context) (bool, error)
	AuthLogout(ctx context.Context) error

	// send
	SendText(ctx context.Context, to, message string) (toJID string, msgID string, err error)
	SendFile(ctx context.Context, to, filePath, filename, caption, mime string) (toJID string, msgID string, meta map[string]string, err error)

	// sync/history/media
	SyncRun(ctx context.Context, opts SyncRunParams, onProgress func(StreamFrame)) (SyncRunResult, error)
	HistoryBackfill(ctx context.Context, opts HistoryBackfillParams, onProgress func(StreamFrame)) (HistoryBackfillResult, error)
	MediaDownload(ctx context.Context, chat, id, output string) (MediaDownloadResult, error)

	// contacts
	ContactsRefresh(ctx context.Context) (int, error)
	ContactsSearch(ctx context.Context, query string, limit int) ([]store.Contact, error)
	ContactsShow(ctx context.Context, jid string) (store.Contact, error)
	ContactsAliasSet(ctx context.Context, jid, alias string) error
	ContactsAliasRemove(ctx context.Context, jid string) error
	ContactsTagAdd(ctx context.Context, jid, tag string) error
	ContactsTagRemove(ctx context.Context, jid, tag string) error

	// groups
	GroupsRefresh(ctx context.Context) (int, error)
	GroupsList(ctx context.Context, query string, limit int) ([]store.Group, error)
	GroupsInfo(ctx context.Context, jid string) (*types.GroupInfo, error)
	GroupsRename(ctx context.Context, jid, name string) error
	GroupsParticipants(ctx context.Context, action, jid string, users []string) ([]types.GroupParticipant, error)
	GroupsInviteGet(ctx context.Context, jid string) (string, error)
	GroupsInviteRevoke(ctx context.Context, jid string) (string, error)
	GroupsJoin(ctx context.Context, code string) (types.JID, error)
	GroupsLeave(ctx context.Context, jid string) error

	// messages / chats
	MessagesList(ctx context.Context, p MessagesListParams) (msgs []store.Message, fts bool, err error)
	MessagesSearch(ctx context.Context, p MessagesSearchParams) (msgs []store.Message, fts bool, err error)
	MessagesShow(ctx context.Context, chat, id string) (store.Message, error)
	MessagesContext(ctx context.Context, chat, id string, before, after int) ([]store.Message, error)
	ChatsList(ctx context.Context, query string, limit int) ([]store.Chat, error)
	ChatsShow(ctx context.Context, jid string) (store.Chat, error)

	Close() error
}

// --------------- localBackend ---------------

// LocalBackend drives *app.App directly, holding the store flock. It is used
// when no daemon is running on the store directory.
type LocalBackend struct {
	app  *appPkg.App
	lock *lock.Lock
	// connected tracks whether we already called a.Connect for this process,
	// so repeated calls are no-ops.
	connected bool
}

// NewLocalBackend opens an App, optionally acquires the store flock, and
// returns a ready LocalBackend. If the daemon is running on this store, the
// flock will fail — callers should use rpcBackend instead.
func NewLocalBackend(a *appPkg.App, lk *lock.Lock) *LocalBackend {
	return &LocalBackend{app: a, lock: lk}
}

func (b *LocalBackend) App() *appPkg.App { return b.app }

func (b *LocalBackend) Close() error {
	if b.app != nil {
		b.app.Close()
	}
	if b.lock != nil {
		_ = b.lock.Release()
	}
	return nil
}

func (b *LocalBackend) ensureConnected(ctx context.Context) error {
	if b.connected {
		return nil
	}
	if err := b.app.EnsureAuthed(); err != nil {
		return err
	}
	if err := b.app.Connect(ctx, false, nil); err != nil {
		return err
	}
	b.connected = true
	return nil
}

func (b *LocalBackend) AuthStatus(ctx context.Context) (bool, error) {
	if err := b.app.OpenWA(); err != nil {
		return false, err
	}
	return b.app.WA().IsAuthed(), nil
}

func (b *LocalBackend) AuthLogout(ctx context.Context) error {
	if err := b.ensureConnected(ctx); err != nil {
		return err
	}
	return b.app.WA().Logout(ctx)
}

func (b *LocalBackend) SendText(ctx context.Context, to, message string) (string, string, error) {
	if err := b.ensureConnected(ctx); err != nil {
		return "", "", err
	}
	toJID, err := wa.ParseUserOrJID(to)
	if err != nil {
		return "", "", err
	}
	msgID, err := b.app.WA().SendText(ctx, toJID, message)
	if err != nil {
		return "", "", err
	}
	now := time.Now().UTC()
	chatName := b.app.WA().ResolveChatName(ctx, toJID, "")
	_ = b.app.DB().UpsertChat(toJID.String(), kindOfJID(toJID), chatName, now)
	_ = b.app.DB().UpsertMessage(store.UpsertMessageParams{
		ChatJID: toJID.String(), ChatName: chatName, MsgID: string(msgID),
		SenderName: "me", Timestamp: now, FromMe: true, Text: message,
	})
	return toJID.String(), string(msgID), nil
}

func (b *LocalBackend) SendFile(ctx context.Context, to, filePath, filename, caption, mimeOverride string) (string, string, map[string]string, error) {
	if err := b.ensureConnected(ctx); err != nil {
		return "", "", nil, err
	}
	toJID, err := wa.ParseUserOrJID(to)
	if err != nil {
		return "", "", nil, err
	}
	id, meta, err := sendFileLocal(ctx, b.app, toJID, filePath, filename, caption, mimeOverride)
	if err != nil {
		return "", "", nil, err
	}
	return toJID.String(), id, meta, nil
}

func (b *LocalBackend) SyncRun(ctx context.Context, opts SyncRunParams, onProgress func(StreamFrame)) (SyncRunResult, error) {
	mode := appPkg.SyncMode(opts.Mode)
	if mode == "" {
		mode = appPkg.SyncModeOnce
	}
	res, err := b.app.Sync(ctx, appPkg.SyncOptions{
		Mode:            mode,
		AllowQR:         false,
		DownloadMedia:   opts.DownloadMedia,
		RefreshContacts: opts.RefreshContacts,
		RefreshGroups:   opts.RefreshGroups,
		IdleExit:        opts.IdleExit,
		MaxReconnect:    opts.MaxReconnect,
	})
	if err != nil {
		return SyncRunResult{}, err
	}
	return SyncRunResult{Synced: true, MessagesStored: res.MessagesStored}, nil
}

func (b *LocalBackend) HistoryBackfill(ctx context.Context, opts HistoryBackfillParams, onProgress func(StreamFrame)) (HistoryBackfillResult, error) {
	res, err := b.app.BackfillHistory(ctx, appPkg.BackfillOptions{
		ChatJID: opts.Chat, Count: opts.Count, Requests: opts.Requests,
		WaitPerRequest: opts.Wait, IdleExit: opts.IdleExit,
	})
	if err != nil {
		return HistoryBackfillResult{}, err
	}
	return HistoryBackfillResult{
		ChatJID: res.ChatJID, RequestsSent: res.RequestsSent, ResponsesSeen: res.ResponsesSeen,
		MessagesAdded: res.MessagesAdded, MessagesSynced: res.MessagesSynced,
	}, nil
}

func (b *LocalBackend) MediaDownload(ctx context.Context, chat, id, output string) (MediaDownloadResult, error) {
	if strings.TrimSpace(chat) == "" || strings.TrimSpace(id) == "" {
		return MediaDownloadResult{}, fmt.Errorf("--chat and --id are required")
	}
	info, err := b.app.DB().GetMediaDownloadInfo(chat, id)
	if err != nil {
		return MediaDownloadResult{}, err
	}
	if info.MediaType == "" || info.DirectPath == "" || len(info.MediaKey) == 0 {
		return MediaDownloadResult{}, fmt.Errorf("message has no downloadable media metadata (run `wacli sync` first)")
	}
	target, err := b.app.ResolveMediaOutputPath(info, output)
	if err != nil {
		return MediaDownloadResult{}, err
	}
	if err := b.ensureConnected(ctx); err != nil {
		return MediaDownloadResult{}, err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return MediaDownloadResult{}, err
	}
	bytes, err := b.app.WA().DownloadMediaToFile(ctx, info.DirectPath, info.FileEncSHA256, info.FileSHA256, info.MediaKey, info.FileLength, info.MediaType, "", target)
	if err != nil {
		return MediaDownloadResult{}, err
	}
	now := time.Now().UTC()
	_ = b.app.DB().MarkMediaDownloaded(info.ChatJID, info.MsgID, target, now)
	return MediaDownloadResult{
		Chat: info.ChatJID, ID: info.MsgID, Path: target, Bytes: bytes,
		MediaType: info.MediaType, MimeType: info.MimeType,
		Downloaded: true, DownloadedAt: now.Format(time.RFC3339Nano),
	}, nil
}

func (b *LocalBackend) ContactsRefresh(ctx context.Context) (int, error) {
	if err := b.app.OpenWA(); err != nil {
		return 0, err
	}
	cs, err := b.app.WA().GetAllContacts(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for jid, info := range cs {
		_ = b.app.DB().UpsertContact(jid.String(), jid.User, info.PushName, info.FullName, info.FirstName, info.BusinessName)
		n++
	}
	return n, nil
}

func (b *LocalBackend) ContactsSearch(ctx context.Context, query string, limit int) ([]store.Contact, error) {
	return b.app.DB().SearchContacts(query, limit)
}

func (b *LocalBackend) ContactsShow(ctx context.Context, jid string) (store.Contact, error) {
	return b.app.DB().GetContact(jid)
}

func (b *LocalBackend) ContactsAliasSet(ctx context.Context, jid, alias string) error {
	return b.app.DB().SetAlias(jid, alias)
}

func (b *LocalBackend) ContactsAliasRemove(ctx context.Context, jid string) error {
	return b.app.DB().RemoveAlias(jid)
}

func (b *LocalBackend) ContactsTagAdd(ctx context.Context, jid, tag string) error {
	return b.app.DB().AddTag(jid, tag)
}

func (b *LocalBackend) ContactsTagRemove(ctx context.Context, jid, tag string) error {
	return b.app.DB().RemoveTag(jid, tag)
}

func (b *LocalBackend) GroupsRefresh(ctx context.Context) (int, error) {
	if err := b.ensureConnected(ctx); err != nil {
		return 0, err
	}
	gs, err := b.app.WA().GetJoinedGroups(ctx)
	if err != nil {
		return 0, err
	}
	for _, g := range gs {
		if g == nil {
			continue
		}
		persistGroupInfo(b.app, g)
		_ = b.app.DB().UpsertChat(g.JID.String(), "group", g.GroupName.Name, time.Now())
	}
	return len(gs), nil
}

func (b *LocalBackend) GroupsList(ctx context.Context, query string, limit int) ([]store.Group, error) {
	return b.app.DB().ListGroups(query, limit)
}

func (b *LocalBackend) GroupsInfo(ctx context.Context, jidStr string) (*types.GroupInfo, error) {
	if err := b.ensureConnected(ctx); err != nil {
		return nil, err
	}
	gjid, err := types.ParseJID(jidStr)
	if err != nil {
		return nil, err
	}
	info, err := b.app.WA().GetGroupInfo(ctx, gjid)
	if err != nil {
		return nil, err
	}
	if info != nil {
		persistGroupInfo(b.app, info)
	}
	return info, nil
}

func (b *LocalBackend) GroupsRename(ctx context.Context, jidStr, name string) error {
	if err := b.ensureConnected(ctx); err != nil {
		return err
	}
	gjid, err := types.ParseJID(jidStr)
	if err != nil {
		return err
	}
	if err := b.app.WA().SetGroupName(ctx, gjid, name); err != nil {
		return err
	}
	if info, err := b.app.WA().GetGroupInfo(ctx, gjid); err == nil && info != nil {
		persistGroupInfo(b.app, info)
	}
	return nil
}

func (b *LocalBackend) GroupsParticipants(ctx context.Context, action, jidStr string, users []string) ([]types.GroupParticipant, error) {
	if err := b.ensureConnected(ctx); err != nil {
		return nil, err
	}
	gjid, err := types.ParseJID(jidStr)
	if err != nil {
		return nil, err
	}
	var jids []types.JID
	for _, u := range users {
		j, err := wa.ParseUserOrJID(u)
		if err != nil {
			return nil, err
		}
		jids = append(jids, j)
	}
	updated, err := b.app.WA().UpdateGroupParticipants(ctx, gjid, jids, wa.GroupParticipantAction(action))
	if err != nil {
		return nil, err
	}
	if info, err := b.app.WA().GetGroupInfo(ctx, gjid); err == nil && info != nil {
		persistGroupInfo(b.app, info)
	}
	return updated, nil
}

func (b *LocalBackend) GroupsInviteGet(ctx context.Context, jidStr string) (string, error) {
	if err := b.ensureConnected(ctx); err != nil {
		return "", err
	}
	gjid, err := types.ParseJID(jidStr)
	if err != nil {
		return "", err
	}
	return b.app.WA().GetGroupInviteLink(ctx, gjid, false)
}

func (b *LocalBackend) GroupsInviteRevoke(ctx context.Context, jidStr string) (string, error) {
	if err := b.ensureConnected(ctx); err != nil {
		return "", err
	}
	gjid, err := types.ParseJID(jidStr)
	if err != nil {
		return "", err
	}
	return b.app.WA().GetGroupInviteLink(ctx, gjid, true)
}

func (b *LocalBackend) GroupsJoin(ctx context.Context, code string) (types.JID, error) {
	if err := b.ensureConnected(ctx); err != nil {
		return types.JID{}, err
	}
	jid, err := b.app.WA().JoinGroupWithLink(ctx, code)
	if err != nil {
		return types.JID{}, err
	}
	if info, err := b.app.WA().GetGroupInfo(ctx, jid); err == nil && info != nil {
		persistGroupInfo(b.app, info)
	}
	return jid, nil
}

func (b *LocalBackend) GroupsLeave(ctx context.Context, jidStr string) error {
	if err := b.ensureConnected(ctx); err != nil {
		return err
	}
	gjid, err := types.ParseJID(jidStr)
	if err != nil {
		return err
	}
	return b.app.WA().LeaveGroup(ctx, gjid)
}

func (b *LocalBackend) MessagesList(ctx context.Context, p MessagesListParams) ([]store.Message, bool, error) {
	lp := store.ListMessagesParams{ChatJID: p.Chat, Limit: p.Limit}
	if a, err := parseOptionalTime(p.After); err != nil {
		return nil, false, err
	} else if a != nil {
		lp.After = a
	}
	if b2, err := parseOptionalTime(p.Before); err != nil {
		return nil, false, err
	} else if b2 != nil {
		lp.Before = b2
	}
	msgs, err := b.app.DB().ListMessages(lp)
	if err != nil {
		return nil, false, err
	}
	return msgs, b.app.DB().HasFTS(), nil
}

func (b *LocalBackend) MessagesSearch(ctx context.Context, p MessagesSearchParams) ([]store.Message, bool, error) {
	sp := store.SearchMessagesParams{
		Query: p.Query, ChatJID: p.Chat, From: p.From, Limit: p.Limit, Type: p.Type,
	}
	if a, err := parseOptionalTime(p.After); err != nil {
		return nil, false, err
	} else if a != nil {
		sp.After = a
	}
	if b2, err := parseOptionalTime(p.Before); err != nil {
		return nil, false, err
	} else if b2 != nil {
		sp.Before = b2
	}
	msgs, err := b.app.DB().SearchMessages(sp)
	if err != nil {
		return nil, false, err
	}
	return msgs, b.app.DB().HasFTS(), nil
}

func (b *LocalBackend) MessagesShow(ctx context.Context, chat, id string) (store.Message, error) {
	return b.app.DB().GetMessage(chat, id)
}

func (b *LocalBackend) MessagesContext(ctx context.Context, chat, id string, before, after int) ([]store.Message, error) {
	return b.app.DB().MessageContext(chat, id, before, after)
}

func (b *LocalBackend) ChatsList(ctx context.Context, query string, limit int) ([]store.Chat, error) {
	return b.app.DB().ListChats(query, limit)
}

func (b *LocalBackend) ChatsShow(ctx context.Context, jid string) (store.Chat, error) {
	return b.app.DB().GetChat(jid)
}

// sendFileLocal mirrors cmd/wacli/send_file.go's sendFile.
func sendFileLocal(ctx context.Context, a *appPkg.App, to types.JID, filePath, filename, caption, mimeOverride string) (string, map[string]string, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return "", nil, err
	}
	name := strings.TrimSpace(filename)
	if name == "" {
		name = filepath.Base(filePath)
	}
	mimeType := strings.TrimSpace(mimeOverride)
	if mimeType == "" {
		mimeType = mime.TypeByExtension(strings.ToLower(filepath.Ext(filePath)))
	}
	if mimeType == "" {
		sniff := data
		if len(sniff) > 512 {
			sniff = sniff[:512]
		}
		mimeType = http.DetectContentType(sniff)
	}
	mediaType := "document"
	uploadType, _ := wa.MediaTypeFromString("document")
	switch {
	case strings.HasPrefix(mimeType, "image/"):
		mediaType = "image"
		uploadType, _ = wa.MediaTypeFromString("image")
	case strings.HasPrefix(mimeType, "video/"):
		mediaType = "video"
		uploadType, _ = wa.MediaTypeFromString("video")
	case strings.HasPrefix(mimeType, "audio/"):
		mediaType = "audio"
		uploadType, _ = wa.MediaTypeFromString("audio")
	}
	up, err := a.WA().Upload(ctx, data, uploadType)
	if err != nil {
		return "", nil, err
	}
	now := time.Now().UTC()
	msg := &waProto.Message{}
	switch mediaType {
	case "image":
		msg.ImageMessage = &waProto.ImageMessage{
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath),
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256,
			FileLength: proto.Uint64(up.FileLength), Mimetype: proto.String(mimeType), Caption: proto.String(caption),
		}
	case "video":
		msg.VideoMessage = &waProto.VideoMessage{
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath),
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256,
			FileLength: proto.Uint64(up.FileLength), Mimetype: proto.String(mimeType), Caption: proto.String(caption),
		}
	case "audio":
		msg.AudioMessage = &waProto.AudioMessage{
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath),
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256,
			FileLength: proto.Uint64(up.FileLength), Mimetype: proto.String(mimeType), PTT: proto.Bool(false),
		}
	default:
		msg.DocumentMessage = &waProto.DocumentMessage{
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath),
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256,
			FileLength: proto.Uint64(up.FileLength), Mimetype: proto.String(mimeType),
			FileName: proto.String(name), Caption: proto.String(caption), Title: proto.String(name),
		}
	}
	id, err := a.WA().SendProtoMessage(ctx, to, msg)
	if err != nil {
		return "", nil, err
	}
	chatName := a.WA().ResolveChatName(ctx, to, "")
	_ = a.DB().UpsertChat(to.String(), kindOfJID(to), chatName, now)
	_ = a.DB().UpsertMessage(store.UpsertMessageParams{
		ChatJID: to.String(), ChatName: chatName, MsgID: id,
		SenderName: "me", Timestamp: now, FromMe: true, Text: caption,
		MediaType: mediaType, MediaCaption: caption, Filename: name, MimeType: mimeType,
		DirectPath: up.DirectPath, MediaKey: up.MediaKey, FileSHA256: up.FileSHA256,
		FileEncSHA256: up.FileEncSHA256, FileLength: up.FileLength,
	})
	return id, map[string]string{"name": name, "mime_type": mimeType, "media": mediaType}, nil
}

// --------------- RPCBackend ---------------

// RPCBackend forwards every call through a daemon.Client.
type RPCBackend struct {
	c *Client
}

func NewRPCBackend(c *Client) *RPCBackend { return &RPCBackend{c: c} }

func (r *RPCBackend) Close() error { return nil }

func (r *RPCBackend) call(method string, params any, out any) error {
	raw, err := r.c.Call(method, params)
	if err != nil {
		return err
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func (r *RPCBackend) callStream(method string, params any, onFrame func(StreamFrame), out any) error {
	raw, err := r.c.CallStream(method, params, onFrame)
	if err != nil {
		return err
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func (r *RPCBackend) AuthStatus(ctx context.Context) (bool, error) {
	var out AuthStatusResult
	if err := r.call(MethodAuthStatus, nil, &out); err != nil {
		return false, err
	}
	return out.Authenticated, nil
}

func (r *RPCBackend) AuthLogout(ctx context.Context) error {
	var out AuthLogoutResult
	return r.call(MethodAuthLogout, nil, &out)
}

func (r *RPCBackend) SendText(ctx context.Context, to, message string) (string, string, error) {
	var out SendTextResult
	if err := r.call(MethodSendText, SendTextParams{To: to, Message: message}, &out); err != nil {
		return "", "", err
	}
	return out.To, out.ID, nil
}

func (r *RPCBackend) SendFile(ctx context.Context, to, filePath, filename, caption, mime string) (string, string, map[string]string, error) {
	var out SendFileResult
	if err := r.call(MethodSendFile, SendFileParams{To: to, FilePath: filePath, Filename: filename, Caption: caption, Mime: mime}, &out); err != nil {
		return "", "", nil, err
	}
	return out.To, out.ID, out.File, nil
}

func (r *RPCBackend) SyncRun(ctx context.Context, p SyncRunParams, onProgress func(StreamFrame)) (SyncRunResult, error) {
	var out SyncRunResult
	if err := r.callStream(MethodSyncRun, p, onProgress, &out); err != nil {
		return SyncRunResult{}, err
	}
	return out, nil
}

func (r *RPCBackend) HistoryBackfill(ctx context.Context, p HistoryBackfillParams, onProgress func(StreamFrame)) (HistoryBackfillResult, error) {
	var out HistoryBackfillResult
	if err := r.callStream(MethodHistoryBackfill, p, onProgress, &out); err != nil {
		return HistoryBackfillResult{}, err
	}
	return out, nil
}

func (r *RPCBackend) MediaDownload(ctx context.Context, chat, id, output string) (MediaDownloadResult, error) {
	var out MediaDownloadResult
	if err := r.call(MethodMediaDownload, MediaDownloadParams{Chat: chat, ID: id, Output: output}, &out); err != nil {
		return MediaDownloadResult{}, err
	}
	return out, nil
}

func (r *RPCBackend) ContactsRefresh(ctx context.Context) (int, error) {
	var out ContactsRefreshResult
	if err := r.call(MethodContactsRefresh, nil, &out); err != nil {
		return 0, err
	}
	return out.Contacts, nil
}

func (r *RPCBackend) ContactsSearch(ctx context.Context, query string, limit int) ([]store.Contact, error) {
	var out ContactsSearchResult
	if err := r.call(MethodContactsSearch, ContactsSearchParams{Query: query, Limit: limit}, &out); err != nil {
		return nil, err
	}
	return out.Contacts, nil
}

func (r *RPCBackend) ContactsShow(ctx context.Context, jid string) (store.Contact, error) {
	var out store.Contact
	if err := r.call(MethodContactsShow, ContactsShowParams{JID: jid}, &out); err != nil {
		return store.Contact{}, err
	}
	return out, nil
}

func (r *RPCBackend) ContactsAliasSet(ctx context.Context, jid, alias string) error {
	return r.call(MethodContactsAliasSet, ContactsAliasSetParams{JID: jid, Alias: alias}, nil)
}

func (r *RPCBackend) ContactsAliasRemove(ctx context.Context, jid string) error {
	return r.call(MethodContactsAliasRemove, ContactsAliasRemoveParams{JID: jid}, nil)
}

func (r *RPCBackend) ContactsTagAdd(ctx context.Context, jid, tag string) error {
	return r.call(MethodContactsTagAdd, ContactsTagParams{JID: jid, Tag: tag}, nil)
}

func (r *RPCBackend) ContactsTagRemove(ctx context.Context, jid, tag string) error {
	return r.call(MethodContactsTagRemove, ContactsTagParams{JID: jid, Tag: tag}, nil)
}

func (r *RPCBackend) GroupsRefresh(ctx context.Context) (int, error) {
	var out GroupsRefreshResult
	if err := r.call(MethodGroupsRefresh, nil, &out); err != nil {
		return 0, err
	}
	return out.Groups, nil
}

func (r *RPCBackend) GroupsList(ctx context.Context, query string, limit int) ([]store.Group, error) {
	var out GroupsListResult
	if err := r.call(MethodGroupsList, GroupsListParams{Query: query, Limit: limit}, &out); err != nil {
		return nil, err
	}
	return out.Groups, nil
}

func (r *RPCBackend) GroupsInfo(ctx context.Context, jid string) (*types.GroupInfo, error) {
	var out types.GroupInfo
	if err := r.call(MethodGroupsInfo, GroupsInfoParams{JID: jid}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (r *RPCBackend) GroupsRename(ctx context.Context, jid, name string) error {
	return r.call(MethodGroupsRename, GroupsRenameParams{JID: jid, Name: name}, nil)
}

func (r *RPCBackend) GroupsParticipants(ctx context.Context, action, jid string, users []string) ([]types.GroupParticipant, error) {
	var out []types.GroupParticipant
	if err := r.call(MethodGroupsParticipants, GroupsParticipantsParams{Action: action, JID: jid, Users: users}, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *RPCBackend) GroupsInviteGet(ctx context.Context, jid string) (string, error) {
	var out GroupsInviteResult
	if err := r.call(MethodGroupsInviteGet, GroupsInviteParams{JID: jid}, &out); err != nil {
		return "", err
	}
	return out.Link, nil
}

func (r *RPCBackend) GroupsInviteRevoke(ctx context.Context, jid string) (string, error) {
	var out GroupsInviteResult
	if err := r.call(MethodGroupsInviteRevoke, GroupsInviteParams{JID: jid}, &out); err != nil {
		return "", err
	}
	return out.Link, nil
}

func (r *RPCBackend) GroupsJoin(ctx context.Context, code string) (types.JID, error) {
	var out GroupsJoinResult
	if err := r.call(MethodGroupsJoin, GroupsJoinParams{Code: code}, &out); err != nil {
		return types.JID{}, err
	}
	return types.ParseJID(out.JID)
}

func (r *RPCBackend) GroupsLeave(ctx context.Context, jid string) error {
	var out GroupsLeaveResult
	return r.call(MethodGroupsLeave, GroupsLeaveParams{JID: jid}, &out)
}

func (r *RPCBackend) MessagesList(ctx context.Context, p MessagesListParams) ([]store.Message, bool, error) {
	var out MessagesListResult
	if err := r.call(MethodMessagesList, p, &out); err != nil {
		return nil, false, err
	}
	return out.Messages, out.FTS, nil
}

func (r *RPCBackend) MessagesSearch(ctx context.Context, p MessagesSearchParams) ([]store.Message, bool, error) {
	var out MessagesSearchResult
	if err := r.call(MethodMessagesSearch, p, &out); err != nil {
		return nil, false, err
	}
	return out.Messages, out.FTS, nil
}

func (r *RPCBackend) MessagesShow(ctx context.Context, chat, id string) (store.Message, error) {
	var out store.Message
	if err := r.call(MethodMessagesShow, MessagesShowParams{Chat: chat, ID: id}, &out); err != nil {
		return store.Message{}, err
	}
	return out, nil
}

func (r *RPCBackend) MessagesContext(ctx context.Context, chat, id string, before, after int) ([]store.Message, error) {
	var out []store.Message
	if err := r.call(MethodMessagesContext, MessagesContextParams{Chat: chat, ID: id, Before: before, After: after}, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *RPCBackend) ChatsList(ctx context.Context, query string, limit int) ([]store.Chat, error) {
	var out ChatsListResult
	if err := r.call(MethodChatsList, ChatsListParams{Query: query, Limit: limit}, &out); err != nil {
		return nil, err
	}
	return out.Chats, nil
}

func (r *RPCBackend) ChatsShow(ctx context.Context, jid string) (store.Chat, error) {
	var out store.Chat
	if err := r.call(MethodChatsShow, ChatsShowParams{JID: jid}, &out); err != nil {
		return store.Chat{}, err
	}
	return out, nil
}
