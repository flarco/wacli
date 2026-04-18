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
	"github.com/steipete/wacli/internal/store"
	"github.com/steipete/wacli/internal/wa"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

// buildHandlers wires every supported method to a closure over s.a.
func (s *Server) buildHandlers() map[string]Handler {
	return map[string]Handler{
		MethodAuthStatus:          s.handleAuthStatus,
		MethodAuthLogout:          s.handleAuthLogout,
		MethodSendText:            s.handleSendText,
		MethodSendFile:            s.handleSendFile,
		MethodSyncRun:             s.handleSyncRun,
		MethodHistoryBackfill:     s.handleHistoryBackfill,
		MethodMediaDownload:       s.handleMediaDownload,
		MethodContactsRefresh:     s.handleContactsRefresh,
		MethodContactsSearch:      s.handleContactsSearch,
		MethodContactsShow:        s.handleContactsShow,
		MethodContactsAliasSet:    s.handleContactsAliasSet,
		MethodContactsAliasRemove: s.handleContactsAliasRemove,
		MethodContactsTagAdd:      s.handleContactsTagAdd,
		MethodContactsTagRemove:   s.handleContactsTagRemove,
		MethodGroupsRefresh:       s.handleGroupsRefresh,
		MethodGroupsList:          s.handleGroupsList,
		MethodGroupsInfo:          s.handleGroupsInfo,
		MethodGroupsRename:        s.handleGroupsRename,
		MethodGroupsParticipants:  s.handleGroupsParticipants,
		MethodGroupsInviteGet:     s.handleGroupsInviteGet,
		MethodGroupsInviteRevoke:  s.handleGroupsInviteRevoke,
		MethodGroupsJoin:          s.handleGroupsJoin,
		MethodGroupsLeave:         s.handleGroupsLeave,
		MethodMessagesList:        s.handleMessagesList,
		MethodMessagesSearch:      s.handleMessagesSearch,
		MethodMessagesShow:        s.handleMessagesShow,
		MethodMessagesContext:     s.handleMessagesContext,
		MethodChatsList:           s.handleChatsList,
		MethodChatsShow:           s.handleChatsShow,
	}
}

func decode[T any](raw json.RawMessage) (T, error) {
	var p T
	if len(raw) == 0 {
		return p, nil
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, fmt.Errorf("decode params: %w", err)
	}
	return p, nil
}

// -- auth --

func (s *Server) handleAuthStatus(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	return AuthStatusResult{Authenticated: s.a.WA().IsAuthed()}, nil
}

func (s *Server) handleAuthLogout(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	if err := s.a.WA().Logout(ctx); err != nil {
		return nil, err
	}
	return AuthLogoutResult{LoggedOut: true}, nil
}

// -- send --

func (s *Server) handleSendText(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[SendTextParams](req.Params)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(p.To) == "" || strings.TrimSpace(p.Message) == "" {
		return nil, fmt.Errorf("to and message are required")
	}
	toJID, err := wa.ParseUserOrJID(p.To)
	if err != nil {
		return nil, err
	}
	msgID, err := s.a.WA().SendText(ctx, toJID, p.Message)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	chatName := s.a.WA().ResolveChatName(ctx, toJID, "")
	_ = s.a.DB().UpsertChat(toJID.String(), kindOfJID(toJID), chatName, now)
	_ = s.a.DB().UpsertMessage(store.UpsertMessageParams{
		ChatJID:    toJID.String(),
		ChatName:   chatName,
		MsgID:      string(msgID),
		SenderJID:  "",
		SenderName: "me",
		Timestamp:  now,
		FromMe:     true,
		Text:       p.Message,
	})
	return SendTextResult{Sent: true, To: toJID.String(), ID: string(msgID)}, nil
}

func (s *Server) handleSendFile(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[SendFileParams](req.Params)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(p.To) == "" || strings.TrimSpace(p.FilePath) == "" {
		return nil, fmt.Errorf("to and file_path are required")
	}
	toJID, err := wa.ParseUserOrJID(p.To)
	if err != nil {
		return nil, err
	}
	id, meta, err := sendFileViaApp(ctx, s.a, toJID, p.FilePath, p.Filename, p.Caption, p.Mime)
	if err != nil {
		return nil, err
	}
	return SendFileResult{Sent: true, To: toJID.String(), ID: id, File: meta}, nil
}

// sendFileViaApp mirrors cmd/wacli/send_file.go's sendFile but drives the
// App directly; we keep the logic here so handlers don't depend on cmd/wacli.
func sendFileViaApp(ctx context.Context, a *appPkg.App, to types.JID, filePath, filename, caption, mimeOverride string) (string, map[string]string, error) {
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

func kindOfJID(j types.JID) string {
	if j.Server == types.GroupServer {
		return "group"
	}
	if j.IsBroadcastList() {
		return "broadcast"
	}
	if j.Server == types.DefaultUserServer {
		return "dm"
	}
	return "unknown"
}

// -- sync (progress-only when the daemon is already persisting) --

func (s *Server) handleSyncRun(ctx context.Context, req Request, fw FrameWriter) (any, error) {
	// The daemon already has a persist handler running; this RPC only
	// surfaces progress lines while the client is connected. We cannot
	// reuse Sync() wholesale because that would install a second handler
	// and double-store every message. Instead, we stream the "synced" count
	// snapshot for short-lived callers (mode=once) or until disconnect
	// (mode=follow).
	p, err := decode[SyncRunParams](req.Params)
	if err != nil {
		return nil, err
	}
	// The counter is maintained by the persist handler, not by us. Report
	// the current CountMessages as a best-effort proxy and return.
	n, _ := s.a.DB().CountMessages()
	if fw != nil {
		_ = fw.Write("progress", map[string]any{"messages_stored": n, "mode": p.Mode})
	}
	return SyncRunResult{Synced: true, MessagesStored: n}, nil
}

// -- history --

func (s *Server) handleHistoryBackfill(ctx context.Context, req Request, fw FrameWriter) (any, error) {
	p, err := decode[HistoryBackfillParams](req.Params)
	if err != nil {
		return nil, err
	}
	res, err := s.a.BackfillHistory(ctx, appPkg.BackfillOptions{
		ChatJID:        p.Chat,
		Count:          p.Count,
		Requests:       p.Requests,
		WaitPerRequest: p.Wait,
		IdleExit:       p.IdleExit,
	})
	if err != nil {
		return nil, err
	}
	return HistoryBackfillResult{
		ChatJID:        res.ChatJID,
		RequestsSent:   res.RequestsSent,
		ResponsesSeen:  res.ResponsesSeen,
		MessagesAdded:  res.MessagesAdded,
		MessagesSynced: res.MessagesSynced,
	}, nil
}

// -- media --

func (s *Server) handleMediaDownload(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[MediaDownloadParams](req.Params)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(p.Chat) == "" || strings.TrimSpace(p.ID) == "" {
		return nil, fmt.Errorf("chat and id are required")
	}
	info, err := s.a.DB().GetMediaDownloadInfo(p.Chat, p.ID)
	if err != nil {
		return nil, err
	}
	if info.MediaType == "" || info.DirectPath == "" || len(info.MediaKey) == 0 {
		return nil, fmt.Errorf("message has no downloadable media metadata (run `wacli sync` first)")
	}
	target, err := s.a.ResolveMediaOutputPath(info, p.Output)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return nil, err
	}
	bytes, err := s.a.WA().DownloadMediaToFile(ctx, info.DirectPath, info.FileEncSHA256, info.FileSHA256, info.MediaKey, info.FileLength, info.MediaType, "", target)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	_ = s.a.DB().MarkMediaDownloaded(info.ChatJID, info.MsgID, target, now)
	return MediaDownloadResult{
		Chat: info.ChatJID, ID: info.MsgID, Path: target, Bytes: bytes,
		MediaType: info.MediaType, MimeType: info.MimeType,
		Downloaded: true, DownloadedAt: now.Format(time.RFC3339Nano),
	}, nil
}

// -- contacts --

func (s *Server) handleContactsRefresh(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	cs, err := s.a.WA().GetAllContacts(ctx)
	if err != nil {
		return nil, err
	}
	n := 0
	for jid, info := range cs {
		_ = s.a.DB().UpsertContact(jid.String(), jid.User, info.PushName, info.FullName, info.FirstName, info.BusinessName)
		n++
	}
	return ContactsRefreshResult{Contacts: n}, nil
}

func (s *Server) handleContactsSearch(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[ContactsSearchParams](req.Params)
	if err != nil {
		return nil, err
	}
	cs, err := s.a.DB().SearchContacts(p.Query, p.Limit)
	if err != nil {
		return nil, err
	}
	return ContactsSearchResult{Contacts: cs}, nil
}

func (s *Server) handleContactsShow(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[ContactsShowParams](req.Params)
	if err != nil {
		return nil, err
	}
	c, err := s.a.DB().GetContact(p.JID)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (s *Server) handleContactsAliasSet(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[ContactsAliasSetParams](req.Params)
	if err != nil {
		return nil, err
	}
	if err := s.a.DB().SetAlias(p.JID, p.Alias); err != nil {
		return nil, err
	}
	return map[string]any{"jid": p.JID, "alias": p.Alias}, nil
}

func (s *Server) handleContactsAliasRemove(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[ContactsAliasRemoveParams](req.Params)
	if err != nil {
		return nil, err
	}
	if err := s.a.DB().RemoveAlias(p.JID); err != nil {
		return nil, err
	}
	return map[string]any{"jid": p.JID, "removed": true}, nil
}

func (s *Server) handleContactsTagAdd(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[ContactsTagParams](req.Params)
	if err != nil {
		return nil, err
	}
	if err := s.a.DB().AddTag(p.JID, p.Tag); err != nil {
		return nil, err
	}
	return map[string]any{"jid": p.JID, "tag": p.Tag}, nil
}

func (s *Server) handleContactsTagRemove(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[ContactsTagParams](req.Params)
	if err != nil {
		return nil, err
	}
	if err := s.a.DB().RemoveTag(p.JID, p.Tag); err != nil {
		return nil, err
	}
	return map[string]any{"jid": p.JID, "tag": p.Tag, "removed": true}, nil
}

// -- groups --

func (s *Server) handleGroupsRefresh(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	gs, err := s.a.WA().GetJoinedGroups(ctx)
	if err != nil {
		return nil, err
	}
	for _, g := range gs {
		if g == nil {
			continue
		}
		_ = s.a.DB().UpsertGroup(g.JID.String(), g.GroupName.Name, g.OwnerJID.String(), g.GroupCreated)
		_ = s.a.DB().UpsertChat(g.JID.String(), "group", g.GroupName.Name, time.Now())
		var ps []store.GroupParticipant
		for _, participant := range g.Participants {
			role := "member"
			if participant.IsSuperAdmin {
				role = "superadmin"
			} else if participant.IsAdmin {
				role = "admin"
			}
			ps = append(ps, store.GroupParticipant{
				GroupJID: g.JID.String(), UserJID: participant.JID.String(), Role: role,
			})
		}
		_ = s.a.DB().ReplaceGroupParticipants(g.JID.String(), ps)
	}
	return GroupsRefreshResult{Groups: len(gs)}, nil
}

func (s *Server) handleGroupsList(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[GroupsListParams](req.Params)
	if err != nil {
		return nil, err
	}
	gs, err := s.a.DB().ListGroups(p.Query, p.Limit)
	if err != nil {
		return nil, err
	}
	return GroupsListResult{Groups: gs}, nil
}

func (s *Server) handleGroupsInfo(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[GroupsInfoParams](req.Params)
	if err != nil {
		return nil, err
	}
	gjid, err := types.ParseJID(p.JID)
	if err != nil {
		return nil, err
	}
	info, err := s.a.WA().GetGroupInfo(ctx, gjid)
	if err != nil {
		return nil, err
	}
	if info != nil {
		persistGroupInfo(s.a, info)
	}
	return info, nil
}

func (s *Server) handleGroupsRename(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[GroupsRenameParams](req.Params)
	if err != nil {
		return nil, err
	}
	gjid, err := types.ParseJID(p.JID)
	if err != nil {
		return nil, err
	}
	if err := s.a.WA().SetGroupName(ctx, gjid, p.Name); err != nil {
		return nil, err
	}
	if info, err := s.a.WA().GetGroupInfo(ctx, gjid); err == nil && info != nil {
		persistGroupInfo(s.a, info)
	}
	return GroupsRenameResult{JID: gjid.String(), Name: p.Name}, nil
}

func (s *Server) handleGroupsParticipants(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[GroupsParticipantsParams](req.Params)
	if err != nil {
		return nil, err
	}
	gjid, err := types.ParseJID(p.JID)
	if err != nil {
		return nil, err
	}
	var jids []types.JID
	for _, u := range p.Users {
		j, err := wa.ParseUserOrJID(u)
		if err != nil {
			return nil, err
		}
		jids = append(jids, j)
	}
	updated, err := s.a.WA().UpdateGroupParticipants(ctx, gjid, jids, wa.GroupParticipantAction(p.Action))
	if err != nil {
		return nil, err
	}
	if info, err := s.a.WA().GetGroupInfo(ctx, gjid); err == nil && info != nil {
		persistGroupInfo(s.a, info)
	}
	return updated, nil
}

func (s *Server) handleGroupsInviteGet(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[GroupsInviteParams](req.Params)
	if err != nil {
		return nil, err
	}
	gjid, err := types.ParseJID(p.JID)
	if err != nil {
		return nil, err
	}
	link, err := s.a.WA().GetGroupInviteLink(ctx, gjid, false)
	if err != nil {
		return nil, err
	}
	return GroupsInviteResult{JID: gjid.String(), Link: link}, nil
}

func (s *Server) handleGroupsInviteRevoke(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[GroupsInviteParams](req.Params)
	if err != nil {
		return nil, err
	}
	gjid, err := types.ParseJID(p.JID)
	if err != nil {
		return nil, err
	}
	link, err := s.a.WA().GetGroupInviteLink(ctx, gjid, true)
	if err != nil {
		return nil, err
	}
	return GroupsInviteResult{JID: gjid.String(), Link: link, Revoked: true}, nil
}

func (s *Server) handleGroupsJoin(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[GroupsJoinParams](req.Params)
	if err != nil {
		return nil, err
	}
	jid, err := s.a.WA().JoinGroupWithLink(ctx, p.Code)
	if err != nil {
		return nil, err
	}
	if info, err := s.a.WA().GetGroupInfo(ctx, jid); err == nil && info != nil {
		persistGroupInfo(s.a, info)
	}
	return GroupsJoinResult{JID: jid.String(), Joined: true}, nil
}

func (s *Server) handleGroupsLeave(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[GroupsLeaveParams](req.Params)
	if err != nil {
		return nil, err
	}
	gjid, err := types.ParseJID(p.JID)
	if err != nil {
		return nil, err
	}
	if err := s.a.WA().LeaveGroup(ctx, gjid); err != nil {
		return nil, err
	}
	return GroupsLeaveResult{JID: gjid.String(), Left: true}, nil
}

func persistGroupInfo(a *appPkg.App, info *types.GroupInfo) {
	if info == nil {
		return
	}
	_ = a.DB().UpsertGroup(info.JID.String(), info.GroupName.Name, info.OwnerJID.String(), info.GroupCreated)
	var ps []store.GroupParticipant
	for _, p := range info.Participants {
		role := "member"
		if p.IsSuperAdmin {
			role = "superadmin"
		} else if p.IsAdmin {
			role = "admin"
		}
		ps = append(ps, store.GroupParticipant{
			GroupJID: info.JID.String(), UserJID: p.JID.String(), Role: role,
		})
	}
	_ = a.DB().ReplaceGroupParticipants(info.JID.String(), ps)
}

// -- messages / chats --

func (s *Server) handleMessagesList(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[MessagesListParams](req.Params)
	if err != nil {
		return nil, err
	}
	lp := store.ListMessagesParams{ChatJID: p.Chat, Limit: p.Limit}
	if a, err := parseOptionalTime(p.After); err != nil {
		return nil, err
	} else if a != nil {
		lp.After = a
	}
	if b, err := parseOptionalTime(p.Before); err != nil {
		return nil, err
	} else if b != nil {
		lp.Before = b
	}
	msgs, err := s.a.DB().ListMessages(lp)
	if err != nil {
		return nil, err
	}
	return MessagesListResult{Messages: msgs, FTS: s.a.DB().HasFTS()}, nil
}

func (s *Server) handleMessagesSearch(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[MessagesSearchParams](req.Params)
	if err != nil {
		return nil, err
	}
	sp := store.SearchMessagesParams{
		Query: p.Query, ChatJID: p.Chat, From: p.From, Limit: p.Limit, Type: p.Type,
	}
	if a, err := parseOptionalTime(p.After); err != nil {
		return nil, err
	} else if a != nil {
		sp.After = a
	}
	if b, err := parseOptionalTime(p.Before); err != nil {
		return nil, err
	} else if b != nil {
		sp.Before = b
	}
	msgs, err := s.a.DB().SearchMessages(sp)
	if err != nil {
		return nil, err
	}
	return MessagesSearchResult{Messages: msgs, FTS: s.a.DB().HasFTS()}, nil
}

func (s *Server) handleMessagesShow(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[MessagesShowParams](req.Params)
	if err != nil {
		return nil, err
	}
	m, err := s.a.DB().GetMessage(p.Chat, p.ID)
	if err != nil {
		return nil, err
	}
	return m, nil
}

func (s *Server) handleMessagesContext(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[MessagesContextParams](req.Params)
	if err != nil {
		return nil, err
	}
	msgs, err := s.a.DB().MessageContext(p.Chat, p.ID, p.Before, p.After)
	if err != nil {
		return nil, err
	}
	return msgs, nil
}

func (s *Server) handleChatsList(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[ChatsListParams](req.Params)
	if err != nil {
		return nil, err
	}
	cs, err := s.a.DB().ListChats(p.Query, p.Limit)
	if err != nil {
		return nil, err
	}
	return ChatsListResult{Chats: cs}, nil
}

func (s *Server) handleChatsShow(ctx context.Context, req Request, _ FrameWriter) (any, error) {
	p, err := decode[ChatsShowParams](req.Params)
	if err != nil {
		return nil, err
	}
	c, err := s.a.DB().GetChat(p.JID)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func parseOptionalTime(s string) (*time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return &t, nil
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return &t, nil
	}
	return nil, fmt.Errorf("unsupported time format %q (use RFC3339 or YYYY-MM-DD)", s)
}
