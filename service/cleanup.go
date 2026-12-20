package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strings"
	"time"

	"connectrpc.com/connect"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	conversationsv1 "vantaloom.dev/proto/gen/vantaloom/plugins/conversations/v1"
	resourcesv1 "vantaloom.dev/proto/gen/vantaloom/resources/v1"
	"vantaloom.dev/sdk/go/convlife"
)

// One cleanup pass (L65). Expired temporary conversations are deleted the way a person deletes one (L69: acp-host
// closes the agent, its commands and its own terminals first, then the conversation and its folders go, then the
// sub-agent conversations it sent out). A person is asked what to do with live terminals; a pass cannot ask, so a
// conversation with anything still running is not deleted: the reason is written onto it and the next pass tries
// again. Spec: docs/research/v3-roadmap-2026-12/L65-temporary-conversations-should.md (做法).

// Reason codes written to ConversationItem.temporary_cleanup_error ("<code>" or "<code>: <detail>").
const (
	reasonRunning      = "running"
	reasonTerminals    = "terminals"
	reasonCommands     = "commands"
	reasonCheckFailed  = "check-failed"
	reasonCloseFailed  = "close-failed"
	reasonDeleteFailed = "delete-failed"
)

const (
	// maxWait: a pass at least every hour.
	maxWait = time.Hour
	// minWait keeps a pass from running back to back.
	minWait = time.Second
	// listRetry: the conversation list could not be read.
	listRetry = 5 * time.Minute
	// rpcTimeout bounds one conversations / acp-host call; closing waits for commands to exit (acp-host: 10 s).
	rpcTimeout   = 30 * time.Second
	closeTimeout = 2 * time.Minute
	// deleteTimeout: the conversation's folders are removed inside the delete.
	deleteTimeout = 3 * time.Minute
	// maxReasonDetail bounds the detail of a reason written onto a conversation.
	maxReasonDetail = 300
)

// Conversations is the part of the conversations client the cleanup uses.
type Conversations interface {
	ListConversations(context.Context, *connect.Request[conversationsv1.ListConversationsRequest]) (*connect.Response[conversationsv1.ListConversationsResponse], error)
	GetConversation(context.Context, *connect.Request[conversationsv1.GetConversationRequest]) (*connect.Response[conversationsv1.GetConversationResponse], error)
	UpdateConversation(context.Context, *connect.Request[conversationsv1.UpdateConversationRequest]) (*connect.Response[conversationsv1.UpdateConversationResponse], error)
	DeleteConversation(context.Context, *connect.Request[conversationsv1.DeleteConversationRequest]) (*connect.Response[conversationsv1.DeleteConversationResponse], error)
}

// Sessions closes a conversation before its delete (acp-host CloseSession).
type Sessions interface {
	CloseSession(context.Context, *connect.Request[acphostv1.CloseSessionRequest]) (*connect.Response[acphostv1.CloseSessionResponse], error)
}

// PassResult counts what a pass did (logged; tests read it).
type PassResult struct {
	Temporary int
	Expired   int
	Deleted   []string
	// Skipped: expired, not deleted, with the reason written onto it ("" = no longer expired when re-read).
	Skipped map[string]string
	// Wait until the next pass.
	Wait time.Duration
}

func local() *commonv1.CommandMeta { return &commonv1.CommandMeta{TargetNodeId: "local"} }

// Pass runs one cleanup pass with the current threshold.
func (s *Service) Pass(ctx context.Context) PassResult {
	cur, _ := s.settings.Get()
	threshold := cur.threshold()
	now := s.now()
	res := PassResult{Skipped: map[string]string{}, Wait: maxWait}

	all, err := s.listAll(ctx)
	if err != nil {
		log.Printf("[temporary-conversations] pass: the conversation list could not be read, again in %v: %v", listRetry, err)
		res.Wait = listRetry
		return res
	}
	byID := make(map[string]*conversationsv1.ConversationItem, len(all))
	children := map[string][]string{}
	for _, c := range all {
		byID[c.GetId()] = c
	}
	for _, c := range all {
		if p := c.GetParentConversationId(); p != "" && p != c.GetId() && byID[p] != nil {
			children[p] = append(children[p], c.GetId())
		}
	}
	// Roots only: a sub-agent conversation goes with the conversation that sent it out.
	var roots []*conversationsv1.ConversationItem
	for _, c := range all {
		if c.GetTemporary() && (c.GetParentConversationId() == "" || byID[c.GetParentConversationId()] == nil) {
			roots = append(roots, c)
		}
	}
	res.Temporary = len(roots)
	sort.Slice(roots, func(i, j int) bool {
		return convlife.TemporaryClockStart(roots[i]) < convlife.TemporaryClockStart(roots[j])
	})

	for _, root := range roots {
		if ctx.Err() != nil {
			return res
		}
		if !convlife.TemporaryExpired(root, threshold, now) {
			// A failure noted earlier no longer applies (a lowered threshold was raised again, the clock restarted).
			if root.GetTemporaryCleanupError() != "" {
				s.noteReason(ctx, root, "")
			}
			res.Wait = min(res.Wait, convlife.TemporaryExpiresAt(root, threshold).Sub(now)+time.Second)
			continue
		}
		res.Expired++
		family := familyOf(root, byID, children)
		deleted, reason := s.cleanOne(ctx, root, family, threshold)
		if deleted {
			res.Deleted = append(res.Deleted, root.GetId())
		} else {
			res.Skipped[root.GetId()] = reason
		}
	}
	res.Wait = max(res.Wait, minWait)
	if res.Expired > 0 {
		log.Printf("[temporary-conversations] pass (threshold %v): %d temporary, %d expired, %d deleted, %d not deleted",
			threshold, res.Temporary, res.Expired, len(res.Deleted), len(res.Skipped))
	}
	return res
}

// familyOf is root and every conversation below it (sub-agents, any depth), parents before children.
func familyOf(root *conversationsv1.ConversationItem, byID map[string]*conversationsv1.ConversationItem, children map[string][]string) []*conversationsv1.ConversationItem {
	out := []*conversationsv1.ConversationItem{root}
	seen := map[string]bool{root.GetId(): true}
	for i := 0; i < len(out); i++ {
		for _, id := range children[out[i].GetId()] {
			if !seen[id] {
				seen[id] = true
				out = append(out, byID[id])
			}
		}
	}
	return out
}

// cleanOne deletes an expired temporary conversation with its sub-agent conversations, or says why not (written onto
// it; "" = it is no longer expired, nothing written).
func (s *Service) cleanOne(ctx context.Context, root *conversationsv1.ConversationItem, family []*conversationsv1.ConversationItem, threshold time.Duration) (bool, string) {
	id := root.GetId()
	skip := func(reason string) (bool, string) {
		if reason != "" {
			log.Printf("[temporary-conversations] %s %q expired, not deleted: %s", id, root.GetTitle(), reason)
			s.noteReason(ctx, root, reason)
		}
		return false, reason
	}
	if reason := s.blocker(ctx, family); reason != "" {
		return skip(reason)
	}
	// Read it again right before anything is stopped: a prompt sent since restarts its clock.
	if ok, reason := s.stillExpired(ctx, id, threshold); !ok {
		if reason == "" {
			log.Printf("[temporary-conversations] %s no longer expired when re-read; left alone", id)
		}
		return skip(reason)
	}
	cCtx, cancel := context.WithTimeout(ctx, closeTimeout)
	_, err := s.sessions.CloseSession(cCtx, connect.NewRequest(&acphostv1.CloseSessionRequest{Meta: local(), ConversationId: id}))
	cancel()
	if err != nil {
		return skip(withDetail(reasonCloseFailed, err.Error()))
	}
	// Once more after the close: a turn the user started meanwhile opens the conversation again.
	if ok, reason := s.stillExpired(ctx, id, threshold); !ok {
		if reason == "" {
			log.Printf("[temporary-conversations] %s prompted while it was being closed; left alone", id)
		}
		return skip(reason)
	}
	dCtx, cancel := context.WithTimeout(ctx, deleteTimeout)
	del, err := s.conversations.DeleteConversation(dCtx, connect.NewRequest(&conversationsv1.DeleteConversationRequest{
		Meta:                         local(),
		ConversationId:               id,
		TemporaryExpiredCutoffUnixMs: s.now().Add(-threshold).UnixMilli(),
	}))
	cancel()
	switch {
	case connect.CodeOf(err) == connect.CodeFailedPrecondition:
		log.Printf("[temporary-conversations] %s prompted right before its delete; left alone", id)
		return false, ""
	case err != nil:
		return skip(withDetail(reasonDeleteFailed, err.Error()))
	case !del.Msg.GetDeleted():
		log.Printf("[temporary-conversations] %s was already gone", id)
		return false, ""
	}
	log.Printf("[temporary-conversations] deleted %s %q (no prompt since %s)", id, root.GetTitle(),
		time.UnixMilli(convlife.TemporaryClockStart(root)).Format(time.RFC3339))
	// Its sub-agent conversations follow, as after a manual delete (the close above already stopped them).
	for _, c := range family[1:] {
		s.deleteFollower(ctx, c.GetId(), id)
	}
	return true, ""
}

// blocker says why an expired conversation must not be deleted now: something of it (or of its sub-agents) still
// runs, or that cannot be checked.
func (s *Service) blocker(ctx context.Context, family []*conversationsv1.ConversationItem) string {
	ids := make(map[string]bool, len(family))
	for _, c := range family {
		ids[c.GetId()] = true
		if c.GetRunning() {
			return reasonRunning
		}
	}
	if s.processes == nil {
		return ""
	}
	report, err := s.processes.Report(ctx)
	if err != nil {
		return withDetail(reasonCheckFailed, err.Error())
	}
	if len(report.Problems) > 0 {
		return withDetail(reasonCheckFailed, strings.Join(report.Problems, "; "))
	}
	var terminals, commands []string
	for _, g := range report.Groups {
		if !ids[g.GetConversationId()] {
			continue
		}
		label := strings.TrimSpace(g.GetLabel())
		if label == "" {
			label = g.GetId()
		}
		switch g.GetKind() {
		case resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_TERMINAL:
			if !slices.Contains(terminals, label) {
				terminals = append(terminals, label)
			}
		case resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_COMMAND:
			if !slices.Contains(commands, label) {
				commands = append(commands, label)
			}
		}
	}
	switch {
	case len(terminals) > 0:
		return withDetail(reasonTerminals, strings.Join(terminals, ", "))
	case len(commands) > 0:
		return withDetail(reasonCommands, strings.Join(commands, ", "))
	}
	return ""
}

// stillExpired reads the conversation again: still temporary and expired and not running. A conversation that runs
// now reports why; one that is no longer expired (or gone) reports "".
func (s *Service) stillExpired(ctx context.Context, id string, threshold time.Duration) (bool, string) {
	gCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	res, err := s.conversations.GetConversation(gCtx, connect.NewRequest(&conversationsv1.GetConversationRequest{
		Target: &commonv1.NodeTarget{NodeId: "local"}, ConversationId: id,
	}))
	cancel()
	if err != nil {
		if connect.CodeOf(err) == connect.CodeNotFound {
			return false, ""
		}
		return false, withDetail(reasonCheckFailed, err.Error())
	}
	c := res.Msg.GetConversation()
	if !convlife.TemporaryExpired(c, threshold, s.now()) {
		return false, ""
	}
	if c.GetRunning() {
		return false, reasonRunning
	}
	return true, ""
}

// deleteFollower deletes a sub-agent conversation of a deleted temporary conversation the same way.
func (s *Service) deleteFollower(ctx context.Context, id, parent string) {
	cCtx, cancel := context.WithTimeout(ctx, closeTimeout)
	_, err := s.sessions.CloseSession(cCtx, connect.NewRequest(&acphostv1.CloseSessionRequest{Meta: local(), ConversationId: id}))
	cancel()
	if err != nil {
		log.Printf("[temporary-conversations] sub-agent conversation %s of deleted %s: close failed, kept: %v", id, parent, err)
		return
	}
	dCtx, cancel := context.WithTimeout(ctx, deleteTimeout)
	_, err = s.conversations.DeleteConversation(dCtx, connect.NewRequest(&conversationsv1.DeleteConversationRequest{Meta: local(), ConversationId: id}))
	cancel()
	if err != nil {
		log.Printf("[temporary-conversations] sub-agent conversation %s of deleted %s: delete failed, kept: %v", id, parent, err)
	}
}

// noteReason writes why the conversation was not cleaned up ("" = clear it); unchanged values are not rewritten.
func (s *Service) noteReason(ctx context.Context, c *conversationsv1.ConversationItem, reason string) {
	if c.GetTemporaryCleanupError() == reason {
		return
	}
	uCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if _, err := s.conversations.UpdateConversation(uCtx, connect.NewRequest(&conversationsv1.UpdateConversationRequest{
		Meta: local(), ConversationId: c.GetId(), TemporaryCleanupError: &reason,
	})); err != nil && connect.CodeOf(err) != connect.CodeNotFound {
		log.Printf("[temporary-conversations] %s: could not note %q on it: %v", c.GetId(), reason, err)
	}
}

// listAll reads every conversation (archived too), page by page.
func (s *Service) listAll(ctx context.Context) ([]*conversationsv1.ConversationItem, error) {
	var out []*conversationsv1.ConversationItem
	cursor := ""
	for range 10000 {
		lCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		res, err := s.conversations.ListConversations(lCtx, connect.NewRequest(&conversationsv1.ListConversationsRequest{
			Target:          &commonv1.NodeTarget{NodeId: "local"},
			Page:            &commonv1.PageRequest{Cursor: cursor, Limit: 2000},
			IncludeArchived: true,
		}))
		cancel()
		if err != nil {
			return nil, err
		}
		out = append(out, res.Msg.GetItems()...)
		meta := res.Msg.GetPageMeta()
		if !meta.GetHasMore() {
			return out, nil
		}
		if meta.GetNextCursor() == "" || meta.GetNextCursor() == cursor {
			return nil, errors.New("conversation list: has more but no next cursor")
		}
		cursor = meta.GetNextCursor()
	}
	return nil, errors.New("conversation list: too many pages")
}

func withDetail(code, detail string) string {
	detail = strings.Join(strings.Fields(detail), " ")
	if r := []rune(detail); len(r) > maxReasonDetail {
		detail = string(r[:maxReasonDetail]) + "…"
	}
	if detail == "" {
		return code
	}
	return fmt.Sprintf("%s: %s", code, detail)
}
