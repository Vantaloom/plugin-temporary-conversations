// Package service is the temporary-conversation cleanup (L65): it keeps the threshold (how long a temporary
// conversation may go without a user prompt) and deletes the conversations whose clock ran out, the way a person
// deletes one. The mark and the clock live on the conversation record (conversations); the rule that reads them is
// sdk/go/convlife.
package service

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	temporaryv1 "vantaloom.dev/proto/gen/vantaloom/plugins/temporary_conversations/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/temporary_conversations/v1/temporary_conversationsv1connect"
	"vantaloom.dev/sdk/go/config"
	"vantaloom.dev/sdk/go/node"
)

// SettingsTopic carries this machine's settings (protojson of TemporaryConversationSettings); the kernel retracts
// it when the plugin stops.
const SettingsTopic = "temporary-conversations.settings"

// Marker is told when the settings changed (plugin.TopicPublisher).
type Marker interface{ Mark() }

// Options wires a Service.
type Options struct {
	DataDir       string
	NodeID        string
	Conversations Conversations
	Sessions      Sessions
	// Processes: nil = nothing is checked for running processes (tests).
	Processes Processes
	Now       func() time.Time
}

// Service implements TemporaryConversationsService and runs the cleanup loop.
type Service struct {
	temporary_conversationsv1connect.UnimplementedTemporaryConversationsServiceHandler

	nodeID        string
	conversations Conversations
	sessions      Sessions
	processes     Processes
	now           func() time.Time
	settings      *config.Store[Settings]
	wake          chan struct{}

	mu     sync.Mutex
	marker Marker
}

func New(opts Options) (*Service, error) {
	if opts.Conversations == nil || opts.Sessions == nil {
		return nil, fmt.Errorf("temporary conversations: conversations and sessions clients are required")
	}
	store, err := config.LoadStore(filepath.Join(opts.DataDir, "temporary-conversations", "settings.json"), DefaultSettings)
	if err != nil {
		return nil, err
	}
	if cur, _ := store.Get(); cur.validate() != nil {
		return nil, fmt.Errorf("temporary conversations settings: %w", cur.validate())
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	nID := strings.TrimSpace(opts.NodeID)
	if nID == "" {
		nID = node.LocalID
	}
	return &Service{
		nodeID:        nID,
		conversations: opts.Conversations,
		sessions:      opts.Sessions,
		processes:     opts.Processes,
		now:           now,
		settings:      store,
		wake:          make(chan struct{}, 1),
	}, nil
}

func (s *Service) effectiveNodeID() string {
	if id := strings.TrimSpace(s.nodeID); id != "" {
		return id
	}
	return node.LocalID
}

// SetMarker installs who hears about settings changes (the topic publisher).
func (s *Service) SetMarker(m Marker) {
	s.mu.Lock()
	s.marker = m
	s.mu.Unlock()
}

// SettingsPayload is the topic payload: protojson of the current settings.
func (s *Service) SettingsPayload() any {
	cur, _ := s.settings.Get()
	b, err := protojson.Marshal(cur.toProto())
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(b)
}

// Run passes once now, then whenever the next temporary conversation is due (at least hourly) or the settings
// change, until ctx ends.
func (s *Service) Run(ctx context.Context) {
	for {
		wait := s.Pass(ctx).Wait
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (s *Service) GetTemporaryConversationSettings(context.Context, *connect.Request[temporaryv1.GetTemporaryConversationSettingsRequest]) (*connect.Response[temporaryv1.GetTemporaryConversationSettingsResponse], error) {
	cur, rev := s.settings.Get()
	nowMs := s.now().UnixMilli()
	nID := s.effectiveNodeID()
	return connect.NewResponse(&temporaryv1.GetTemporaryConversationSettingsResponse{
		Settings:     cur.toProto(),
		Defaults:     DefaultSettings.toProto(),
		NodeId:       nID,
		ServerUnixMs: nowMs,
		Resource: &commonv1.ResourceMeta{
			NodeId:          nID,
			Revision:        rev,
			UpdatedAtUnixMs: nowMs,
		},
	}), nil
}

// UpdateTemporaryConversationSettings stores the settings and runs a pass at once (spec 7: a changed threshold applies
// to the existing temporary conversations right away; saving the same value runs one too).
func (s *Service) UpdateTemporaryConversationSettings(_ context.Context, req *connect.Request[temporaryv1.UpdateTemporaryConversationSettingsRequest]) (*connect.Response[temporaryv1.UpdateTemporaryConversationSettingsResponse], error) {
	next, err := settingsFromProto(req.Msg.GetSettings())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	saved, rev, err := s.settings.Update(0, func(Settings) (Settings, error) { return next, nil })
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	s.mu.Lock()
	marker := s.marker
	s.mu.Unlock()
	if marker != nil {
		marker.Mark()
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
	nowMs := s.now().UnixMilli()
	nID := s.effectiveNodeID()
	return connect.NewResponse(&temporaryv1.UpdateTemporaryConversationSettingsResponse{
		Settings:     saved.toProto(),
		NodeId:       nID,
		ServerUnixMs: nowMs,
		Resource: &commonv1.ResourceMeta{
			NodeId:          nID,
			Revision:        rev,
			UpdatedAtUnixMs: nowMs,
		},
	}), nil
}
