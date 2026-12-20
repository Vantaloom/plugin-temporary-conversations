package service

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	conversationsv1 "vantaloom.dev/proto/gen/vantaloom/plugins/conversations/v1"
	temporaryv1 "vantaloom.dev/proto/gen/vantaloom/plugins/temporary_conversations/v1"
	resourcesv1 "vantaloom.dev/proto/gen/vantaloom/resources/v1"
	"vantaloom.dev/sdk/go/convlife"
)

const day = 24 * time.Hour

// fakeStore is an in-memory conversations service with the store's L65 rules (failure only on a temporary
// conversation; the expired delete re-checks the cutoff).
type fakeStore struct {
	mu      sync.Mutex
	convs   map[string]*conversationsv1.ConversationItem
	deletes []string
	// beforeGet / beforeDelete run before the call is answered (a prompt arriving at that moment).
	beforeGet    func(id string)
	beforeDelete func(id string)
	deleteErr    map[string]error
}

func newFakeStore(items ...*conversationsv1.ConversationItem) *fakeStore {
	f := &fakeStore{convs: map[string]*conversationsv1.ConversationItem{}, deleteErr: map[string]error{}}
	for _, c := range items {
		f.convs[c.GetId()] = c
	}
	return f
}

func (f *fakeStore) get(id string) *conversationsv1.ConversationItem {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.convs[id]; c != nil {
		return proto.Clone(c).(*conversationsv1.ConversationItem)
	}
	return nil
}

func (f *fakeStore) prompt(id string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.convs[id].LastUserPromptAtUnixMs = at.UnixMilli()
	f.convs[id].TemporaryCleanupError = ""
}

func (f *fakeStore) ListConversations(_ context.Context, _ *connect.Request[conversationsv1.ListConversationsRequest]) (*connect.Response[conversationsv1.ListConversationsResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &conversationsv1.ListConversationsResponse{}
	for _, c := range f.convs {
		out.Items = append(out.Items, proto.Clone(c).(*conversationsv1.ConversationItem))
	}
	return connect.NewResponse(out), nil
}

func (f *fakeStore) GetConversation(_ context.Context, req *connect.Request[conversationsv1.GetConversationRequest]) (*connect.Response[conversationsv1.GetConversationResponse], error) {
	if f.beforeGet != nil {
		f.beforeGet(req.Msg.GetConversationId())
	}
	c := f.get(req.Msg.GetConversationId())
	if c == nil {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("not found"))
	}
	return connect.NewResponse(&conversationsv1.GetConversationResponse{Conversation: c}), nil
}

func (f *fakeStore) UpdateConversation(_ context.Context, req *connect.Request[conversationsv1.UpdateConversationRequest]) (*connect.Response[conversationsv1.UpdateConversationResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.convs[req.Msg.GetConversationId()]
	if c == nil {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("not found"))
	}
	if req.Msg.TemporaryCleanupError != nil && (req.Msg.GetTemporaryCleanupError() == "" || c.GetTemporary()) {
		c.TemporaryCleanupError = req.Msg.GetTemporaryCleanupError()
	}
	return connect.NewResponse(&conversationsv1.UpdateConversationResponse{Conversation: proto.Clone(c).(*conversationsv1.ConversationItem)}), nil
}

func (f *fakeStore) DeleteConversation(_ context.Context, req *connect.Request[conversationsv1.DeleteConversationRequest]) (*connect.Response[conversationsv1.DeleteConversationResponse], error) {
	id := req.Msg.GetConversationId()
	if f.beforeDelete != nil {
		f.beforeDelete(id)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.deleteErr[id]; err != nil {
		return nil, err
	}
	c := f.convs[id]
	if c == nil {
		return connect.NewResponse(&conversationsv1.DeleteConversationResponse{}), nil
	}
	if cutoff := req.Msg.GetTemporaryExpiredCutoffUnixMs(); cutoff != 0 && !convlife.TemporaryExpiredBy(c, cutoff) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("no longer expired"))
	}
	delete(f.convs, id)
	f.deletes = append(f.deletes, id)
	return connect.NewResponse(&conversationsv1.DeleteConversationResponse{Deleted: true}), nil
}

type fakeSessions struct {
	mu     sync.Mutex
	closed []string
	fail   map[string]error
	during func(id string)
}

func (f *fakeSessions) CloseSession(_ context.Context, req *connect.Request[acphostv1.CloseSessionRequest]) (*connect.Response[acphostv1.CloseSessionResponse], error) {
	id := req.Msg.GetConversationId()
	f.mu.Lock()
	err := f.fail[id]
	f.closed = append(f.closed, id)
	during := f.during
	f.mu.Unlock()
	if err != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	}
	if during != nil {
		during(id)
	}
	return connect.NewResponse(&acphostv1.CloseSessionResponse{Closed: true}), nil
}

type fakeProcesses struct {
	report ProcessReport
	err    error
}

func (f *fakeProcesses) Report(context.Context) (ProcessReport, error) { return f.report, f.err }

// temp: a temporary conversation created ago before now, never prompted.
func temp(id string, now time.Time, ago time.Duration) *conversationsv1.ConversationItem {
	at := now.Add(-ago).UnixMilli()
	return &conversationsv1.ConversationItem{Id: id, Title: id, Temporary: true, CreatedAtUnixMs: at, TemporarySinceUnixMs: at}
}

type rig struct {
	svc       *Service
	store     *fakeStore
	sessions  *fakeSessions
	processes *fakeProcesses
	now       time.Time
}

func newRig(t *testing.T, items ...*conversationsv1.ConversationItem) *rig {
	t.Helper()
	r := &rig{
		store:     newFakeStore(items...),
		sessions:  &fakeSessions{fail: map[string]error{}},
		processes: &fakeProcesses{},
	}
	r.now = time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	svc, err := New(Options{
		DataDir:       t.TempDir(),
		Conversations: r.store,
		Sessions:      r.sessions,
		Processes:     r.processes,
		Now:           func() time.Time { return r.now },
	})
	if err != nil {
		t.Fatal(err)
	}
	r.svc = svc
	return r
}

func (r *rig) setThreshold(t *testing.T, d time.Duration) {
	t.Helper()
	if _, err := r.svc.UpdateTemporaryConversationSettings(context.Background(), connect.NewRequest(&temporaryv1.UpdateTemporaryConversationSettingsRequest{
		Settings: &temporaryv1.TemporaryConversationSettings{ThresholdMinutes: uint32(d / time.Minute)},
	})); err != nil {
		t.Fatal(err)
	}
}

// Only expired temporary roots go, with their sub-agent conversations, closed first; the clock is the user's last
// prompt (or creation); permanent conversations are never touched; the next pass is set for the next expiry.
func TestPassDeletesExpiredTemporaryConversations(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	expired := temp("expired", now, 8*day)
	child := &conversationsv1.ConversationItem{Id: "expired-sub", ParentConversationId: "expired", CreatedAtUnixMs: now.Add(-8 * day).UnixMilli()}
	grandchild := &conversationsv1.ConversationItem{Id: "expired-sub-sub", ParentConversationId: "expired-sub", CreatedAtUnixMs: now.Add(-8 * day).UnixMilli()}
	fresh := temp("fresh", now, day)
	prompted := temp("prompted", now, 30*day)
	prompted.LastUserPromptAtUnixMs = now.Add(-time.Hour).UnixMilli()
	permanent := &conversationsv1.ConversationItem{Id: "permanent", CreatedAtUnixMs: now.Add(-400 * day).UnixMilli()}
	r := newRig(t, expired, child, grandchild, fresh, prompted, permanent)

	res := r.svc.Pass(context.Background())
	if !slices.Equal(res.Deleted, []string{"expired"}) || res.Expired != 1 || res.Temporary != 3 {
		t.Fatalf("pass: %+v", res)
	}
	if !slices.Equal(r.store.deletes, []string{"expired", "expired-sub", "expired-sub-sub"}) {
		t.Fatalf("deleted %v", r.store.deletes)
	}
	if !slices.Equal(r.sessions.closed, []string{"expired", "expired-sub", "expired-sub-sub"}) {
		t.Fatalf("closed %v", r.sessions.closed)
	}
	for _, id := range []string{"fresh", "prompted", "permanent"} {
		if r.store.get(id) == nil {
			t.Fatalf("%s was deleted", id)
		}
	}
	// "fresh" is due in 6 days, "prompted" in 7 days minus an hour: the earliest wins, capped at an hour.
	if res.Wait != maxWait {
		t.Fatalf("wait %v, want the hourly cap", res.Wait)
	}
	r.now = now.Add(6*day - 30*time.Minute)
	if res := r.svc.Pass(context.Background()); res.Wait != 30*time.Minute+time.Second {
		t.Fatalf("wait before the next expiry: %v", res.Wait)
	}
}

// The boundary: exactly at the threshold counts as expired; a changed threshold applies to the existing temporary
// conversations at once (by their own clock), and a failure noted under a low threshold is cleared once it is raised.
func TestThresholdBoundaryAndChange(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	r := newRig(t, temp("seven", now, 7*day), temp("six", now, 6*day), temp("two", now, 2*day))
	if res := r.svc.Pass(context.Background()); !slices.Equal(res.Deleted, []string{"seven"}) {
		t.Fatalf("at exactly seven days: %+v", res)
	}

	r.processes.report = ProcessReport{Groups: []*resourcesv1.OwnedProcessGroup{
		{Id: "terminal:t1@two", ConversationId: "two", Kind: resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_TERMINAL, Label: "pwsh"},
	}}
	r.setThreshold(t, 36*time.Hour)
	res := r.svc.Pass(context.Background())
	if !slices.Equal(res.Deleted, []string{"six"}) || res.Skipped["two"] != "terminals: pwsh" {
		t.Fatalf("after lowering the threshold: %+v", res)
	}
	if got := r.store.get("two").GetTemporaryCleanupError(); got != "terminals: pwsh" {
		t.Fatalf("the reason on the conversation: %q", got)
	}

	r.setThreshold(t, 7*day)
	if res := r.svc.Pass(context.Background()); res.Expired != 0 {
		t.Fatalf("after raising it again: %+v", res)
	}
	if got := r.store.get("two").GetTemporaryCleanupError(); got != "" {
		t.Fatalf("a stale reason stayed: %q", got)
	}
}

// Anything still running keeps an expired conversation (and its sub-agents) from being deleted — nothing is closed —
// and the reason is written onto it; so is a check that cannot be made.
func TestNothingRunningIsStoppedByTheCleanup(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	running := temp("running", now, 9*day)
	running.Running = true
	parent := temp("parent", now, 9*day)
	sub := &conversationsv1.ConversationItem{Id: "sub", ParentConversationId: "parent", CreatedAtUnixMs: parent.GetCreatedAtUnixMs()}
	cmd := temp("cmd", now, 9*day)
	r := newRig(t, running, parent, sub, cmd)
	r.processes.report = ProcessReport{Groups: []*resourcesv1.OwnedProcessGroup{
		{Id: "terminal:t1@sub", ConversationId: "sub", Kind: resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_TERMINAL, Label: "bash"},
		{Id: "terminal:t1@sub-again", ConversationId: "parent", Kind: resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_TERMINAL, Label: "bash"},
		{Id: "command:s1", ConversationId: "cmd", Kind: resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_COMMAND, Label: "npm run dev", Background: true},
		{Id: "agent", ConversationId: "cmd", Kind: resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_AGENT, Label: "claude"},
	}}

	res := r.svc.Pass(context.Background())
	want := map[string]string{"running": "running", "parent": "terminals: bash", "cmd": "commands: npm run dev"}
	for id, reason := range want {
		if res.Skipped[id] != reason || r.store.get(id).GetTemporaryCleanupError() != reason {
			t.Errorf("%s: skipped %q, noted %q, want %q", id, res.Skipped[id], r.store.get(id).GetTemporaryCleanupError(), reason)
		}
	}
	if len(r.sessions.closed) != 0 || len(r.store.deletes) != 0 {
		t.Fatalf("closed %v deleted %v", r.sessions.closed, r.store.deletes)
	}

	r.processes.report = ProcessReport{Problems: []string{"builtin.terminal-sessions: terminals: unavailable"}}
	res = r.svc.Pass(context.Background())
	if got := res.Skipped["cmd"]; !strings.HasPrefix(got, "check-failed: ") {
		t.Fatalf("an owner that could not be asked: %q", got)
	}
	if len(r.store.deletes) != 0 {
		t.Fatal("deleted without being able to check")
	}

	// Once nothing runs any more, the next pass deletes them (and the parent's sub-agent).
	r.processes.report = ProcessReport{}
	r.store.mu.Lock()
	r.store.convs["running"].Running = false
	r.store.mu.Unlock()
	res = r.svc.Pass(context.Background())
	slices.Sort(res.Deleted)
	if !slices.Equal(res.Deleted, []string{"cmd", "parent", "running"}) || r.store.get("sub") != nil {
		t.Fatalf("retry: %+v, sub left %v", res, r.store.get("sub"))
	}
}

// Re-read before the delete: a prompt sent after the list (before the close), during the close, or right before the
// delete (caught by the store) keeps the conversation, with no reason written.
func TestPromptBeforeDeleteKeepsTheConversation(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	t.Run("before the close", func(t *testing.T) {
		r := newRig(t, temp("c", now, 8*day))
		r.store.beforeGet = func(id string) { r.store.prompt(id, now) }
		res := r.svc.Pass(context.Background())
		if len(res.Deleted) != 0 || len(r.sessions.closed) != 0 || r.store.get("c").GetTemporaryCleanupError() != "" {
			t.Fatalf("%+v closed %v", res, r.sessions.closed)
		}
	})
	t.Run("during the close", func(t *testing.T) {
		r := newRig(t, temp("c", now, 8*day))
		r.sessions.during = func(id string) { r.store.prompt(id, now) }
		res := r.svc.Pass(context.Background())
		if len(res.Deleted) != 0 || len(r.store.deletes) != 0 || r.store.get("c") == nil {
			t.Fatalf("%+v deleted %v", res, r.store.deletes)
		}
	})
	t.Run("right before the delete", func(t *testing.T) {
		r := newRig(t, temp("c", now, 8*day))
		r.store.beforeDelete = func(id string) { r.store.prompt(id, now) }
		res := r.svc.Pass(context.Background())
		if len(res.Deleted) != 0 || r.store.get("c") == nil || r.store.get("c").GetTemporaryCleanupError() != "" {
			t.Fatalf("%+v", res)
		}
	})
}

// A conversation made permanent is never cleaned up, however old.
func TestPermanentAfterConversionIsNotCleaned(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	c := temp("c", now, 100*day)
	c.Temporary = false
	c.TemporarySinceUnixMs = 0
	r := newRig(t, c)
	r.setThreshold(t, time.Minute)
	if res := r.svc.Pass(context.Background()); res.Temporary != 0 || len(r.store.deletes) != 0 || len(r.sessions.closed) != 0 {
		t.Fatalf("%+v", res)
	}
}

// A close or delete that fails is noted on the conversation and tried again on the next pass.
func TestFailuresAreNotedAndRetried(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	r := newRig(t, temp("a", now, 8*day), temp("b", now, 8*day))
	r.sessions.fail["a"] = errors.New("1 command(s) still running")
	r.store.deleteErr["b"] = connect.NewError(connect.CodeInternal, errors.New("delete conversation files: being used by another process"))

	res := r.svc.Pass(context.Background())
	if got := r.store.get("a").GetTemporaryCleanupError(); !strings.HasPrefix(got, "close-failed: ") || res.Skipped["a"] != got {
		t.Fatalf("a: %q", got)
	}
	if got := r.store.get("b").GetTemporaryCleanupError(); !strings.HasPrefix(got, "delete-failed: ") {
		t.Fatalf("b: %q", got)
	}

	delete(r.sessions.fail, "a")
	delete(r.store.deleteErr, "b")
	res = r.svc.Pass(context.Background())
	slices.Sort(res.Deleted)
	if !slices.Equal(res.Deleted, []string{"a", "b"}) {
		t.Fatalf("retry: %+v", res)
	}
}

// Settings: validated, stored, published, and a pass is asked for (also when the value is unchanged).
func TestSettingsUpdate(t *testing.T) {
	r := newRig(t)
	marks := 0
	r.svc.SetMarker(markFunc(func() { marks++ }))
	if _, err := r.svc.UpdateTemporaryConversationSettings(context.Background(), connect.NewRequest(&temporaryv1.UpdateTemporaryConversationSettingsRequest{
		Settings: &temporaryv1.TemporaryConversationSettings{ThresholdMinutes: 0},
	})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("zero minutes: %v", err)
	}
	if _, err := r.svc.UpdateTemporaryConversationSettings(context.Background(), connect.NewRequest(&temporaryv1.UpdateTemporaryConversationSettingsRequest{
		Settings: &temporaryv1.TemporaryConversationSettings{ThresholdMinutes: maxThresholdMinutes + 1},
	})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("over the maximum: %v", err)
	}
	got, err := r.svc.GetTemporaryConversationSettings(context.Background(), connect.NewRequest(&temporaryv1.GetTemporaryConversationSettingsRequest{}))
	if err != nil || got.Msg.GetSettings().GetThresholdMinutes() != 7*24*60 || got.Msg.GetDefaults().GetThresholdMinutes() != 7*24*60 {
		t.Fatalf("default: %v %v", got, err)
	}
	r.setThreshold(t, 3*day)
	r.setThreshold(t, 3*day)
	if marks != 2 || len(r.svc.wake) != 1 {
		t.Fatalf("marks %d, wake %d", marks, len(r.svc.wake))
	}
	payload, _ := r.svc.SettingsPayload().(json.RawMessage)
	var decoded struct {
		ThresholdMinutes uint32 `json:"thresholdMinutes"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil || decoded.ThresholdMinutes != 3*24*60 {
		t.Fatalf("topic payload %s: %v", payload, err)
	}
}

type markFunc func()

func (f markFunc) Mark() { f() }
