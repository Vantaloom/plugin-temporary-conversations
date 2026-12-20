package service

import (
	"fmt"
	"time"

	temporaryv1 "vantaloom.dev/proto/gen/vantaloom/plugins/temporary_conversations/v1"
)

// Settings are the cleanup settings as stored (temporary-conversations/settings.json).
type Settings struct {
	// ThresholdMinutes: how long a temporary conversation may go without a user prompt. The workbench edits whole
	// days; minutes let a test set a few.
	ThresholdMinutes uint32 `json:"thresholdMinutes"`
}

// DefaultSettings: seven days.
var DefaultSettings = Settings{ThresholdMinutes: 7 * 24 * 60}

const (
	minThresholdMinutes = 1
	maxThresholdMinutes = 3650 * 24 * 60
)

func (s Settings) validate() error {
	if s.ThresholdMinutes < minThresholdMinutes || s.ThresholdMinutes > maxThresholdMinutes {
		return fmt.Errorf("threshold %d minutes: %d–%d", s.ThresholdMinutes, minThresholdMinutes, maxThresholdMinutes)
	}
	return nil
}

func (s Settings) threshold() time.Duration {
	return time.Duration(s.ThresholdMinutes) * time.Minute
}

func (s Settings) toProto() *temporaryv1.TemporaryConversationSettings {
	return &temporaryv1.TemporaryConversationSettings{ThresholdMinutes: s.ThresholdMinutes}
}

func settingsFromProto(p *temporaryv1.TemporaryConversationSettings) (Settings, error) {
	if p == nil {
		return Settings{}, fmt.Errorf("no settings")
	}
	s := Settings{ThresholdMinutes: p.GetThresholdMinutes()}
	return s, s.validate()
}
