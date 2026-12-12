// Package alert owns fired alerts: storage, the read API, and the atomic
// commit that ties an alert to the engine state that produced it.
package alert

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"time"

	"alertengine/app/httpx"
)

// Alert is one firing of a rule for a symbol.
type Alert struct {
	ID       string `json:"alert_id"`
	RuleID   string `json:"rule_id"`
	RuleName string `json:"rule_name"`
	UserID   string `json:"user_id"`
	Symbol   string `json:"symbol"`
	// TriggeredAt is the time of the tick or candle that fired the rule.
	TriggeredAt Time `json:"triggered_at"`
	// DetectedAt is when the engine noticed.
	DetectedAt Time `json:"detected_at"`
	// Values holds the operand values at the moment of firing.
	Values map[string]any `json:"values"`
}

// ID derives an alert's identity from what fired, never from a clock or a
// counter that restarts: the same firing always has the same ID, so storing
// it twice is a no-op.
func ID(ruleID, symbol, cause string) string {
	sum := sha256.Sum256([]byte(ruleID + "\x00" + symbol + "\x00" + cause))
	return "a_" + hex.EncodeToString(sum[:10])
}

// TickCause names a stream firing: the symbol's tick sequence number and
// the tick's own time.
func TickCause(seq uint64, at time.Time) string {
	return "tick:" + strconv.FormatUint(seq, 10) + ":" + strconv.FormatInt(at.UnixNano(), 10)
}

// Time is a time.Time that encodes as RFC 3339 UTC with milliseconds.
type Time struct{ time.Time }

// MarshalJSON implements json.Marshaler.
func (t Time) MarshalJSON() ([]byte, error) {
	return json.Marshal(httpx.FormatTime(t.Time))
}

// UnmarshalJSON implements json.Unmarshaler.
func (t *Time) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	parsed, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return err
	}
	t.Time = parsed
	return nil
}
