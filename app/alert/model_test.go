package alert

import (
	"encoding/json"
	"reflect"
	"regexp"
	"testing"
	"time"
)

func TestIDIsDeterministic(t *testing.T) {
	first := ID("r_1f2e3d4c5b6a7988", "EUR/USD", "tick:42:1797087600000000000")
	second := ID("r_1f2e3d4c5b6a7988", "EUR/USD", "tick:42:1797087600000000000")
	if first != second {
		t.Errorf("the same firing got IDs %q and %q, want one ID", first, second)
	}
	if !regexp.MustCompile(`^a_[0-9a-f]{20}$`).MatchString(first) {
		t.Errorf("ID = %q, want a_ followed by 20 hex digits", first)
	}
}

func TestIDSeparatesFirings(t *testing.T) {
	base := ID("r_1", "EUR/USD", "tick:42:1797087600000000000")
	tests := []struct {
		name                string
		rule, symbol, cause string
	}{
		{name: "another rule", rule: "r_2", symbol: "EUR/USD", cause: "tick:42:1797087600000000000"},
		{name: "another symbol", rule: "r_1", symbol: "GBP/USD", cause: "tick:42:1797087600000000000"},
		{name: "another cause", rule: "r_1", symbol: "EUR/USD", cause: "tick:43:1797087600000000000"},
		// The parts are not simply glued together: moving a character from
		// one part to its neighbour is a different firing.
		{name: "boundary between rule and symbol moved", rule: "r_1E", symbol: "UR/USD", cause: "tick:42:1797087600000000000"},
		{name: "boundary between symbol and cause moved", rule: "r_1", symbol: "EUR/USDt", cause: "ick:42:1797087600000000000"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ID(tc.rule, tc.symbol, tc.cause); got == base {
				t.Errorf("ID(%q, %q, %q) = %q, the ID of a different firing", tc.rule, tc.symbol, tc.cause, got)
			}
		})
	}
}

func TestTickCause(t *testing.T) {
	at := time.Unix(1797087600, 123456789)
	if got, want := TickCause(42, at), "tick:42:1797087600123456789"; got != want {
		t.Errorf("TickCause = %q, want %q", got, want)
	}
	if TickCause(42, at) == TickCause(43, at) {
		t.Error("two ticks with different sequence numbers have the same cause")
	}
	if TickCause(42, at) == TickCause(42, at.Add(time.Nanosecond)) {
		t.Error("two ticks at different times have the same cause")
	}
	// The cause names an instant, not how it is displayed.
	if got, want := TickCause(42, at.In(time.FixedZone("CET", 3600))), TickCause(42, at.UTC()); got != want {
		t.Errorf("TickCause depends on the time zone: %q and %q", got, want)
	}
}

func TestTimeMarshalJSON(t *testing.T) {
	tests := []struct {
		name string
		time time.Time
		want string
	}{
		{
			name: "whole second still shows milliseconds",
			time: time.Date(2026, time.December, 12, 15, 0, 0, 0, time.UTC),
			want: `"2026-12-12T15:00:00.000Z"`,
		},
		{
			name: "milliseconds",
			time: time.Date(2026, time.December, 12, 15, 0, 0, 250_000_000, time.UTC),
			want: `"2026-12-12T15:00:00.250Z"`,
		},
		{
			name: "finer than a millisecond is cut off",
			time: time.Date(2026, time.December, 12, 15, 0, 0, 123_999_999, time.UTC),
			want: `"2026-12-12T15:00:00.123Z"`,
		},
		{
			name: "other time zones are converted to UTC",
			time: time.Date(2026, time.December, 12, 10, 0, 0, 0, time.FixedZone("EST", -5*3600)),
			want: `"2026-12-12T15:00:00.000Z"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(Time{tc.time})
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if string(got) != tc.want {
				t.Errorf("Marshal = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestTimeUnmarshalJSON(t *testing.T) {
	want := time.Date(2026, time.December, 12, 15, 0, 0, 250_000_000, time.UTC)
	tests := []struct {
		name    string
		json    string
		wantErr bool
	}{
		{name: "the format it writes", json: `"2026-12-12T15:00:00.250Z"`},
		{name: "nanoseconds", json: `"2026-12-12T15:00:00.250000000Z"`},
		{name: "offset", json: `"2026-12-12T16:00:00.25+01:00"`},
		{name: "date only", json: `"2026-12-12"`, wantErr: true},
		{name: "not a time", json: `"yesterday"`, wantErr: true},
		{name: "number", json: `1797087600`, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got Time
			err := json.Unmarshal([]byte(tc.json), &got)
			if tc.wantErr {
				if err == nil {
					t.Errorf("Unmarshal(%s) = %v, want an error", tc.json, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("Unmarshal(%s): %v", tc.json, err)
			}
			if !got.Equal(want) {
				t.Errorf("Unmarshal(%s) = %v, want %v", tc.json, got, want)
			}
		})
	}
}

func TestAlertJSON(t *testing.T) {
	a := Alert{
		ID:          "a_0123456789abcdef0123",
		RuleID:      "r_1f2e3d4c5b6a7988",
		RuleName:    "EUR/USD above 1.085",
		UserID:      "alice",
		Symbol:      "EUR/USD",
		TriggeredAt: Time{time.Date(2026, time.December, 12, 15, 0, 0, 0, time.UTC)},
		DetectedAt:  Time{time.Date(2026, time.December, 12, 15, 0, 0, 87_654_321, time.UTC)},
		Values:      map[string]any{"price": 1.0853, "value:1.085": 1.085},
	}
	const want = `{
		"alert_id": "a_0123456789abcdef0123",
		"rule_id": "r_1f2e3d4c5b6a7988",
		"rule_name": "EUR/USD above 1.085",
		"user_id": "alice",
		"symbol": "EUR/USD",
		"triggered_at": "2026-12-12T15:00:00.000Z",
		"detected_at": "2026-12-12T15:00:00.087Z",
		"values": {"price": 1.0853, "value:1.085": 1.085}
	}`

	encoded, err := json.Marshal(a)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var got, wantDoc map[string]any
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("decode the alert's own JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(want), &wantDoc); err != nil {
		t.Fatalf("decode the expected JSON: %v", err)
	}
	if !reflect.DeepEqual(got, wantDoc) {
		t.Errorf("alert JSON = %s\nwant %s", encoded, want)
	}

	// What is stored must read back as the same alert, to the millisecond
	// the format keeps.
	var back Alert
	if err := json.Unmarshal(encoded, &back); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if again := asJSON(t, back); again != string(encoded) {
		t.Errorf("alert changed in a round trip:\n got %s\nwant %s", again, encoded)
	}
}
