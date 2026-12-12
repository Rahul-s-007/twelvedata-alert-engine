// Package rule owns rule definitions: validation, storage and the CRUD API.
// It knows nothing about how rules are evaluated; engines subscribe as
// observers and are told when a rule appears or goes away.
package rule

import (
	"encoding/json"
	"time"

	"alertengine/app/condition"
)

// Rule is one user's alert definition.
type Rule struct {
	ID        string          `json:"rule_id"`
	UserID    string          `json:"user_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
	// Mode is derived from the condition: "stream" rules are checked on
	// every tick, "daily" rules on closed daily candles.
	Mode      condition.Mode `json:"mode"`
	CreatedAt time.Time      `json:"created_at"`

	// Tree and Profile are the parsed condition, rebuilt on load.
	Tree    *condition.Node   `json:"-"`
	Profile condition.Profile `json:"-"`
	// Restored is true for a rule loaded from the store at start, false
	// for one created in this process. An engine uses it to tell a rule's
	// very first evaluation from one that resumes after a restart.
	Restored bool `json:"-"`
}

// Observer is told about rule changes. Calls arrive in the order the
// changes were committed and must not block for long.
type Observer interface {
	RuleAdded(r *Rule)
	RuleRemoved(r *Rule)
}
