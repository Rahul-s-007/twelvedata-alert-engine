package rule

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"alertengine/app/apierr"
	"alertengine/app/condition"
)

const (
	maxSymbols      = 500
	maxNameLen      = 200
	maxSymbolLen    = 64
	maxRulesPerUser = 20000
)

// Service validates and manages rules and tells observers about changes.
type Service struct {
	repo *Repository
	log  *slog.Logger

	// notifyMu makes "visible to the API" and "known to the engines" one
	// step, so a delete can never overtake the create it follows. It is
	// never held while the disk syncs: concurrent requests share an fsync.
	notifyMu  sync.Mutex
	observers []Observer
}

// NewService returns a rule service.
func NewService(repo *Repository, log *slog.Logger) *Service {
	return &Service{repo: repo, log: log}
}

// Subscribe registers an observer. Call it before Load.
func (s *Service) Subscribe(o Observer) { s.observers = append(s.observers, o) }

// Load restores stored rules and announces each to the observers.
func (s *Service) Load() error {
	skipped, err := s.repo.Load(prepare)
	if err != nil {
		return err
	}
	for _, e := range skipped {
		s.log.Error("stored rule skipped", "error", e)
	}
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	rules := s.repo.All()
	for _, r := range rules {
		r.Restored = true
		for _, o := range s.observers {
			o.RuleAdded(r)
		}
	}
	s.log.Info("rules loaded", "count", len(rules))
	return nil
}

// input is the request body of rule creation. Unknown top-level keys are
// ignored so clients can attach their own metadata.
type input struct {
	Name      *string         `json:"name"`
	Symbols   json.RawMessage `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

// Create validates body and stores a new rule for the user.
func (s *Service) Create(userID string, body []byte) (*Rule, error) {
	var in input
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, apierr.New(apierr.Invalid, "body is not valid JSON: %s", jsonReason(err))
	}
	rule := &Rule{UserID: userID, Condition: in.Condition, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	if in.Name != nil {
		rule.Name = strings.TrimSpace(*in.Name)
	}
	if utf8.RuneCountInString(rule.Name) > maxNameLen {
		return nil, apierr.New(apierr.Invalid, "name: longer than %d characters", maxNameLen)
	}
	symbols, err := parseSymbols(in.Symbols)
	if err != nil {
		return nil, err
	}
	rule.Symbols = symbols
	if len(bytes.TrimSpace(in.Condition)) == 0 || string(bytes.TrimSpace(in.Condition)) == "null" {
		return nil, apierr.New(apierr.Invalid, `condition: missing; give {"left", "op", "right"}, {"all": [...]} or {"any": [...]}`)
	}
	if err := prepare(rule); err != nil {
		return nil, apierr.New(apierr.Invalid, "%s", err)
	}
	if s.repo.Count(userID) >= maxRulesPerUser {
		return nil, apierr.New(apierr.Invalid, "user already has %d rules, the maximum; delete some first", maxRulesPerUser)
	}
	rule.ID = newID()

	if err := s.repo.Persist(rule); err != nil {
		return nil, err
	}
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	s.repo.Add(rule)
	for _, o := range s.observers {
		o.RuleAdded(rule)
	}
	return rule, nil
}

// Delete removes the user's rule.
func (s *Service) Delete(userID, ruleID string) error {
	s.notifyMu.Lock()
	rule := s.repo.Remove(userID, ruleID)
	if rule != nil {
		for _, o := range s.observers {
			o.RuleRemoved(rule)
		}
	}
	s.notifyMu.Unlock()
	if rule == nil {
		return apierr.New(apierr.NotFound, "rule %q not found for user %q", ruleID, userID)
	}
	return s.repo.Forget(ruleID)
}

// Get returns the user's rule.
func (s *Service) Get(userID, ruleID string) (*Rule, error) {
	if r := s.repo.Get(userID, ruleID); r != nil {
		return r, nil
	}
	return nil, apierr.New(apierr.NotFound, "rule %q not found for user %q", ruleID, userID)
}

// List returns the user's rules, oldest first.
func (s *Service) List(userID string) []*Rule { return s.repo.List(userID) }

// prepare parses the stored condition into the tree engines evaluate.
func prepare(r *Rule) error {
	tree, err := condition.Parse(r.Condition)
	if err != nil {
		return err
	}
	profile, err := tree.Profile()
	if err != nil {
		return err
	}
	r.Tree, r.Profile, r.Mode = tree, profile, profile.Mode
	return nil
}

func parseSymbols(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 {
		return nil, apierr.New(apierr.Invalid, `symbols: missing; give a non-empty array such as ["EUR/USD"]`)
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, apierr.New(apierr.Invalid, `symbols: must be an array of strings such as ["EUR/USD"]`)
	}
	if len(list) == 0 {
		return nil, apierr.New(apierr.Invalid, "symbols: must contain at least one symbol")
	}
	if len(list) > maxSymbols {
		return nil, apierr.New(apierr.Invalid, "symbols: %d symbols, the maximum per rule is %d", len(list), maxSymbols)
	}
	seen := make(map[string]bool, len(list))
	out := make([]string, 0, len(list))
	for i, sym := range list {
		sym = strings.TrimSpace(sym)
		switch {
		case sym == "":
			return nil, apierr.New(apierr.Invalid, "symbols[%d]: empty symbol", i)
		case utf8.RuneCountInString(sym) > maxSymbolLen:
			return nil, apierr.New(apierr.Invalid, "symbols[%d]: longer than %d characters", i, maxSymbolLen)
		case strings.ContainsAny(sym, ", \t\n"):
			return nil, apierr.New(apierr.Invalid, "symbols[%d]: %q contains a comma or space; give one symbol per array element", i, sym)
		}
		if !seen[sym] {
			seen[sym] = true
			out = append(out, sym)
		}
	}
	return out, nil
}

func jsonReason(err error) string {
	var syn *json.SyntaxError
	if errors.As(err, &syn) {
		return syn.Error() + " (at byte " + itoa(syn.Offset) + ")"
	}
	var typ *json.UnmarshalTypeError
	if errors.As(err, &typ) {
		if typ.Field == "" {
			return "the body must be an object, got " + typ.Value
		}
		return typ.Field + " has the wrong type: expected " + typ.Type.String() + ", got " + typ.Value
	}
	return err.Error()
}

func itoa(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func newID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand does not fail on supported platforms
	}
	return "r_" + hex.EncodeToString(b[:])
}
