package rule

import (
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"alertengine/app/apierr"
	"alertengine/app/condition"
	"alertengine/app/storage"
)

func TestCreate(t *testing.T) {
	svc := newService(t)
	before := time.Now().Truncate(time.Millisecond) // created_at has millisecond precision

	r, err := svc.Create("alice", ruleBody("  EUR/USD above 1.085  ", `[" EUR/USD", "GBP/USD", "EUR/USD"]`, priceAbove))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if !regexp.MustCompile(`^r_[0-9a-f]{16}$`).MatchString(r.ID) {
		t.Errorf("ID = %q, want r_ followed by 16 hex digits", r.ID)
	}
	if r.UserID != "alice" {
		t.Errorf("UserID = %q, want alice", r.UserID)
	}
	if r.Name != "EUR/USD above 1.085" {
		t.Errorf("Name = %q, want it trimmed", r.Name)
	}
	if want := []string{"EUR/USD", "GBP/USD"}; !slices.Equal(r.Symbols, want) {
		t.Errorf("Symbols = %v, want %v: trimmed, in order, each once", r.Symbols, want)
	}
	if !sameJSON(t, r.Condition, []byte(priceAbove)) {
		t.Errorf("Condition = %s, want the one that was sent: %s", r.Condition, priceAbove)
	}
	if r.Tree == nil {
		t.Error("Tree is nil, want the parsed condition engines evaluate")
	}
	if r.CreatedAt.Before(before) || r.CreatedAt.After(time.Now()) {
		t.Errorf("CreatedAt = %v, want the time of the call", r.CreatedAt)
	}
	if r.CreatedAt.Location() != time.UTC {
		t.Errorf("CreatedAt is in %s, want UTC", r.CreatedAt.Location())
	}

	got, err := svc.Get("alice", r.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != r {
		t.Errorf("Get returned %+v, want the created rule", got)
	}
	if list := svc.List("alice"); len(list) != 1 || list[0] != r {
		t.Errorf("List = %v, want the created rule alone", ruleIDs(list))
	}
}

func TestCreateGivesEveryRuleItsOwnID(t *testing.T) {
	svc := newService(t)
	body := ruleBody("same rule", `["EUR/USD"]`, priceAbove)
	seen := make(map[string]bool)
	for range 50 {
		r := mustCreate(t, svc, "alice", body)
		if seen[r.ID] {
			t.Fatalf("ID %s was given to two rules", r.ID)
		}
		seen[r.ID] = true
	}
	if got := len(svc.List("alice")); got != 50 {
		t.Errorf("List has %d rules, want 50: identical bodies are still separate rules", got)
	}
}

func TestCreateDerivesMode(t *testing.T) {
	tests := []struct {
		name      string
		condition string
		want      condition.Mode
	}{
		{name: "price against a constant", condition: priceAbove, want: condition.ModeStream},
		{name: "intraday indicator", condition: rsi5min, want: condition.ModeStream},
		{name: "daily indicator", condition: rsiDaily, want: condition.ModeDaily},
		{
			name:      "fundamentals field",
			condition: `{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 15}}`,
			want:      condition.ModeDaily,
		},
		{
			name:      "group of daily comparisons",
			condition: `{"all": [` + rsiDaily + `, {"any": [` + priceAbove + `, ` + rsiDaily + `]}]}`,
			want:      condition.ModeDaily,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := newService(t)
			r := mustCreate(t, svc, "alice", ruleBody(tc.name, `["AAPL"]`, tc.condition))
			if r.Mode != tc.want || r.Profile.Mode != tc.want {
				t.Errorf("Mode = %q, Profile.Mode = %q, want %q", r.Mode, r.Profile.Mode, tc.want)
			}
		})
	}
}

func TestCreateIgnoresUnknownTopLevelKeys(t *testing.T) {
	svc := newService(t)
	body := []byte(`{"name": "tagged", "symbols": ["AAPL"], "condition": ` + priceAbove + `, "tags": ["swing"], "note": {"by": "agent-7"}}`)
	if _, err := svc.Create("alice", body); err != nil {
		t.Errorf("Create = %v, want a client's own metadata to be ignored", err)
	}
}

func TestCreateRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name string
		body string
		// about is the part of the request the error has to point at.
		about string
	}{
		{name: "empty body", body: ``, about: "JSON"},
		{name: "broken JSON", body: `{"name": "x", "symbols": [`, about: "JSON"},
		{name: "body is not an object", body: `[]`, about: "JSON"},
		{name: "name is not a string", body: `{"name": 7, "symbols": ["AAPL"], "condition": ` + priceAbove + `}`, about: "name"},
		{name: "name too long", body: string(ruleBody(strings.Repeat("n", maxNameLen+1), `["AAPL"]`, priceAbove)), about: "name"},

		{name: "symbols missing", body: `{"name": "x", "condition": ` + priceAbove + `}`, about: "symbols"},
		{name: "symbols null", body: string(ruleBody("x", `null`, priceAbove)), about: "symbols"},
		{name: "symbols empty", body: string(ruleBody("x", `[]`, priceAbove)), about: "symbols"},
		{name: "symbols is a string", body: string(ruleBody("x", `"AAPL"`, priceAbove)), about: "symbols"},
		{name: "symbols holds a number", body: string(ruleBody("x", `["AAPL", 5]`, priceAbove)), about: "symbols"},
		{name: "empty symbol", body: string(ruleBody("x", `["AAPL", ""]`, priceAbove)), about: "symbols[1]"},
		{name: "blank symbol", body: string(ruleBody("x", `["  "]`, priceAbove)), about: "symbols[0]"},
		{name: "two symbols in one string", body: string(ruleBody("x", `["AAPL,MSFT"]`, priceAbove)), about: "symbols[0]"},
		{name: "symbol with a space", body: string(ruleBody("x", `["EUR USD"]`, priceAbove)), about: "symbols[0]"},
		{name: "symbol too long", body: string(ruleBody("x", `["`+strings.Repeat("S", maxSymbolLen+1)+`"]`, priceAbove)), about: "symbols[0]"},
		{name: "too many symbols", body: string(ruleBody("x", distinctSymbols(t, maxSymbols+1), priceAbove)), about: "symbols"},

		{name: "condition missing", body: `{"name": "x", "symbols": ["AAPL"]}`, about: "condition"},
		{name: "condition null", body: string(ruleBody("x", `["AAPL"]`, `null`)), about: "condition"},
		{name: "condition is not an object", body: string(ruleBody("x", `["AAPL"]`, `"price > 1"`)), about: "condition"},
		{
			name:  "unknown operator",
			body:  string(ruleBody("x", `["AAPL"]`, `{"left": {"price": {}}, "op": "between", "right": {"value": 1}}`)),
			about: "condition.op",
		},
		{
			name:  "unknown operand",
			body:  string(ruleBody("x", `["AAPL"]`, `{"left": {"vibes": {}}, "op": "gt", "right": {"value": 1}}`)),
			about: "condition.left",
		},
		{
			name:  "comparison without a right side",
			body:  string(ruleBody("x", `["AAPL"]`, `{"left": {"price": {}}, "op": "gt"}`)),
			about: "condition",
		},
		{
			name:  "unsupported interval",
			body:  string(ruleBody("x", `["AAPL"]`, `{"left": {"indicator": {"name": "rsi", "interval": "13min"}}, "op": "lt", "right": {"value": 30}}`)),
			about: "condition.left.indicator.interval",
		},
		{
			name:  "empty group",
			body:  string(ruleBody("x", `["AAPL"]`, `{"all": []}`)),
			about: "condition.all",
		},
		{
			name:  "intraday and daily operands in one rule",
			body:  string(ruleBody("x", `["AAPL"]`, `{"all": [`+rsi5min+`, `+rsiDaily+`]}`)),
			about: "condition",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var observer recorder
			svc := newService(t, &observer)

			r, err := svc.Create("alice", []byte(tc.body))
			if err == nil {
				t.Fatalf("Create = rule %s, want an error", r.ID)
			}
			if kind := apierr.KindOf(err); kind != apierr.Invalid {
				t.Errorf("error kind = %v, want Invalid so that the API answers 400", kind)
			}
			if !strings.Contains(err.Error(), tc.about) {
				t.Errorf("error = %q, want it to point at %q", err, tc.about)
			}
			if list := svc.List("alice"); len(list) != 0 {
				t.Errorf("a rejected rule was stored: %v", ruleIDs(list))
			}
			if events := observer.seen(); len(events) != 0 {
				t.Errorf("observers were told about a rejected rule: %v", events)
			}
		})
	}
}

func TestCreateAcceptsLimits(t *testing.T) {
	svc := newService(t)
	r := mustCreate(t, svc, "alice", ruleBody(strings.Repeat("n", maxNameLen), distinctSymbols(t, maxSymbols), priceAbove))
	if len(r.Symbols) != maxSymbols {
		t.Errorf("rule has %d symbols, want all %d", len(r.Symbols), maxSymbols)
	}
	if len(r.Name) != maxNameLen {
		t.Errorf("name has %d characters, want all %d", len(r.Name), maxNameLen)
	}
}

func TestDelete(t *testing.T) {
	svc := newService(t)
	keep := mustCreate(t, svc, "alice", ruleBody("keep", `["EUR/USD"]`, priceAbove))
	drop := mustCreate(t, svc, "alice", ruleBody("drop", `["EUR/USD"]`, priceAbove))

	if err := svc.Delete("alice", drop.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if _, err := svc.Get("alice", drop.ID); apierr.KindOf(err) != apierr.NotFound {
		t.Errorf("Get of a deleted rule = %v, want NotFound", err)
	}
	if got := ruleIDs(svc.List("alice")); !slices.Equal(got, []string{keep.ID}) {
		t.Errorf("List = %v, want only %s", got, keep.ID)
	}
	if err := svc.Delete("alice", drop.ID); apierr.KindOf(err) != apierr.NotFound {
		t.Errorf("second Delete = %v, want NotFound", err)
	}
}

func TestUnknownRuleIsNotFound(t *testing.T) {
	svc := newService(t)
	mustCreate(t, svc, "alice", ruleBody("a rule", `["EUR/USD"]`, priceAbove))

	if _, err := svc.Get("alice", "r_0000000000000000"); apierr.KindOf(err) != apierr.NotFound {
		t.Errorf("Get = %v, want NotFound", err)
	}
	if err := svc.Delete("alice", "r_0000000000000000"); apierr.KindOf(err) != apierr.NotFound {
		t.Errorf("Delete = %v, want NotFound", err)
	}
}

func TestUsersAreIsolated(t *testing.T) {
	var observer recorder
	svc := newService(t, &observer)
	alices := mustCreate(t, svc, "alice", ruleBody("alice's", `["EUR/USD"]`, priceAbove))
	bobs := mustCreate(t, svc, "bob", ruleBody("bob's", `["EUR/USD"]`, priceAbove))

	if got := ruleIDs(svc.List("alice")); !slices.Equal(got, []string{alices.ID}) {
		t.Errorf("alice lists %v, want only her rule %s", got, alices.ID)
	}
	if got := ruleIDs(svc.List("bob")); !slices.Equal(got, []string{bobs.ID}) {
		t.Errorf("bob lists %v, want only his rule %s", got, bobs.ID)
	}
	if got := svc.List("carol"); len(got) != 0 {
		t.Errorf("carol lists %v, want nothing", ruleIDs(got))
	}

	// Knowing a rule's ID does not give another user access to it.
	if _, err := svc.Get("bob", alices.ID); apierr.KindOf(err) != apierr.NotFound {
		t.Errorf("bob's Get of alice's rule = %v, want NotFound", err)
	}
	if err := svc.Delete("bob", alices.ID); apierr.KindOf(err) != apierr.NotFound {
		t.Errorf("bob's Delete of alice's rule = %v, want NotFound", err)
	}
	if _, err := svc.Get("alice", alices.ID); err != nil {
		t.Errorf("alice's rule is gone after bob tried to delete it: %v", err)
	}
	if want := []string{"added " + alices.ID, "added " + bobs.ID}; !slices.Equal(observer.seen(), want) {
		t.Errorf("observer saw %v, want %v: no removal", observer.seen(), want)
	}
}

func TestObserversAreToldInOrder(t *testing.T) {
	var engine, audit recorder
	svc := newService(t, &engine, &audit)

	first := mustCreate(t, svc, "alice", ruleBody("first", `["EUR/USD"]`, priceAbove))
	second := mustCreate(t, svc, "bob", ruleBody("second", `["AAPL"]`, rsiDaily))
	if err := svc.Delete("alice", first.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	// Failures are not changes.
	if _, err := svc.Create("alice", []byte(`{}`)); err == nil {
		t.Fatal("Create of an empty rule succeeded")
	}
	if err := svc.Delete("alice", first.ID); err == nil {
		t.Fatal("Delete of a deleted rule succeeded")
	}

	want := []string{"added " + first.ID, "added " + second.ID, "removed " + first.ID}
	for name, observer := range map[string]*recorder{"first observer": &engine, "second observer": &audit} {
		if got := observer.seen(); !slices.Equal(got, want) {
			t.Errorf("%s saw %v, want %v", name, got, want)
		}
	}
}

// ruleObserver hands the rules themselves to a function.
type ruleObserver struct{ added, removed func(*Rule) }

func (o ruleObserver) RuleAdded(r *Rule)   { o.added(r) }
func (o ruleObserver) RuleRemoved(r *Rule) { o.removed(r) }

func TestObserversGetTheReadyRule(t *testing.T) {
	var added, removed *Rule
	svc := newService(t, ruleObserver{
		added:   func(r *Rule) { added = r },
		removed: func(r *Rule) { removed = r },
	})

	created := mustCreate(t, svc, "alice", ruleBody("rsi", `["AAPL"]`, rsiDaily))
	if added != created {
		t.Fatalf("RuleAdded got %+v, want the created rule", added)
	}
	// An engine starts evaluating from inside the call: the rule must be
	// complete by then.
	if added.ID == "" || added.Tree == nil || added.Mode != condition.ModeDaily {
		t.Errorf("RuleAdded got an unfinished rule: ID %q, Tree %v, Mode %q", added.ID, added.Tree, added.Mode)
	}

	if err := svc.Delete("alice", created.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if removed != created {
		t.Errorf("RuleRemoved got %+v, want the deleted rule", removed)
	}
}

func TestLoadRestoresRules(t *testing.T) {
	path := storePath(t)
	store := openStore(t, path)
	svc := serviceOn(store)

	kept := []*Rule{
		mustCreate(t, svc, "alice", ruleBody("EUR/USD above 1.085", `["EUR/USD", "GBP/USD"]`, priceAbove)),
		mustCreate(t, svc, "alice", ruleBody("oversold", `["AAPL"]`, rsiDaily)),
		mustCreate(t, svc, "bob", ruleBody("intraday dip", `["BTC/USD"]`, rsi5min)),
	}
	deleted := mustCreate(t, svc, "bob", ruleBody("short-lived", `["AAPL"]`, priceAbove))
	if err := svc.Delete("bob", deleted.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	// The next start of the engine.
	var observer recorder
	restarted := serviceOn(openStore(t, path), &observer)
	if err := restarted.Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}

	for _, want := range kept {
		got, err := restarted.Get(want.UserID, want.ID)
		if err != nil {
			t.Errorf("rule %q is gone after a restart: %v", want.Name, err)
			continue
		}
		if got.Name != want.Name || !slices.Equal(got.Symbols, want.Symbols) || got.Mode != want.Mode {
			t.Errorf("restored rule = {%q %v %q}, want {%q %v %q}", got.Name, got.Symbols, got.Mode, want.Name, want.Symbols, want.Mode)
		}
		if !sameJSON(t, got.Condition, want.Condition) {
			t.Errorf("restored condition = %s, want %s", got.Condition, want.Condition)
		}
		if !got.CreatedAt.Equal(want.CreatedAt) {
			t.Errorf("restored CreatedAt = %v, want %v", got.CreatedAt, want.CreatedAt)
		}
		if got.Tree == nil || got.Profile.Mode != want.Mode {
			t.Errorf("rule %q was restored without its parsed condition", want.Name)
		}
	}
	if _, err := restarted.Get("bob", deleted.ID); apierr.KindOf(err) != apierr.NotFound {
		t.Errorf("Get of a rule deleted before the restart = %v, want NotFound", err)
	}
	if got := len(restarted.List("alice")); got != 2 {
		t.Errorf("alice has %d rules after a restart, want 2", got)
	}
	if got := len(restarted.List("bob")); got != 1 {
		t.Errorf("bob has %d rules after a restart, want 1", got)
	}

	// Engines learn about restored rules the same way as about new ones,
	// oldest rule first.
	var want []string
	for _, r := range restarted.repo.All() {
		want = append(want, "added "+r.ID)
	}
	if got := observer.seen(); len(got) != len(kept) || !slices.Equal(got, want) {
		t.Errorf("observer saw %v on load, want %v", got, want)
	}
}

func TestLoadSkipsRulesItCannotRead(t *testing.T) {
	path := storePath(t)
	store := openStore(t, path)
	good := mustCreate(t, serviceOn(store), "alice", ruleBody("good", `["EUR/USD"]`, priceAbove))

	// Two records a newer or older version of the engine might have left
	// behind: one that is not a rule at all, and one whose condition the
	// language no longer accepts.
	outdated := `{"rule_id": "r_outdated", "user_id": "alice", "name": "old", "symbols": ["AAPL"],
		"condition": {"left": {"price": {}}, "op": "between", "right": {"value": 1}}}`
	err := store.Apply(
		storage.Put(keyPrefix+"r_garbage", []byte("{not json")),
		storage.Put(keyPrefix+"r_outdated", []byte(outdated)),
	)
	if err != nil {
		t.Fatalf("seed store: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	var observer recorder
	svc := serviceOn(openStore(t, path), &observer)
	if err := svc.Load(); err != nil {
		t.Fatalf("Load = %v, want the unreadable rules skipped, not the engine stopped", err)
	}
	if got := ruleIDs(svc.List("alice")); !slices.Equal(got, []string{good.ID}) {
		t.Errorf("List = %v, want only the readable rule %s", got, good.ID)
	}
	if want := []string{"added " + good.ID}; !slices.Equal(observer.seen(), want) {
		t.Errorf("observer saw %v, want %v", observer.seen(), want)
	}
}

func TestConcurrentChanges(t *testing.T) {
	const users, perUser = 8, 20
	var observer recorder
	svc := newService(t, &observer)

	var wg sync.WaitGroup
	for u := range users {
		wg.Go(func() {
			user := "user-" + string(rune('a'+u))
			for i := range perUser {
				r, err := svc.Create(user, ruleBody("rule", `["EUR/USD"]`, priceAbove))
				if err != nil {
					t.Errorf("Create: %v", err)
					return
				}
				svc.List(user)
				// Every second rule is deleted again.
				if i%2 == 1 {
					if err := svc.Delete(user, r.ID); err != nil {
						t.Errorf("Delete: %v", err)
					}
				}
			}
		})
	}
	wg.Wait()

	for u := range users {
		user := "user-" + string(rune('a'+u))
		if got := len(svc.List(user)); got != perUser/2 {
			t.Errorf("%s has %d rules, want %d", user, got, perUser/2)
		}
	}

	// Replaying what the observer was told gives exactly the rules that
	// exist: no change was missed, repeated or reported out of order.
	live := make(map[string]bool)
	for _, event := range observer.seen() {
		verb, id, _ := strings.Cut(event, " ")
		switch {
		case verb == "added" && !live[id]:
			live[id] = true
		case verb == "removed" && live[id]:
			delete(live, id)
		default:
			t.Fatalf("observer saw %q out of order", event)
		}
	}
	if got, want := len(live), users*perUser/2; got != want {
		t.Errorf("observer's view has %d rules, want %d", got, want)
	}
	for _, r := range svc.repo.All() {
		if !live[r.ID] {
			t.Errorf("rule %s exists but the observer's view lacks it", r.ID)
		}
	}
}
