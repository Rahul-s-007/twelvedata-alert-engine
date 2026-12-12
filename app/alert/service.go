package alert

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	"alertengine/app/apierr"
	"alertengine/app/storage"
)

// Service is what engines and the API use to write and read alerts.
type Service struct {
	repo *Repository
}

// NewService returns an alert service.
func NewService(repo *Repository) *Service { return &Service{repo: repo} }

// Commit records alerts atomically with the engine state that goes with
// them. When it returns nil the alerts are durable and readable.
func (s *Service) Commit(alerts []*Alert, state []storage.Op) error {
	if len(alerts) == 0 && len(state) == 0 {
		return nil
	}
	return s.repo.Commit(alerts, state)
}

// List returns a user's alerts detected at or after since, oldest first,
// each as the JSON document the API serves.
func (s *Service) List(userID, since, limit string) ([]json.RawMessage, error) {
	from, err := ParseTime(since)
	if err != nil {
		return nil, apierr.New(apierr.Invalid, "since: %s", err)
	}
	n := 0
	if limit != "" {
		n, err = strconv.Atoi(limit)
		if err != nil || n < 1 {
			return nil, apierr.New(apierr.Invalid, "limit: must be a positive whole number, got %q", limit)
		}
	}
	return s.repo.Since(userID, from, n), nil
}

// Count returns the number of stored alerts.
func (s *Service) Count() int { return s.repo.Count() }

// maxUnixMillis is the year 5138 in milliseconds: anything larger is not a
// timestamp.
const maxUnixMillis = 1e14

// ParseTime reads an RFC 3339 time or a unix time in seconds or
// milliseconds. Empty means the beginning of time.
func ParseTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, nil
	}
	if n, err := strconv.ParseFloat(s, 64); err == nil {
		if math.IsNaN(n) || n < 0 || n > maxUnixMillis {
			return time.Time{}, apierr.New(apierr.Invalid, "%q is not a unix timestamp in seconds or milliseconds", s)
		}
		if n > 1e11 {
			return time.UnixMilli(int64(n)).UTC(), nil
		}
		return time.Unix(0, int64(n*1e9)).UTC(), nil
	}
	// A "+" in a query string arrives as a space.
	t, err := time.Parse(time.RFC3339Nano, strings.Replace(s, " ", "+", 1))
	if err != nil {
		return time.Time{}, apierr.New(apierr.Invalid, "%q is not an RFC 3339 time such as 2026-12-12T15:00:00Z, nor a unix timestamp", s)
	}
	return t.UTC(), nil
}

// Exists reports whether an alert with this ID is stored.
func (s *Service) Exists(id string) bool { return s.repo.Exists(id) }
