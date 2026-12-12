// Package apierr holds the error kinds that cross from services to HTTP
// controllers, so every controller maps failures to status codes the same
// way.
package apierr

import (
	"errors"
	"fmt"
)

// Kind classifies an error for the HTTP layer.
type Kind int

const (
	// Invalid means the request is wrong and the message says how to fix it.
	Invalid Kind = iota + 1
	// NotFound means the addressed resource does not exist.
	NotFound
	// Unauthorized means credentials are missing or wrong.
	Unauthorized
	// Upstream means the market data API failed or was unreachable.
	Upstream
)

// Error is an error with a kind and a message safe to show to the caller.
type Error struct {
	Kind    Kind
	Message string
}

func (e *Error) Error() string { return e.Message }

// New builds an Error.
func New(kind Kind, format string, args ...any) *Error {
	return &Error{Kind: kind, Message: fmt.Sprintf(format, args...)}
}

// KindOf reports the kind of err, or zero if it carries none.
func KindOf(err error) Kind {
	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}
	return 0
}
