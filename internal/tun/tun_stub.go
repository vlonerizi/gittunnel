//go:build !linux

package tun

import (
	"context"
	"errors"

	"gittunnel/internal/mux"
)

// StartFromUnixSocket is supported on Linux/Android only.
func StartFromUnixSocket(ctx context.Context, sockName string, m *mux.Mux) (func() error, error) {
	return nil, errors.New("tun: unix fd handoff is only supported on Linux/Android")
}
