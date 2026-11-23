package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// runWithUserAuth gives the browser listener and the existing runtime group one
// process lifetime. Callback HTTP cannot outlive storage shutdown. This listener
// never receives Slack events; Socket Mode remains the Slack transport.
func runWithUserAuth(ctx context.Context, address string, handler http.Handler, run func(context.Context) error, log *slog.Logger) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("cannot listen for user authentication")
	}
	return serveUserAuth(ctx, listener, handler, run, log)
}

func serveUserAuth(ctx context.Context, listener net.Listener, handler http.Handler, run func(context.Context) error, log *slog.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      150 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	finished := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		finished <- err
		if err != nil {
			cancel()
		}
	}()
	if log != nil {
		log.Info("user_auth_listener", "state", "listening")
	}
	runErr := run(ctx)
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
	}
	if err := <-finished; err != nil {
		return errors.Join(runErr, fmt.Errorf("user authentication listener failed"))
	}
	return runErr
}
