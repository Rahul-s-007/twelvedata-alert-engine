package cmd

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/spf13/cobra"

	"alertengine/internal/fakemarket"
)

func init() {
	var addr, candles string
	var tickEvery time.Duration
	cmd := &cobra.Command{
		Use:   "fake-market",
		Short: "Run a local stand-in for Twelve Data (REST from a candles file, random-walk WebSocket feed)",
		RunE: func(*cobra.Command, []string) error {
			srv, err := fakemarket.Load(candles)
			if err != nil {
				return err
			}
			srv.TickEvery = tickEvery
			slog.Info("fake market listening", "addr", addr)
			server := &http.Server{Addr: addr, Handler: srv, ReadHeaderTimeout: 10 * time.Second}
			return server.ListenAndServe()
		},
	}
	cmd.Flags().StringVar(&addr, "addr", ":9090", "listen address")
	cmd.Flags().StringVar(&candles, "candles", "evals/public_candles.json", "candles file")
	cmd.Flags().DurationVar(&tickEvery, "tick-every", 250*time.Millisecond, "interval between feed ticks of each subscribed symbol")
	root.AddCommand(cmd)
}
