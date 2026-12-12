package cmd

import (
	"errors"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"alertengine/internal/loadtest"
)

func init() {
	var opt loadtest.Options
	var only string
	cmd := &cobra.Command{
		Use:   "loadtest",
		Short: "Stress a running engine and report throughput, latency, memory and correctness",
		Long: "Runs stress scenarios against a running engine and checks the alerts against an\n" +
			"independent reference. Point it at an engine started for the purpose (fresh data\n" +
			"directory, fake market): it creates many users and rules and, in the crash\n" +
			"scenario, kills the engine process.\n\nScenarios: " + strings.Join(loadtest.Names(), ", "),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if only != "" {
				opt.Only = strings.Split(only, ",")
			}
			if opt.Token == "" {
				opt.Token = os.Getenv("EVAL_TOKEN")
			}
			opt.Log = cmd.OutOrStdout()
			ok, err := loadtest.New(opt).Run()
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("load test: a check failed")
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&opt.URL, "url", "http://localhost:8080", "engine base URL")
	f.StringVar(&opt.Token, "token", "", "bearer token of POST /eval/ticks (default $EVAL_TOKEN)")
	f.Float64Var(&opt.Scale, "scale", 1, "size multiplier for every scenario")
	f.StringVar(&only, "only", "", "comma-separated scenarios to run (default all)")
	f.StringVar(&opt.Out, "out", "", "write the results as JSON to this file")
	root.AddCommand(cmd)
}
