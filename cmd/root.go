// Package cmd holds the engine's run modes as cobra commands.
package cmd

import (
	"os"

	"github.com/spf13/cobra"
)

var root = &cobra.Command{
	Use:           "alertengine",
	Short:         "Market alert engine on Twelve Data",
	SilenceUsage:  true,
	SilenceErrors: false,
}

// Execute runs the command line.
func Execute() {
	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}
