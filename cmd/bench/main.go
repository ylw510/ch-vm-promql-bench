// Command bench runs the benchmark suites, dataset tools and monitoring commands.
package main

import (
	"fmt"
	"os"

	"ch-vm-promql-bench/internal/chversion"
	"ch-vm-promql-bench/internal/datasetcli"
	"ch-vm-promql-bench/internal/monitor"
	"ch-vm-promql-bench/internal/promql"
	"ch-vm-promql-bench/internal/rollup"
)

func main() {
	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "ch-version":
			os.Exit(chversion.Run(args[1:]))
		case "remote-write":
			os.Exit(datasetcli.RemoteWrite(args[1:]))
		case "dashboard":
			if err := dashboard(args[1:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		case "history", "peaks", "annotate", "snapshots", "plugin", "exporter":
			os.Exit(monitor.Run(args))
		case "rollup":
			os.Exit(rollup.Run(args[1:]))
		case "dataset":
			os.Exit(datasetcli.Run(args[1:], false))
		case "promql":
			args = args[1:]
		case "help", "-h", "--help":
			fmt.Println("bench ch-version list|resolve [--version VERSION]\nbench remote-write [options]\nbench rollup [options]\nbench history|peaks|annotate|snapshots|exporter|plugin\nbench dashboard build|prepare|viewer|health\nbench dataset generate|verify|replay [options]\nbench promql [options]   (promql is the default)")
			args = []string{"--help"}
		}
	}
	os.Exit(promql.Run(args))
}
