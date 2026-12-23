// Command monitor is the static, standalone entry point for the Compose services.
package main

import (
	"os"

	"ch-vm-promql-bench/internal/monitor"
)

func main() { os.Exit(monitor.Run(os.Args[1:])) }
