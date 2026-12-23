// Compatibility entry point for the original replay binary protocol.
package main

import (
	"os"

	"ch-vm-promql-bench/internal/datasetcli"
)

func main() { os.Exit(datasetcli.Run(os.Args[1:], true)) }
