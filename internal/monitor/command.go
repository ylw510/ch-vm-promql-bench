package monitor

import (
	"errors"
	"flag"
	"fmt"
	"os"
)

func Run(args []string) int {
	var err error
	switch {
	case len(args) > 0 && args[0] == "plugin":
		err = install(args[1:])
	case len(args) != 1:
		err = fmt.Errorf("expected one monitor command")
	case args[0] == "exporter":
		err = serve()
	case args[0] == "history":
		err = record()
	case args[0] == "peaks":
		err = peaks()
	case args[0] == "annotate":
		err = annotate()
	case args[0] == "snapshots":
		var text string
		text, err = loadHistory(historyDir())
		if err == nil {
			fmt.Print(text)
		}
	default:
		err = fmt.Errorf("unknown monitor command %q", args[0])
	}
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
