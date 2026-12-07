// dqrepro: minimal reproductions of the bugs in findings/01..05.
//
//	dqrepro node -addr 127.0.0.1:9001 -dir /tmp/x [-join a,b] [-external] [-snapshots]
//	dqrepro idle        container entrypoint: signals setup complete, then waits
//	dqrepro run NN      runs repro NN (01..05) and prints REPRODUCED / NOT REPRODUCED
//
// Every repro starts its dqlite nodes as child processes on 127.0.0.1, uses
// go-dqlite the way an ordinary application does (no workarounds), and
// reports through Antithesis assertions as well as stdout.
package main

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/lifecycle"
)

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "node":
		runNode(os.Args[2:])
	case "idle":
		lifecycle.SetupComplete(map[string]any{"workload": "dqlite-repro"})
		for {
			time.Sleep(time.Hour)
		}
	case "run":
		if len(os.Args) < 3 {
			usage()
		}
		repros := map[string]func() bool{
			"01": repro01, "02": repro02, "03": repro03, "04": repro04, "05": repro05, "06": repro06,
		}
		f, ok := repros[os.Args[2]]
		if !ok {
			usage()
		}
		reproduced := f()
		killChildren()
		if reproduced {
			fmt.Printf("REPRODUCED %s\n", os.Args[2])
		} else {
			fmt.Printf("NOT REPRODUCED %s\n", os.Args[2])
		}
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: dqrepro node ... | idle | run 01..06")
	os.Exit(2)
}
