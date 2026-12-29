package main

import (
	"os"

	"mysql-load-monitor/internal/cli"
)

func main() {
	os.Exit(cli.Run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr, cli.Dependencies{}))
}
