package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"mysql-load-monitor/internal/server"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(server.RunContext(ctx, os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr))
}
