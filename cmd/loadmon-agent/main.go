package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"mysql-load-monitor/internal/agent"
	"mysql-load-monitor/internal/liveoverhead"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) > 1 && os.Args[1] == "measure-overhead" {
		os.Exit(liveoverhead.RunMeasuredAgentCLI(
			ctx,
			os.Args[2:],
			os.Getenv,
			os.Stdin,
			os.Stdout,
			os.Stderr,
		))
	}
	os.Exit(agent.RunContext(ctx, os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr))
}
