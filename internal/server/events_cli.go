package server

import (
	"context"
	"errors"
	"flag"
	"io"
	"strings"
	"time"

	"mysql-load-monitor/internal/store"
)

func runEventsList(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server events list", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	var filter store.EventFilter
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	flags.StringVar(&filter.InstanceID, "instance-id", "", "instance identifier")
	flags.StringVar(&filter.State, "state", "", "event state")
	flags.IntVar(&filter.Limit, "limit", 100, "maximum events")
	flags.IntVar(&filter.Offset, "offset", 0, "event offset")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	filter.InstanceID = strings.TrimSpace(filter.InstanceID)
	filter.State = strings.TrimSpace(filter.State)
	if flags.NArg() != 0 ||
		strings.TrimSpace(databasePath) == "" ||
		filter.Limit <= 0 ||
		filter.Offset < 0 ||
		(filter.State != "" && filter.State != "active" && filter.State != "recovered") {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	persistentStore, err := store.Open(store.Config{DatabasePath: databasePath})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer persistentStore.Close()
	list, err := persistentStore.ListEvents(ctx, filter)
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	writeDocument(stdout, eventsDocument{
		SchemaVersion: "loadmon.events.v1",
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		Summary: eventsSummary{
			Events:       len(list.Events),
			ActiveEvents: list.ActiveEvents,
			Observations: len(list.Observations),
		},
		Events:       list.Events,
		Observations: list.Observations,
	})
	return 0
}

func runEventsShow(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server events show", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	eventID := ""
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	flags.StringVar(&eventID, "event-id", "", "event or observation identifier")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	eventID = strings.TrimSpace(eventID)
	if flags.NArg() != 0 ||
		strings.TrimSpace(databasePath) == "" ||
		eventID == "" ||
		len(eventID) > 256 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	persistentStore, err := store.Open(store.Config{DatabasePath: databasePath})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer persistentStore.Close()
	record, err := persistentStore.EventByID(ctx, eventID)
	if errors.Is(err, store.ErrNotFound) {
		return writeCLIError(stderr, "event_not_found", 1)
	}
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	writeDocument(stdout, eventDocument{
		SchemaVersion: "loadmon.event.v1",
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		Confirmed:     record.Confirmed,
		Event:         record.Event,
		Observation:   record.Observation,
		Current:       record.Current,
	})
	return 0
}
