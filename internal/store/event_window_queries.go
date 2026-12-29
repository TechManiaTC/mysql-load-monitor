package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"mysql-load-monitor/internal/lifecycle"
	"mysql-load-monitor/internal/model"
)

type EventWindowFilter struct {
	EventID      string
	InstanceID   string
	From         *time.Time
	To           *time.Time
	ResolutionNS int64
	Limit        int
	Offset       int
}

func (s *Store) EventWindow(
	ctx context.Context,
	filter EventWindowFilter,
) (model.EventWindow, error) {
	eventID := strings.TrimSpace(filter.EventID)
	instanceID := strings.TrimSpace(filter.InstanceID)
	if eventID == "" {
		return model.EventWindow{}, ErrNotFound
	}
	if filter.ResolutionNS < 0 || filter.Offset < 0 ||
		(filter.From != nil && filter.To != nil &&
			!filter.From.Before(*filter.To)) {
		return model.EventWindow{}, ErrInvalidEventWindowQuery
	}
	var storedInstanceID string
	var state, sceneID string
	err := s.db.QueryRowContext(
		ctx,
		`SELECT instance_id, state, scene_id
		 FROM events
		 WHERE id = ?`,
		eventID,
	).Scan(&storedInstanceID, &state, &sceneID)
	if errors.Is(err, sql.ErrNoRows) {
		var sceneInstance string
		var linkedEventID sql.NullString
		sceneErr := s.db.QueryRowContext(
			ctx,
			`SELECT instance_id, event_id
			 FROM event_scenes
			 WHERE observation_id = ? OR scene_id = ?
			 ORDER BY triggered_at DESC
			 LIMIT 1`,
			eventID,
			eventID,
		).Scan(&sceneInstance, &linkedEventID)
		if sceneErr == nil {
			if instanceID != "" && instanceID != sceneInstance {
				return model.EventWindow{}, ErrInstanceMismatch
			}
			if linkedEventID.Valid && linkedEventID.String != "" {
				filter.EventID = linkedEventID.String
				return s.EventWindow(ctx, filter)
			}
			return model.EventWindow{}, ErrEventNotConfirmed
		}
		if errors.Is(sceneErr, sql.ErrNoRows) {
			return model.EventWindow{}, ErrNotFound
		}
		return model.EventWindow{}, sceneErr
	}
	if err != nil {
		return model.EventWindow{}, err
	}
	if state != model.BaselineEventActive && state != model.BaselineEventRecovered {
		return model.EventWindow{}, ErrEventNotConfirmed
	}
	if instanceID != "" && instanceID != storedInstanceID {
		return model.EventWindow{}, ErrInstanceMismatch
	}
	var encoded string
	err = s.db.QueryRowContext(
		ctx,
		`SELECT data_json
		 FROM event_windows
		 WHERE event_id = ? AND instance_id = ?`,
		eventID,
		storedInstanceID,
	).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return model.EventWindow{}, ErrWindowExpired
	}
	if err != nil {
		return model.EventWindow{}, err
	}
	var window model.EventWindow
	if err := json.Unmarshal([]byte(encoded), &window); err != nil {
		return model.EventWindow{}, fmt.Errorf("decode event window: %w", err)
	}
	if window.Event.ID != eventID ||
		window.Event.InstanceID != storedInstanceID ||
		window.Event.SceneID != sceneID {
		return model.EventWindow{}, fmt.Errorf("stored event window identity mismatch")
	}
	queried, err := lifecycle.QueryEventWindow(
		window,
		lifecycle.EventWindowQueryOptions{
			InstanceID:   instanceID,
			From:         filter.From,
			To:           filter.To,
			ResolutionNS: filter.ResolutionNS,
			Limit:        filter.Limit,
			Offset:       filter.Offset,
		},
	)
	if errors.Is(err, lifecycle.ErrInvalidEventWindowQuery) {
		return model.EventWindow{}, ErrInvalidEventWindowQuery
	}
	if errors.Is(err, lifecycle.ErrEventWindowOutOfBounds) {
		return model.EventWindow{}, ErrWindowExpired
	}
	if err != nil {
		return model.EventWindow{}, err
	}
	return queried, nil
}
