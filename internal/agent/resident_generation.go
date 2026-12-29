package agent

import (
	"strconv"
	"strings"

	"mysql-load-monitor/internal/model"
)

type serverGenerationIdentity struct {
	uuid      string
	startedAt int64
	valid     bool
}

func serverGenerationChanged(current string, collection Collection) bool {
	observed := observedServerGenerations(collection)
	if len(observed) == 0 {
		return false
	}
	known := parseServerGeneration(current)
	if !known.valid {
		return true
	}
	for _, candidate := range observed {
		if !sameServerGeneration(known, candidate) {
			return true
		}
	}
	return false
}

func observedServerGenerations(collection Collection) []serverGenerationIdentity {
	output := make([]serverGenerationIdentity, 0, 3)
	add := func(identity serverGenerationIdentity) {
		if !identity.valid {
			return
		}
		for _, existing := range output {
			if sameServerGeneration(existing, identity) {
				return
			}
		}
		output = append(output, identity)
	}
	if collection.Digest != nil && collection.Digest.ServerGeneration != nil {
		add(serverGenerationFromDigest(collection.Digest.ServerGeneration))
	}
	if collection.Source != nil && collection.Source.ServerGeneration != nil {
		add(serverGenerationFromSource(collection.Source.ServerGeneration))
	}
	if collection.Signal != nil {
		add(parseServerGeneration(collection.Signal.ServerGeneration))
	}
	return output
}

func serverGenerationFromDigest(
	value *model.DigestServerGeneration,
) serverGenerationIdentity {
	if value == nil || value.UUID == "" || value.StartedAtUnixSeconds < 0 {
		return serverGenerationIdentity{}
	}
	return serverGenerationIdentity{
		uuid:      value.UUID,
		startedAt: value.StartedAtUnixSeconds,
		valid:     true,
	}
}

func serverGenerationFromSource(
	value *model.SourceServerGeneration,
) serverGenerationIdentity {
	if value == nil || value.UUID == "" || value.StartedAtUnixSeconds < 0 {
		return serverGenerationIdentity{}
	}
	return serverGenerationIdentity{
		uuid:      value.UUID,
		startedAt: value.StartedAtUnixSeconds,
		valid:     true,
	}
}

func parseServerGeneration(value string) serverGenerationIdentity {
	value = strings.TrimSpace(value)
	separator := strings.LastIndexAny(value, ":@")
	if separator <= 0 || separator >= len(value)-1 {
		return serverGenerationIdentity{}
	}
	startedAt, err := strconv.ParseInt(value[separator+1:], 10, 64)
	if err != nil || startedAt < 0 {
		return serverGenerationIdentity{}
	}
	return serverGenerationIdentity{
		uuid:      value[:separator],
		startedAt: startedAt,
		valid:     true,
	}
}

func sameServerGeneration(
	left serverGenerationIdentity,
	right serverGenerationIdentity,
) bool {
	if !left.valid || !right.valid || left.uuid != right.uuid {
		return false
	}
	difference := left.startedAt - right.startedAt
	if difference < 0 {
		difference = -difference
	}
	return difference <= 1
}
