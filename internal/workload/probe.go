package workload

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"mysql-load-monitor/internal/privacy"
)

const DigestProbeSchemaVersion = "loadgen.digests.v1"

type TemplateDigestProbe struct {
	TemplateID  TemplateID `json:"template_id"`
	Role        Role       `json:"role"`
	MySQLDigest string     `json:"mysql_digest"`
}

type DigestProbe struct {
	SchemaVersion string                `json:"schema_version"`
	Scenario      Scenario              `json:"scenario"`
	Templates     []TemplateDigestProbe `json:"templates"`
	Cleanup       CleanupRecord         `json:"cleanup"`
}

func ProbeTemplateDigests(
	ctx context.Context,
	cfg Config,
	target Target,
	backend Backend,
) (result DigestProbe, resultErr error) {
	if err := cfg.Validate(); err != nil {
		return DigestProbe{}, err
	}
	if err := target.Validate(); err != nil {
		return DigestProbe{}, err
	}
	if backend == nil {
		return DigestProbe{}, ErrBackendRequired
	}
	target.Database = strings.TrimSpace(target.Database)
	templates := workloadTemplates(cfg, target)
	result = DigestProbe{
		SchemaVersion: DigestProbeSchemaVersion,
		Scenario:      cfg.Scenario,
		Templates:     make([]TemplateDigestProbe, 0, len(templates)),
	}
	defer func() {
		cleanupCtx, cancelCleanup := context.WithTimeout(
			context.Background(),
			cleanupTimeout,
		)
		defer cancelCleanup()
		result.Cleanup.Attempted = true
		if err := backend.Cleanup(cleanupCtx); err != nil {
			result.Cleanup.ErrorClass = "cleanup_failed"
			resultErr = errors.Join(
				resultErr,
				fmt.Errorf("cleanup workload data: %w", err),
			)
		} else {
			result.Cleanup.Succeeded = true
		}
		if err := backend.Close(); err != nil {
			resultErr = errors.Join(
				resultErr,
				fmt.Errorf("close workload backend: %w", err),
			)
		}
	}()

	if cfg.Scenario != ScenarioLong {
		spec := DataSpec{
			Database: target.Database,
			Table:    cfg.Table,
			Rows:     cfg.Rows,
		}
		if err := backend.Prepare(ctx, spec); err != nil {
			return result, fmt.Errorf("prepare workload data: %w", err)
		}
	}
	resolver, ok := backend.(TemplateDigestResolver)
	if !ok {
		return result, fmt.Errorf(
			"%w: %s",
			ErrTemplateDigestUnavailable,
			DigestFailureResolverUnavailable,
		)
	}
	templateIDs := make([]TemplateID, 0, len(templates))
	for _, template := range templates {
		templateIDs = append(templateIDs, template.id)
	}
	probeCtx, cancelProbe := context.WithTimeout(ctx, digestProbeTimeout)
	defer cancelProbe()
	resolved, err := resolver.ResolveTemplateDigests(probeCtx, templateIDs)
	if err != nil {
		return result, fmt.Errorf(
			"%w: %s",
			ErrTemplateDigestUnavailable,
			DigestFailureResolutionFailed,
		)
	}
	for _, template := range templates {
		raw, exists := resolved[template.id]
		if !exists || strings.TrimSpace(raw) == "" {
			return result, fmt.Errorf(
				"%w: %s",
				ErrTemplateDigestUnavailable,
				DigestFailureIncomplete,
			)
		}
		digest, valid := privacy.NormalizeMySQLDigest(raw)
		if !valid {
			return result, fmt.Errorf(
				"%w: %s",
				ErrTemplateDigestUnavailable,
				DigestFailureInvalid,
			)
		}
		result.Templates = append(result.Templates, TemplateDigestProbe{
			TemplateID:  template.id,
			Role:        template.role,
			MySQLDigest: digest,
		})
	}
	return result, nil
}
