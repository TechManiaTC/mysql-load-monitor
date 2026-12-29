package workload

import (
	"errors"
	"fmt"
	"regexp"
)

var (
	ErrInvalidConfig    = errors.New("invalid workload configuration")
	ErrUnsafeTableName  = errors.New("table name must be a safe loadgen_ identifier")
	loadgenTablePattern = regexp.MustCompile(`^loadgen_[a-z0-9_]{1,40}$`)
)

func (cfg Config) Validate() error {
	if cfg.Rate <= 0 {
		return fmt.Errorf("%w: rate must be positive", ErrInvalidConfig)
	}
	if cfg.Concurrency <= 0 {
		return fmt.Errorf("%w: concurrency must be positive", ErrInvalidConfig)
	}
	if cfg.Duration <= 0 {
		return fmt.Errorf("%w: duration must be positive", ErrInvalidConfig)
	}
	if cfg.StartDelay < 0 {
		return fmt.Errorf("%w: start delay cannot be negative", ErrInvalidConfig)
	}
	if cfg.PhaseOffset < 0 || cfg.PhaseOffset >= cfg.Duration {
		return fmt.Errorf("%w: phase offset must be within the active window", ErrInvalidConfig)
	}

	switch cfg.Scenario {
	case ScenarioLong:
		if cfg.LongIterations <= 0 {
			return fmt.Errorf("%w: long iterations must be positive", ErrInvalidConfig)
		}
	case ScenarioIndexed:
		if cfg.Rows <= 0 {
			return fmt.Errorf("%w: rows must be positive", ErrInvalidConfig)
		}
		if !loadgenTablePattern.MatchString(cfg.Table) {
			return ErrUnsafeTableName
		}
	case ScenarioMixed, ScenarioIndistinguishable:
		if cfg.AffectedRate <= 0 {
			if cfg.Scenario == ScenarioMixed {
				return fmt.Errorf("%w: affected rate must be positive", ErrInvalidConfig)
			}
		}
		if cfg.Rows <= 0 {
			return fmt.Errorf("%w: rows must be positive", ErrInvalidConfig)
		}
		if !loadgenTablePattern.MatchString(cfg.Table) {
			return ErrUnsafeTableName
		}
	default:
		return fmt.Errorf("%w: unknown scenario %q", ErrInvalidConfig, cfg.Scenario)
	}
	return nil
}
