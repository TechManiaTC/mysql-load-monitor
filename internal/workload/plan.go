package workload

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
	"time"
)

const PlanSchemaVersion = "loadgen.plan.v1"

type Scenario string

const (
	ScenarioLong              Scenario = "long"
	ScenarioIndexed           Scenario = "indexed"
	ScenarioMixed             Scenario = "mixed"
	ScenarioIndistinguishable Scenario = "indistinguishable"
)

type Role string

const (
	RolePrimary  Role = "primary"
	RoleAffected Role = "affected"
	RolePeer     Role = "peer"
)

const (
	PhaseBaseline = "baseline"
	PhaseAnomaly  = "load"
)

type TemplateID string

const (
	TemplateLongQuery          TemplateID = "long_query"
	TemplateIndexedLookup      TemplateID = "indexed_lookup"
	TemplateAffectedScan       TemplateID = "affected_scan"
	TemplateIndistinguishableA TemplateID = "indistinguishable_a"
	TemplateIndistinguishableB TemplateID = "indistinguishable_b"
)

type Config struct {
	Scenario       Scenario
	Seed           int64
	Rate           int
	AffectedRate   int
	Concurrency    int
	StartDelay     time.Duration
	PhaseOffset    time.Duration
	Duration       time.Duration
	Rows           int
	Table          string
	LongIterations int64
}

type Parameters struct {
	Iterations int64  `json:"iterations,omitempty"`
	Salt       string `json:"salt,omitempty"`
	RowID      int64  `json:"row_id,omitempty"`
	Bucket     int64  `json:"bucket,omitempty"`
}

type Operation struct {
	Sequence       int           `json:"sequence"`
	Offset         time.Duration `json:"offset_ns"`
	Phase          string        `json:"phase"`
	Role           Role          `json:"role"`
	Template       TemplateID    `json:"template"`
	ConnectionSlot int           `json:"connection_slot"`
	Parameters     Parameters    `json:"parameters"`
}

type Plan struct {
	SchemaVersion string        `json:"schema_version"`
	Seed          int64         `json:"seed"`
	Scenario      Scenario      `json:"scenario"`
	Rate          int           `json:"rate_per_second"`
	AffectedRate  int           `json:"affected_rate_per_second"`
	Concurrency   int           `json:"concurrency"`
	StartDelay    time.Duration `json:"start_delay_ns"`
	PhaseOffset   time.Duration `json:"phase_offset_ns"`
	Duration      time.Duration `json:"duration_ns"`
	Operations    []Operation   `json:"operations"`
	PlanSHA256    string        `json:"plan_sha256"`
}

func BuildPlan(cfg Config) Plan {
	rng := rand.New(rand.NewSource(cfg.Seed))
	start := cfg.StartDelay + cfg.PhaseOffset
	stop := cfg.StartDelay + cfg.Duration

	operations := make([]Operation, 0)
	switch cfg.Scenario {
	case ScenarioLong:
		operations = append(operations, buildStream(rng, cfg, start, stop, cfg.Rate, RolePrimary,
			TemplateLongQuery, anomalyPhase, func() Parameters {
				return Parameters{
					Iterations: cfg.LongIterations,
					Salt:       fmt.Sprintf("%016x", rng.Uint64()),
				}
			})...)
	case ScenarioIndexed:
		operations = append(operations, buildStream(rng, cfg, start, stop, cfg.Rate, RolePrimary,
			TemplateIndexedLookup, anomalyPhase, func() Parameters {
				return Parameters{RowID: int64(rng.Intn(cfg.Rows) + 1)}
			})...)
	case ScenarioMixed:
		affectedPhase := func(offset time.Duration) string {
			if offset < cfg.StartDelay {
				return PhaseBaseline
			}
			return PhaseAnomaly
		}
		operations = append(operations, buildStream(rng, cfg, start, stop, cfg.Rate, RolePrimary,
			TemplateIndexedLookup, anomalyPhase, func() Parameters {
				return Parameters{RowID: int64(rng.Intn(cfg.Rows) + 1)}
			})...)
		operations = append(operations, buildStream(rng, cfg, 0, stop, cfg.AffectedRate, RoleAffected,
			TemplateAffectedScan, affectedPhase, func() Parameters {
				return Parameters{Bucket: int64(rng.Intn(64))}
			})...)
	case ScenarioIndistinguishable:
		operations = append(
			operations,
			buildIndistinguishablePairs(rng, cfg, start, stop)...,
		)
	}

	sort.SliceStable(operations, func(i, j int) bool {
		if operations[i].Offset == operations[j].Offset {
			return operations[i].Role < operations[j].Role
		}
		return operations[i].Offset < operations[j].Offset
	})
	for i := range operations {
		operations[i].Sequence = i
	}

	plan := Plan{
		SchemaVersion: PlanSchemaVersion,
		Seed:          cfg.Seed,
		Scenario:      cfg.Scenario,
		Rate:          cfg.Rate,
		AffectedRate:  cfg.AffectedRate,
		Concurrency:   cfg.Concurrency,
		StartDelay:    cfg.StartDelay,
		PhaseOffset:   cfg.PhaseOffset,
		Duration:      cfg.Duration,
		Operations:    operations,
	}
	plan.PlanSHA256 = planHash(plan)
	return plan
}

func buildIndistinguishablePairs(
	rng *rand.Rand,
	cfg Config,
	start time.Duration,
	stop time.Duration,
) []Operation {
	rateDuration := time.Duration(cfg.Rate)
	interval := time.Second / rateDuration
	remainder := time.Second % rateDuration
	operations := make([]Operation, 0)
	for index := int64(0); ; index++ {
		earliest := start +
			time.Duration(index)*interval +
			time.Duration(index*int64(remainder)/int64(rateDuration))
		if earliest >= stop {
			break
		}
		latest := earliest + interval
		if index*int64(remainder)/int64(rateDuration) < (index+1)*int64(remainder)/int64(rateDuration) {
			latest++
		}
		if latest > stop {
			latest = stop
		}
		span := int64(latest - earliest)
		offset := earliest
		if span > 0 {
			offset += time.Duration(rng.Int63n(span))
		}
		firstSlot := int(index%int64(cfg.Concurrency)) + 1
		secondSlot := (firstSlot+cfg.Concurrency/2-1)%cfg.Concurrency + 1
		if secondSlot == firstSlot {
			secondSlot = firstSlot%cfg.Concurrency + 1
		}
		parameters := Parameters{Bucket: 0}
		for _, item := range []struct {
			template TemplateID
			slot     int
		}{
			{template: TemplateIndistinguishableA, slot: firstSlot},
			{template: TemplateIndistinguishableB, slot: secondSlot},
		} {
			operations = append(operations, Operation{
				Offset:         offset,
				Phase:          anomalyPhase(offset),
				Role:           RolePeer,
				Template:       item.template,
				ConnectionSlot: item.slot,
				Parameters:     parameters,
			})
		}
	}
	return operations
}

func buildStream(
	rng *rand.Rand,
	cfg Config,
	start time.Duration,
	stop time.Duration,
	rate int,
	role Role,
	template TemplateID,
	phaseForOffset func(time.Duration) string,
	parameters func() Parameters,
) []Operation {
	if rate <= 0 {
		return nil
	}
	rateDuration := time.Duration(rate)
	interval := time.Second / rateDuration
	remainder := time.Second % rateDuration
	operations := make([]Operation, 0)
	for index := int64(0); ; index++ {
		earliest := start +
			time.Duration(index)*interval +
			time.Duration(index*int64(remainder)/int64(rateDuration))
		if earliest >= stop {
			break
		}
		latest := earliest + interval
		if index*int64(remainder)/int64(rateDuration) < (index+1)*int64(remainder)/int64(rateDuration) {
			latest++
		}
		if latest > stop {
			latest = stop
		}
		span := int64(latest - earliest)
		offset := earliest
		if span > 0 {
			offset += time.Duration(rng.Int63n(span))
		}
		operations = append(operations, Operation{
			Offset:         offset,
			Phase:          phaseForOffset(offset),
			Role:           role,
			Template:       template,
			ConnectionSlot: rng.Intn(cfg.Concurrency) + 1,
			Parameters:     parameters(),
		})
	}
	return operations
}

func anomalyPhase(time.Duration) string {
	return PhaseAnomaly
}

func planHash(plan Plan) string {
	plan.PlanSHA256 = ""
	encoded, err := json.Marshal(plan)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}
