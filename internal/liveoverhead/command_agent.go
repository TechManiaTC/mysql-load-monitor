package liveoverhead

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"time"

	"mysql-load-monitor/internal/measure"
)

type CommandMeasuredAgentOptions struct {
	Executable   string
	ConfigPath   string
	Args         []string
	Env          []string
	Stderr       io.Writer
	ReadyTimeout time.Duration
}

type CommandMeasuredAgent struct {
	options CommandMeasuredAgentOptions
	runCtx  context.Context
	cancel  context.CancelFunc

	cmd   *exec.Cmd
	stdin io.WriteCloser
	pid   int

	writeMu sync.Mutex
	mu      sync.Mutex
	waitCh  chan struct{}

	ready          bool
	closed         bool
	exitErr        error
	safeExitCode   string
	states         map[uint64]measuredAgentEvent
	metricEvents   []measuredAgentEvent
	metricInflight int
	accepted       uint64
}

func NewCommandMeasuredAgent(
	options CommandMeasuredAgentOptions,
) (*CommandMeasuredAgent, error) {
	if strings.TrimSpace(options.Executable) == "" {
		return nil, measure.ErrInvalidConfig
	}
	if len(options.Args) == 0 &&
		strings.TrimSpace(options.ConfigPath) == "" {
		return nil, measure.ErrInvalidConfig
	}
	if options.ReadyTimeout <= 0 {
		options.ReadyTimeout = 10 * time.Second
	}
	if options.Stderr == nil {
		options.Stderr = io.Discard
	}
	return &CommandMeasuredAgent{
		options: options,
		waitCh:  make(chan struct{}),
		states:  make(map[uint64]measuredAgentEvent),
	}, nil
}

func (a *CommandMeasuredAgent) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	a.mu.Lock()
	if a.cmd != nil {
		a.mu.Unlock()
		return errors.New("measured agent already started")
	}
	a.mu.Unlock()

	args := append([]string(nil), a.options.Args...)
	if len(args) == 0 {
		args = []string{
			"measure-overhead",
			"--config",
			a.options.ConfigPath,
			"--confirm-isolated",
		}
	}
	a.runCtx, a.cancel = context.WithCancel(ctx)
	command := exec.CommandContext(a.runCtx, a.options.Executable, args...)
	if a.options.Env != nil {
		command.Env = append([]string(nil), a.options.Env...)
	}
	stdin, err := command.StdinPipe()
	if err != nil {
		a.cancel()
		return err
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		a.cancel()
		return err
	}
	stderr, err := command.StderrPipe()
	if err != nil {
		a.cancel()
		return err
	}
	if err := command.Start(); err != nil {
		a.cancel()
		return err
	}
	a.mu.Lock()
	a.cmd = command
	a.stdin = stdin
	a.pid = command.Process.Pid
	a.notifyLocked()
	a.mu.Unlock()

	go a.readTelemetry(stdout)
	go a.readStderr(stderr)
	go func() {
		exitErr := command.Wait()
		a.mu.Lock()
		a.exitErr = exitErr
		a.closed = true
		a.notifyLocked()
		a.mu.Unlock()
	}()

	timer := time.NewTimer(a.options.ReadyTimeout)
	defer timer.Stop()
	for {
		a.mu.Lock()
		if a.ready {
			a.mu.Unlock()
			return nil
		}
		if a.closed {
			err := a.processErrorLocked(command.Wait())
			if err == nil {
				err = errors.New("measured_agent_exited")
			}
			a.mu.Unlock()
			return err
		}
		wait := a.waitCh
		a.mu.Unlock()
		select {
		case <-wait:
		case <-timer.C:
			_ = a.Close()
			return errors.New("measured_agent_start_timeout")
		case <-ctx.Done():
			_ = a.Close()
			return ctx.Err()
		}
	}
}

func (a *CommandMeasuredAgent) PID() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.pid
}

func (a *CommandMeasuredAgent) SetMode(
	ctx context.Context,
	requestID uint64,
	mode measure.Mode,
	scope string,
) (MeasuredAgentState, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	command := measuredModeCommand{
		RequestID: requestID,
		Mode:      string(mode),
		Scope:     scope,
	}
	if !validMeasuredMode(command.Mode) ||
		!validMeasuredScope(command.Scope) {
		return MeasuredAgentState{}, errMeasuredInvalidControl
	}
	encoded, err := json.Marshal(command)
	if err != nil {
		return MeasuredAgentState{}, errMeasuredInvalidControl
	}
	encoded = append(encoded, '\n')
	a.writeMu.Lock()
	a.mu.Lock()
	stdin := a.stdin
	closed := a.closed
	a.mu.Unlock()
	if closed || stdin == nil {
		a.writeMu.Unlock()
		return MeasuredAgentState{}, errors.New("measured_agent_not_running")
	}
	_, writeErr := stdin.Write(encoded)
	a.writeMu.Unlock()
	if writeErr != nil {
		return MeasuredAgentState{}, errors.New("measured_agent_not_running")
	}

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		a.mu.Lock()
		if event, ok := a.states[requestID]; ok {
			a.mu.Unlock()
			return MeasuredAgentState{
				AppliedMonotonicNS: event.AppliedMonotonicNS,
				AcceptedBatches:    event.AcceptedBatches,
			}, nil
		}
		if a.closed {
			err := a.processErrorLocked(a.exitErr)
			if err == nil {
				err = errors.New("measured_agent_exited")
			}
			a.mu.Unlock()
			return MeasuredAgentState{}, err
		}
		wait := a.waitCh
		a.mu.Unlock()
		select {
		case <-wait:
		case <-deadline.C:
			return MeasuredAgentState{}, errors.New("measured_agent_state_timeout")
		case <-ctx.Done():
			return MeasuredAgentState{}, ctx.Err()
		}
	}
}

func (a *CommandMeasuredAgent) MetricAttempts(
	fromMonotonicNS,
	toMonotonicNS int64,
) []measure.MetricRequestObservation {
	a.mu.Lock()
	defer a.mu.Unlock()
	output := make([]measure.MetricRequestObservation, 0)
	for _, event := range a.metricEvents {
		if event.StartedMonotonicNS < fromMonotonicNS ||
			event.StartedMonotonicNS > toMonotonicNS {
			continue
		}
		output = append(output, measure.MetricRequestObservation{
			StartedMonotonicNS: event.StartedMonotonicNS,
			LatencyNS:          event.LatencyNS,
			ResponseBytes:      event.ResponseBytes,
			Failed:             event.Failed,
			Status:             event.Status,
		})
	}
	return output
}

func (a *CommandMeasuredAgent) WaitMetricIdle(
	ctx context.Context,
	timeout time.Duration,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		a.mu.Lock()
		if a.metricInflight == 0 {
			a.mu.Unlock()
			return nil
		}
		if a.closed {
			a.mu.Unlock()
			return nil
		}
		wait := a.waitCh
		a.mu.Unlock()
		select {
		case <-wait:
		case <-timer.C:
			return errors.New("measured_agent_metric_idle_timeout")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (a *CommandMeasuredAgent) Close() error {
	a.mu.Lock()
	if a.closed {
		err := a.processErrorLocked(a.exitErr)
		a.mu.Unlock()
		return err
	}
	stdin := a.stdin
	cancel := a.cancel
	a.mu.Unlock()
	if stdin != nil {
		_ = stdin.Close()
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		a.mu.Lock()
		if a.closed {
			err := a.processErrorLocked(a.exitErr)
			a.mu.Unlock()
			return err
		}
		wait := a.waitCh
		a.mu.Unlock()
		select {
		case <-wait:
			continue
		case <-timer.C:
			if cancel != nil {
				cancel()
			}
			a.mu.Lock()
			wait = a.waitCh
			a.mu.Unlock()
			select {
			case <-wait:
				a.mu.Lock()
				defer a.mu.Unlock()
				if !a.closed {
					return errors.New("measured_agent_stop_timeout")
				}
				return a.processErrorLocked(a.exitErr)
			case <-time.After(time.Second):
				return errors.New("measured_agent_stop_timeout")
			}
		}
	}
}

func (a *CommandMeasuredAgent) readTelemetry(reader io.Reader) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64<<10), 2<<20)
	for scanner.Scan() {
		var event measuredAgentEvent
		if json.Unmarshal(scanner.Bytes(), &event) != nil {
			continue
		}
		a.mu.Lock()
		switch event.Kind {
		case "ready":
			a.ready = true
		case "metric_start":
			a.metricInflight++
		case "state":
			a.states[event.RequestID] = event
			if event.AcceptedBatches > a.accepted {
				a.accepted = event.AcceptedBatches
			}
		case "metric_request":
			a.metricEvents = append(a.metricEvents, event)
			if a.metricInflight > 0 {
				a.metricInflight--
			}
		case "final":
			if event.AcceptedBatches > a.accepted {
				a.accepted = event.AcceptedBatches
			}
		}
		a.notifyLocked()
		a.mu.Unlock()
	}
}

func (a *CommandMeasuredAgent) readStderr(reader io.Reader) {
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		_, _ = io.WriteString(a.options.Stderr, line+"\n")
		var document struct {
			Error string `json:"error"`
		}
		if json.Unmarshal([]byte(line), &document) == nil &&
			validSafeErrorCode(document.Error) {
			a.mu.Lock()
			a.safeExitCode = document.Error
			a.mu.Unlock()
		}
	}
}

func validSafeErrorCode(value string) bool {
	if value == "" || len(value) > 64 {
		return false
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		if (current >= 'a' && current <= 'z') ||
			(current >= '0' && current <= '9') ||
			current == '_' {
			continue
		}
		return false
	}
	return true
}

func (a *CommandMeasuredAgent) processErrorLocked(exitErr error) error {
	if exitErr == nil {
		return nil
	}
	if validSafeErrorCode(a.safeExitCode) {
		return fmt.Errorf("measured_agent_%s", a.safeExitCode)
	}
	return errors.New("measured_agent_exited")
}

func (a *CommandMeasuredAgent) notifyLocked() {
	close(a.waitCh)
	a.waitCh = make(chan struct{})
}
