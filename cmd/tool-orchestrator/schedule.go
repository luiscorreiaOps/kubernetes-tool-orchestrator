package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/schedule"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/inbox"
)

const scheduleCoordinatorMode = "schedule-coordinator"

// scheduleNow is the coordinator's clock; tests replace it.
var scheduleNow = time.Now

// scheduleSetup is what the schedules block contributes to the service.
type scheduleSetup struct {
	backend     orchestrator.ScheduleBackend
	agents      []string
	coordinator *orchestrator.ScheduleCoordinator
	service     *schedule.Service
}

func parseSchedules(c orchestrator.ServiceConfig) (*schedule.Config, error) {
	if len(c.Schedules) == 0 {
		if c.Mode == scheduleCoordinatorMode {
			return nil, fmt.Errorf("schedule-coordinator mode requires a schedules block")
		}
		return nil, nil
	}
	var config schedule.Config
	if e := strictUnmarshal(c.Schedules, &config); e != nil {
		return nil, fmt.Errorf("invalid schedules: %w", e)
	}
	return &config, nil
}

// configuredSchedules enables GetSchedule: API replicas forward calls to the
// coordinator; the coordinator keeps the encrypted journal and delivers.
func configuredSchedules(c orchestrator.ServiceConfig, audit orchestrator.Observer) (*scheduleSetup, error) {
	config, e := parseSchedules(c)
	if config == nil || e != nil {
		return &scheduleSetup{}, e
	}
	if _, e = orchestrator.ReadScheduleToken(config.ServiceTokenFile); e != nil {
		return nil, fmt.Errorf("schedules.service_token_file must hold a token of 32 to 4096 bytes")
	}
	switch c.Mode {
	case "tool-api":
		if e = config.ValidateReplica(); e != nil {
			return nil, e
		}
		remote, e := adapters.NewScheduleRemote(config.CoordinatorURL, config.ServiceTokenFile, c.Environment, c.Outbound)
		if e != nil {
			return nil, e
		}
		return &scheduleSetup{backend: remote, agents: config.AllowedAgents}, nil
	case scheduleCoordinatorMode:
		return coordinatorSchedules(c, *config, audit)
	}
	return nil, fmt.Errorf("schedules is available in tool-api and schedule-coordinator modes only")
}

func coordinatorSchedules(c orchestrator.ServiceConfig, config schedule.Config, audit orchestrator.Observer) (*scheduleSetup, error) {
	limits, e := config.CoordinatorLimits()
	if e != nil {
		return nil, e
	}
	hub, e := schedule.NewHub(*config.Hub, c.Outbound, c.Environment)
	if e != nil {
		return nil, e
	}
	key, e := inboxKey(config.KeyFile)
	if e != nil {
		return nil, fmt.Errorf("schedules.key_file must contain exactly 32 bytes")
	}
	defer clear(key)
	journal, e := inbox.OpenFileJournal(config.Directory, key)
	if e != nil {
		return nil, fmt.Errorf("schedules journal: %w", e)
	}
	service, e := schedule.New(schedule.Options{Journal: journal, Limits: limits, Hub: hub, Observer: audit, Now: func() time.Time { return scheduleNow() }})
	if e != nil {
		_ = journal.Close()
		return nil, e
	}
	coordinator := &orchestrator.ScheduleCoordinator{TokenFile: config.ServiceTokenFile, Health: service.Health}
	return &scheduleSetup{backend: service, agents: config.AllowedAgents, coordinator: coordinator, service: service}, nil
}

// attachSchedules puts the coordinator's role, loop, metrics and cleanup on
// the server.
func attachSchedules(setup *scheduleSetup, server *orchestrator.Server) {
	if setup.service == nil {
		return
	}
	server.ScheduleCoordinator = setup.coordinator
	server.Background = combineBackground(server.Background, setup.service.Run)
	server.ExtraMetrics = combineMetrics(server.ExtraMetrics, setup.service.WriteMetrics)
	server.Cleanup = func() { _ = setup.service.Close() }
}

// scheduleTarget adds the Pulse target of the coordinator calls.
func scheduleTarget(c orchestrator.ServiceConfig) (string, bool) {
	config, e := parseSchedules(c)
	if e != nil || config == nil || c.Mode != "tool-api" {
		return "", false
	}
	return config.CoordinatorURL, true
}

// refusingExecutor is the coordinator's executor: it serves no tool.
type refusingExecutor struct{}

func (refusingExecutor) Execute(context.Context, orchestrator.Subject, orchestrator.Definition, json.RawMessage, string) (json.RawMessage, error) {
	return nil, &orchestrator.Error{Code: "forbidden", Message: "the schedule coordinator executes no tool"}
}
