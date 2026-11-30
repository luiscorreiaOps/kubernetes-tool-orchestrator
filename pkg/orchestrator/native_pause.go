package orchestrator

import "context"

// ReadResultToolName is the large-result reading meta-tool.
const ReadResultToolName = "tool_orchestrator_read_result"

// pausableNativeTools are the native tools an operator can pause at runtime,
// for maintenance, with a tool flag named like the tool. Discovery and
// execution of catalog tools are never paused this way.
var pausableNativeTools = map[string]bool{GetVaultToolName: true, ReadResultToolName: true, pulseToolName: true, GetScheduleToolName: true, GetStandardToolName: true}

// ReasonNativeToolPaused marks a call refused because its tool is paused.
const ReasonNativeToolPaused = "native_tool_paused"

// NativeToolAvailable applies the tool flags to a native tool, exactly as to
// a catalog tool: a flag named like the tool that is disabled (or the global
// emergency switch) pauses it for the users and agents it selects. Without a
// flag the tool stays available. A paused tool answers unavailable, so the
// model knows to try later; a flag source that cannot answer fails closed.
func (c *Core) NativeToolAvailable(ctx context.Context, s Subject, name string) error {
	if !pausableNativeTools[name] || (c.options.ToolFlags == nil && !c.requiredFlags[name]) {
		return nil
	}
	e := c.checkToolFlags(ctx, s, Entry{ID: name, Name: name, Version: "1"})
	if e == nil || Code(e) != codeForbidden {
		return e
	}
	return &Error{Code: codeUnavailable, Message: name + " is paused by the operator for maintenance; try again later", Reason: ReasonNativeToolPaused}
}

// nativeToolListed reports whether a native tool is offered to this caller.
func (s *Server) nativeToolListed(ctx context.Context, subject Subject, name string) bool {
	return s.Core.NativeToolAvailable(ctx, subject, name) == nil
}
