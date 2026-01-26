package multiplexer

// Message routing rules based on dyctl design.
//
// Broadcast messages go to ALL connected clients (primary + secondary).
// Primary-only messages go ONLY to the primary client.
// Primary-only commands can ONLY be sent by the primary client.

// broadcastCommands are messages from Dyalog that should go to all clients.
// These represent session state that everyone should see.
var broadcastCommands = map[string]bool{
	"AppendSessionOutput":   true,
	"SetPromptType":         true,
	"EchoInput":             true,
	"HadError":              true,
	"UpdateSessionCaption":  true,
	"SysError":              true,
	"Disconnect":            true,
	"ReplyIdentify":         true,
	"NotificationMessage":   true,
	"StatusOutput":          true,
}

// primaryOnlyFromDyalog are messages from Dyalog that only the primary should receive.
// These are UI features like editors, dialogs, and debugging.
var primaryOnlyFromDyalog = map[string]bool{
	// Editor/Window management
	"OpenWindow":        true,
	"UpdateWindow":      true,
	"CloseWindow":       true,
	"GotFocus":          true,
	"WindowTypeChanged": true,

	// Dialogs
	"OptionsDialog":    true,
	"StringDialog":     true,
	"TaskDialog":       true,
	"ShowHTML":         true,

	// Debugging
	"SetHighlightLine":   true,
	"SetLineAttributes":  true,
	"FocusThread":        true,
	"HighlightLine":      true,

	// Autocomplete
	"ReplyGetAutocomplete": true,
	"ValueTip":             true,

	// Other UI
	"ReplyTreeList":       true,
	"UpdateDisplayName":   true,
	"ReplySaveChanges":    true,
	"ReplyGetLog":         true,
	"ShowStack":           true,
}

// primaryOnlyToDyalog are commands that only the primary can send to Dyalog.
// Secondary clients attempting to send these are silently ignored.
var primaryOnlyToDyalog = map[string]bool{
	// Editor operations
	"Edit":          true,
	"SaveChanges":   true,
	"CloseWindow":   true,

	// Debugging
	"Continue":      true,
	"StepInto":      true,
	"StepOver":      true,
	"RunCurrentLine": true,
	"TraceBackward": true,
	"Cutback":       true,
	"RestartThreads": true,

	// Line attributes (breakpoints)
	"SetLineAttributes": true,

	// Dialog responses
	"ReplyOptionsDialog": true,
	"ReplyStringDialog":  true,
	"ReplyTaskDialog":    true,

	// Tree operations
	"TreeGetItem":   true,
	"TreeSetItem":   true,
	"TreeList":      true,

	// Other
	"GetAutocomplete": true,
	"GetLog":          true,
}

// IsBroadcast returns true if the message should go to all clients.
func IsBroadcast(cmd string) bool {
	return broadcastCommands[cmd]
}

// IsPrimaryOnlyFromDyalog returns true if the message should only go to primary.
func IsPrimaryOnlyFromDyalog(cmd string) bool {
	return primaryOnlyFromDyalog[cmd]
}

// IsPrimaryOnlyToDyalog returns true if only the primary can send this command.
func IsPrimaryOnlyToDyalog(cmd string) bool {
	return primaryOnlyToDyalog[cmd]
}

// cacheableCommands are messages we cache for late-joining clients.
var cacheableCommands = map[string]bool{
	"ReplyIdentify":        true,
	"UpdateSessionCaption": true,
	"SetPromptType":        true,
}

// IsCacheable returns true if we should cache this message for late joiners.
func IsCacheable(cmd string) bool {
	return cacheableCommands[cmd]
}
