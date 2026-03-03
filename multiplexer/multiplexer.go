package multiplexer

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/cursork/multapl/ride"
)

// Config holds multiplexer configuration.
type Config struct {
	DyalogAddr    string // Address of Dyalog (host:port)
	PrimaryPort   int    // Port for primary client (full RIDE)
	SecondaryPort int    // Port for secondary clients (session only)
	RideLogPath   string // Path to log all RIDE messages (empty = no logging)
}

// Multiplexer routes RIDE messages between Dyalog and multiple clients.
type Multiplexer struct {
	cfg     Config
	dyalog  *ride.Conn
	clients *ClientManager

	// State cache for late-joining clients
	cache   map[string][]byte
	cacheMu sync.RWMutex

	// RIDE message logging
	rideLog     *log.Logger
	rideLogFile *os.File

	primaryListener   net.Listener
	secondaryListener net.Listener

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New creates a new multiplexer.
func New(cfg Config) *Multiplexer {
	ctx, cancel := context.WithCancel(context.Background())
	return &Multiplexer{
		cfg:     cfg,
		clients: NewClientManager(),
		cache:   make(map[string][]byte),
		ctx:     ctx,
		cancel:  cancel,
	}
}

// Start connects to Dyalog and begins accepting clients.
func (m *Multiplexer) Start() error {
	// Open ride log if configured
	if m.cfg.RideLogPath != "" {
		f, err := os.OpenFile(m.cfg.RideLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			return fmt.Errorf("open ride log: %w", err)
		}
		m.rideLogFile = f
		m.rideLog = log.New(f, "", log.LstdFlags|log.Lmicroseconds)
		log.Printf("logging RIDE messages to %s", m.cfg.RideLogPath)
	}

	// Connect to Dyalog
	log.Printf("connecting to Dyalog at %s", m.cfg.DyalogAddr)
	conn, err := net.Dial("tcp", m.cfg.DyalogAddr)
	if err != nil {
		return fmt.Errorf("dial dyalog: %w", err)
	}

	m.dyalog = ride.NewConn(conn)
	handshakeResult, err := m.dyalog.HandshakeAsClient()
	if err != nil {
		m.dyalog.Close()
		return fmt.Errorf("dyalog handshake: %w", err)
	}

	// Cache messages from handshake for forwarding to clients
	for cmd, raw := range handshakeResult.Messages {
		m.cache[cmd] = raw
	}
	log.Printf("connected to Dyalog")

	// Start primary listener
	m.primaryListener, err = net.Listen("tcp", fmt.Sprintf(":%d", m.cfg.PrimaryPort))
	if err != nil {
		m.dyalog.Close()
		return fmt.Errorf("listen primary: %w", err)
	}
	log.Printf("primary port listening on :%d", m.cfg.PrimaryPort)

	// Start secondary listener
	m.secondaryListener, err = net.Listen("tcp", fmt.Sprintf(":%d", m.cfg.SecondaryPort))
	if err != nil {
		m.dyalog.Close()
		m.primaryListener.Close()
		return fmt.Errorf("listen secondary: %w", err)
	}
	log.Printf("secondary port listening on :%d", m.cfg.SecondaryPort)

	// Start goroutines
	m.wg.Add(3)
	go m.readFromDyalog()
	go m.acceptPrimary()
	go m.acceptSecondary()

	return nil
}

// Stop shuts down the multiplexer.
func (m *Multiplexer) Stop() {
	m.cancel()

	if m.primaryListener != nil {
		m.primaryListener.Close()
	}
	if m.secondaryListener != nil {
		m.secondaryListener.Close()
	}

	m.clients.CloseAll()

	if m.dyalog != nil {
		m.dyalog.Close()
	}

	if m.rideLogFile != nil {
		m.rideLogFile.Close()
	}

	m.wg.Wait()
}

// Wait blocks until the multiplexer stops.
func (m *Multiplexer) Wait() {
	m.wg.Wait()
}

// readFromDyalog reads messages from Dyalog and routes them to clients.
func (m *Multiplexer) readFromDyalog() {
	defer m.wg.Done()
	defer m.cancel()

	for {
		msg, raw, err := m.dyalog.Recv()
		if err != nil {
			select {
			case <-m.ctx.Done():
				return
			default:
				log.Printf("dyalog read error: %v", err)
				return
			}
		}

		m.routeFromDyalog(msg, raw)
	}
}

// logRide logs a RIDE message if ride logging is enabled.
func (m *Multiplexer) logRide(format string, args ...any) {
	if m.rideLog != nil {
		m.rideLog.Printf(format, args...)
	}
}

// routeFromDyalog routes a message from Dyalog to appropriate clients.
func (m *Multiplexer) routeFromDyalog(msg *ride.Message, raw []byte) {
	cmd := msg.Command
	m.logRide("dyalog → clients  %s %s", cmd, string(raw))

	// Cache certain messages for late joiners
	if IsCacheable(cmd) {
		m.cacheMu.Lock()
		m.cache[cmd] = raw
		m.cacheMu.Unlock()
	}

	// Route based on message type
	if IsBroadcast(cmd) {
		m.clients.Broadcast(raw)
	} else if IsPrimaryOnlyFromDyalog(cmd) {
		m.clients.SendToPrimary(raw)
	} else {
		// Unknown message - broadcast to be safe
		m.clients.Broadcast(raw)
	}
}

// acceptPrimary accepts connections on the primary port.
func (m *Multiplexer) acceptPrimary() {
	defer m.wg.Done()

	for {
		conn, err := m.primaryListener.Accept()
		if err != nil {
			select {
			case <-m.ctx.Done():
				return
			default:
				log.Printf("primary accept error: %v", err)
				continue
			}
		}

		// Only one primary allowed
		rideConn := ride.NewConn(conn)
		if existing := m.clients.GetPrimary(); existing != nil {
			log.Printf("rejecting primary connection from %s (already have one)", conn.RemoteAddr())
			rideConn.Close()
			continue
		}

		m.wg.Add(1)
		go m.handleClient(rideConn, true)
	}
}

// acceptSecondary accepts connections on the secondary port.
func (m *Multiplexer) acceptSecondary() {
	defer m.wg.Done()

	for {
		conn, err := m.secondaryListener.Accept()
		if err != nil {
			select {
			case <-m.ctx.Done():
				return
			default:
				log.Printf("secondary accept error: %v", err)
				continue
			}
		}

		rideConn := ride.NewConn(conn)
		m.wg.Add(1)
		go m.handleClient(rideConn, false)
	}
}

// handleClient handles a connected client.
func (m *Multiplexer) handleClient(conn *ride.Conn, isPrimary bool) {
	defer m.wg.Done()

	clientType := "secondary"
	if isPrimary {
		clientType = "primary"
	}

	log.Printf("%s client connecting from %s", clientType, conn.RemoteAddr())

	// Perform handshake with cached state
	if err := m.handshakeClient(conn); err != nil {
		log.Printf("%s client handshake failed: %v", clientType, err)
		conn.Close()
		return
	}

	client := NewClient(conn, isPrimary)

	// Register client
	if isPrimary {
		if old := m.clients.SetPrimary(client); old != nil {
			old.Close()
		}
	} else {
		m.clients.AddSecondary(client)
	}

	log.Printf("%s client %d connected from %s", clientType, client.ID, conn.RemoteAddr())

	// Read messages from client
	m.readFromClient(client)

	// Cleanup
	if isPrimary {
		m.clients.ClearPrimary(client)
	} else {
		m.clients.RemoveSecondary(client)
	}
	client.Close()

	log.Printf("%s client %d disconnected", clientType, client.ID)
}

// handshakeClient performs the RIDE handshake with a connecting client.
// Sends cached state from Dyalog so the client sees the real interpreter info.
func (m *Multiplexer) handshakeClient(conn *ride.Conn) error {
	// Send SupportedProtocols
	if err := conn.SendHandshake("SupportedProtocols=2"); err != nil {
		return fmt.Errorf("send supported protocols: %w", err)
	}

	// Receive client's SupportedProtocols
	msg, _, err := conn.Recv()
	if err != nil {
		return fmt.Errorf("receive supported protocols: %w", err)
	}
	if msg.Command != "SupportedProtocols=2" {
		return fmt.Errorf("expected SupportedProtocols=2, got: %s", msg.Command)
	}

	// Receive UsingProtocol
	msg, _, err = conn.Recv()
	if err != nil {
		return fmt.Errorf("receive using protocol: %w", err)
	}
	if msg.Command != "UsingProtocol=2" {
		return fmt.Errorf("expected UsingProtocol=2, got: %s", msg.Command)
	}

	// Send UsingProtocol confirmation
	if err := conn.SendHandshake("UsingProtocol=2"); err != nil {
		return fmt.Errorf("send using protocol: %w", err)
	}

	// Receive Identify
	msg, _, err = conn.Recv()
	if err != nil {
		return fmt.Errorf("receive identify: %w", err)
	}
	if msg.Command != "Identify" {
		return fmt.Errorf("expected Identify, got: %s", msg.Command)
	}

	// Receive Connect
	msg, _, err = conn.Recv()
	if err != nil {
		return fmt.Errorf("receive connect: %w", err)
	}
	if msg.Command != "Connect" {
		return fmt.Errorf("expected Connect, got: %s", msg.Command)
	}

	// Send cached state from Dyalog
	m.cacheMu.RLock()
	defer m.cacheMu.RUnlock()

	// Send ReplyIdentify (required)
	if raw, ok := m.cache["ReplyIdentify"]; ok {
		if err := conn.SendRaw(raw); err != nil {
			return fmt.Errorf("send ReplyIdentify: %w", err)
		}
	} else {
		// Fallback if not cached
		if err := conn.Send("ReplyIdentify", map[string]any{
			"version": "multapl",
			"arch":    "proxy",
			"pid":     0,
		}); err != nil {
			return fmt.Errorf("send ReplyIdentify: %w", err)
		}
	}

	// Send UpdateDisplayName if cached
	if raw, ok := m.cache["UpdateDisplayName"]; ok {
		if err := conn.SendRaw(raw); err != nil {
			return fmt.Errorf("send UpdateDisplayName: %w", err)
		}
	}

	// Send SetPromptType (required for client to know interpreter is ready)
	if raw, ok := m.cache["SetPromptType"]; ok {
		if err := conn.SendRaw(raw); err != nil {
			return fmt.Errorf("send SetPromptType: %w", err)
		}
	} else {
		// Fallback - send ready signal
		if err := conn.Send("SetPromptType", map[string]any{"type": 1}); err != nil {
			return fmt.Errorf("send SetPromptType: %w", err)
		}
	}

	return nil
}

// sendCachedState sends cached messages to a newly connected client.
func (m *Multiplexer) sendCachedState(client *Client) {
	m.cacheMu.RLock()
	defer m.cacheMu.RUnlock()

	// Send in specific order for proper initialization
	order := []string{"ReplyIdentify", "UpdateSessionCaption", "SetPromptType"}
	for _, cmd := range order {
		if raw, ok := m.cache[cmd]; ok {
			if err := client.SendRaw(raw); err != nil {
				log.Printf("failed to send cached %s to client %d: %v", cmd, client.ID, err)
			}
		}
	}
}

// readFromClient reads messages from a client and routes them to Dyalog.
func (m *Multiplexer) readFromClient(client *Client) {
	for {
		msg, raw, err := client.Conn.Recv()
		if err != nil {
			select {
			case <-m.ctx.Done():
				return
			case <-client.Done():
				return
			default:
				return
			}
		}

		m.routeToDyalog(client, msg, raw)
	}
}

// routeToDyalog routes a message from a client to Dyalog.
func (m *Multiplexer) routeToDyalog(client *Client, msg *ride.Message, raw []byte) {
	cmd := msg.Command

	clientType := "secondary"
	if client.IsPrimary {
		clientType = "primary"
	}
	m.logRide("client[%d/%s] → dyalog  %s %s", client.ID, clientType, cmd, string(raw))

	// Check if this is a primary-only command from a secondary client
	if !client.IsPrimary && IsPrimaryOnlyToDyalog(cmd) {
		return // silently ignore
	}

	// Intercept ⍝← commands for script execution
	if cmd == "Execute" {
		if text, ok := msg.Args["text"].(string); ok {
			trimmed := strings.TrimSpace(text)
			if strings.HasPrefix(trimmed, "⍝←") {
				m.handleScriptCommand(client, trimmed)
				return
			}
		}
	}

	// Forward to Dyalog
	if err := m.dyalog.SendRaw(raw); err != nil {
		log.Printf("failed to forward to dyalog: %v", err)
	}
}

// Status returns the current multiplexer status.
func (m *Multiplexer) Status() (primary int, secondary int) {
	return m.clients.Count()
}

// handleScriptCommand executes a script from ~/.multapl/scripts/ based on ⍝← command.
func (m *Multiplexer) handleScriptCommand(client *Client, line string) {
	// Parse: "⍝←scriptname args..." -> scriptname, "args..."
	content := strings.TrimPrefix(line, "⍝←")
	parts := strings.SplitN(content, " ", 2)
	scriptName := strings.TrimSpace(parts[0])
	var args string
	if len(parts) > 1 {
		args = parts[1]
	}

	if scriptName == "" {
		m.sendScriptOutput(client, line, "error: no script name provided\n")
		return
	}

	// Reject script names with path separators to prevent directory traversal
	if strings.ContainsAny(scriptName, "/\\") {
		m.sendScriptOutput(client, line, "error: script name cannot contain path separators\n")
		return
	}

	// Build script path
	homeDir, err := os.UserHomeDir()
	if err != nil {
		m.sendScriptOutput(client, line, fmt.Sprintf("error: cannot determine home directory: %v\n", err))
		return
	}
	scriptPath := filepath.Join(homeDir, ".multapl", "scripts", scriptName)

	// Check if script exists
	if _, err := os.Stat(scriptPath); os.IsNotExist(err) {
		m.sendScriptOutput(client, line, fmt.Sprintf("error: script not found: %s\n", scriptPath))
		return
	}

	// Execute script with args split into separate arguments
	var cmd *exec.Cmd
	if args == "" {
		cmd = exec.Command(scriptPath)
	} else {
		cmd = exec.Command(scriptPath, strings.Fields(args)...)
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		m.sendScriptOutput(client, line, fmt.Sprintf("%s\nerror: %v\n", string(output), err))
		return
	}

	m.sendScriptOutput(client, line, string(output))
}

// sendScriptOutput sends the echoed input and script output back to the client.
func (m *Multiplexer) sendScriptOutput(client *Client, input string, output string) {
	// Echo the input back
	if err := client.Send("EchoInput", map[string]any{"input": input + "\n"}); err != nil {
		log.Printf("failed to echo input to client %d: %v", client.ID, err)
	}

	// Send the output
	if output != "" {
		if err := client.Send("AppendSessionOutput", map[string]any{"result": output}); err != nil {
			log.Printf("failed to send script output to client %d: %v", client.ID, err)
		}
	}

	// Reset prompt
	if err := client.Send("SetPromptType", map[string]any{"type": 1}); err != nil {
		log.Printf("failed to set prompt type for client %d: %v", client.ID, err)
	}
}
