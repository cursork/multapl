package ride

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
)

// Conn wraps a network connection for RIDE protocol communication.
type Conn struct {
	conn   net.Conn
	reader *bufio.Reader
	mu     sync.Mutex // protects writes
}

// NewConn creates a new RIDE connection wrapper.
func NewConn(conn net.Conn) *Conn {
	return &Conn{
		conn:   conn,
		reader: bufio.NewReader(conn),
	}
}

// Close closes the underlying connection.
func (c *Conn) Close() error {
	return c.conn.Close()
}

// RemoteAddr returns the remote address.
func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

// Recv reads a message from the connection.
// Not thread-safe for concurrent reads.
func (c *Conn) Recv() (*Message, []byte, error) {
	return ReadMessage(c.reader)
}

// Send sends a message to the connection.
// Thread-safe for concurrent writes.
func (c *Conn) Send(cmd string, args map[string]any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return WriteMessage(c.conn, cmd, args)
}

// SendRaw sends raw payload bytes.
// Thread-safe for concurrent writes.
func (c *Conn) SendRaw(payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return WriteRaw(c.conn, payload)
}

// SendHandshake sends a handshake message.
// Thread-safe for concurrent writes.
func (c *Conn) SendHandshake(msg string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return WriteHandshake(c.conn, msg)
}

// HandshakeResult contains messages received during handshake that should be cached.
type HandshakeResult struct {
	Messages map[string][]byte // command -> raw bytes
}

// HandshakeAsClient performs the RIDE handshake as a client connecting to Dyalog.
// Used when connecting to a Dyalog instance in SERVE mode.
// Returns messages received during handshake for caching.
func (c *Conn) HandshakeAsClient() (*HandshakeResult, error) {
	result := &HandshakeResult{Messages: make(map[string][]byte)}

	// Receive SupportedProtocols from Dyalog
	msg, _, err := c.Recv()
	if err != nil {
		return nil, fmt.Errorf("receive supported protocols: %w", err)
	}
	if !strings.HasPrefix(msg.Command, "SupportedProtocols=") {
		return nil, fmt.Errorf("expected SupportedProtocols, got: %s", msg.Command)
	}

	// Send our supported protocols and select protocol 2
	if err := c.SendHandshake("SupportedProtocols=2"); err != nil {
		return nil, fmt.Errorf("send supported protocols: %w", err)
	}
	if err := c.SendHandshake("UsingProtocol=2"); err != nil {
		return nil, fmt.Errorf("send using protocol: %w", err)
	}

	// Receive UsingProtocol confirmation
	msg, _, err = c.Recv()
	if err != nil {
		return nil, fmt.Errorf("receive using protocol: %w", err)
	}
	if msg.Command != "UsingProtocol=2" {
		return nil, fmt.Errorf("expected UsingProtocol=2, got: %s", msg.Command)
	}

	// Send Identify and Connect
	if err := c.Send("Identify", map[string]any{"apiVersion": 1, "identity": 1}); err != nil {
		return nil, fmt.Errorf("send identify: %w", err)
	}
	if err := c.Send("Connect", map[string]any{"remoteId": 2}); err != nil {
		return nil, fmt.Errorf("send connect: %w", err)
	}

	// Wait for SetPromptType with type > 0 (interpreter ready)
	// Cache important messages along the way
	for {
		msg, raw, err := c.Recv()
		if err != nil {
			return nil, fmt.Errorf("waiting for ready: %w", err)
		}

		// Cache important messages for forwarding to clients
		switch msg.Command {
		case "ReplyIdentify", "UpdateDisplayName", "SetPromptType":
			result.Messages[msg.Command] = raw
		}

		if msg.Command == "SetPromptType" {
			if t, ok := msg.Args["type"].(float64); ok && t > 0 {
				return result, nil
			}
		}
	}
}

// HandshakeAsServer performs the RIDE handshake as a server accepting a client.
// Used when accepting connections from RIDE IDEs.
func (c *Conn) HandshakeAsServer() error {
	// Send SupportedProtocols
	if err := c.SendHandshake("SupportedProtocols=2"); err != nil {
		return fmt.Errorf("send supported protocols: %w", err)
	}

	// Receive client's SupportedProtocols
	msg, _, err := c.Recv()
	if err != nil {
		return fmt.Errorf("receive supported protocols: %w", err)
	}
	if !strings.HasPrefix(msg.Command, "SupportedProtocols=") {
		return fmt.Errorf("expected SupportedProtocols, got: %s", msg.Command)
	}

	// Receive UsingProtocol
	msg, _, err = c.Recv()
	if err != nil {
		return fmt.Errorf("receive using protocol: %w", err)
	}
	if msg.Command != "UsingProtocol=2" {
		return fmt.Errorf("expected UsingProtocol=2, got: %s", msg.Command)
	}

	// Send UsingProtocol confirmation
	if err := c.SendHandshake("UsingProtocol=2"); err != nil {
		return fmt.Errorf("send using protocol: %w", err)
	}

	// Receive Identify
	msg, _, err = c.Recv()
	if err != nil {
		return fmt.Errorf("receive identify: %w", err)
	}
	if msg.Command != "Identify" {
		return fmt.Errorf("expected Identify, got: %s", msg.Command)
	}

	// Receive Connect
	msg, _, err = c.Recv()
	if err != nil {
		return fmt.Errorf("receive connect: %w", err)
	}
	if msg.Command != "Connect" {
		return fmt.Errorf("expected Connect, got: %s", msg.Command)
	}

	// Send ReplyIdentify
	if err := c.Send("ReplyIdentify", map[string]any{
		"version": "multapl-mux",
		"arch":    "proxy",
		"pid":     0,
	}); err != nil {
		return fmt.Errorf("send reply identify: %w", err)
	}

	return nil
}
