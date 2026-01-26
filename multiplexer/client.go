package multiplexer

import (
	"log"
	"sync"
	"sync/atomic"

	"github.com/cursork/multapl/ride"
)

var clientIDCounter atomic.Uint64

// Client represents a connected RIDE client.
type Client struct {
	ID        uint64
	Conn      *ride.Conn
	IsPrimary bool
	ready     atomic.Bool
	done      chan struct{}
	mu        sync.Mutex
}

// NewClient creates a new client wrapper.
func NewClient(conn *ride.Conn, isPrimary bool) *Client {
	return &Client{
		ID:        clientIDCounter.Add(1),
		Conn:      conn,
		IsPrimary: isPrimary,
		done:      make(chan struct{}),
	}
}

// Send sends a message to this client.
func (c *Client) Send(cmd string, args map[string]any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.Send(cmd, args)
}

// SendRaw sends raw bytes to this client.
func (c *Client) SendRaw(payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.SendRaw(payload)
}

// Close closes the client connection.
func (c *Client) Close() {
	select {
	case <-c.done:
		return // already closed
	default:
		close(c.done)
	}
	c.Conn.Close()
}

// Done returns a channel that's closed when the client disconnects.
func (c *Client) Done() <-chan struct{} {
	return c.done
}

// ClientManager manages connected clients.
type ClientManager struct {
	primary   *Client
	secondary map[uint64]*Client
	mu        sync.RWMutex
}

// NewClientManager creates a new client manager.
func NewClientManager() *ClientManager {
	return &ClientManager{
		secondary: make(map[uint64]*Client),
	}
}

// SetPrimary sets the primary client. Returns the old primary if any.
func (m *ClientManager) SetPrimary(c *Client) *Client {
	m.mu.Lock()
	defer m.mu.Unlock()
	old := m.primary
	m.primary = c
	return old
}

// GetPrimary returns the current primary client.
func (m *ClientManager) GetPrimary() *Client {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.primary
}

// ClearPrimary clears the primary client if it matches the given client.
func (m *ClientManager) ClearPrimary(c *Client) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.primary == c {
		m.primary = nil
		return true
	}
	return false
}

// AddSecondary adds a secondary client.
func (m *ClientManager) AddSecondary(c *Client) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.secondary[c.ID] = c
}

// RemoveSecondary removes a secondary client.
func (m *ClientManager) RemoveSecondary(c *Client) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.secondary, c.ID)
}

// Broadcast sends a message to all connected clients.
func (m *ClientManager) Broadcast(payload []byte) {
	m.mu.RLock()
	clients := make([]*Client, 0, len(m.secondary)+1)
	if m.primary != nil {
		clients = append(clients, m.primary)
	}
	for _, c := range m.secondary {
		clients = append(clients, c)
	}
	m.mu.RUnlock()

	for _, c := range clients {
		if err := c.SendRaw(payload); err != nil {
			log.Printf("broadcast to client %d failed: %v", c.ID, err)
		}
	}
}

// SendToPrimary sends a message only to the primary client.
func (m *ClientManager) SendToPrimary(payload []byte) {
	m.mu.RLock()
	primary := m.primary
	m.mu.RUnlock()

	if primary != nil {
		if err := primary.SendRaw(payload); err != nil {
			log.Printf("send to primary failed: %v", err)
		}
	}
}

// Count returns the number of connected clients.
func (m *ClientManager) Count() (primary int, secondary int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.primary != nil {
		primary = 1
	}
	return primary, len(m.secondary)
}

// CloseAll closes all client connections.
func (m *ClientManager) CloseAll() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.primary != nil {
		m.primary.Close()
		m.primary = nil
	}
	for _, c := range m.secondary {
		c.Close()
	}
	m.secondary = make(map[uint64]*Client)
}
