// Package ride implements the RIDE protocol for Dyalog APL.
package ride

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

const (
	magic      = "RIDE"
	headerSize = 8 // 4 bytes length + 4 bytes "RIDE"
	maxMsgSize = 10 * 1024 * 1024
)

// Message represents a RIDE protocol message.
type Message struct {
	Command string
	Args    map[string]any
}

// ReadMessage reads a single RIDE message from the reader.
// Returns the parsed message, raw JSON bytes, and any error.
func ReadMessage(r *bufio.Reader) (*Message, []byte, error) {
	// Read length (4 bytes, big endian)
	// Length includes itself, so actual data is length-4
	var length uint32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, nil, fmt.Errorf("read length: %w", err)
	}

	if length < 8 || length > maxMsgSize {
		return nil, nil, fmt.Errorf("invalid message length: %d", length)
	}

	// Read rest of message (magic + payload), length includes the 4-byte length field
	buf := make([]byte, length-4)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, nil, fmt.Errorf("read payload: %w", err)
	}

	// Verify magic
	if string(buf[:4]) != magic {
		return nil, nil, fmt.Errorf("invalid magic: %q", buf[:4])
	}

	payload := buf[4:]

	// Handle handshake messages (raw strings, not JSON)
	payloadStr := string(payload)
	if strings.HasPrefix(payloadStr, "SupportedProtocols=") ||
		strings.HasPrefix(payloadStr, "UsingProtocol=") {
		return &Message{Command: payloadStr}, payload, nil
	}

	// Parse JSON array: ["Command", {args}]
	var arr []json.RawMessage
	if err := json.Unmarshal(payload, &arr); err != nil {
		return nil, payload, fmt.Errorf("unmarshal message: %w", err)
	}

	if len(arr) < 1 {
		return nil, payload, fmt.Errorf("empty message array")
	}

	var cmd string
	if err := json.Unmarshal(arr[0], &cmd); err != nil {
		return nil, payload, fmt.Errorf("unmarshal command: %w", err)
	}

	args := make(map[string]any)
	if len(arr) >= 2 {
		if err := json.Unmarshal(arr[1], &args); err != nil {
			return nil, payload, fmt.Errorf("unmarshal args: %w", err)
		}
	}

	return &Message{Command: cmd, Args: args}, payload, nil
}

// WriteMessage writes a RIDE message to the writer.
func WriteMessage(w io.Writer, cmd string, args map[string]any) error {
	return WriteRaw(w, encodeMessage(cmd, args))
}

// WriteRaw writes raw payload bytes as a RIDE message.
func WriteRaw(w io.Writer, payload []byte) error {
	// Length includes itself (4) + magic (4) + payload
	length := uint32(4 + len(magic) + len(payload))

	if err := binary.Write(w, binary.BigEndian, length); err != nil {
		return fmt.Errorf("write length: %w", err)
	}

	if _, err := w.Write([]byte(magic)); err != nil {
		return fmt.Errorf("write magic: %w", err)
	}

	if _, err := w.Write(payload); err != nil {
		return fmt.Errorf("write payload: %w", err)
	}

	return nil
}

// WriteHandshake writes a handshake message (raw string, not JSON).
func WriteHandshake(w io.Writer, msg string) error {
	return WriteRaw(w, []byte(msg))
}

func encodeMessage(cmd string, args map[string]any) []byte {
	if args == nil {
		args = make(map[string]any)
	}
	data, _ := json.Marshal([]any{cmd, args})
	return data
}
