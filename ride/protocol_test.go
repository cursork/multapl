package ride

import (
	"bufio"
	"bytes"
	"testing"
)

func TestReadWriteMessage(t *testing.T) {
	tests := []struct {
		name string
		cmd  string
		args map[string]any
	}{
		{
			name: "simple execute",
			cmd:  "Execute",
			args: map[string]any{"text": "2+2\n", "trace": 0},
		},
		{
			name: "empty args",
			cmd:  "GetWindowLayout",
			args: nil,
		},
		{
			name: "nested args",
			cmd:  "SetLineAttributes",
			args: map[string]any{
				"win":     1,
				"stop":    []int{1, 2, 3},
				"monitor": []int{},
				"trace":   []int{},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Write message to buffer
			var buf bytes.Buffer
			if err := WriteMessage(&buf, tt.cmd, tt.args); err != nil {
				t.Fatalf("WriteMessage: %v", err)
			}

			// Read it back
			reader := bufio.NewReader(&buf)
			msg, _, err := ReadMessage(reader)
			if err != nil {
				t.Fatalf("ReadMessage: %v", err)
			}

			if msg.Command != tt.cmd {
				t.Errorf("command = %q, want %q", msg.Command, tt.cmd)
			}
		})
	}
}

func TestHandshakeMessages(t *testing.T) {
	tests := []string{
		"SupportedProtocols=2",
		"UsingProtocol=2",
	}

	for _, msg := range tests {
		t.Run(msg, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteHandshake(&buf, msg); err != nil {
				t.Fatalf("WriteHandshake: %v", err)
			}

			reader := bufio.NewReader(&buf)
			got, _, err := ReadMessage(reader)
			if err != nil {
				t.Fatalf("ReadMessage: %v", err)
			}

			if got.Command != msg {
				t.Errorf("command = %q, want %q", got.Command, msg)
			}
		})
	}
}

func TestInvalidMessages(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{
			name: "too short",
			data: []byte{0, 0, 0, 3, 'R', 'I', 'D'},
		},
		{
			name: "wrong magic",
			data: []byte{0, 0, 0, 6, 'N', 'O', 'P', 'E', '[', ']'},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := bufio.NewReader(bytes.NewReader(tt.data))
			_, _, err := ReadMessage(reader)
			if err == nil {
				t.Error("expected error, got nil")
			}
		})
	}
}
