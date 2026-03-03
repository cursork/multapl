// multapl - Dyalog APL RIDE multiplexer
//
// Allows multiple clients to share a single Dyalog APL session.
// Primary client (port 4502) gets full RIDE functionality.
// Secondary clients (port 4503) get session access only.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/cursork/multapl/multiplexer"
)

var version = "0.0.2"

func main() {
	var (
		dyalogHost    = flag.String("host", "127.0.0.1", "Dyalog host")
		dyalogPort    = flag.Int("port", 4501, "Dyalog RIDE port")
		primaryPort   = flag.Int("primary", 4502, "Primary client port (full RIDE)")
		secondaryPort = flag.Int("secondary", 4503, "Secondary client port (session only)")
		rideLogPath   = flag.String("ridelog", "", "Log all RIDE messages to `file`")
		showVersion   = flag.Bool("version", false, "Show version")
		showHelp      = flag.Bool("help", false, "Show help")
	)

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "multapl - Dyalog APL RIDE multiplexer\n\n")
		fmt.Fprintf(os.Stderr, "Usage: %s [options]\n\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Options:\n")
		flag.PrintDefaults()
		fmt.Fprintf(os.Stderr, "\nExample:\n")
		fmt.Fprintf(os.Stderr, "  # Start Dyalog with RIDE in SERVE mode:\n")
		fmt.Fprintf(os.Stderr, "  RIDE_INIT=SERVE:*:4501 dyalog +s\n\n")
		fmt.Fprintf(os.Stderr, "  # Start multiplexer:\n")
		fmt.Fprintf(os.Stderr, "  %s -port 4501\n\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "  # Connect RIDE IDE to localhost:4502 (primary)\n")
		fmt.Fprintf(os.Stderr, "  # Connect scripts to localhost:4503 (secondary)\n")
	}

	flag.Parse()

	if *showHelp {
		flag.Usage()
		os.Exit(0)
	}

	if *showVersion {
		fmt.Printf("multapl %s\n", version)
		os.Exit(0)
	}

	cfg := multiplexer.Config{
		DyalogAddr:    fmt.Sprintf("%s:%d", *dyalogHost, *dyalogPort),
		PrimaryPort:   *primaryPort,
		SecondaryPort: *secondaryPort,
		RideLogPath:   *rideLogPath,
	}

	mux := multiplexer.New(cfg)
	if err := mux.Start(); err != nil {
		log.Fatalf("failed to start multiplexer: %v", err)
	}

	log.Printf("multiplexer running - primary :%d, secondary :%d", cfg.PrimaryPort, cfg.SecondaryPort)

	// Wait for interrupt
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Printf("shutting down...")
	mux.Stop()
}
