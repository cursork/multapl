# multapl

![multapl logo](logo.png)

A RIDE multiplexer for Dyalog APL.

Share a single Dyalog session between multiple clients. Primary client gets full RIDE functionality; secondary clients get session access only.

## Installation

Requires Go 1.22+:

```bash
go install github.com/cursork/multapl@latest
```

## Usage

Start Dyalog with RIDE in SERVE mode:
```bash
RIDE_INIT=SERVE:*:4501 dyalog +s
```

Start the multiplexer:
```bash
multapl -port 4501
```

Connect clients:
- Primary (full RIDE): `localhost:4502`
- Secondary (session only): `localhost:4503`

### Options

```
-host       Dyalog host (default: 127.0.0.1)
-port       Dyalog RIDE port (default: 4501)
-primary    Primary client port (default: 4502)
-secondary  Secondary client port (default: 4503)
-version    Show version
```

## Out-of-band commands

Execute scripts from `~/.multapl/scripts/` directly in your session:

```apl
⍝←scriptname args...
```

The script runs on the machine hosting multapl, with output displayed in your session.

## License

MIT
