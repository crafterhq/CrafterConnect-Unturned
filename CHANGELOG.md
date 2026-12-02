# Changelog

## 1.1.0

- Fix: `config.yaml` is created on first load. The embedded default config was named after the root namespace,
  so OpenMod wrote `Crafter.Connectors.Unturned.config.yaml` instead and the connector ran on defaults (#763).
- WebSocket protocol 3 (#673): purchases are pushed instantly; hello / welcome handshake with resume of unconfirmed
  acks, batched acks confirmed by the backend, ping every 25 s, dead-socket detection after 75 s, every close code
  handled as specified (4001 stops, 4003 5 min, 4009 warning, …), backoff 1 s … 60 s with jitter.
- Automatic HTTP fallback: after 3 failed handshakes or close 4004 the connector long-polls
  (`GET /plugin/v2/commands?wait=25`) and probes the WebSocket every 5 min; it switches back without dropping the
  running poll. HTTP polling now always long-polls instead of `wait=0` every `pollIntervalSeconds`.
- Commands run at most once across both transports: executed journal plus an in-flight set; commands for offline
  players are held until they join (online-only off).
- Player join / quit events and a players snapshot (online-only push, store statistics); answers `players.list`,
  `player.online` and `server.status` requests.
- New config key `transport` (`auto` / `http`); `crafter status` shows the transport in use. Connect sends protocol 3.

## 1.0.0

- First release (OpenMod): link with `crafter connect <CODE>`, HTTP polling, `{variables}`, online-only mode,
  ack / nack with a local journal (a command never runs twice), heartbeat, `crafter status`.
