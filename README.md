# CrafterConnect for Unturned

Crafter store connector for Unturned (OpenMod). It delivers purchases from your [Crafter](https://crafter.net.tr) store to
your game server in real time over WebSocket (automatic HTTP long-poll fallback), with online-only delivery and
exactly-once command execution.

**Requires:** Unturned server with OpenMod 3.x.

## Install

Download the files from [GitHub Releases](https://github.com/crafterhq/CrafterConnect-Unturned/releases/latest):

| File | Where it goes |
| :-- | :-- |
| `crafter-connector-unturned-1.1.0.zip` | unzip into `Servers/<name>/OpenMod/plugins/` |
| `Crafter.Connector.Unturned.1.1.0.nupkg` | alternative: OpenMod NuGet package (`openmod install` from a local feed) |

## Connect

1. In the Crafter panel open **Servers → Connect server**, choose Unturned and copy the link code (`XXXX-XXXX`, valid
   15 minutes, single use).
2. Run on the **server console** (not in game):

   ```
   crafter connect XXXX-XXXX
   ```

3. `crafter status` shows whether the server is linked and which transport it uses. The server token is stored locally;
   keep that file private.

Config file: `Servers/<name>/OpenMod/plugins/Crafter.Connector/config.yaml`. Every key is described under *Config* below.

## Links

- Documentation: https://docs.crafter.net.tr/en/guide/game-servers/unturned
- Support and store: https://crafter.net.tr
- Releases: https://github.com/crafterhq/CrafterConnect-Unturned/releases
- Changelog: [CHANGELOG.md](CHANGELOG.md)
- License: [MIT](LICENSE)

---

Delivers Crafter store purchases to an Unturned server. Protocol: Crafter game connector protocol 3.

## Requirements

- Unturned dedicated server with [OpenMod](https://openmod.github.io/openmod-docs/) 3.x.
- Outbound HTTPS and WebSocket (wss, port 443) to the Crafter API. Without WebSocket the connector still works over
  HTTP long-poll.

RocketMod is not supported by this version; run RocketMod plugins through OpenMod's RocketMod bridge instead.

## Install in detail

1. Build `src/Crafter.Connector.Unturned.csproj` (it produces a `.nupkg`).
2. Install it on the server console: `openmod install Crafter.Connector.Unturned` (from a feed) or copy the built
   `Crafter.Connector.Unturned.dll` together with its dependencies (`System.Text.Json` and its dependencies) to
   `Servers/<name>/OpenMod/plugins/`.
3. Restart. The config `Servers/<name>/OpenMod/plugins/Crafter.Connector/config.yaml` is created.
4. In the Crafter panel open *Servers → Connect server*, choose Unturned and copy the link code.
5. On the **server console** run:

   ```
   crafter connect K7QM-4XPD
   ```

   The token is saved to `OpenMod/plugins/Crafter.Connector/data/state.json`. Keep that file private.
6. `crafter status` shows whether the server is linked.

## Config (`config.yaml`)

| Key | Default | Meaning |
| --- | --- | --- |
| `apiUrl` | `https://api.crafter.net.tr` | Crafter API base URL |
| `serverToken` | empty | Optional: paste a token instead of running the connect command (wins over the saved one) |
| `transport` | `auto` | `auto`: WebSocket with automatic HTTP long-poll fallback; `http`: HTTP long-poll only |
| `pollIntervalSeconds` | `10` | HTTP mode: pause after a failed or busy cycle (min 5); long polls run back to back |
| `onlineOnly` | `true` | Deliver only to players who are on the server |
| `commandDelayMs` | `250` | Pause between commands |
| `debug` | `false` | Verbose logs |

## Transport

The connector talks to Crafter over **WebSocket protocol 3** (protocol 3)
and falls back to **HTTP long-poll** by itself:

- Start: WebSocket to `wss://<api>/website/plugin/wss?protocol=3` with the token in the `Authorization` header (never
  in the URL). Purchases are pushed the moment they are paid; acks, player joins/quits and a ping every 25 s go over
  the same socket. The backend can ask the server for its player list, a player's online state and the server status.
- Reconnect: backoff 1 s, 2 s, 4 s … 60 s with jitter, reset after a minute of uptime. Close codes from the backend
  are honoured (4003 store unavailable → 5 min, 4009 another process uses the same token → warning, ≥ 60 s, …).
- Fallback: after 3 failed handshakes in a row (proxy or firewall without WebSocket support) or close 4004 it switches
  to `GET /plugin/v2/commands?wait=25` long-poll and tries the WebSocket again every 5 min (30 min after 4004). When the
  WebSocket is back the current long poll finishes and HTTP stops. Nothing is lost or run twice in the switch: the
  executed-command journal and the in-flight set skip duplicates, unconfirmed acks are resent.
- Revocation (close 4001 or HTTP 401) stops both transports with one log line; run the connect command again.
- `transport: http` (config) skips the WebSocket entirely.

The status command shows the transport in use, e.g. `transport: websocket (session ws_…)` or
`transport: http long-poll (WebSocket retry in 4 min)`.

**Unity Mono.** Unturned runs on Unity's Mono runtime. The connector uses its built-in `ClientWebSocket` (the same
class the Oxide Discord extension uses on Rust's Mono); it is not yet verified on a live Unturned server. If the socket
misbehaves on your host set `transport: http`; a WebSocket that cannot connect falls back to HTTP by itself.

## Product commands

Commands run as the OpenMod console actor, so both OpenMod commands and vanilla Unturned commands work. Variables:

| Variable | Value |
| --- | --- |
| `{steamid64}` / `{player_id}` | Buyer's SteamID64 (from Steam sign-in on the store) |
| `{player_name}` | Live in-game name (waits until the player is online) |
| `{username}` | Live name if online, otherwise the identity |

Examples: `openmod role add {steamid64} vip`, `give {steamid64} 363 1`. The backend placeholders `%steam_id%` and
`%username%` also work.

## Logs

Logs start with `[Crafter]` and show only the first 8 characters of the token.
