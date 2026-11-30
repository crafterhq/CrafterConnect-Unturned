# Crafter Connector for Unturned (OpenMod)

Delivers Crafter store purchases to an Unturned server. Protocol: backend `docs/architecture/game-connectors.md`.

## Requirements

- Unturned dedicated server with [OpenMod](https://openmod.github.io/openmod-docs/) 3.x.
- Outbound HTTPS and WebSocket (wss, port 443) to the Crafter API. Without WebSocket the connector still works over
  HTTP long-poll.

RocketMod is not supported by this version; run RocketMod plugins through OpenMod's RocketMod bridge instead.

## Install

1. Build `src/Crafter.Connector.Unturned.csproj` (it produces a `.nupkg`), or take the package from the CI artifact.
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

The connector talks to Crafter over **WebSocket protocol 3** (backend `docs/architecture/game-connectors.md` section 9)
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

## Manual smoke test (dev)

Run before a release, on a throwaway server. Needs a dev store with the Unturned flag on and a Steam account linked
to the buyer account.

1. **Server.** SteamCMD, anonymous: `app_update 1110390 validate` (Unturned dedicated server, ~6 GB disk, 2 GB RAM).
   Install OpenMod for Unturned (the `OpenMod.Unturned` module in `Modules/`), start with
   `./ServerHelper.sh +InternetServer/Test`. `openmod` lists the installed version.
2. **Plugin.** `openmod install Crafter.Connector.Unturned` from a feed, or copy `Crafter.Connector.Unturned.dll`
   (CI artifact `connectors/unturned/`) and `System.Text.Json` with its dependencies to `OpenMod/plugins/`. Restart.
   Expect `[Crafter] Not linked yet. Create a link code in the Crafter panel and run the connect command.`
3. **Config.** In `OpenMod/plugins/Crafter.Connector/config.yaml` set `apiUrl: https://dev-api.crafter.net.tr` and
   `debug: true`, then `openmod reload`.
4. **Link.** dev-app.crafter.net.tr → the store → *Servers → Connect server* → Unturned → copy the code. On the
   server console: `crafter connect <CODE>`. Expect `[Crafter] Linked to "<store>" (server id …)` and
   `[Crafter] Delivery started (token cct_xxxx…, transport websocket with http fallback, online-only True)`. The panel shows the server online
   within ~30 s. The full token appears nowhere in the log.
5. **Product.** Create a test product on that server with the command `give {steamid64} 15 1` (a canned item, so it is
   easy to see).
6. **Purchase.** Join the server, buy the product on the dev storefront (test payment). Within ~10 s:
   `[Crafter] 1 command(s) received.`, the item in your inventory, `[Crafter] Delivered cmd_…`. The order shows as
   delivered.
7. **Online-only.** Leave, buy again: nothing runs. Join: it runs within one poll.
8. **Exactly once.** `openmod reload` right after a delivery: the command does not run again.
9. **Failure.** A product with the command `nosuchcommand {steamid64}` is nacked: `[Crafter] cmd_… failed: …` and the
   order goes to *needs review*.
10. **Revoke.** Delete the server in the panel: one `[Crafter] The server token was revoked …` line, polling stops.
