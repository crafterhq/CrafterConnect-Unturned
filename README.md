# Crafter Connector for Unturned (OpenMod)

Delivers Crafter store purchases to an Unturned server. Protocol: backend `docs/architecture/game-connectors.md`.

## Requirements

- Unturned dedicated server with [OpenMod](https://openmod.github.io/openmod-docs/) 3.x.
- Outbound HTTPS to the Crafter API.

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
| `pollIntervalSeconds` | `10` | Seconds between polls (min 5) |
| `onlineOnly` | `true` | Deliver only to players who are on the server |
| `commandDelayMs` | `250` | Pause between commands |
| `debug` | `false` | Verbose logs |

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
