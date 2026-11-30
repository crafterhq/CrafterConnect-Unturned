using System.Threading.Tasks;
using Crafter.Connectors.Core;
using OpenMod.API.Eventing;
using OpenMod.API.Plugins;
using OpenMod.Unturned.Players;
using OpenMod.Unturned.Players.Connections.Events;

namespace Crafter.Connectors.Unturned
{
    /// <summary>
    /// Joins and quits for online-only push (player.join / player.quit, protocol section 9.7). The delivery service
    /// only queues work here, so the game thread is never blocked.
    /// </summary>
    public sealed class PlayerEvents :
        IEventListener<UnturnedPlayerConnectedEvent>,
        IEventListener<UnturnedPlayerDisconnectedEvent>
    {
        private readonly IPluginAccessor<CrafterConnectorPlugin> _plugin;

        public PlayerEvents(IPluginAccessor<CrafterConnectorPlugin> plugin)
        {
            _plugin = plugin;
        }

        public Task HandleEventAsync(object? sender, UnturnedPlayerConnectedEvent @event)
        {
            var player = ToOnlinePlayer(@event.Player);
            if (player != null) _plugin.Instance?.Delivery?.NotifyPlayerJoined(player);
            return Task.CompletedTask;
        }

        public Task HandleEventAsync(object? sender, UnturnedPlayerDisconnectedEvent @event)
        {
            var player = ToOnlinePlayer(@event.Player);
            if (player != null) _plugin.Instance?.Delivery?.NotifyPlayerLeft(player);
            return Task.CompletedTask;
        }

        private static OnlinePlayer? ToOnlinePlayer(UnturnedPlayer? player)
        {
            if (player == null) return null;
            return new OnlinePlayer
            {
                SteamId64 = player.SteamId.m_SteamID.ToString(),
                Name = player.SteamPlayer?.playerID?.characterName ?? "",
            };
        }
    }
}
