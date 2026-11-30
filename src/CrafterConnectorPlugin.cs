using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Tasks;
using Crafter.Connectors.Core;
using Cysharp.Threading.Tasks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using OpenMod.API.Commands;
using OpenMod.Core.Console;
using OpenMod.API.Plugins;
using OpenMod.Core.Helpers;
using OpenMod.Unturned.Plugins;
using OpenMod.Unturned.Users;
using SDG.Unturned;

[assembly: PluginMetadata("Crafter.Connector", DisplayName = "Crafter Connector", Author = "Crafter", Website = "https://crafter.net.tr")]

namespace Crafter.Connectors.Unturned
{
    /// <summary>Token written by "crafter connect" (data/state.json, never logged).</summary>
    internal sealed class SavedState
    {
        [JsonPropertyName("serverId")]
        public string? ServerId { get; set; }

        [JsonPropertyName("serverToken")]
        public string? ServerToken { get; set; }
    }

    public sealed class CrafterConnectorPlugin : OpenModUnturnedPlugin, IGameAdapter, IServerStatusProvider
    {
        public const string ConnectorVersion = "1.1.0";

        private readonly IConfiguration _configuration;
        private readonly ILogger<CrafterConnectorPlugin> _logger;
        private readonly IUnturnedUserDirectory _users;
        private readonly ICommandExecutor _commands;
        private readonly IConsoleActorAccessor _console;

        private DeliveryService? _delivery;
        private SavedState _state = new SavedState();

        public CrafterConnectorPlugin(
            IConfiguration configuration,
            ILogger<CrafterConnectorPlugin> logger,
            IUnturnedUserDirectory users,
            ICommandExecutor commands,
            IConsoleActorAccessor console,
            IServiceProvider serviceProvider) : base(serviceProvider)
        {
            _configuration = configuration;
            _logger = logger;
            _users = users;
            _commands = commands;
            _console = console;
        }

        internal DeliveryService? Delivery => _delivery;

        // IGameAdapter
        public string Game => "unturned";
        public string Platform => "openmod";
        public string PluginVersion => ConnectorVersion;
        public string DataDirectory => Path.Combine(WorkingDirectory, "data");
        private string StatePath => Path.Combine(DataDirectory, "state.json");

        protected override UniTask OnLoadAsync()
        {
            Directory.CreateDirectory(DataDirectory);
            _state = ReadState();
            _delivery = new DeliveryService(this, CurrentSettings);
            _delivery.Start();
            return UniTask.CompletedTask;
        }

        protected override UniTask OnUnloadAsync()
        {
            _delivery?.Dispose();
            _delivery = null;
            return UniTask.CompletedTask;
        }

        internal ConnectorSettings CurrentSettings()
        {
            return new ConnectorSettings
            {
                ApiUrl = _configuration["apiUrl"] ?? ConnectorSettings.DefaultApiUrl,
                ServerToken = ConnectorSettings.ResolveToken(_configuration["serverToken"], _state.ServerToken),
                Transport = string.IsNullOrWhiteSpace(_configuration["transport"])
                    ? ConnectorSettings.TransportAuto
                    : _configuration["transport"]!,
                PollIntervalSeconds = int.TryParse(_configuration["pollIntervalSeconds"], out var poll) ? poll : 10,
                OnlineOnly = !bool.TryParse(_configuration["onlineOnly"], out var onlineOnly) || onlineOnly,
                CommandDelayMs = int.TryParse(_configuration["commandDelayMs"], out var delay) ? delay : 250,
                Debug = bool.TryParse(_configuration["debug"], out var debug) && debug,
            };
        }

        private SavedState ReadState()
        {
            try
            {
                return File.Exists(StatePath)
                    ? JsonSerializer.Deserialize<SavedState>(File.ReadAllText(StatePath)) ?? new SavedState()
                    : new SavedState();
            }
            catch (Exception error)
            {
                LogWarning($"[Crafter] Could not read data/state.json ({error.GetType().Name}); link the server again.");
                return new SavedState();
            }
        }

        public void SaveToken(string serverToken, string serverId)
        {
            _state = new SavedState { ServerId = serverId, ServerToken = serverToken };
            Directory.CreateDirectory(DataDirectory);
            File.WriteAllText(StatePath, JsonSerializer.Serialize(_state));
            if (!string.IsNullOrWhiteSpace(_configuration["serverToken"]))
                LogWarning("[Crafter] serverToken in config.yaml overrides the new link; clear it.");
        }

        public async Task<IReadOnlyList<OnlinePlayer>> GetOnlinePlayersAsync()
        {
            await UniTask.SwitchToMainThread();
            return _users.GetOnlineUsers()
                .Select(user => new OnlinePlayer
                {
                    SteamId64 = user.SteamId.m_SteamID.ToString(),
                    Name = user.DisplayName ?? "",
                })
                .ToList();
        }

        public async Task ExecuteAsync(string command)
        {
            await UniTask.SwitchToMainThread();
            var args = ArgumentsParser.ParseArguments(command);
            if (args.Length == 0) throw new InvalidOperationException("empty_command");
            // OpenMod commands and the vanilla Unturned commands OpenMod registers, run as the console
            var context = await _commands.ExecuteAsync(_console.Actor, args, string.Empty);
            if (context.Exception != null) throw context.Exception;
        }

        /// <summary>server.status: counts, map and process uptime.</summary>
        public async Task<ServerStatus> GetServerStatusAsync()
        {
            await UniTask.SwitchToMainThread();
            return new ServerStatus
            {
                Online = _users.GetOnlineUsers().Count(),
                MaxPlayers = Provider.maxPlayers,
                GameVersion = Provider.APP_VERSION,
                Map = Provider.map,
                UptimeSeconds = (long)(DateTime.Now - Process.GetCurrentProcess().StartTime).TotalSeconds,
            };
        }

        public async Task<ServerInfo> GetServerInfoAsync()
        {
            await UniTask.SwitchToMainThread();
            return new ServerInfo
            {
                Name = Provider.serverName,
                Host = null,
                Port = Provider.port,
                GameVersion = Provider.APP_VERSION,
                MaxPlayers = Provider.maxPlayers,
            };
        }

        public void LogInfo(string message) => _logger.LogInformation("{Message}", message);
        public void LogWarning(string message) => _logger.LogWarning("{Message}", message);
        public void LogError(string message) => _logger.LogError("{Message}", message);
    }
}
