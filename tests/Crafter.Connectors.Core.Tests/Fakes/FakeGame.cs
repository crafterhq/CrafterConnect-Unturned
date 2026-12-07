using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

namespace Crafter.Connectors.Core.Tests.Fakes
{
    /// <summary>A game server without a game: online players, a console that records commands, captured logs.</summary>
    public sealed class FakeGame : IGameAdapter, IConsoleProvider, IDisposable
    {
        private readonly object _lock = new object();
        private readonly List<string> _executed = new List<string>();
        private readonly List<string> _logs = new List<string>();

        public FakeGame()
        {
            DataDirectory = Path.Combine(Path.GetTempPath(), "crafter-connector-tests", Guid.NewGuid().ToString("N"));
        }

        public string Game => "cs2";
        public string Platform => "counterstrikesharp";
        public string PluginVersion => "1.0.0";
        public string DataDirectory { get; }

        public List<OnlinePlayer> Online { get; } = new List<OnlinePlayer>();

        /// <summary>Runs before a command is recorded; throw to make the console reject it.</summary>
        public Func<string, Task>? OnExecute { get; set; }

        /// <summary>When set, every game-thread call throws <see cref="GameBusyException"/> (hibernating server).</summary>
        public bool Busy { get; set; }

        /// <summary>Console capability (opt-in like the real adapters).</summary>
        public bool ConsoleEnabled { get; set; }

        /// <summary>What console.exec prints for a command.</summary>
        public Func<string, IReadOnlyList<string>> ConsoleLines { get; set; } = command => new[] { "ran " + command };

        public List<string> ConsoleCommands { get; } = new List<string>();

        public string? SavedToken { get; private set; }
        public string? SavedServerId { get; private set; }

        public ServerInfo Info { get; set; } = new ServerInfo
        {
            Name = "Test server",
            Host = "203.0.113.10",
            Port = 27015,
            GameVersion = "1.40.0.0",
            MaxPlayers = 32,
        };

        public IReadOnlyList<string> Executed
        {
            get { lock (_lock) return _executed.ToList(); }
        }

        public IReadOnlyList<string> Logs
        {
            get { lock (_lock) return _logs.ToList(); }
        }

        public OnlinePlayer Join(string steamId, string name, string? userId = null)
        {
            var player = new OnlinePlayer { SteamId64 = steamId, Name = name, UserId = userId };
            lock (_lock) Online.Add(player);
            return player;
        }

        public void Leave(string steamId)
        {
            lock (_lock) Online.RemoveAll(p => p.SteamId64 == steamId);
        }

        public Task<IReadOnlyList<OnlinePlayer>> GetOnlinePlayersAsync()
        {
            if (Busy) throw new GameBusyException();
            lock (_lock) return Task.FromResult<IReadOnlyList<OnlinePlayer>>(Online.ToList());
        }

        public async Task ExecuteAsync(string command)
        {
            if (Busy) throw new GameBusyException();
            if (OnExecute != null) await OnExecute(command).ConfigureAwait(false);
            lock (_lock) _executed.Add(command);
        }

        public Task<ServerInfo> GetServerInfoAsync()
        {
            if (Busy) throw new GameBusyException();
            return Task.FromResult(Info);
        }

        public Task<ConsoleOutput> RunConsoleAsync(string command)
        {
            if (Busy) throw new GameBusyException();
            lock (_lock) ConsoleCommands.Add(command);
            return Task.FromResult(new ConsoleOutput { Lines = ConsoleLines(command) });
        }

        public void SaveToken(string serverToken, string serverId)
        {
            SavedToken = serverToken;
            SavedServerId = serverId;
        }

        public void LogInfo(string message) => Log("INFO " + message);
        public void LogWarning(string message) => Log("WARN " + message);
        public void LogError(string message) => Log("ERROR " + message);

        private void Log(string line)
        {
            lock (_lock) _logs.Add(line);
        }

        public void Dispose()
        {
            try
            {
                if (Directory.Exists(DataDirectory)) Directory.Delete(DataDirectory, true);
            }
            catch (IOException)
            {
                // best effort
            }
        }
    }
}
