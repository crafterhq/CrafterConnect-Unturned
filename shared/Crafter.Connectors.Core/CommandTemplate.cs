using System;
using System.Collections.Generic;
using System.Text;
using System.Text.RegularExpressions;

namespace Crafter.Connectors.Core
{
    /// <summary>
    /// Connector-side variables (protocol section 5): {player_id}, {steamid64}, {username}, {player_name}, {userid}.
    /// One pass, unknown tokens are left as they are, unsafe values are rejected.
    /// </summary>
    public static class CommandTemplate
    {
        private static readonly Regex Token = new Regex(@"\{([a-z0-9_]+)\}", RegexOptions.Compiled);
        private static readonly Regex SteamId64 = new Regex(@"^7656119\d{10}$", RegexOptions.Compiled);

        /// <summary>Variables that need the player to be online on this server.</summary>
        public static readonly string[] OnlineVariables = { "player_name", "userid" };

        public static bool IsValidSteamId64(string? value) => value != null && SteamId64.IsMatch(value);

        /// <summary>Whether the template uses any of the given variables.</summary>
        public static bool Uses(string template, params string[] names)
        {
            foreach (Match match in Token.Matches(template))
            {
                if (Array.IndexOf(names, match.Groups[1].Value) >= 0) return true;
            }
            return false;
        }

        /// <summary>A value may not change the command's structure.</summary>
        public static bool IsSafeValue(string value)
        {
            foreach (var ch in value)
            {
                if (ch == '"' || ch == '\'' || ch == ';' || ch == '\\' || char.IsControl(ch)) return false;
                if (ch == '\u2028' || ch == '\u2029' || ch == '\u0085') return false; // Unicode line breaks
            }
            return true;
        }

        /// <summary>
        /// Input rule for <c>console.exec</c> (section 9.9): one line, no control characters, at most 512 characters.
        /// </summary>
        public static bool IsSafeConsoleInput(string? command)
        {
            if (string.IsNullOrWhiteSpace(command) || command!.Length > 512) return false;
            foreach (var ch in command)
            {
                if (char.IsControl(ch) || ch == '\u2028' || ch == '\u2029' || ch == '\u0085') return false;
            }
            return true;
        }

        /// <summary>
        /// Fills the variables. Returns the command, or null with <paramref name="failure"/> set to a nack reason.
        /// A variable whose value is null (for example {userid} on a game without slots) is unknown_variable.
        /// </summary>
        public static string? Render(string template, IDictionary<string, string?> values, out string? failure)
        {
            failure = null;
            var output = new StringBuilder(template.Length + 32);
            var last = 0;
            foreach (Match match in Token.Matches(template))
            {
                var name = match.Groups[1].Value;
                if (!values.TryGetValue(name, out var value)) continue; // not ours: keep the braces
                if (value == null)
                {
                    failure = NackReasons.UnknownVariable;
                    return null;
                }
                if (value.Length == 0 || !IsSafeValue(value))
                {
                    failure = NackReasons.UnsafeVariable;
                    return null;
                }
                output.Append(template, last, match.Index - last).Append(value);
                last = match.Index + match.Length;
            }
            output.Append(template, last, template.Length - last);
            return output.ToString();
        }

        /// <summary>The value set for one command (protocol section 5 table).</summary>
        public static Dictionary<string, string?> Values(PendingCommand command, OnlinePlayer? online)
        {
            var id = command.Identity?.Value ?? command.Player;
            var isSteam = string.Equals(command.Identity?.Type, "steam64", StringComparison.Ordinal);
            return new Dictionary<string, string?>(StringComparer.Ordinal)
            {
                ["player_id"] = id,
                ["steamid64"] = isSteam ? id : null,
                ["username"] = online?.Name ?? command.Player,
                ["player_name"] = online?.Name,
                ["userid"] = online?.UserId,
            };
        }
    }
}
