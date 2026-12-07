using System.Collections.Generic;
using Xunit;

namespace Crafter.Connectors.Core.Tests
{
    public class CommandTemplateTests
    {
        private const string Steam = "76561198000000001";

        private static PendingCommand SteamCommand(string template, string? steamId = Steam) => new PendingCommand
        {
            CommandId = "cmd_1",
            Command = template,
            Player = steamId,
            Identity = steamId == null ? null : new CommandIdentity { Type = "steam64", Value = steamId },
        };

        private static string? Render(string template, PendingCommand command, OnlinePlayer? online, out string? failure) =>
            CommandTemplate.Render(template, CommandTemplate.Values(command, online), out failure);

        [Fact]
        public void Fills_steamid64_and_player_id()
        {
            var command = SteamCommand("css_addvip {steamid64} 30; say {player_id}");
            var rendered = Render(command.Command, command, null, out var failure);
            Assert.Null(failure);
            Assert.Equal($"css_addvip {Steam} 30; say {Steam}", rendered);
        }

        [Fact]
        public void Leaves_unknown_tokens_and_console_braces_alone()
        {
            var command = SteamCommand("give {steamid64} {item} {\"a\":1} {} {UPPER}");
            var rendered = Render(command.Command, command, null, out var failure);
            Assert.Null(failure);
            Assert.Equal($"give {Steam} {{item}} {{\"a\":1}} {{}} {{UPPER}}", rendered);
        }

        [Fact]
        public void Replaces_in_one_pass_without_rescanning_values()
        {
            var command = SteamCommand("say {username}");
            var online = new OnlinePlayer { SteamId64 = Steam, Name = "{steamid64}" };
            var rendered = Render(command.Command, command, online, out var failure);
            Assert.Null(failure);
            Assert.Equal("say {steamid64}", rendered);
        }

        [Theory]
        [InlineData("Bad\"Name")]
        [InlineData("Bad'Name")]
        [InlineData("x;quit")]
        [InlineData("back\\slash")]
        [InlineData("line\nbreak")]
        [InlineData("carriage\rreturn")]
        [InlineData("tab\there")]
        [InlineData("nul\0char")]
        [InlineData("nel\u0085name")]
        [InlineData("ls\u2028name")]
        [InlineData("ps\u2029name")]
        public void Rejects_unsafe_values(string name)
        {
            var command = SteamCommand("say {player_name}");
            var online = new OnlinePlayer { SteamId64 = Steam, Name = name };
            var rendered = Render(command.Command, command, online, out var failure);
            Assert.Null(rendered);
            Assert.Equal(NackReasons.UnsafeVariable, failure);
        }

        [Fact]
        public void Rejects_an_empty_value()
        {
            var command = SteamCommand("say {player_name}");
            var rendered = Render(command.Command, command, new OnlinePlayer { SteamId64 = Steam, Name = "" }, out var failure);
            Assert.Null(rendered);
            Assert.Equal(NackReasons.UnsafeVariable, failure);
        }

        [Theory]
        [InlineData("Player One")]
        [InlineData("Ünal_Çağrı")]
        [InlineData("[TAG]name-1.2")]
        public void Accepts_ordinary_names(string name)
        {
            var command = SteamCommand("say {player_name}");
            var rendered = Render(command.Command, command, new OnlinePlayer { SteamId64 = Steam, Name = name }, out var failure);
            Assert.Null(failure);
            Assert.Equal("say " + name, rendered);
        }

        [Fact]
        public void A_variable_without_a_value_on_this_game_is_unknown_variable()
        {
            // {userid} exists only on CS2 and only for online players
            var command = SteamCommand("css_kick #{userid}");
            var rendered = Render(command.Command, command, new OnlinePlayer { SteamId64 = Steam, Name = "A" }, out var failure);
            Assert.Null(rendered);
            Assert.Equal(NackReasons.UnknownVariable, failure);
        }

        [Fact]
        public void Steamid64_is_unknown_for_non_steam_identities()
        {
            var command = new PendingCommand
            {
                CommandId = "cmd_1",
                Command = "give {steamid64}",
                Player = "PlayerOne",
                Identity = new CommandIdentity { Type = "game_account", Value = "PlayerOne" },
            };
            Assert.Null(Render(command.Command, command, null, out var failure));
            Assert.Equal(NackReasons.UnknownVariable, failure);
        }

        [Fact]
        public void Values_use_the_live_name_when_online_and_the_identity_otherwise()
        {
            var command = SteamCommand("x");
            var offline = CommandTemplate.Values(command, null);
            Assert.Equal(Steam, offline["player_id"]);
            Assert.Equal(Steam, offline["steamid64"]);
            Assert.Equal(Steam, offline["username"]);
            Assert.Null(offline["player_name"]);
            Assert.Null(offline["userid"]);

            var online = CommandTemplate.Values(command, new OnlinePlayer { SteamId64 = Steam, Name = "Live", UserId = "7" });
            Assert.Equal("Live", online["username"]);
            Assert.Equal("Live", online["player_name"]);
            Assert.Equal("7", online["userid"]);
        }

        [Fact]
        public void Values_fall_back_to_player_when_identity_is_missing()
        {
            var command = new PendingCommand { CommandId = "cmd_1", Command = "x", Player = "PlayerOne" };
            var values = CommandTemplate.Values(command, null);
            Assert.Equal("PlayerOne", values["player_id"]);
            Assert.Null(values["steamid64"]);
            Assert.Equal("PlayerOne", values["username"]);
        }

        [Theory]
        [InlineData("76561198000000001", true)]
        [InlineData("76561197960287930", true)]
        [InlineData("7656119800000000", false)]
        [InlineData("765611980000000011", false)]
        [InlineData("12345678901234567", false)]
        [InlineData("7656119800000000a", false)]
        [InlineData(" 76561198000000001", false)]
        [InlineData("", false)]
        [InlineData(null, false)]
        public void Validates_steamid64(string? value, bool valid)
        {
            Assert.Equal(valid, CommandTemplate.IsValidSteamId64(value));
        }

        [Theory]
        [InlineData("say {player_name}", true)]
        [InlineData("kick #{userid}", true)]
        [InlineData("give {steamid64} {username}", false)]
        [InlineData("say {player_name_x}", false)]
        [InlineData("plain", false)]
        public void Detects_variables_that_need_the_player_online(string template, bool uses)
        {
            Assert.Equal(uses, CommandTemplate.Uses(template, CommandTemplate.OnlineVariables));
        }

        [Fact]
        public void Render_with_no_tokens_returns_the_template()
        {
            var rendered = CommandTemplate.Render("status", new Dictionary<string, string?>(), out var failure);
            Assert.Null(failure);
            Assert.Equal("status", rendered);
        }
    }
}
