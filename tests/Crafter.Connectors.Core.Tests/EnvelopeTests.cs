using System.Text.Json.Nodes;
using Xunit;

namespace Crafter.Connectors.Core.Tests
{
    /// <summary>The protocol 3 envelope (backend game-connectors.md 9.2).</summary>
    public sealed class EnvelopeTests
    {
        [Fact]
        public void Serializes_every_field_and_omits_re_and_name_when_unset()
        {
            var json = JsonNode.Parse(new Envelope
            {
                Type = "ping",
                Id = "c1",
                Ts = 1764500000000,
                Data = new JsonObject { ["online"] = 3 },
            }.Serialize())!.AsObject();

            Assert.Equal(3, (int)json["v"]!);
            Assert.Equal("ping", (string?)json["type"]);
            Assert.Equal("c1", (string?)json["id"]);
            Assert.Equal(1764500000000, (long)json["ts"]!);
            Assert.False(json.ContainsKey("re"));
            Assert.False(json.ContainsKey("name"));
            Assert.Equal(3, (int)json["data"]!["online"]!);
        }

        [Fact]
        public void Serialize_can_be_called_twice()
        {
            var message = new Envelope { Type = "event", Id = "c2", Name = "player.join", Re = null };
            Assert.Equal(message.Serialize(), message.Serialize());
        }

        [Fact]
        public void Parses_a_backend_message_and_ignores_unknown_fields()
        {
            var message = Envelope.Parse(
                "{\"v\":3,\"type\":\"response\",\"id\":\"s8\",\"ts\":1764500001420,\"re\":\"c42\",\"future\":true," +
                "\"data\":{\"ok\":true,\"result\":{\"accepted\":2}}}");

            Assert.NotNull(message);
            Assert.Equal(3, message!.V);
            Assert.Equal("response", message.Type);
            Assert.Equal("s8", message.Id);
            Assert.Equal("c42", message.Re);
            Assert.Null(message.Name);
            Assert.True(Json.Bool(message.Data["ok"]));
            Assert.Equal(2L, Json.Long(message.Data["result"]!["accepted"]));
        }

        [Theory]
        [InlineData("not json")]
        [InlineData("[1,2]")]
        [InlineData("{\"v\":3,\"id\":\"s1\"}")]
        [InlineData("{\"v\":3,\"type\":\"ping\"}")]
        [InlineData("{\"v\":3,\"type\":5,\"id\":\"s1\"}")]
        public void Rejects_messages_without_type_and_id(string text)
        {
            Assert.Null(Envelope.Parse(text));
        }

        [Fact]
        public void Missing_data_reads_as_an_empty_object()
        {
            var message = Envelope.Parse("{\"v\":3,\"type\":\"pong\",\"id\":\"s2\",\"re\":\"c1\"}");
            Assert.NotNull(message);
            Assert.Empty(message!.Data);
        }

        [Fact]
        public void Message_ids_are_unique_and_valid()
        {
            var ids = new MessageIds();
            var first = ids.Next();
            var second = ids.Next();

            Assert.NotEqual(first, second);
            Assert.Matches("^[A-Za-z0-9_.:-]{1,64}$", first);
        }

        [Theory]
        [InlineData("status", true)]
        [InlineData("oxide.version", true)]
        [InlineData("say \"hello\"", true)]
        [InlineData("", false)]
        [InlineData("   ", false)]
        [InlineData("status\nquit", false)]
        [InlineData("status\rquit", false)]
        [InlineData("status\u2028quit", false)]
        [InlineData("a\u0000b", false)]
        public void Console_input_is_one_line_without_control_characters(string command, bool safe)
        {
            Assert.Equal(safe, CommandTemplate.IsSafeConsoleInput(command));
        }

        [Fact]
        public void Console_input_has_a_length_limit()
        {
            Assert.True(CommandTemplate.IsSafeConsoleInput(new string('a', 512)));
            Assert.False(CommandTemplate.IsSafeConsoleInput(new string('a', 513)));
        }
    }
}
