using System;
using System.Threading.Tasks;
using Crafter.Connectors.Core;
using OpenMod.API.Commands;
using OpenMod.API.Plugins;
using OpenMod.Core.Commands;
using OpenMod.Core.Users;

namespace Crafter.Connectors.Unturned
{
    [Command("crafter")]
    [CommandDescription("Crafter connector: crafter connect <CODE>, crafter status")]
    public sealed class CommandCrafter : Command
    {
        public CommandCrafter(IServiceProvider serviceProvider) : base(serviceProvider) { }

        protected override Task OnExecuteAsync() => throw new CommandWrongUsageException(Context);
    }

    internal static class ConsoleOnly
    {
        public static void Ensure(ICommandContext context)
        {
            if (context.Actor.Type != KnownActorTypes.Console)
                throw new UserFriendlyException("Run this command on the server console.");
        }
    }

    [Command("connect")]
    [CommandParent(typeof(CommandCrafter))]
    [CommandSyntax("<CODE>")]
    [CommandDescription("Link this server to a Crafter store with a code from the Crafter panel")]
    public sealed class CommandCrafterConnect : Command
    {
        private readonly IPluginAccessor<CrafterConnectorPlugin> _plugin;

        public CommandCrafterConnect(IServiceProvider serviceProvider, IPluginAccessor<CrafterConnectorPlugin> plugin)
            : base(serviceProvider)
        {
            _plugin = plugin;
        }

        protected override async Task OnExecuteAsync()
        {
            ConsoleOnly.Ensure(Context);
            if (Context.Parameters.Length != 1) throw new CommandWrongUsageException(Context);
            var code = await Context.Parameters.GetAsync<string>(0);
            var delivery = _plugin.Instance?.Delivery ?? throw new UserFriendlyException("Crafter connector is not loaded.");
            try
            {
                var result = await delivery.ConnectAsync(code);
                await PrintAsync($"[Crafter] Linked to \"{result.StoreName ?? "?"}\" (server id {result.ServerId}).");
            }
            catch (ConnectFailedException error)
            {
                throw new UserFriendlyException(
                    $"[Crafter] Link failed: {error.ErrorType}. Create a new code in the Crafter panel and try again.");
            }
        }
    }

    [Command("status")]
    [CommandParent(typeof(CommandCrafter))]
    [CommandDescription("Show the Crafter connector status")]
    public sealed class CommandCrafterStatus : Command
    {
        private readonly IPluginAccessor<CrafterConnectorPlugin> _plugin;

        public CommandCrafterStatus(IServiceProvider serviceProvider, IPluginAccessor<CrafterConnectorPlugin> plugin)
            : base(serviceProvider)
        {
            _plugin = plugin;
        }

        protected override Task OnExecuteAsync()
        {
            ConsoleOnly.Ensure(Context);
            var plugin = _plugin.Instance ?? throw new UserFriendlyException("Crafter connector is not loaded.");
            var settings = plugin.CurrentSettings();
            return PrintAsync(
                $"[Crafter] v{CrafterConnectorPlugin.ConnectorVersion}, linked: {!string.IsNullOrWhiteSpace(settings.ServerToken)} " +
                $"(token {DeliveryService.TokenPrefix(settings.ServerToken)}), running: {plugin.Delivery?.IsRunning == true}, " +
                $"transport: {plugin.Delivery?.TransportStatus ?? "stopped"}");
        }
    }
}
