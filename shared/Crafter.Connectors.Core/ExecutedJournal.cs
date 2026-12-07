using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;

namespace Crafter.Connectors.Core
{
    /// <summary>
    /// Command ids this server already ran (protocol section 4.5). A redelivered command found here is acked again
    /// without running it. Keeps the last <see cref="Capacity"/> ids in a text file, one per line.
    /// </summary>
    public sealed class ExecutedJournal
    {
        public const int Capacity = 2000;

        private readonly string _path;
        private readonly object _lock = new object();
        private readonly LinkedList<string> _order = new LinkedList<string>();
        private readonly HashSet<string> _ids = new HashSet<string>(StringComparer.Ordinal);

        public ExecutedJournal(string directory)
        {
            Directory.CreateDirectory(directory);
            _path = Path.Combine(directory, "executed-commands.txt");
            if (!File.Exists(_path)) return;
            foreach (var line in File.ReadAllLines(_path))
            {
                var id = line.Trim();
                if (id.Length > 0 && _ids.Add(id)) _order.AddLast(id);
            }
            Trim();
        }

        public bool Contains(string commandId)
        {
            lock (_lock) return _ids.Contains(commandId);
        }

        public void Add(string commandId)
        {
            lock (_lock)
            {
                if (!_ids.Add(commandId)) return;
                _order.AddLast(commandId);
                Trim();
                // Rewrite atomically: a crash never leaves a half-written journal
                var temp = _path + ".tmp";
                File.WriteAllLines(temp, _order.ToArray());
                if (File.Exists(_path)) File.Delete(_path);
                File.Move(temp, _path);
            }
        }

        private void Trim()
        {
            while (_order.Count > Capacity)
            {
                _ids.Remove(_order.First!.Value);
                _order.RemoveFirst();
            }
        }
    }
}
