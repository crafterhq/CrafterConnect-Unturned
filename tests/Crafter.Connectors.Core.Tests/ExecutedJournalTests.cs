using System;
using System.IO;
using System.Linq;
using Xunit;

namespace Crafter.Connectors.Core.Tests
{
    public sealed class ExecutedJournalTests : IDisposable
    {
        private readonly string _directory =
            Path.Combine(Path.GetTempPath(), "crafter-journal-tests", Guid.NewGuid().ToString("N"));

        private string JournalPath => Path.Combine(_directory, "executed-commands.txt");

        public void Dispose()
        {
            if (Directory.Exists(_directory)) Directory.Delete(_directory, true);
        }

        [Fact]
        public void Creates_the_directory_and_starts_empty()
        {
            var journal = new ExecutedJournal(_directory);
            Assert.True(Directory.Exists(_directory));
            Assert.False(journal.Contains("cmd_1"));
        }

        [Fact]
        public void Remembers_ids_across_restarts()
        {
            var journal = new ExecutedJournal(_directory);
            journal.Add("cmd_1");
            journal.Add("cmd_2");

            var reloaded = new ExecutedJournal(_directory);
            Assert.True(reloaded.Contains("cmd_1"));
            Assert.True(reloaded.Contains("cmd_2"));
            Assert.False(reloaded.Contains("cmd_3"));
        }

        [Fact]
        public void Ignores_duplicates_and_blank_lines()
        {
            Directory.CreateDirectory(_directory);
            File.WriteAllLines(JournalPath, new[] { "cmd_1", "", "  cmd_2  ", "cmd_1" });
            var journal = new ExecutedJournal(_directory);
            journal.Add("cmd_2");
            journal.Add("cmd_3");
            Assert.Equal(new[] { "cmd_1", "cmd_2", "cmd_3" }, File.ReadAllLines(JournalPath));
        }

        [Fact]
        public void Keeps_only_the_newest_ids_up_to_capacity()
        {
            var journal = new ExecutedJournal(_directory);
            for (var i = 0; i < ExecutedJournal.Capacity + 5; i++) journal.Add("cmd_" + i);

            Assert.False(journal.Contains("cmd_0"));
            Assert.False(journal.Contains("cmd_4"));
            Assert.True(journal.Contains("cmd_5"));
            Assert.True(journal.Contains("cmd_" + (ExecutedJournal.Capacity + 4)));
            Assert.Equal(ExecutedJournal.Capacity, File.ReadAllLines(JournalPath).Length);
            // The spec asks for at least the last 1000 ids
            Assert.True(ExecutedJournal.Capacity >= 1000);
        }

        [Fact]
        public void Trims_an_oversized_file_on_load()
        {
            Directory.CreateDirectory(_directory);
            File.WriteAllLines(JournalPath, Enumerable.Range(0, ExecutedJournal.Capacity + 10).Select(i => "cmd_" + i));
            var journal = new ExecutedJournal(_directory);
            Assert.False(journal.Contains("cmd_9"));
            Assert.True(journal.Contains("cmd_10"));
        }

        [Fact]
        public void Writes_atomically_without_leaving_a_temp_file()
        {
            var journal = new ExecutedJournal(_directory);
            journal.Add("cmd_1");
            Assert.True(File.Exists(JournalPath));
            Assert.False(File.Exists(JournalPath + ".tmp"));
        }
    }
}
