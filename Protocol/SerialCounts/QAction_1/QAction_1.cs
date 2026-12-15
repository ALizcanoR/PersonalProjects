using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Skyline.DataMiner.Scripting;

namespace TelefoniaPorCableKafkaSerialsCount
{
    public enum CycleExecutionOrigin
    {
        Startup,
        Scheduled,
        Manual
    }

    public sealed class CycleSettings
    {
        public string InputFolderPath { get; private set; }
        public string OutputFolderPath { get; private set; }
        public int ScanIntervalMinutes { get; private set; }
        public string StateFileName { get; private set; }
        public int StateTtlHours { get; private set; }
        public int LogRetainDays { get; private set; }
        public int MaxWorkers { get; private set; }
        public bool UseThreads { get; private set; }
        public bool ProcessingEnabled { get; private set; }
        public bool SaveLastFileInState { get; private set; }
        public string StateFilePath
        {
            get
            {
                return Path.Combine(OutputFolderPath, StateFileName);
            }
        }

        public static CycleSettings Read(SLProtocol protocol)
        {
            object[] values = new object[]
            {
                protocol.GetParameter(Parameter.inputfolderpath),
                protocol.GetParameter(Parameter.outputfolderpath),
                protocol.GetParameter(Parameter.scanintervalminutes),
                protocol.GetParameter(Parameter.statefilename),
                protocol.GetParameter(Parameter.statettlhours),
                protocol.GetParameter(Parameter.logretaindays),
                protocol.GetParameter(Parameter.maxworkers),
                protocol.GetParameter(Parameter.usethreads),
                protocol.GetParameter(Parameter.processingenabled),
                protocol.GetParameter(Parameter.savelastfileinstate)
            };
            return new CycleSettings
            {
                InputFolderPath = NormalizePath(GetString(values, 0)),
                OutputFolderPath = NormalizePath(GetString(values, 1)),
                ScanIntervalMinutes = NormalizePositiveInt(values, 2, 5),
                StateFileName = NormalizeStateFileName(GetString(values, 3)),
                StateTtlHours = NormalizeNonNegativeInt(values, 4, 12),
                LogRetainDays = NormalizeNonNegativeInt(values, 5, 7),
                MaxWorkers = NormalizePositiveInt(values, 6, Math.Min(8, Environment.ProcessorCount)),
                UseThreads = NormalizeBool(values, 7),
                ProcessingEnabled = NormalizeBool(values, 8),
                SaveLastFileInState = NormalizeBool(values, 9, true)
            };
        }

        private static string GetString(object[] values, int index)
        {
            if (index < 0 || index >= values.Length || values[index] == null)
            {
                return string.Empty;
            }
            return Convert.ToString(values[index], CultureInfo.InvariantCulture) ?? string.Empty;
        }

        private static int NormalizePositiveInt(object[] values, int index, int defaultValue)
        {
            int value = NormalizeInt(values, index, defaultValue);
            return value < 1 ? 1 : value;
        }

        private static int NormalizeNonNegativeInt(object[] values, int index, int defaultValue)
        {
            int value = NormalizeInt(values, index, defaultValue);
            return value < 0 ? 0 : value;
        }

        private static int NormalizeInt(object[] values, int index, int defaultValue)
        {
            if (index < 0 || index >= values.Length || values[index] == null)
            {
                return defaultValue;
            }
            string text = Convert.ToString(values[index], CultureInfo.InvariantCulture);
            if (int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out int result))
            {
                return result;
            }
            return defaultValue;
        }

        private static bool NormalizeBool(object[] values, int index)
        {
            return NormalizeInt(values, index, 0) != 0;
        }

        private static bool NormalizeBool(object[] values, int index, bool defaultValue)
        {
            return NormalizeInt(values, index, defaultValue ? 1 : 0) != 0;
        }

        private static string NormalizePath(string path)
        {
            return string.IsNullOrWhiteSpace(path) ? string.Empty : Path.GetFullPath(path.Trim());
        }

        private static string NormalizeStateFileName(string fileName)
        {
            if (string.IsNullOrWhiteSpace(fileName))
            {
                return "ont_state.json";
            }
            return Path.GetFileName(fileName.Trim());
        }
    }

    public sealed class CycleState
    {
        [JsonProperty("known_onts")]
        public Dictionary<string, OntStateEntry> KnownOnts { get; set; } = new Dictionary<string, OntStateEntry>(StringComparer.OrdinalIgnoreCase);

        [JsonProperty("last_updated")]
        public string LastUpdated { get; set; }

        [JsonProperty("total_ont")]
        public int TotalOnt { get; set; }

        [JsonProperty("new_ont_per_cycle")]
        public int NewOntPerCycle { get; set; }

        [JsonProperty("removed_ont_per_cycle")]
        public int RemovedOntPerCycle { get; set; }

        [JsonProperty("read_files_per_cycle")]
        public int ReadFilesPerCycle { get; set; }

        [JsonProperty("last_run_time")]
        public string LastRunTime { get; set; }

        [JsonProperty("last_run_duration_seconds")]
        public double LastRunDurationSeconds { get; set; }

        [JsonProperty("last_cycle_result")]
        public string LastCycleResult { get; set; }

        [JsonProperty("last_error_text")]
        public string LastErrorText { get; set; }

        [JsonProperty("cycle_running")]
        public bool CycleRunning { get; set; }
    }

    public sealed class OntStateEntry
    {
        [JsonProperty("last_seen")]
        public string LastSeen { get; set; }

        [JsonProperty("last_file", NullValueHandling = NullValueHandling.Ignore)]
        public string LastFile { get; set; }
    }

    internal sealed class FileHit
    {
        public string FileName { get; set; }
        public DateTime LastWriteTime { get; set; }
    }

    public static class OntCycleEngine
    {
        private static readonly object SyncRoot = new object();

        public static void RunStartup(SLProtocol protocol)
        {
            try
            {
                CycleSettings settings = CycleSettings.Read(protocol);
                EnsureOutputDirectory(settings.OutputFolderPath);
                CycleState state = LoadState(settings.StateFilePath);
                ApplySnapshotDefaults(state);
                ApplyStateFileNamePreference(state, settings.SaveLastFileInState);
                SaveState(settings.StateFilePath, state);
                PublishSnapshot(protocol, state, state.LastRunTime ?? string.Empty, state.LastErrorText ?? string.Empty, state.TotalOnt, state.NewOntPerCycle, state.RemovedOntPerCycle, state.ReadFilesPerCycle, state.LastCycleResult ?? string.Empty, state.CycleRunning, state.LastRunDurationSeconds);
            }
            catch (Exception ex)
            {
                protocol.Log($"QA{protocol.QActionID}|RunStartup|Error:{Environment.NewLine}{ex}", LogType.Error, LogLevel.NoLogging);
                PublishSnapshot(protocol, new CycleState(), string.Empty, ex.ToString(), 0, 0, 0, 0, "Startup failed", false);
            }
        }

        public static void RunCycle(SLProtocol protocol, CycleExecutionOrigin origin)
        {
            if (!Monitor.TryEnter(SyncRoot))
            {
                CycleState busyState = LoadCurrentStateSafely(protocol);
                PublishSnapshot(protocol, busyState, string.Empty, "A processing cycle is already running.", busyState.KnownOnts.Count, 0, 0, 0, "Skipped - Busy", false);
                return;
            }
            try
            {
                CycleSettings settings = CycleSettings.Read(protocol);
                if (!settings.ProcessingEnabled)
                {
                    CycleState stoppedState = LoadCurrentStateSafely(protocol);
                    PublishSnapshot(protocol, stoppedState, string.Empty, string.Empty, stoppedState.KnownOnts.Count, 0, 0, 0, "Skipped - Stopped", false);
                    return;
                }
                protocol.SetParameter(Parameter.cyclerunning, 1);
                ExecuteCycle(protocol, settings, origin);
            }
            catch (Exception ex)
            {
                protocol.Log($"QA{protocol.QActionID}|RunCycle|Error:{Environment.NewLine}{ex}", LogType.Error, LogLevel.NoLogging);
                CycleState errorState = LoadCurrentStateSafely(protocol);
                PublishSnapshot(protocol, errorState, string.Empty, ex.ToString(), errorState.KnownOnts.Count, 0, 0, 0, "Failed", false);
            }
            finally
            {
                Monitor.Exit(SyncRoot);
            }
        }

        private static void ExecuteCycle(SLProtocol protocol, CycleSettings settings, CycleExecutionOrigin origin)
        {
            DateTime cycleStart = DateTime.Now;
            Stopwatch stopwatch = Stopwatch.StartNew();
            CycleState state = LoadState(settings.StateFilePath);
            HashSet<string> previousKeys = new HashSet<string>(state.KnownOnts.Keys, StringComparer.OrdinalIgnoreCase);
            List<string> recentFiles = FindRecentGzFiles(settings.InputFolderPath, settings.ScanIntervalMinutes);
            ConcurrentDictionary<string, FileHit> discoveredKeys = new ConcurrentDictionary<string, FileHit>(StringComparer.OrdinalIgnoreCase);
            ProcessFiles(recentFiles, settings, discoveredKeys);
            HashSet<string> seenKeys = new HashSet<string>(discoveredKeys.Keys, StringComparer.OrdinalIgnoreCase);
            int newOntCount = seenKeys.Count(key => !previousKeys.Contains(key));
            foreach (KeyValuePair<string, FileHit> item in discoveredKeys)
            {
                state.KnownOnts[item.Key] = new OntStateEntry
                {
                    LastSeen = cycleStart.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                    LastFile = settings.SaveLastFileInState ? item.Value.FileName : null
                };
            }
            ApplyStateFileNamePreference(state, settings.SaveLastFileInState);
            int removedOntCount = RemoveExpiredEntries(state, settings.StateTtlHours, cycleStart);
            state.LastUpdated = DateTime.Now.ToString("o", CultureInfo.InvariantCulture);
            state.TotalOnt = state.KnownOnts.Count;
            state.NewOntPerCycle = newOntCount;
            state.RemovedOntPerCycle = removedOntCount;
            state.ReadFilesPerCycle = recentFiles.Count;
            state.LastRunTime = cycleStart.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            state.LastCycleResult = "Completed";
            state.LastErrorText = string.Empty;
            state.CycleRunning = false;
            EnsureOutputDirectory(settings.OutputFolderPath);
            RotateCycleLogs(settings.OutputFolderPath, settings.LogRetainDays);
            AppendCycleLog(settings.OutputFolderPath, cycleStart, state.KnownOnts.Count);
            stopwatch.Stop();
            state.LastRunDurationSeconds = stopwatch.Elapsed.TotalSeconds;
            SaveState(settings.StateFilePath, state);
            PublishSnapshot(protocol, state, state.LastRunTime, state.LastErrorText, state.TotalOnt, state.NewOntPerCycle, state.RemovedOntPerCycle, state.ReadFilesPerCycle, state.LastCycleResult, state.CycleRunning, state.LastRunDurationSeconds);
            protocol.Log($"QA{protocol.QActionID}|ExecuteCycle|{origin} cycle complete: total={state.KnownOnts.Count}, new={newOntCount}, removed={removedOntCount}, files={recentFiles.Count}", LogType.Information, LogLevel.NoLogging);
        }

        private static void ProcessFiles(IEnumerable<string> files, CycleSettings settings, ConcurrentDictionary<string, FileHit> discoveredKeys)
        {
            if (!settings.UseThreads || settings.MaxWorkers <= 1)
            {
                foreach (string file in files)
                {
                    AddFileHits(file, discoveredKeys);
                }
                return;
            }
            ParallelOptions options = new ParallelOptions
            {
                MaxDegreeOfParallelism = settings.MaxWorkers
            };
            Parallel.ForEach(files, options, file =>
            {
                AddFileHits(file, discoveredKeys);
            });
        }

        private static void AddFileHits(string filePath, ConcurrentDictionary<string, FileHit> discoveredKeys)
        {
            string fileName = Path.GetFileName(filePath);
            DateTime lastWriteTime = File.GetLastWriteTime(filePath);
            foreach (string ontKey in ExtractOntKeysFromFile(filePath))
            {
                discoveredKeys.AddOrUpdate(
                    ontKey,
                    _ => new FileHit
                    {
                        FileName = fileName,
                        LastWriteTime = lastWriteTime
                    },
                    (_, existing) =>
                    {
                        if (lastWriteTime >= existing.LastWriteTime)
                        {
                            return new FileHit
                            {
                                FileName = fileName,
                                LastWriteTime = lastWriteTime
                            };
                        }
                        return existing;
                    });
            }
        }

        private static IEnumerable<string> ExtractOntKeysFromFile(string path)
        {
            HashSet<string> found = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            try
            {
                using (FileStream fileStream = File.OpenRead(path))
                using (GZipStream gzipStream = new GZipStream(fileStream, CompressionMode.Decompress))
                using (StreamReader reader = new StreamReader(gzipStream, Encoding.GetEncoding(28591), true))
                {
                    string json = reader.ReadToEnd();
                    if (string.IsNullOrWhiteSpace(json))
                    {
                        return found;
                    }
                    JToken root = JToken.Parse(json);
                    if (root == null)
                    {
                        return found;
                    }
                    foreach (JToken message in EnumerateMessages(root))
                    {
                        if (message == null || message.Type != JTokenType.Object)
                        {
                            continue;
                        }
                        string key = ResolveKey((JObject)message);
                        if (!string.IsNullOrWhiteSpace(key))
                        {
                            found.Add(key.Trim());
                        }
                    }
                }
            }
            catch (Exception)
            {
                return found;
            }
            return found;
        }

        private static IEnumerable<JToken> EnumerateMessages(JToken root)
        {
            if (root == null)
            {
                yield break;
            }
            if (root.Type == JTokenType.Array)
            {
                foreach (JToken item in root)
                {
                    yield return item;
                }
                yield break;
            }
            if (root.Type == JTokenType.Object)
            {
                JToken dataMessages = root.SelectToken("Data.Messages");
                if (dataMessages != null && dataMessages.Type == JTokenType.Array)
                {
                    foreach (JToken item in dataMessages)
                    {
                        yield return item;
                    }
                    yield break;
                }
                JToken envelopeMessages = root["Messages"];
                if (envelopeMessages != null && envelopeMessages.Type == JTokenType.Array)
                {
                    foreach (JToken item in envelopeMessages)
                    {
                        yield return item;
                    }
                    yield break;
                }
                yield return root;
            }
        }

        private static string ResolveKey(JObject message)
        {
            string[] fields = new[] { "Key", "key", "Id", "id" };
            foreach (string field in fields)
            {
                JToken token = message[field];
                if (token == null)
                {
                    continue;
                }
                string value = Convert.ToString(token, CultureInfo.InvariantCulture);
                if (!string.IsNullOrWhiteSpace(value))
                {
                    return value.Trim();
                }
            }
            return string.Empty;
        }

        private static List<string> FindRecentGzFiles(string folder, int intervalMinutes)
        {
            if (!Directory.Exists(folder))
            {
                throw new DirectoryNotFoundException($"Input folder not found: {folder}");
            }
            DateTime cutoff = DateTime.Now.AddMinutes(-Math.Max(1, intervalMinutes));
            List<string> files = Directory.EnumerateFiles(folder, "*.gz", SearchOption.TopDirectoryOnly)
                .Where(file => File.GetLastWriteTime(file) >= cutoff)
                .OrderByDescending(file => File.GetLastWriteTime(file))
                .ToList();
            return files;
        }

        private static int RemoveExpiredEntries(CycleState state, int ttlHours, DateTime cycleStart)
        {
            if (ttlHours <= 0)
            {
                return 0;
            }
            DateTime cutoff = cycleStart.AddHours(-ttlHours);
            List<string> toRemove = new List<string>();
            foreach (KeyValuePair<string, OntStateEntry> item in state.KnownOnts)
            {
                if (item.Value == null || string.IsNullOrWhiteSpace(item.Value.LastSeen))
                {
                    continue;
                }
                if (DateTime.TryParse(item.Value.LastSeen, CultureInfo.InvariantCulture, DateTimeStyles.AllowWhiteSpaces | DateTimeStyles.AssumeLocal, out DateTime lastSeen) && lastSeen < cutoff)
                {
                    toRemove.Add(item.Key);
                }
            }
            foreach (string key in toRemove)
            {
                state.KnownOnts.Remove(key);
            }
            return toRemove.Count;
        }

        private static void AppendCycleLog(string outputFolder, DateTime cycleStart, int totalOnt)
        {
            string fileName = $"ont_cycles_{cycleStart:yyyyMMdd_HH}.txt";
            string path = Path.Combine(outputFolder, fileName);
            string line = $"{cycleStart:yyyy-MM-dd HH:mm:ss}: {totalOnt}";
            File.AppendAllText(path, line + Environment.NewLine, Encoding.UTF8);
        }

        private static void RotateCycleLogs(string outputFolder, int retainDays)
        {
            if (retainDays <= 0 || !Directory.Exists(outputFolder))
            {
                return;
            }
            DateTime cutoff = DateTime.Now.AddDays(-retainDays);
            foreach (string file in Directory.EnumerateFiles(outputFolder, "ont_cycles_*.txt", SearchOption.TopDirectoryOnly))
            {
                if (File.GetLastWriteTime(file) < cutoff)
                {
                    try
                    {
                        File.Delete(file);
                    }
                    catch (IOException)
                    {
                    }
                    catch (UnauthorizedAccessException)
                    {
                    }
                }
            }
        }

        private static void EnsureOutputDirectory(string outputFolder)
        {
            if (string.IsNullOrWhiteSpace(outputFolder))
            {
                throw new InvalidOperationException("Output folder is not configured.");
            }
            Directory.CreateDirectory(outputFolder);
        }

        private static CycleState LoadCurrentStateSafely(SLProtocol protocol)
        {
            try
            {
                CycleSettings settings = CycleSettings.Read(protocol);
                CycleState state = LoadState(settings.StateFilePath);
                ApplySnapshotDefaults(state);
                return state;
            }
            catch
            {
                return new CycleState();
            }
        }

        private static void ApplySnapshotDefaults(CycleState state)
        {
            if (state == null)
            {
                return;
            }
            state.TotalOnt = state.KnownOnts.Count;
            if (string.IsNullOrWhiteSpace(state.LastCycleResult))
            {
                state.LastCycleResult = string.Empty;
            }
            if (string.IsNullOrWhiteSpace(state.LastErrorText))
            {
                state.LastErrorText = string.Empty;
            }
            if (string.IsNullOrWhiteSpace(state.LastRunTime))
            {
                state.LastRunTime = string.Empty;
            }
            state.CycleRunning = false;
        }

        private static CycleState LoadState(string stateFilePath)
        {
            if (!File.Exists(stateFilePath))
            {
                return new CycleState();
            }
            using (FileStream fileStream = File.Open(stateFilePath, FileMode.Open, FileAccess.Read, FileShare.Read))
            using (StreamReader streamReader = new StreamReader(fileStream, Encoding.UTF8, true))
            using (JsonTextReader jsonReader = new JsonTextReader(streamReader))
            {
                JsonSerializer serializer = JsonSerializer.CreateDefault();
                CycleState state = serializer.Deserialize<CycleState>(jsonReader);
                return state ?? new CycleState();
            }
        }

        private static CycleState ParseState(JToken root)
        {
            CycleState state = new CycleState();
            if (root.Type == JTokenType.Object)
            {
                JObject rootObject = (JObject)root;
                state.LastUpdated = Convert.ToString(rootObject["last_updated"], CultureInfo.InvariantCulture);
                JToken knownOntsToken = rootObject["known_onts"] ?? rootObject["knownOnts"];
                ParseKnownOnts(knownOntsToken, state);
                if (state.KnownOnts.Count > 0)
                {
                    return state;
                }
            }
            else if (root.Type == JTokenType.Array)
            {
                ParseLegacyArray((JArray)root, state);
                return state;
            }
            return state;
        }

        private static void ParseKnownOnts(JToken token, CycleState state)
        {
            if (token == null)
            {
                return;
            }
            if (token.Type == JTokenType.Array)
            {
                ParseLegacyArray((JArray)token, state);
                return;
            }
            if (token.Type != JTokenType.Object)
            {
                return;
            }
            JObject knownOntsObject = (JObject)token;
            foreach (JProperty property in knownOntsObject.Properties())
            {
                state.KnownOnts[property.Name] = ParseStateEntry(property.Value);
            }
        }

        private static void ParseLegacyArray(JArray array, CycleState state)
        {
            string now = DateTime.Now.ToString("o", CultureInfo.InvariantCulture);
            foreach (JToken token in array)
            {
                string key = Convert.ToString(token, CultureInfo.InvariantCulture);
                if (string.IsNullOrWhiteSpace(key))
                {
                    continue;
                }
                state.KnownOnts[key.Trim()] = new OntStateEntry
                {
                    LastSeen = now,
                    LastFile = string.Empty
                };
            }
        }

        private static OntStateEntry ParseStateEntry(JToken token)
        {
            if (token == null)
            {
                return new OntStateEntry();
            }
            if (token.Type == JTokenType.String)
            {
                return new OntStateEntry
                {
                    LastSeen = Convert.ToString(token, CultureInfo.InvariantCulture),
                    LastFile = string.Empty
                };
            }
            if (token.Type == JTokenType.Object)
            {
                JObject entryObject = (JObject)token;
                return new OntStateEntry
                {
                    LastSeen = Convert.ToString(entryObject["last_seen"] ?? entryObject["timestamp"], CultureInfo.InvariantCulture),
                    LastFile = Convert.ToString(entryObject["last_file"] ?? entryObject["file"], CultureInfo.InvariantCulture)
                };
            }
            return new OntStateEntry();
        }

        private static void SaveState(string stateFilePath, CycleState state)
        {
            string outputDirectory = Path.GetDirectoryName(stateFilePath);
            if (!string.IsNullOrWhiteSpace(outputDirectory))
            {
                Directory.CreateDirectory(outputDirectory);
            }
            string tempPath = stateFilePath + ".tmp";
            using (FileStream fileStream = File.Open(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
            using (StreamWriter streamWriter = new StreamWriter(fileStream, new UTF8Encoding(false)))
            using (JsonTextWriter jsonWriter = new JsonTextWriter(streamWriter))
            {
                jsonWriter.Formatting = Formatting.None;
                JsonSerializer serializer = JsonSerializer.CreateDefault();
                serializer.Serialize(jsonWriter, state);
                jsonWriter.Flush();
            }
            if (File.Exists(stateFilePath))
            {
                File.Replace(tempPath, stateFilePath, null);
            }
            else
            {
                File.Move(tempPath, stateFilePath);
            }
        }

        private static void ApplyStateFileNamePreference(CycleState state, bool saveLastFileInState)
        {
            if (state == null || saveLastFileInState)
            {
                return;
            }

            foreach (OntStateEntry entry in state.KnownOnts.Values)
            {
                if (entry != null)
                {
                    entry.LastFile = null;
                }
            }
        }

        private static void PublishSnapshot(SLProtocol protocol, CycleState state, string lastRunTime, string lastErrorText, int totalOnt, int newOntCount, int removedOntCount, int readFilesCount, string result, bool isRunning, double lastDurationSeconds = 0)
        {
            protocol.SetParameter(Parameter.totalont, totalOnt);
            protocol.SetParameter(Parameter.newontpercycle, newOntCount);
            protocol.SetParameter(Parameter.removedontpercycle, removedOntCount);
            protocol.SetParameter(Parameter.readfilespercycle, readFilesCount);
            protocol.SetParameter(Parameter.lastruntime, lastRunTime ?? string.Empty);
            protocol.SetParameter(Parameter.lastrundurationseconds, lastDurationSeconds);
            protocol.SetParameter(Parameter.lastcycleresult, result ?? string.Empty);
            protocol.SetParameter(Parameter.lasterrortext, lastErrorText ?? string.Empty);
            protocol.SetParameter(Parameter.cyclerunning, isRunning ? 1 : 0);
        }
    }
}
