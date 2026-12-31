// /*
//     Copyright (C) 2026 0x90d
//     This file is part of VideoDuplicateFinder
//     VideoDuplicateFinder is free software: you can redistribute it and/or modify
//     it under the terms of the GNU Affero General Public License as published by
//     the Free Software Foundation, either version 3 of the License, or
//     (at your option) any later version.
//     VideoDuplicateFinder is distributed in the hope that it will be useful,
//     but WITHOUT ANY WARRANTY without even the implied warranty of
//     MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
//     GNU Affero General Public License for more details.
//     You should have received a copy of the GNU Affero General Public License
//     along with VideoDuplicateFinder.  If not, see <http://www.gnu.org/licenses/>.
// */
//

using System.Runtime.InteropServices;

namespace VDF.Core.Utils {
	public static class CoreUtils {
		public static bool IsWindows;
		public static string CurrentFolder;
		static CoreUtils() {
			IsWindows = RuntimeInformation.IsOSPlatform(OSPlatform.Windows);
			CurrentFolder = AppContext.BaseDirectory;
		}

		/// <summary>
		/// One-line process memory snapshot for phase logs and the diagnostics export,
		/// so memory reports (#878) show which scan phase balloons and by how much.
		/// </summary>
		public static string DescribeProcessMemory() {
			var gc = GC.GetGCMemoryInfo();
			return $"working set {Environment.WorkingSet / (1024 * 1024)} MB, " +
				$"GC heap {gc.HeapSizeBytes / (1024 * 1024)} MB, " +
				$"GC committed {gc.TotalCommittedBytes / (1024 * 1024)} MB";
		}

		// Where user data lives (VDF_DATA_DIR > portable.txt > Scoop persist > OS default),
		// resolved once per process; see DataFolder. The first access also copies data
		// out of the install folder once, so it must happen before anything opens it.
		static readonly Lazy<DataFolderResolution> _DataFolderLocation = new(ResolveDataFolderLocation);
		static readonly Lazy<DataFolderResolution> _DataFolder = new(ResolveDataFolder);
		public static DataFolderResolution DataFolderInfo => _DataFolder.Value;
		/// <summary>Result of the one-time copy out of the install folder (empty if none ran).</summary>
		public static DataFolderMigrationResult DataFolderMigration { get; private set; } = DataFolderMigrationResult.None;
		static readonly Lazy<bool> _CurrentFolderWritable = new(() => CanWriteToDirectory(CurrentFolder!));
		// Portable mode (keep data next to the executable) is a convenience for desktop/unzip installs.
		// In Docker the working directory is writable by coincidence but is ephemeral, so skip it there.
		static readonly Lazy<bool> _RunningInContainer = new(() =>
			string.Equals(Environment.GetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER"), "true", StringComparison.OrdinalIgnoreCase));

		public static string StateFolder => _DataFolder.Value.StateFolder;
		public static string SettingsFolder => _DataFolder.Value.SettingsFolder;
		public static bool IsCurrentFolderWritable => _CurrentFolderWritable.Value;
		public static bool IsRunningInContainer => _RunningInContainer.Value;

		/// <summary>
		/// The Mac app (*.app) this program runs in, null outside of one. Its own folder is the part an
		/// upgrade replaces, so data is not kept there as everywhere else (#999).
		/// </summary>
		public static string? MacApp { get; } =
			RuntimeInformation.IsOSPlatform(OSPlatform.OSX) ? MacAppOf(AppContext.BaseDirectory) : null;

		/// <summary>
		/// Set when the data in the Mac app could not be copied out of it: this session goes on using it
		/// there. Has no effect once one of the folders below was asked for.
		/// </summary>
		internal static bool KeepDataInMacApp;
		// The GUI's transactional Mac migration makes the library choice before any
		// normal state/settings resolution. Never replay the generic copy afterwards.
		internal static bool MacAppMigrationHandled;
		internal static DataFolderResolution PrepareMacDataFolder() => _DataFolderLocation.Value;
		internal static bool ShouldRunMacAppMigration(DataFolderResolution location, bool macApp) =>
			macApp && location.Source == DataFolderSource.Default;

		internal static bool CanKeepDataInMacApp(bool writable, bool container, bool macApp, bool keepDataInMacApp) =>
			writable && !container && macApp && keepDataInMacApp;

		internal static string? MacAppOf(string programFolder) {
			string folder = Path.TrimEndingDirectorySeparator(programFolder);
			if (Path.GetFileName(folder) != "MacOS" || Path.GetDirectoryName(folder) is not { } contents ||
				Path.GetFileName(contents) != "Contents" || Path.GetDirectoryName(contents) is not { } app)
				return null;
			return app.EndsWith(".app", StringComparison.OrdinalIgnoreCase) ? app : null;
		}

		public static bool CanWriteToDirectory(string path) {
			try {
				if (!Directory.Exists(path))
					return false;
				var testFile = Path.Combine(path, $".vdf_write_test_{Guid.NewGuid():N}");
				using var stream = new FileStream(testFile, FileMode.CreateNew, FileAccess.Write, FileShare.None, 1, FileOptions.DeleteOnClose);
				stream.WriteByte(0);
				return true;
			}
			catch {
				return false;
			}
		}

		public static string ResolveDatabaseFolder(string? customFolder) {
			if (Directory.Exists(customFolder))
				return customFolder!;
			return StateFolder;
		}

		static DataFolderResolution ResolveDataFolderLocation() {
			var env = DataFolderEnvironment.Current();
			var resolution = DataFolder.Resolve(env);
			try {
				Directory.CreateDirectory(resolution.StateFolder);
				Directory.CreateDirectory(resolution.SettingsFolder);
			}
			catch (Exception ex) when (resolution.Source == DataFolderSource.Override) {
				// An unusable VDF_DATA_DIR must not stop the app; fall back and say why.
				var fallback = DataFolder.Resolve(env with { GetEnvironmentVariable = v => v == DataFolder.OverrideVariable ? null : env.GetEnvironmentVariable(v) });
				Directory.CreateDirectory(fallback.StateFolder);
				Directory.CreateDirectory(fallback.SettingsFolder);
				DataFolderMigration = new DataFolderMigrationResult(string.Empty,
					new[] { $"{DataFolder.OverrideVariable}={resolution.StateFolder} is not usable ({ex.Message}); using {fallback.StateFolder}." }, false);
				resolution = fallback;
			}
			return resolution;
		}

		static DataFolderResolution ResolveDataFolder() {
			// The Library folders may have failed to resolve/create; honour the GUI's
			// requested temporary fallback before re-reading the failed lazy value.
			if (MacAppMigrationHandled && KeepDataInMacApp && CanKeepDataInMacApp(IsCurrentFolderWritable, IsRunningInContainer, MacApp != null, KeepDataInMacApp))
				return new DataFolderResolution(CurrentFolder, CurrentFolder, DataFolderSource.MacAppFallback);
			var resolution = _DataFolderLocation.Value;
			if (DataFolder.HasPendingLibraryMigration(resolution.StateFolder))
				throw new IOException(DataFolder.PendingLibraryMigrationError(resolution.StateFolder));
			if (MacAppMigrationHandled && ShouldRunMacAppMigration(resolution, MacApp != null))
				return resolution;
			// A committed Mac copy is only safe after the GUI has finished putting its
			// grouped library into place. CLI/Web must not open a half-migrated database.
			if (DataFolder.HasCommittedMacCopy(resolution.StateFolder))
				throw new IOException("Open the VDF desktop app to finish moving its Mac library before using this data folder.");
			try {
				var migration = DataFolder.MigrateFromInstallFolder(CurrentFolder, resolution, IsWindows);
				if (migration.Messages.Count > 0)
					DataFolderMigration = migration;
			}
			catch (Exception ex) {
				DataFolderMigration = new DataFolderMigrationResult(CurrentFolder, new[] { $"Data folder migration failed: {ex.Message}" }, false);
			}
			if (DataFolder.HasPendingLibraryMigration(resolution.StateFolder))
				throw new IOException(DataFolder.PendingLibraryMigrationError(resolution.StateFolder));
			return resolution;
		}

		public static string GetDefaultStateFolder() {
			string folder = DataFolder.DefaultStateFolder(DataFolderEnvironment.Current());
			Directory.CreateDirectory(folder);
			return folder;
		}

		public static string GetDefaultSettingsFolder() {
			string folder = DataFolder.DefaultSettingsFolder(DataFolderEnvironment.Current());
			Directory.CreateDirectory(folder);
			return folder;
		}

	}
}
