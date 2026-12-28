using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using VDF.Core.FFTools.FFmpegNative;
using VDF.Core.Utils;

namespace VDF.Core.FFTools {
	internal static partial class FfmpegEngine {
		static bool ShouldUseNativeBinding =>
			UseNativeBinding
			&& !IsNativeBindingDisabledForSessionForTests
			&& FFmpegHelper.CanLoadNativeLibraries;

		internal static bool ShouldAttemptNativeBinding => ShouldUseNativeBinding;

		internal static bool IsNativeBindingDisabledForSessionForTests =>
			Volatile.Read(ref NativeDisabledState) != 0;

		internal static void ResetNativeBindingHealthForTests() =>
			ResetNativeBindingHealth();

		static int _nativeConfirmedFailures;
		static volatile bool _nativeHasSucceeded;
		static int _confirmedCorruptFiles;
		static int _hardwareRescues;
		static volatile bool _hardwareHasSucceeded;
		internal static bool NativeDisabledForSession => IsNativeBindingDisabledForSessionForTests;
		internal static bool HardwareDisabledForSession => Volatile.Read(ref _hardwareRescues) >= 5 && !_hardwareHasSucceeded;

		internal static Action<string, FFmpeg.AutoGen.AVHWDeviceType>? beforeNativeOpen;
		static VideoStreamDecoder OpenNativeDecoder(string file, FFmpeg.AutoGen.AVHWDeviceType device) {
			beforeNativeOpen?.Invoke(file, device);
			return new VideoStreamDecoder(file, device);
		}

		internal static bool CountsTowardsSwitchOff(FfmpegErrorCategory category, bool isRetry, bool nativeHasSucceeded) =>
			!nativeHasSucceeded && !isRetry && category is FfmpegErrorCategory.Unknown or FfmpegErrorCategory.LibraryLoad or FfmpegErrorCategory.HardwareAcceleration or FfmpegErrorCategory.CorruptOrTruncated;

		internal static bool IsRetry(FileEntry file, int missingGrayPositions) =>
			file.Flags.Has(EntryFlags.ThumbnailError) || missingGrayPositions == 0;

		static bool TrustsNativeCorruptVerdict(bool isRetry) =>
			isRetry || _nativeHasSucceeded || (Volatile.Read(ref _confirmedCorruptFiles) >= 3 && Volatile.Read(ref _nativeConfirmedFailures) == 0);

		internal static void RecordNativeFailure(string file, Exception e, FfmpegErrorCategory category, bool isRetry) {
			// Only called after the same file decoded successfully in the independent process.
			if (!NativeDisabledForSession && CountsTowardsSwitchOff(category, isRetry, _nativeHasSucceeded)
				&& Interlocked.Increment(ref _nativeConfirmedFailures) == 5)
				DisableNativeBindingForSession(file, e, "Native decoding failed on five files the FFmpeg process decoded");
		}

		internal static void RecordHardwareSuccess() => _hardwareHasSucceeded = true;

		static void RecordNativeHardwareSuccessForCodec(string? codecName, string? familyKey = null) {
			RecordHardwareSuccess();
			RecordHardwareDecodeSuccessForCodec(codecName, familyKey);
		}

		internal static void RecordHardwareRescue() {
			// Global gate only for a device initialization failure, not for codec-specific
			// media problems (those remain in the fork's capability-scoped hardware policy).
			if (!_hardwareHasSucceeded && Interlocked.Increment(ref _hardwareRescues) == 5)
				Logger.Instance.Warn("Hardware decoding failed on 5 files before a GPU frame; decoding in software for this scan.");
		}

		internal static bool ShouldUseHwaccelArgument(bool softwareDecodeOnly) =>
			!softwareDecodeOnly && !HardwareDisabledForSession && HardwareAccelerationMode != FFHardwareAccelerationMode.none;

		static void ResetNativeBindingHealth() {
			Volatile.Write(ref _nativeConfirmedFailures, 0);
			Volatile.Write(ref _confirmedCorruptFiles, 0);
			Volatile.Write(ref _hardwareRescues, 0);
			_nativeHasSucceeded = false;
			_hardwareHasSucceeded = false;
			Volatile.Write(ref NativeDisabledState, 0);
			Volatile.Write(ref VulkanNativeWarningLogged, 0);
		}

		static void RecordNativeSuccess() {
			_nativeHasSucceeded = true;
		}

		static IEnumerable<Exception> EnumerateExceptionChain(
			Exception exception) {
			for (Exception? current = exception;
				current != null;
				current = current.InnerException) {
				yield return current;
			}
		}

		static bool IsNativeBindingAutoGenFailure(Exception e) =>
			EnumerateExceptionChain(e).Any(current =>
				current is NotSupportedException &&
				(current.Message.Contains(
					"Specified method is not supported",
					StringComparison.OrdinalIgnoreCase) ||
					(current.StackTrace?.Contains(
						"FFmpeg.AutoGen.DynamicallyLoadedBindings",
						StringComparison.Ordinal) ?? false)));

		static bool IsNativeBindingInfrastructureFailure(Exception e) =>
			EnumerateExceptionChain(e).Any(current =>
				current is DllNotFoundException or
					EntryPointNotFoundException or
					BadImageFormatException);

		internal static bool IsNativeBindingLoadFailure(Exception e) =>
			IsNativeBindingAutoGenFailure(e) ||
			IsNativeBindingInfrastructureFailure(e);

		static void DisableNativeBindingForSession(
			string file,
			Exception e,
			string prefix) {
			if (Interlocked.Exchange(
				ref NativeDisabledState,
				1) != 0) {
				return;
			}

			Logger.Instance.Info(
				$"{prefix}; using process mode for the rest of this " +
				$"session. Last error on '{file}': " +
				$"{e.GetType().Name}: {e.Message}." +
				$"{BuildNativeFailureDetail(e)} If this persists, " +
				$"disable 'Use native FFmpeg binding' or install " +
				$"matching shared FFmpeg libraries.");
		}

		internal static void RecordNativeFailure(
			string file,
			Exception e) {
			if (IsNativeBindingInfrastructureFailure(e)) {
				DisableNativeBindingForSession(
					file,
					e,
					"Native FFmpeg binding libraries are unavailable " +
					"or ABI-incompatible");
				return;
			}

			if (IsNativeBindingAutoGenFailure(e)) {
				DisableNativeBindingForSession(
					file,
					e,
					"Native FFmpeg binding could not call the loaded " +
					"FFmpeg libraries");
			}

			// Decode, seek, conversion, malformed-file, and other media
			// failures stay local to the current operation. They must never
			// disable native mode for unrelated files.
		}


		/// <summary>
		/// Builds the extra diagnostic suffix for a native failure: FFmpeg log lines
		/// captured on this thread plus a plain-language hint about the likely cause.
		/// </summary>
		static string BuildNativeFailureDetail(Exception e) {
			string diagnostics = FfmpegLogCapture.GetRecent();
			string? hint = FfmpegErrorClassifier.Classify(
				diagnostics.Length > 0 ? $"{diagnostics} {e.Message}" : e.Message);
			string detail = string.Empty;
			if (diagnostics.Length > 0)
				detail += $" FFmpeg log: {diagnostics}.";
			if (hint != null)
				detail += $" Hint: {hint}";
			return detail;
		}
	}
}
