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

using FFmpeg.AutoGen;
using VDF.Core;
using VDF.Core.FFTools.FFmpegNative;
using VDF.Core.Utils;
using VDF.Core.FFTools;
using VDF.IntegrationTests.Fixtures;

namespace VDF.IntegrationTests.FFTools;

/// <summary>
/// A file the hardware decoder rejects is decoded natively in software instead of going to
/// the FFmpeg process, which would use the same hardware decoder and fail the same way.
/// </summary>
[Collection("Ffmpeg")]
public class HardwareDecodeFallbackTests {
	readonly FfmpegFixture _fixture;

	// A decoder that cannot exist on the machine running the tests.
	static FFHardwareAccelerationMode ImpossibleHardware =>
		OperatingSystem.IsMacOS() ? FFHardwareAccelerationMode.cuda : FFHardwareAccelerationMode.videotoolbox;

	public HardwareDecodeFallbackTests(FfmpegFixture fixture) => _fixture = fixture;

	[SkippableFact]
	public void HardwareDecoderFailure_IsDecodedNativelyInSoftware() {
		Skip.If(!_fixture.FfmpegCliAvailable, _fixture.FfmpegNotFoundReason);
		Skip.If(!_fixture.NativeBindingAvailable, "FFmpeg native libraries not available");
		Skip.If(_fixture.H264_8bit == null, "H264 test video not generated");

		using var guard = new FfmpegStaticStateGuard();
		FfmpegEngine.UseNativeBinding = true;
		FfmpegEngine.HardwareAccelerationMode = ImpossibleHardware;
		FfmpegEngine.CustomFFArguments = string.Empty;

		var entry = new FileEntry(_fixture.H264_8bit!);
		entry.mediaInfo = FFProbeEngine.GetMediaInfo(_fixture.H264_8bit!, extendedLogging: false);
		var positions = new List<float> { 0.3f, 0.7f };

		using var log = new LogCollector();
		var progress = new List<int>();
		Assert.True(FfmpegEngine.GetGrayBytesFromVideo(entry, positions, 0, extendedLogging: false, onSampleComplete: progress.Add));
		Assert.Equal(positions.Count, entry.grayBytes.Count);
		Assert.Equal(new[] { 1, 2 }, progress); // the software retry does not restart the file's progress
		Assert.True(log.Any("decoded it in software instead"));
		Assert.False(log.Any("Failed using native FFmpeg binding")); // the software attempt worked: no failure recorded
		Assert.False(FfmpegEngine.NativeDisabledForSession);
	}

	/// <summary>'auto' works with the native binding, with a GPU or without, and finds the same picture.</summary>
	[SkippableTheory]
	[InlineData(nameof(FfmpegFixture.H264_8bit), false)]
	[InlineData(nameof(FfmpegFixture.HEVC_10bit), false)]
	[InlineData(nameof(FfmpegFixture.Mpeg4Avi_NoKeyframePts), false)]
	[InlineData(nameof(FfmpegFixture.H264_8bit), true)]
	[InlineData(nameof(FfmpegFixture.HEVC_10bit), true)]
	public void Auto_DecodesNativelyAndFindsTheSamePicture(string video, bool gpuScale) {
		Skip.If(!_fixture.FfmpegCliAvailable, _fixture.FfmpegNotFoundReason);
		Skip.If(!_fixture.NativeBindingAvailable, "FFmpeg native libraries not available");
		string? file = (string?)typeof(FfmpegFixture).GetProperty(video)!.GetValue(_fixture);
		Skip.If(file == null, "test video not generated");

		using var guard = new FfmpegStaticStateGuard();
		Environment.SetEnvironmentVariable("VDF_FORCE_NATIVE_GRAYBYTE_CPU", null);
		Environment.SetEnvironmentVariable("VDF_DISABLE_NATIVE_GRAYBYTE_GPU_SCALE", gpuScale ? null : "1");
		FfmpegEngine.ResetNativeBindingHealthForTests();
		FfmpegEngine.CustomFFArguments = string.Empty;
		using var log = new LogCollector();
		byte[][] Sample(FFHardwareAccelerationMode mode) {
			FfmpegEngine.UseNativeBinding = true;
			FfmpegEngine.HardwareAccelerationMode = mode;
			var entry = new FileEntry(file!) { mediaInfo = FFProbeEngine.GetMediaInfo(file!, extendedLogging: false) };
			Assert.True(FfmpegEngine.GetGrayBytesFromVideo(entry, new List<float> { 0.3f, 0.7f }, 0, extendedLogging: false));
			return entry.grayBytes.OrderBy(g => g.Key).Select(g => g.Value!).ToArray();
		}

		byte[][] software = Sample(FFHardwareAccelerationMode.none);
		byte[][] auto = Sample(FFHardwareAccelerationMode.auto);
		Assert.Equal(software.Length, auto.Length);
		for (int i = 0; i < software.Length; i++) {
			Assert.Equal(software[i].Length, auto[i].Length);
			int max = software[i].Zip(auto[i], (a, b) => Math.Abs(a - b)).Max();
			double mae = software[i].Zip(auto[i], (a, b) => Math.Abs(a - b)).Average();
			float diff = GrayBytesUtils.PercentageDifference(software[i], auto[i]);
			// The fork's optional D3D11 video-processor scaler uses the established
			// GrayBytesParityTests thresholds; decode-only retains upstream's stricter bound.
			if (gpuScale)
				Assert.True(mae < 8 && diff < 0.10f, $"other picture at sample {i}: MAE={mae}, diff={diff:P2}");
			else
				Assert.True(max <= 2, $"other picture at sample {i}: max={max}, MAE={mae}, diff={diff:P2}");
		}

		// Compare actual decoded timestamps independently from pixel conversion/scaling.
		FfmpegEngine.HardwareAccelerationMode = FFHardwareAccelerationMode.auto;
		var configured = FfmpegEngine.GetConfiguredHardwareDeviceType();
		using var cpuDecoder = new VideoStreamDecoder(file!);
		using var autoDecoder = new VideoStreamDecoder(file!, configured);
		foreach (double seconds in new[] { 0.3, 0.7 }) {
			Assert.True(cpuDecoder.TryDecodeFrame(out var cpuFrame, TimeSpan.FromSeconds(seconds)));
			Assert.True(autoDecoder.TryDecodeFrame(out var autoFrame, TimeSpan.FromSeconds(seconds)));
			Assert.Equal(cpuFrame.best_effort_timestamp, autoFrame.best_effort_timestamp);
		}
		if (autoDecoder.DecodedOnGpu)
			Assert.NotEqual(AVHWDeviceType.AV_HWDEVICE_TYPE_NONE, configured);
		Assert.False(log.Any("Failed using native FFmpeg binding"));
		Assert.False(FfmpegEngine.NativeDisabledForSession);
	}

	[SkippableFact]
	public void LinuxMissingVaapiLibraries_AutoAndExplicitVaapiStayInNativeSoftware() {
		Skip.If(!OperatingSystem.IsLinux(), "Linux optional VAAPI library fixture");
		Skip.If(!_fixture.NativeBindingAvailable || _fixture.H264_8bit == null, "native H264 fixture unavailable");
		Skip.If(SharedHardwareDevice.LinuxVaapiLibrariesAvailable, "VAAPI system libraries installed");
		using var guard = new FfmpegStaticStateGuard();
		FfmpegEngine.UseNativeBinding = true;
		FfmpegEngine.CustomFFArguments = string.Empty;
		FfmpegEngine.HardwareAccelerationMode = FFHardwareAccelerationMode.auto;
		Assert.Equal(AVHWDeviceType.AV_HWDEVICE_TYPE_NONE, FfmpegEngine.GetConfiguredHardwareDeviceType());

		using var log = new LogCollector();
		var entry = new FileEntry(_fixture.H264_8bit!) {
			mediaInfo = FFProbeEngine.GetMediaInfo(_fixture.H264_8bit!, false)
		};
		FfmpegEngine.HardwareAccelerationMode = FFHardwareAccelerationMode.vaapi;
		Assert.True(FfmpegEngine.GetGrayBytesFromVideo(entry, [0.25f, 0.75f], 0, extendedLogging: true));
		Assert.Equal(2, entry.grayBytes.Count);
		Assert.True(log.Any("decoded it in software instead"));
		Assert.False(log.Any("Failed using native FFmpeg binding"));
		Assert.False(FfmpegEngine.NativeDisabledForSession);
	}

	// A separate hardware-only assertion; CPU-only CI may skip this, but a
	// supported GPU must actually receive hardware frames when auto is chosen.
	[SkippableFact]
	public void Auto_UsesWorkingHardwareDeviceAndSharedScaler() {
		Skip.If(!_fixture.NativeBindingAvailable || _fixture.H264_8bit == null, "native H264 fixture unavailable");
		using var guard = new FfmpegStaticStateGuard();
		FfmpegEngine.UseNativeBinding = true;
		FfmpegEngine.HardwareAccelerationMode = FFHardwareAccelerationMode.auto;
		var picked = FfmpegEngine.GetConfiguredHardwareDeviceType();
		Skip.If(picked == AVHWDeviceType.AV_HWDEVICE_TYPE_NONE, "no supported native auto hardware device");
		using (var decoder = new VideoStreamDecoder(_fixture.H264_8bit!, picked)) {
			Assert.True(decoder.TryDecodeFrame(out _, TimeSpan.FromSeconds(0.5)));
			Skip.If(!decoder.DecodedOnGpu, "device does not decode the H264 profile");
			Assert.True(decoder.DecodedOnGpu);
		}
		Environment.SetEnvironmentVariable("VDF_FORCE_NATIVE_GRAYBYTE_CPU", null);
		Environment.SetEnvironmentVariable("VDF_DISABLE_NATIVE_GRAYBYTE_GPU_SCALE", null);
		var devices = new List<AVHWDeviceType>();
		FfmpegEngine.beforeNativeOpen = (_, type) => devices.Add(type);
		using var log = new LogCollector();
		var entry = new FileEntry(_fixture.H264_8bit!) {
			mediaInfo = FFProbeEngine.GetMediaInfo(_fixture.H264_8bit!, false)
		};
		Assert.True(FfmpegEngine.GetGrayBytesFromVideo(entry, [0.25f, 0.75f], 0, extendedLogging: true));
		Assert.Contains(picked, devices);
		Assert.DoesNotContain(AVHWDeviceType.AV_HWDEVICE_TYPE_NONE, devices);
		Assert.False(log.Any("Failed using native FFmpeg binding"));
		if (picked == AVHWDeviceType.AV_HWDEVICE_TYPE_D3D11VA) {
			// The real GPU scaling path reports two tiny downloads, not two full frame transfers.
			Assert.True(log.Any("tinyDownloads=2/2"), "D3D11 hardware scaler was not exercised");
		}
	}

	[SkippableFact]
	public void HardwareDecoderThatNeverWorks_IsSkippedAfterFiveRescues() {
		Skip.If(!_fixture.FfmpegCliAvailable, _fixture.FfmpegNotFoundReason);
		Skip.If(!_fixture.NativeBindingAvailable, "FFmpeg native libraries not available");
		Skip.If(_fixture.H264_8bit == null, "H264 test video not generated");

		using var guard = new FfmpegStaticStateGuard();
		FfmpegEngine.UseNativeBinding = true;
		FfmpegEngine.HardwareAccelerationMode = ImpossibleHardware;
		FfmpegEngine.CustomFFArguments = string.Empty;

		using var log = new LogCollector();
		for (int i = 0; i < 6; i++) {
			var entry = new FileEntry(_fixture.H264_8bit!);
			entry.mediaInfo = FFProbeEngine.GetMediaInfo(_fixture.H264_8bit!, extendedLogging: false);
			Assert.True(FfmpegEngine.GetGrayBytesFromVideo(entry, new List<float> { 0.3f, 0.7f }, 0, extendedLogging: false));
		}

		Assert.True(FfmpegEngine.HardwareDisabledForSession);
		Assert.Equal(5, log.Count("decoded it in software instead")); // the 6th file never tried hardware
		Assert.Equal(1, log.Count("Hardware decoding failed on 5 files"));
		Assert.False(FfmpegEngine.NativeDisabledForSession);
	}

	[SkippableFact]
	public void ThumbnailHardwareDecoderFailure_IsDecodedInSoftware() {
		Skip.If(!_fixture.FfmpegCliAvailable, _fixture.FfmpegNotFoundReason);
		Skip.If(!_fixture.NativeBindingAvailable, "FFmpeg native libraries not available");
		Skip.If(_fixture.H264_8bit == null, "H264 test video not generated");

		using var guard = new FfmpegStaticStateGuard();
		FfmpegEngine.UseNativeBinding = true;
		FfmpegEngine.HardwareAccelerationMode = ImpossibleHardware;
		FfmpegEngine.CustomFFArguments = string.Empty;

		using var log = new LogCollector();
		byte[]? jpeg = FfmpegEngine.ExtractThumbnailJpeg(_fixture.H264_8bit!, TimeSpan.FromSeconds(1), maxWidth: 100);
		Assert.NotNull(jpeg);
		Assert.NotEmpty(jpeg);
		Assert.True(log.Any("decoded it in software instead"));
		Assert.False(log.Any("Failed using native FFmpeg binding")); // the software attempt worked: no failure recorded
	}
}
