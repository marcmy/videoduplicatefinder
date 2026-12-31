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

using System.Diagnostics;
using System.Globalization;
using System.Text;
using Microsoft.AspNetCore.Http;
using FFmpeg.AutoGen;
using VDF.Core;
using VDF.Core.FFTools;
using VDF.Core.FFTools.FFmpegNative;
using VDF.Core.Utils;
using VDF.Core.ViewModels;
using VDF.IntegrationTests.Fixtures;
using VDF.Web.Services;

namespace VDF.IntegrationTests.Web;

/// <summary>What FFmpeg makes of real files for the compare window.</summary>
[Collection("Ffmpeg")]
public sealed class PlaybackEndpointTests : IDisposable {
	readonly FfmpegFixture _fixture;
	readonly FfmpegStaticStateGuard _guard = new();
	readonly string _folder = Directory.CreateTempSubdirectory("vdf-playback-").FullName;
	readonly ScanService _scan;
	readonly WebSettingsService _webSettings;

	public PlaybackEndpointTests(FfmpegFixture fixture) {
		_fixture = fixture;
		FfmpegEngine.UseNativeBinding = false;
		FfmpegEngine.HardwareAccelerationMode = FFHardwareAccelerationMode.none;
		WebSettingsService.TestOverrideSettingsPath = Path.Combine(_folder, "settings.json");
		_webSettings = new WebSettingsService();
		_scan = new ScanService(_webSettings);
		_scan.Settings.CustomDatabaseFolder = _folder;
	}

	public void Dispose() {
		_scan.Dispose();
		WebSettingsService.TestOverrideSettingsPath = null;
		try { Directory.Delete(_folder, true); } catch { }
		_guard.Dispose();
	}

	static string Run(string tool, params string[] args) {
		var result = Process.RunAndCaptureText(new ProcessStartInfo(tool, args) { RedirectStandardOutput = true, RedirectStandardError = true }, TimeSpan.FromSeconds(60));
		Assert.True(result.ExitStatus.ExitCode == 0, result.StandardError);
		return result.StandardOutput;
	}

	/// <summary>6 seconds with a keyframe every 2, pictures out of order (B-frames) and sound.</summary>
	string Make(string name, params string[] codecs) {
		string path = Path.Combine(_folder, name);
		Run(FfmpegEngine.FFmpegPath, ["-v", "error", "-y", "-f", "lavfi", "-i", "testsrc2=size=320x240:rate=25:duration=6", "-f", "lavfi", "-i", "sine=duration=6",
			.. codecs.Length > 0 ? codecs : ["-c:v", "libx264", "-preset", "veryfast", "-g", "50", "-sc_threshold", "0", "-pix_fmt", "yuv420p", "-c:a", "aac"], path]);
		return path;
	}

	void Seed(string path, string video, string? sound, double seconds = 6) =>
		_scan.Results.Set([new DuplicateItem { Path = path, Format = video, AudioFormat = sound, FrameSize = "320x240", Duration = TimeSpan.FromSeconds(seconds) }], DateTimeOffset.Now);

	async Task<(int Status, string? Type, byte[] Body)> Get(string path, string how, double from, Stream? body = null, CancellationToken aborted = default) {
		var ctx = new DefaultHttpContext { RequestAborted = aborted };
		ctx.Request.QueryString = new QueryString(string.Create(CultureInfo.InvariantCulture, $"?path={Uri.EscapeDataString(path)}&how={how}&from={from}"));
		ctx.Response.Body = body ?? new MemoryStream();
		await PlaybackEndpoints.Stream(ctx, _scan, _webSettings);
		return (ctx.Response.StatusCode, ctx.Response.ContentType, (ctx.Response.Body as MemoryStream)?.ToArray() ?? []);
	}

	/// <summary>The times of the pictures in a stream, as the script puts them on the time bar.</summary>
	double[] Times(byte[] stream) {
		string path = Path.Combine(_folder, "stream.mp4");
		File.WriteAllBytes(path, stream);
		return Run(FFProbeEngine.FFprobePath, "-v", "error", "-select_streams", "v:0", "-show_entries", "packet=pts_time", "-of", "csv=p=0", path)
			.Split(['\r', '\n', ','], StringSplitOptions.RemoveEmptyEntries).Select(t => double.Parse(t, CultureInfo.InvariantCulture) - Playback.TimeShift).Order().ToArray();
	}

	void SkipWithoutFfmpeg() => Skip.If(!_fixture.FfmpegCliAvailable, _fixture.FfmpegNotFoundReason);

	[SkippableTheory]
	[InlineData("a.mkv", "repack", 0, 0)]
	[InlineData("a.mkv", "repack", 3, 2)] // from the full picture before
	[InlineData("a.mkv", "convert", 0, 0)]
	[InlineData("a.mkv", "convert", 3, 3)]
	[InlineData("a.mp4", "repack", 5, 4)]
	public async Task Stream_KeepsTheTimesOfTheFile(string name, string how, double from, double first) {
		SkipWithoutFfmpeg();
		string path = Make(name);
		Seed(path, "h264", "aac");

		var (status, type, body) = await Get(path, how, from);

		Assert.Equal(200, status);
		Assert.Matches("^video/mp4; codecs=\"avc1\\.[0-9A-F]{6},mp4a\\.40\\.2\"$", type);
		// Two pictures off would show in the window: that is what the first ones being out of order did to a whole stream.
		var times = Times(body);
		Assert.Equal(first, times[0], 0.011);
		Assert.Equal(5.96, times[^1], 0.011);
		Assert.Equal((5.96 - first) * 25 + 1, times.Length, 1.1);
	}

	[SkippableTheory]
	[InlineData("repack")]
	[InlineData("convert")]
	public async Task Stream_OfARecording_HasThePictureAskedFor(string how) {
		SkipWithoutFfmpeg();
		// No index: from 5.4 on FFmpeg alone would start behind the last keyframe, with nothing to show.
		string path = Make("a.ts");
		Seed(path, "h264", "aac");

		var times = Times((await Get(path, how, 5.4)).Body);

		Assert.Contains(times, t => Math.Abs(t - 5.4) < 0.03);
	}

	[SkippableFact]
	public void PausedPicture_OfARecording_IsTheOneAtThatPlace() {
		SkipWithoutFfmpeg();
		string video = Make("a.mp4"), recording = Path.Combine(_folder, "a.ts");
		Run(FfmpegEngine.FFmpegPath, "-v", "error", "-y", "-i", video, "-map", "0:v", "-c", "copy", recording);
		byte[] Picture(string path, double at) => ScanEngine.ExtractThumbnailJpeg(path, TimeSpan.FromSeconds(at), exact: true)!;

		foreach (double at in new[] { 0, 0.6, 2.6, 3.4, 5.6 })
			Assert.True(Picture(video, at).AsSpan().SequenceEqual(Picture(recording, at)), $"another picture at {at}");
	}

	static double MediaSeconds(VideoStreamDecoder decoder, AVFrame frame) {
		long pts = frame.best_effort_timestamp != ffmpeg.AV_NOPTS_VALUE ? frame.best_effort_timestamp : frame.pts;
		Assert.NotEqual(ffmpeg.AV_NOPTS_VALUE, pts);
		AVRational tb = decoder.StreamTimeBase;
		return pts * (tb.num / (double)tb.den) - decoder.FormatStartSeconds;
	}

	[SkippableFact]
	public void NativePausedPicture_OfARecording_MatchesProcessAndTargetTimestamp() {
		SkipWithoutFfmpeg();
		Skip.If(!_fixture.NativeBindingAvailable, "FFmpeg native libraries not available");
		string video = Make("native-exact.mp4"), recording = Path.Combine(_folder, "native-exact.ts");
		Run(FfmpegEngine.FFmpegPath, "-v", "error", "-y", "-i", video, "-map", "0:v", "-c", "copy", recording);
		FfmpegEngine.ResetNativeBindingHealthForTests();
		int opens = 0;
		FfmpegEngine.beforeNativeOpen = (_, _) => opens++;
		using var log = new LogCollector();

		// Deliberately include zero, positions before the first two-second GOP ends,
		// and a position beyond the five-second seek lead-in. TS starts after zero.
		foreach (double at in new[] { 0, 0.6, 2.6, 3.4, 5.6 }) {
			TimeSpan position = TimeSpan.FromSeconds(at);
			using (var decoder = new VideoStreamDecoder(recording)) {
				Assert.True(decoder.StreamStartPts > 0);
				Assert.True(decoder.TryDecodeFrame(out var frame, position, out _, FFToolsUtils.SeekLeadIn(recording)),
					$"Native decoder could not reach {at}s");
				// Assert the actual decoded PTS, not just the requested time in the caller.
				Assert.InRange(MediaSeconds(decoder, frame), at - 0.001, at + 0.001);
			}

			FfmpegEngine.UseNativeBinding = true;
			Assert.True(FfmpegEngine.ShouldAttemptNativeBinding);
			byte[]? native = ScanEngine.ExtractThumbnailJpeg(recording, position, exact: true);
			Assert.NotNull(native);
			FfmpegEngine.UseNativeBinding = false;
			byte[]? process = ScanEngine.ExtractThumbnailJpeg(recording, position, exact: true);
			Assert.NotNull(process);

			// Native and process JPEG encoders need not produce identical bytes. Decode
			// both JPEGs back to grayscale and compare pixels rather than the encoding.
			byte[] Gray(byte[] jpeg, string name) {
				string path = Path.Combine(_folder, name);
				File.WriteAllBytes(path, jpeg);
				byte[]? gray = FfmpegEngine.GetThumbnail(new FfmpegSettings {
					File = path, Position = TimeSpan.Zero, GrayScale = 1, SoftwareDecodeOnly = true,
				}, false);
				Assert.NotNull(gray);
				return gray;
			}
			float diff = GrayBytesUtils.PercentageDifference(Gray(native, "native.jpg"), Gray(process, "process.jpg"));
			Assert.True(diff < 0.05f, $"Native and process pictures differ by {diff:P2} at {at}s");
		}
		Assert.Equal(5, opens); // Each exact thumbnail actually attempted native extraction.
		Assert.False(log.Any("Failed using native FFmpeg binding"), "Native extraction silently fell back to the process");
	}

	[SkippableFact]
	public void NativeExactLeadIn_ClampedZero_RequiresFreshDecoder() {
		SkipWithoutFfmpeg();
		Skip.If(!_fixture.NativeBindingAvailable, "FFmpeg native libraries not available");
		string video = Make("native-reuse.mp4"), recording = Path.Combine(_folder, "native-reuse.ts");
		Run(FfmpegEngine.FFmpegPath, "-v", "error", "-y", "-i", video, "-map", "0:v", "-c", "copy", recording);
		TimeSpan leadIn = FFToolsUtils.SeekLeadIn(recording);
		TimeSpan later = TimeSpan.FromSeconds(3.4), earlier = TimeSpan.FromSeconds(0.6);
		Assert.True(leadIn > later);

		using (var decoder = new VideoStreamDecoder(recording)) {
			Assert.True(decoder.TryDecodeFrame(out var frame, later, out _, leadIn));
			Assert.InRange(MediaSeconds(decoder, frame), 3.399, 3.401);
			// A lead-in clamped to the beginning cannot simply continue consuming
			// this decoder's input: that would silently return a later frame.
			Assert.False(decoder.TryDecodeFrame(out _, earlier, out _, leadIn));
		}
		using (var decoder = new VideoStreamDecoder(recording)) {
			Assert.True(decoder.TryDecodeFrame(out var frame, earlier, out _, leadIn));
			Assert.InRange(MediaSeconds(decoder, frame), 0.599, 0.601);
		}
	}

	[SkippableFact]
	public void NativeSingleAndBatchTargets_AreRelativeToContainerStart_NotVideoStart() {
		SkipWithoutFfmpeg();
		Skip.If(!_fixture.NativeBindingAvailable, "FFmpeg native libraries not available");
		// Matroska retains the timestamp offset on newer FFmpeg versions too; the
		// MOV muxer may normalize it to zero. Keep the fixture assertions unchanged.
		string video = Make("offset.mkv", "-vf", "setpts=PTS+0.4/TB", "-c:v", "libx264",
			"-preset", "veryfast", "-g", "50", "-sc_threshold", "0", "-pix_fmt", "yuv420p", "-c:a", "aac",
			"-output_ts_offset", "5");
		var positions = new[] { TimeSpan.FromSeconds(0.8), TimeSpan.FromSeconds(2.8), TimeSpan.FromSeconds(4.8) };
		using (var decoder = new VideoStreamDecoder(video)) {
			Assert.True(decoder.FormatStartSeconds > 4);
			AVRational tb = decoder.StreamTimeBase;
			Assert.True(decoder.StreamStartPts * (tb.num / (double)tb.den) - decoder.FormatStartSeconds > 0.2,
				"The fixture must have a video stream beginning after the container's audio stream");
			Assert.True(decoder.TryDecodeFrame(out var frame, TimeSpan.Zero));
			Assert.InRange(MediaSeconds(decoder, frame), 0.3, 0.6); // first video frame, not an invalid seek to zero
			foreach (TimeSpan position in positions) {
				Assert.True(decoder.TryDecodeFrame(out frame, position));
				Assert.InRange(MediaSeconds(decoder, frame), position.TotalSeconds - 0.001, position.TotalSeconds + 0.041);
			}
		}
		using (var decoder = new VideoStreamDecoder(video)) {
			int count = 0;
			Assert.True(decoder.TryDecodeFrames(positions, (position, frame, _) => {
				Assert.Equal(positions[count++], position);
				Assert.InRange(MediaSeconds(decoder, frame), position.TotalSeconds - 0.001, position.TotalSeconds + 0.041);
			}, out _));
			Assert.Equal(positions.Length, count);
		}
	}

	[SkippableFact]
	public async Task Stream_TellsAProfileTheBrowserMayNotKnow() {
		SkipWithoutFfmpeg();
		Skip.If(!_fixture.HasLibx265, "no libx265");
		string path = Make("a.mkv", "-c:v", "libx265", "-preset", "ultrafast", "-x265-params", "log-level=none", "-pix_fmt", "yuv420p10le", "-an");
		Seed(path, "hevc", null);

		Assert.Matches("^video/mp4; codecs=\"hvc1\\.2\\.4\\.[LH][0-9]+(\\.[0-9A-F]+)*\"$", (await Get(path, "repack", 0)).Type);
		Assert.StartsWith("video/mp4; codecs=\"avc1.", (await Get(path, "convert", 0)).Type);
	}

	[SkippableFact]
	public async Task Stream_OfOddSizes_IsConverted() {
		SkipWithoutFfmpeg();
		// H.264 wants even numbers, and phones film upright.
		string path = Make("a.avi", "-vf", "scale=1081:1921", "-frames:v", "3", "-c:v", "mjpeg", "-pix_fmt", "yuvj444p", "-an");
		Seed(path, "mjpeg", null);

		var (status, _, body) = await Get(path, "convert", 0);
		Assert.Equal(200, status);
		Times(body);
		string size = Run(FFProbeEngine.FFprobePath, "-v", "error", "-show_entries", "stream=width,height", "-of", "csv=p=0", Path.Combine(_folder, "stream.mp4")).Trim();
		Assert.Matches("^720,12(78|80)$", size);
	}

	[SkippableFact]
	public async Task Stream_OfAFileWithoutAnyVideo_IsAnError() {
		SkipWithoutFfmpeg();
		string path = Path.Combine(_folder, "junk.mkv");
		File.WriteAllBytes(path, Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("this is not a video ", 5000))));
		Seed(path, "h264", "aac");

		Assert.Equal(500, (await Get(path, "repack", 0)).Status);
		Assert.Equal(500, (await Get(path, "convert", 0)).Status);
	}

	/// <summary>A browser that reads a little and then goes away.</summary>
	sealed class LeavingReader(CancellationTokenSource gone) : MemoryStream {
		public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) {
			gone.CancelAfter(300);
			return new(Task.Delay(Timeout.Infinite, cancellationToken));
		}
	}

	[SkippableFact]
	public async Task ClosingTheWindow_EndsFfmpeg() {
		SkipWithoutFfmpeg();
		string path = Make("a.mkv", "-vf", "scale=1920:1080", "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-c:a", "aac");
		Seed(path, "h264", "aac");
		using var gone = new CancellationTokenSource();

		await Get(path, "convert", 0, new LeavingReader(gone), gone.Token).WaitAsync(TimeSpan.FromSeconds(20));

		// Windows does not let go of a file a process still reads. Elsewhere the call having returned has to do.
		File.Move(path, path + ".moved");
	}
}

/// <summary>The parts of the player that need no browser, run with Node.js: GitHub's computers have it.</summary>
public sealed class PlayerScriptTests {
	[SkippableFact]
	public void Timeline() {
		string? root = AppContext.BaseDirectory;
		while (root != null && !File.Exists(Path.Combine(root, "VideoDuplicateFinder.sln"))) root = Path.GetDirectoryName(root);
		Skip.If(root == null, "The sources are not here");
		(ProcessExitStatus ExitStatus, string StandardOutput, string StandardError) result;
		try {
			var run = Process.RunAndCaptureText(new ProcessStartInfo("node", ["--test", Path.Combine(root!, "VDF.IntegrationTests", "Web", "player.test.js")]) { RedirectStandardOutput = true, RedirectStandardError = true }, TimeSpan.FromSeconds(60));
			result = (run.ExitStatus, run.StandardOutput, run.StandardError);
		}
		catch (System.ComponentModel.Win32Exception) {
			throw new SkipException("Node.js is not installed");
		}
		Assert.True(result.ExitStatus.ExitCode == 0, result.StandardOutput + result.StandardError);
	}
}
