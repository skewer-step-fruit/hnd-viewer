import 'dart:async';
import 'dart:io';
import 'dart:math' as math;
import 'dart:typed_data';

import 'package:flutter/material.dart';
import 'package:gal/gal.dart';
import 'package:hnd_viewer/protocol.dart';
import 'package:hnd_viewer/recording.dart';
import 'package:hnd_viewer/src/sensor_chart.dart';

/// Live viewer: connects to the camera and shows the stream plus gyro roll.
class ViewerPage extends StatefulWidget {
  const ViewerPage({super.key});

  @override
  State<ViewerPage> createState() => _ViewerPageState();
}

class _ViewerPageState extends State<ViewerPage> with WidgetsBindingObserver {
  CameraClient? _client;
  StreamSubscription<Uint8List>? _frameSub;
  StreamSubscription<GyroSample>? _gyroSub;

  Uint8List? _frame;
  final RollFilter _roll = RollFilter();
  final List<DateTime> _frameTimes = [];

  RecordingSession? _session;
  final Stopwatch _recordClock = Stopwatch();
  bool _recording = false;

  bool _connected = false;
  bool _connecting = false;
  bool _suspended = false;
  bool _mobileControls = false;
  Timer? _watchdog;
  DateTime? _lastFrameAt;
  DateTime? _connectedAt;
  DateTime? _lastRetryAt;
  String _status = 'Disconnected';

  double _extraRotation = 90;
  bool _autoRotate = true;
  bool _mirror = false;
  bool _mirrorVertical = false;
  double _brightness = 100;
  double _smoothing = 85;
  double _fps = 0;

  bool _showSensorData = false;
  GyroSample? _lastGyro;

  /// Rolling buffer feeding the live strip chart (newest sample appended).
  static const int _sensorBufferMax = 300;
  final List<SensorPoint> _sensorBuffer = [];

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);
  }

  @override
  void dispose() {
    WidgetsBinding.instance.removeObserver(this);
    _watchdog?.cancel();
    // If a connection is still being opened, _connect cleans it up when
    // start() completes. Do not race socket binding with teardown.
    if (!_connecting) unawaited(_teardown(_client));
    super.dispose();
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (state == AppLifecycleState.paused) {
      _suspended = true;
      _watchdog?.cancel();
      if (mounted && _connected) {
        setState(() {
          _frame = null;
          _fps = 0;
          _status = 'Paused';
        });
      }
    } else if (state == AppLifecycleState.resumed && _suspended) {
      _suspended = false;
      if (_connected && mounted) {
        _lastFrameAt = null;
        _connectedAt = DateTime.now();
        _lastRetryAt = null;
        _frameTimes.clear();
        setState(() {
          _frame = null;
          _fps = 0;
          _status = 'Waiting for video…';
        });
        _retryStream();
        _startWatchdog();
      }
    }
  }

  Future<void> _connect() async {
    if (_connecting || _connected || _suspended) return;
    // Direct unicast is sufficient according to docs/PROTOCOL.md. Preserve
    // desktop discovery; iOS sideloads may lack multicast authorization.
    final client = CameraClient(useBroadcastDiscovery: !Platform.isIOS);
    _client = client;
    _lastFrameAt = null;
    _lastRetryAt = null;
    _frameTimes.clear();
    _frameSub = client.frames.listen(_onFrame);
    _gyroSub = client.gyro.listen(_onGyro);
    setState(() {
      _connecting = true;
      _frame = null;
      _fps = 0;
      _status = 'Connecting…';
    });
    try {
      await client.start();
      if (!mounted) {
        await _teardown(client);
        return;
      }
      _connectedAt = DateTime.now();
      setState(() {
        _connecting = false;
        _connected = true;
        _status = _frame == null ? 'Waiting for video…' : 'Streaming';
      });
      _startWatchdog();
    } catch (e) {
      await _teardown(client);
      _client = null;
      if (!mounted) return;
      setState(() {
        _connecting = false;
        _connected = false;
        _frame = null;
        _status = 'Connect failed: $e';
      });
    }
  }

  void _startWatchdog() {
    _watchdog?.cancel();
    if (_suspended) return;
    _watchdog = Timer.periodic(const Duration(milliseconds: 500), (_) {
      if (!mounted || !_connected || _suspended) return;
      final last = _lastFrameAt ?? _connectedAt;
      if (last == null || DateTime.now().difference(last) <
          const Duration(seconds: 2)) return;
      // A stale image must not look like a live camera view.
      if (_frame != null || _status != 'Signal lost — retrying…') {
        setState(() {
          _frame = null;
          _fps = 0;
          _frameTimes.clear();
          _status = 'Signal lost — retrying…';
        });
      }
      final retry = _lastRetryAt;
      if (retry == null || DateTime.now().difference(retry) >=
          const Duration(seconds: 3)) {
        _retryStream();
      }
    });
  }

  void _retryStream() {
    _lastRetryAt = DateTime.now();
    try {
      _client?.requestStream(includeWake: !Platform.isIOS);
    } on SocketException {
      // Stay visibly disconnected until fresh packets arrive or the user
      // disconnects. No claim of a live stream before the next frame.
    }
  }

  void _onFrame(Uint8List bytes) {
    if (!mounted || _suspended) return;
    final now = DateTime.now();
    _lastFrameAt = now;
    _frameTimes.add(now);
    _frameTimes
        .removeWhere((t) => now.difference(t) > const Duration(seconds: 5));
    // Record the raw JPEG bytes as-is; rotation/flip/brightness are view
    // transforms applied only when rendering.
    if (_recording) {
      _session?.addFrame(bytes, _recordClock.elapsed);
    }
    setState(() {
      _frame = bytes;
      _status = 'Streaming';
      _fps = _frameTimes.length / 5.0;
    });
  }

  void _onGyro(GyroSample s) {
    if (!mounted || _suspended) return;
    final double? rawRoll = rollFromAxes(s.x, s.y, s.z);
    _roll.update(rawRoll);
    _lastGyro = s;
    _sensorBuffer.add(SensorPoint(x: s.x, y: s.y, z: s.z, roll: rawRoll ?? 0));
    if (_sensorBuffer.length > _sensorBufferMax) {
      _sensorBuffer.removeRange(0, _sensorBuffer.length - _sensorBufferMax);
    }
    if (_recording) {
      _session?.addGyro(s, _recordClock.elapsed);
    }
    setState(() {});
  }

  Future<void> _disconnect() async {
    if (_connecting) return;
    _watchdog?.cancel();
    if (mounted) {
      setState(() {
        _connecting = true;
        _connected = false;
        _frame = null;
        _status = 'Disconnecting…';
        _fps = 0;
      });
    }
    try {
      await _teardown(_client);
    } finally {
      _client = null;
      if (mounted) {
        setState(() {
          _connecting = false;
          _status = 'Disconnected';
        });
      }
    }
  }

  Future<void> _teardown(CameraClient? client) async {
    if (client == null) return;
    await _frameSub?.cancel();
    await _gyroSub?.cancel();
    _frameSub = null;
    _gyroSub = null;
    await client.stop();
  }

  void _updateSmoothing(double v) {
    _smoothing = v;
    // Reference mapping: alpha = 1 - (smoothing/100) * 0.95.
    _roll.alpha = 1 - (v / 100) * 0.95;
  }

  Future<void> _saveSnapshot() async {
    final frame = _frame;
    if (frame == null) return;
    final String baseName = 'hnd_${DateTime.now().millisecondsSinceEpoch}';
    try {
      final String message;
      if (Platform.isAndroid || Platform.isIOS) {
        // Mobile: save to the system gallery via `gal`.
        await Gal.putImageBytes(frame, name: baseName);
        message = 'Snapshot saved to gallery';
      } else {
        // Desktop: write a plain file to ~/Downloads — no photo-library
        // permission prompt, and it can be run again freely.
        final Directory dir = await _downloadsDirectory();
        final File file =
            File('${dir.path}${Platform.pathSeparator}$baseName.jpg');
        await file.writeAsBytes(frame, flush: true);
        message = 'Snapshot saved: ${file.path}';
      }
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text(message)));
      }
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('Snapshot failed: $e')));
      }
    }
  }

  /// The user's Downloads directory (created if missing), used for desktop
  /// snapshots. Falls back to the system temp dir if no home is set.
  Future<Directory> _downloadsDirectory() async {
    final String? home = Platform.isWindows
        ? Platform.environment['USERPROFILE']
        : Platform.environment['HOME'];
    final Directory dir = home == null
        ? Directory.systemTemp
        : Directory('$home${Platform.pathSeparator}Downloads');
    if (!await dir.exists()) {
      await dir.create(recursive: true);
    }
    return dir;
  }

  Future<void> _toggleRecording() async {
    // Desktop uses an external ffmpeg executable. Native iOS recording is
    // deliberately disabled in this milestone rather than failing at export.
    if (Platform.isIOS) return;
    if (!_recording) {
      // Start a fresh session; frames arriving right after this are captured
      // with the stopwatch clock relative to the recording start.
      final session = RecordingSession();
      _recordClock..reset()..start();
      session.start(Duration.zero);
      setState(() {
        _session = session;
        _recording = true;
      });
      return;
    }

    // Stop: freeze the session, then encode the buffered frames to MP4.
    final session = _session;
    setState(() => _recording = false);
    _recordClock.stop();
    if (session == null) return;
    session.stop();
    try {
      final String name =
          'hnd_recording_${DateTime.now().millisecondsSinceEpoch}.mp4';
      // Encode to a temp file first (ffmpeg writes there reliably), then copy
      // into Downloads via Dart so the sandbox resolves the destination the
      // same way it does for snapshots.
      final String tmpPath =
          '${Directory.systemTemp.path}${Platform.pathSeparator}$name';
      final FfmpegMp4Writer writer = FfmpegMp4Writer(outputPath: tmpPath);
      await writer.start();
      for (final RecordedFrame f in session.frames) {
        await writer.writeFrame(f.jpeg, f.elapsed);
      }
      await writer.finish();
      final Directory dir = await _downloadsDirectory();
      final String destPath = '${dir.path}${Platform.pathSeparator}$name';
      await File(tmpPath).copy(destPath);
      try {
        await File(tmpPath).delete();
      } catch (_) {
        // Best-effort temp cleanup; the recording is already saved.
      }
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('Recording saved: $destPath')));
      }
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(context)
            .showSnackBar(SnackBar(content: Text('Recording failed: $e')));
      }
    }
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      body: SafeArea(
        child: LayoutBuilder(builder: (context, constraints) {
          if (Platform.isIOS || Platform.isAndroid || constraints.maxWidth < 650) {
            return _buildMobileLayout(constraints);
          }
          return Row(
            children: [
              Expanded(child: _buildStage()),
              SizedBox(width: 300, child: _buildPanel()),
            ],
          );
        }),
      ),
    );
  }

  Widget _buildMobileLayout(BoxConstraints constraints) {
    final landscape = constraints.maxWidth > constraints.maxHeight;
    final controls = _mobileControls
        ? _buildPanel(includeActions: false)
        : null;
    return Column(
      children: [
        Padding(
          padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 4),
          child: Row(
            children: [
              Expanded(child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text('HND Viewer', style: Theme.of(context).textTheme.titleMedium),
                  Text(_status, maxLines: 2, overflow: TextOverflow.ellipsis,
                    style: TextStyle(fontSize: 12, color: _frame != null
                      ? Colors.lightGreen : Colors.orangeAccent)),
                ],
              )),
              if (_frame != null)
                Padding(padding: const EdgeInsets.only(right: 8),
                  child: Text('${_fps.toStringAsFixed(1)} FPS',
                    style: const TextStyle(fontSize: 12))),
              FilledButton(
                onPressed: _connecting ? null : (_connected ? _disconnect : _connect),
                child: _buttonLabel(_connected ? 'Disconnect' : 'Connect'),
              ),
            ],
          ),
        ),
        Expanded(
          child: landscape && controls != null
              ? Row(children: [Expanded(child: _buildStage()),
                  SizedBox(width: 260, child: controls)])
              : Column(children: [Expanded(child: _buildStage()),
                  if (controls != null)
                    SizedBox(height: math.min(260.0, constraints.maxHeight * 0.35),
                      child: controls)]),
        ),
        Padding(
          padding: const EdgeInsets.all(8),
          child: Row(
            mainAxisAlignment: MainAxisAlignment.spaceEvenly,
            children: [
              Expanded(child: TextButton.icon(
                onPressed: _frame != null ? _saveSnapshot : null,
                icon: const Icon(Icons.camera_alt_outlined), label: const Text('Photo'))),
              if (!Platform.isIOS)
                Expanded(child: TextButton.icon(
                  onPressed: _frame != null || _recording ? _toggleRecording : null,
                  icon: Icon(_recording ? Icons.stop_circle_outlined : Icons.fiber_manual_record),
                  label: Text(_recording ? 'Stop' : 'Record'))),
              Expanded(child: TextButton.icon(
                onPressed: () => setState(() => _mobileControls = !_mobileControls),
                icon: Icon(_mobileControls ? Icons.expand_more : Icons.tune),
                label: Text(_mobileControls ? 'Hide' : 'Controls'))),
            ],
          ),
        ),
      ],
    );
  }

  Widget _buildStage() {
    // With auto-rotate off the stream keeps its manual (_extraRotation)
    // orientation and ignores the gyro roll entirely.
    final double roll =
        _autoRotate && _roll.valid ? (_roll.angle ?? 0) : 0;
    final double angleRad = (_extraRotation + roll) * math.pi / 180;
    final b = _brightness / 100;
    final brightness = <double>[
      b, 0, 0, 0, 0, //
      0, b, 0, 0, 0, //
      0, 0, b, 0, 0, //
      0, 0, 0, 1, 0,
    ];

    return LayoutBuilder(
      builder: (context, constraints) {
        // Only rotate/flip/brighten the actual video frame. The "No video"
        // placeholder must stay upright, so it is rendered outside the
        // Transform.rotate (the camera image is mounted 90° rotated, hence
        // the default _extraRotation).
        final Widget stage = _frame == null
            ? Center(child: Padding(
                padding: const EdgeInsets.all(16),
                child: Text(_connected
                    ? 'No live video\nKeep the camera close to your phone.'
                    : 'No video — connect to the camera',
                  textAlign: TextAlign.center),
              ))
            : LayoutBuilder(
                builder: (context, videoConstraints) {
                  final double size = math.min(
                      videoConstraints.maxWidth, videoConstraints.maxHeight);
                  return Center(
                    child: Transform.rotate(
                      angle: angleRad,
                      child: Transform.flip(
                        flipX: _mirror,
                        flipY: _mirrorVertical,
                        child: ColorFiltered(
                          colorFilter: ColorFilter.matrix(brightness),
                          child: SizedBox(
                            width: size,
                            height: size,
                            child: Image.memory(_frame!,
                                gaplessPlayback: true, fit: BoxFit.cover),
                          ),
                        ),
                      ),
                    ),
                  );
                },
              );
        return Column(
          children: [
            // Video area on top; the square video is still sized by
            // min(width, height) of the space left above the sensor chart.
            Expanded(
              child: Container(
                color: const Color(0xFF05070A),
                alignment: Alignment.center,
                child: ClipRect(child: stage),
              ),
            ),
            if (_showSensorData)
              SizedBox(
                width: double.infinity,
                height: 120,
                child: SensorChart(points: _sensorBuffer),
              ),
          ],
        );
      },
    );
  }

  Widget _buildPanel({bool includeActions = true}) {
    final roll = _roll.valid ? _roll.angle ?? 0 : 0;
    return Material(
      color: const Color(0xFF141A1E),
      child: Padding(
        padding: const EdgeInsets.all(18),
        child: ListView(
          children: [
          if (includeActions) ...[
          Text(
            'HND-NE3-D Ear Camera',
            style: Theme.of(context).textTheme.titleMedium,
          ),
          const SizedBox(height: 6),
          Row(
            children: [
              Expanded(
                child: Text(
                  _status,
                  style: TextStyle(
                    color: _frame != null ? Colors.lightGreen : Colors.orangeAccent,
                    fontSize: 12,
                  ),
                ),
              ),
              FilledButton(
                onPressed: _connecting ? null : (_connected ? _disconnect : _connect),
                child: _buttonLabel(_connected ? 'Disconnect' : 'Connect'),
              ),
            ],
          ),
          const SizedBox(height: 12),
          Row(
            children: [
              Expanded(
                child: FilledButton.tonal(
                  onPressed: _frame != null ? _saveSnapshot : null,
                  child: _buttonLabel('Snapshot'),
                ),
              ),
              const SizedBox(width: 8),
              Expanded(
                child: FilledButton.tonal(
                  onPressed: !Platform.isIOS && (_frame != null || _recording)
                      ? _toggleRecording : null,
                  child: _buttonLabel(_recording ? 'Stop recording' : 'Record'),
                ),
              ),
            ],
          ),
          const SizedBox(height: 16),
          ],
          _slider('Extra rotation', _extraRotation, -180, 360, null, (v) {
            setState(() => _extraRotation = v);
          }, '${_extraRotation.round()}°'),
          _slider('Brightness', _brightness, 20, 300, null, (v) {
            setState(() => _brightness = v);
          }, '${_brightness.round()}%'),
          _slider('Smoothing', _smoothing, 0, 100, null, (v) {
            setState(() => _updateSmoothing(v));
          }, '${_smoothing.round()}%'),
          SwitchListTile(
            contentPadding: EdgeInsets.zero,
            title: const Text('Auto-rotate', style: TextStyle(fontSize: 13)),
            value: _autoRotate,
            onChanged: (v) => setState(() => _autoRotate = v),
          ),
          SwitchListTile(
            contentPadding: EdgeInsets.zero,
            title: const Text('Show sensor data', style: TextStyle(fontSize: 13)),
            value: _showSensorData,
            onChanged: (v) => setState(() => _showSensorData = v),
          ),
          SwitchListTile(
            contentPadding: EdgeInsets.zero,
            title: const Text('Mirror horizontally', style: TextStyle(fontSize: 13)),
            value: _mirror,
            onChanged: (v) => setState(() => _mirror = v),
          ),
          SwitchListTile(
            contentPadding: EdgeInsets.zero,
            title: const Text('Mirror vertically', style: TextStyle(fontSize: 13)),
            value: _mirrorVertical,
            onChanged: (v) => setState(() => _mirrorVertical = v),
          ),
          if (_showSensorData && _lastGyro != null) ...[
            const SizedBox(height: 8),
            _sensorReadout(_lastGyro!),
          ],
          const Divider(height: 24),
          Text(
            'roll: ${roll.toStringAsFixed(1)}° '
            '${_roll.valid ? '' : '(invalid)'}\n'
            'fps: ${_fps.toStringAsFixed(1)}',
            style: const TextStyle(
              fontFamily: 'monospace',
              fontSize: 12,
              color: Color(0xFF8FE3A5),
              height: 1.5,
            ),
          ),
          ],
        ),
      ),
    );
  }

  /// Monospace readout of the raw sensor sample (bytes 0..19 of the gyro
  /// datagram), laid out as fixed columns so the labels never shift as the
  /// values change. Lines: x, y, z, roll, mid, tail.
  Widget _sensorReadout(GyroSample gyro) {
    const TextStyle mono = TextStyle(
      fontFamily: 'monospace',
      fontSize: 12,
      color: Color(0xFF8FE3A5),
    );
    // Labels share one fixed column; numeric values share a right-aligned,
    // fixed-width column.
    const double labelWidth = 48;
    const double valueWidth = 72;

    final String mid = gyro.mid
        .map((int b) => b.toRadixString(16).padLeft(2, '0'))
        .join(' ');

    Widget line(String labelText, Widget value) {
      return Padding(
        padding: const EdgeInsets.only(bottom: 3),
        child: Row(
          children: [
            SizedBox(
              width: labelWidth,
              child: Text(labelText, style: mono),
            ),
            value,
          ],
        ),
      );
    }

    // x/y/z raw int16 (6 chars covers -32768..32767) and the uint16 tail.
    Widget intValue(String text) {
      return SizedBox(
        width: valueWidth,
        child: Text(text, style: mono, textAlign: TextAlign.right),
      );
    }

    final double angle = _roll.angle ?? 0;
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        line('x', intValue('${gyro.x}'.padLeft(6))),
        line('y', intValue('${gyro.y}'.padLeft(6))),
        line('z', intValue('${gyro.z}'.padLeft(6))),
        line(
          'roll',
          Row(
            children: [
              intValue(angle.toStringAsFixed(1).padLeft(6)),
              // Marker goes after the value so the label/value columns never
              // shift when validity toggles.
              Text(_roll.valid ? '°' : '° (invalid)', style: mono),
            ],
          ),
        ),
        // 12 unknown bytes as hex, right-aligned over the remaining width so
        // the (longer) value never pushes the label.
        line(
          'mid',
          Expanded(
            child: Text(mid, style: mono, textAlign: TextAlign.right),
          ),
        ),
        line('tail', intValue('${gyro.tail}'.padLeft(5))),
      ],
    );
  }

  /// One-line button label; never wraps.
  Widget _buttonLabel(String text) => Text(
        text,
        maxLines: 1,
        softWrap: false,
        overflow: TextOverflow.ellipsis,
      );

  Widget _slider(
    String label,
    double value,
    double min,
    double max,
    int? divisions,
    ValueChanged<double> onChanged,
    String display,
  ) {
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        Row(
          mainAxisAlignment: MainAxisAlignment.spaceBetween,
          children: [
            Text(label, style: const TextStyle(fontSize: 12)),
            Text(display, style: const TextStyle(fontSize: 12, color: Colors.white70)),
          ],
        ),
        Slider(
          value: value,
          min: min,
          max: max,
          divisions: divisions,
          onChanged: onChanged,
        ),
      ],
    );
  }
}
