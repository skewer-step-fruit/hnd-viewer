import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'constants.dart';
import 'gyro.dart';
import 'video_reassembler.dart';

/// Owns the camera's UDP sessions and exposes the reassembled video and gyro
/// streams.
///
/// Local ports are separated from remote ports so the client can be exercised
/// on loopback; in production both default to the protocol ports.
class CameraClient {
  CameraClient({
    this.host = cameraHost,
    this.broadcast = broadcastHost,
    this.localVideoPort = portVideo,
    this.localGyroPort = portGyro,
    this.remoteVideoPort = portVideo,
    this.remoteGyroPort = portGyro,
    this.useBroadcastDiscovery = true,
  });

  /// Camera address (the AP gateway).
  final String host;

  /// Broadcast address for discovery / wake.
  final String broadcast;

  /// Port this client binds for the video stream.
  final int localVideoPort;

  /// Port this client binds for the gyro stream.
  final int localGyroPort;

  /// Camera port video commands are sent to.
  final int remoteVideoPort;

  /// Camera port gyro commands are sent to.
  final int remoteGyroPort;

  /// Discovery is optional for this fixed-address camera. Avoid broadcast
  /// in the iOS viewer, where it may require a multicast entitlement.
  final bool useBroadcastDiscovery;

  final VideoReassembler _reassembler = VideoReassembler();
  final StreamController<Uint8List> _frames =
      StreamController<Uint8List>.broadcast();
  final StreamController<GyroSample> _gyro =
      StreamController<GyroSample>.broadcast();

  RawDatagramSocket? _videoSocket;
  RawDatagramSocket? _gyroSocket;
  StreamSubscription<RawSocketEvent>? _videoSub;
  StreamSubscription<RawSocketEvent>? _gyroSub;
  Timer? _heartbeat;

  /// Reassembled JPEG frames (one event per complete frame).
  Stream<Uint8List> get frames => _frames.stream;

  /// Accelerometer samples.
  Stream<GyroSample> get gyro => _gyro.stream;

  bool get isRunning => _videoSocket != null;

  /// Bind sockets, wake the camera, and start video + gyro.
  Future<void> start() async {
    _videoSocket =
        await RawDatagramSocket.bind(InternetAddress.anyIPv4, localVideoPort);
    if (useBroadcastDiscovery) _videoSocket!.broadcastEnabled = true;
    _videoSub = _videoSocket!.listen(_onVideoEvent, onError: (Object _) {});

    _gyroSocket =
        await RawDatagramSocket.bind(InternetAddress.anyIPv4, localGyroPort);
    _gyroSub = _gyroSocket!.listen(_onGyroEvent, onError: (Object _) {});

    requestStream(includeWake: useBroadcastDiscovery);
    _heartbeat = Timer.periodic(const Duration(seconds: 2), (_) {
      try {
        _videoSocket?.send(heartbeat, InternetAddress(host), remoteVideoPort);
      } on SocketException {
        // A Wi-Fi interruption is handled by the viewer's stale-frame check.
      }
    });
  }

  /// Reissue subscription and start commands without rebinding the sockets.
  /// The camera protocol documents discovery as optional for streaming.
  void requestStream({bool includeWake = false}) {
    final video = _videoSocket;
    final gyro = _gyroSocket;
    if (video == null || gyro == null) return;
    if (includeWake && useBroadcastDiscovery) {
      video.send(wake, InternetAddress(broadcast), portDiscovery);
      video.send(wake, InternetAddress(broadcast), portDiscovery);
    }
    gyro.send(gyroSubscribe, InternetAddress(host), remoteGyroPort);
    video.send(startVideo, InternetAddress(host), remoteVideoPort);
  }

  /// One-shot discovery: returns the camera's dev-info JSON, or null on
  /// timeout.
  Future<String?> discover({
    Duration timeout = const Duration(seconds: 2),
  }) async {
    final RawDatagramSocket s =
        await RawDatagramSocket.bind(InternetAddress.anyIPv4, 0);
    s.broadcastEnabled = true;
    try {
      final Completer<String?> done = Completer<String?>();
      s.listen((event) {
        if (event == RawSocketEvent.read && !done.isCompleted) {
          final Datagram? d = s.receive();
          if (d != null) done.complete(String.fromCharCodes(d.data));
        }
      });
      s.send(wake, InternetAddress(broadcast), portDiscovery);
      s.send(wake, InternetAddress(broadcast), portDiscovery);
      return await done.future.timeout(timeout);
    } on TimeoutException {
      return null;
    } finally {
      s.close();
    }
  }

  void _onVideoEvent(RawSocketEvent event) {
    if (event != RawSocketEvent.read) return;
    final Datagram? d = _videoSocket?.receive();
    if (d == null || d.address.address != host || d.data.length < 4) return;
    final Uint8List? jpg = _reassembler.push(d.data);
    if (jpg != null) _frames.add(jpg);
  }

  void _onGyroEvent(RawSocketEvent event) {
    if (event != RawSocketEvent.read) return;
    final Datagram? d = _gyroSocket?.receive();
    if (d == null || d.address.address != host || d.data.length < 20) return;
    _gyro.add(parseGyro(d.data));
  }

  /// Stop streaming and release sockets.
  Future<void> stop() async {
    _heartbeat?.cancel();
    _heartbeat = null;
    await _videoSub?.cancel();
    await _gyroSub?.cancel();
    _videoSub = null;
    _gyroSub = null;
    try {
      _videoSocket?.send(stopVideo, InternetAddress(host), remoteVideoPort);
    } on SocketException {
      // The camera may already be out of range.
    }
    _videoSocket?.close();
    _gyroSocket?.close();
    _videoSocket = null;
    _gyroSocket = null;
    await _frames.close();
    await _gyro.close();
  }
}
