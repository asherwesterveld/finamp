import 'dart:async';
import 'dart:io';

import 'package:bonsoir/bonsoir.dart';
import 'package:cast_plus/cast.dart';
import 'package:finamp/extensions/cast_extensions.dart';
import 'package:finamp/models/google_cast_models.dart';
import 'package:finamp/models/jellyfin_models.dart';
import 'package:finamp/services/finamp_settings_helper.dart';
import 'package:finamp/services/finamp_user_helper.dart';
import 'package:finamp/services/jellyfin_api.dart';
import 'package:finamp/services/jellyfin_api_helper.dart';
import 'package:flutter/foundation.dart';
import 'package:get_it/get_it.dart';
import 'package:logging/logging.dart';
import 'package:multicast_dns/multicast_dns.dart';
import 'package:shared_preferences/shared_preferences.dart';

// https://github.com/jellyfin/jellyfin/blob/0e73a56a457cd5b91673da2e42304066aadffbdb/Jellyfin.Server/Migrations/Routines/AddDefaultCastReceivers.cs#L29
const defaultCastAppId = "F007D354";
// Built-in Google Cast Default Media Receiver (pre-cached on Cast devices)
const defaultMediaReceiverAppId = "CC1AD845";
// https://github.com/jellyfin/jellyfin-chromecast/blob/f8e263eaf02b57e495330f5022b0e6b58918928b/src/components/maincontroller.ts#L526
const messageNamespace = "urn:x-cast:com.connectsdk";
// https://github.com/jellyfin/jellyfin-chromecast/blob/f8e263eaf02b57e495330f5022b0e6b58918928b/src/helpers.ts#L43
const ticksPerSecond = 10000000;

/// Whether [GoogleCast.connect] launched a fresh receiver app or rejoined an
/// already-running session on the speaker.
enum CastConnectOutcome { launched, rejoined }

/// Receiver app mode for comparing Google Cast's built-in Default Media
/// Receiver (`CC1AD845`) vs. Jellyfin's custom web receiver (`F007D354`).
enum GoogleCastReceiverMode { defaultMediaReceiver, jellyfinReceiver }

/// Manages pure-Dart Google Cast sessions communicating with the
/// `jellyfin-chromecast` receiver app via `cast_plus`.
class GoogleCast {
  GoogleCast() {
    unawaited(_loadReceiverMode());
  }

  static const _receiverModePrefKey = "finamp_google_cast_receiver_mode";

  final ValueNotifier<GoogleCastReceiverMode> receiverMode = ValueNotifier(
    GoogleCastReceiverMode.defaultMediaReceiver,
  );

  Future<void> _loadReceiverMode() async {
    try {
      final prefs = await SharedPreferences.getInstance();
      final raw = prefs.getString(_receiverModePrefKey);
      if (raw == GoogleCastReceiverMode.jellyfinReceiver.name) {
        receiverMode.value = GoogleCastReceiverMode.jellyfinReceiver;
      } else if (raw == GoogleCastReceiverMode.defaultMediaReceiver.name) {
        receiverMode.value = GoogleCastReceiverMode.defaultMediaReceiver;
      }
    } catch (e) {
      _logger.warning("Failed to load Google Cast receiver mode preference: $e");
    }
  }

  Future<void> setReceiverMode(GoogleCastReceiverMode mode) async {
    receiverMode.value = mode;
    try {
      final prefs = await SharedPreferences.getInstance();
      await prefs.setString(_receiverModePrefKey, mode.name);
    } catch (e) {
      _logger.warning("Failed to save Google Cast receiver mode preference: $e");
    }
  }

  final CastSessionManager _sessionManager = CastSessionManager();
  final Logger _logger = Logger("GoogleCast");

  JellyfinApiHelper get _jellyfinApiHelper => GetIt.instance<JellyfinApiHelper>();
  FinampUserHelper get _finampUserHelper => GetIt.instance<FinampUserHelper>();

  String? _appId;
  String? _appTransportId;
  String? _senderDeviceId;
  CastDevice? _device;
  CastSession? _session;
  PublicSystemInfoResult? _serverInfo;
  Stream<GoogleCastPayload>? _messageStream;
  Stream<GoogleCastReceiverStatus>? _receiverStatusStream;
  StreamSubscription<GoogleCastPayload>? _messageLogSubscription;
  StreamSubscription<CastSessionState>? _stateSubscription;
  GoogleCastReceiverVolume? _lastVolume;

  final _disconnectController = StreamController<void>.broadcast();

  /// Recently discovered Cast devices keyed by [GoogleCastDevice.id], so the
  /// output menu can show known speakers immediately on open while live mDNS
  /// discovery refreshes in the background.
  final Map<String, CastDevice> _cachedDevices = {};

  /// Emits when the active Cast session ends unexpectedly or via [disconnect].
  Stream<void> get onDisconnected => _disconnectController.stream;

  bool get ready => _session != null && _appTransportId != null;

  CastDevice? get activeDevice => _device;

  GoogleCastReceiverVolume? get lastVolume => _lastVolume;

  /// Returns cached Cast devices (always including [activeDevice] if connected)
  /// without waiting on network discovery.
  List<CastDevice> get cachedDevices {
    final devices = Map<String, CastDevice>.from(_cachedDevices);
    final active = _device;
    if (active != null) {
      devices[active.id] = active;
    }
    return devices.values.toList();
  }

  /// Streams Cast devices on the local network as mDNS resolves them (rather
  /// than waiting for a fixed discovery timeout). Emits [cachedDevices]
  /// immediately if any are already known, and updates live as devices appear
  /// or disappear until the returned subscription is cancelled.
  ///
  /// Uses pure-Dart `multicast_dns` on Linux and Windows (so Linux works
  /// without `avahi-daemon` and Windows resolves IPv4 addresses directly
  /// instead of `.local` hostnames that `getaddrinfo` often rejects), and
  /// native `bonsoir` on Android/iOS/macOS.
  Stream<List<CastDevice>> watchDevices() {
    if (!kIsWeb && (Platform.isLinux || Platform.isWindows)) {
      return _watchDevicesMulticastDns();
    }
    return _watchDevicesBonsoir();
  }

  Stream<List<CastDevice>> _watchDevicesBonsoir() {
    late final StreamController<List<CastDevice>> controller;
    BonsoirDiscovery? discovery;
    StreamSubscription<BonsoirDiscoveryEvent>? sub;
    var cancelled = false;

    void emit() {
      if (!cancelled && !controller.isClosed) {
        controller.add(cachedDevices);
      }
    }

    controller = StreamController<List<CastDevice>>(
      onListen: () async {
        // Emit immediately so the UI shows the active device and previously
        // discovered speakers on frame 1 instead of waiting for mDNS.
        if (cachedDevices.isNotEmpty) {
          emit();
        }
        try {
          discovery = BonsoirDiscovery(type: '_googlecast._tcp');
          await discovery!.initialize();
          if (cancelled) {
            await discovery!.stop();
            return;
          }
          sub = discovery!.eventStream?.listen((event) {
            switch (event) {
              case BonsoirDiscoveryServiceFoundEvent():
                event.service.resolve(discovery!.serviceResolver);
              case BonsoirDiscoveryServiceResolvedEvent():
                final service = event.service;
                final json = service.toJson();
                final host = (json['service.ip'] ?? json['service.host']) as String?;
                if (host == null || host.isEmpty) return;
                final attrs = service.attributes;
                var displayName = [attrs['md'], attrs['fn']].whereType<String>().join(' - ');
                if (displayName.isEmpty) displayName = service.name;
                final device = CastDevice(
                  serviceName: service.name,
                  name: displayName,
                  port: service.port,
                  host: host,
                  extras: attrs,
                );
                _cachedDevices[device.id] = device;
                emit();
              case BonsoirDiscoveryServiceLostEvent():
                final lostId = event.service.name;
                if (_device?.id != lostId && _cachedDevices.remove(lostId) != null) {
                  emit();
                }
              default:
                break;
            }
          });
          await discovery!.start();
        } catch (e) {
          _logger.warning("Google Cast mDNS discovery failed: $e");
          emit();
        }
      },
      onCancel: () async {
        cancelled = true;
        await sub?.cancel();
        sub = null;
        try {
          await discovery?.stop();
        } catch (_) {}
        discovery = null;
      },
    );

    return controller.stream;
  }

  Stream<List<CastDevice>> _watchDevicesMulticastDns() {
    late final StreamController<List<CastDevice>> controller;
    final activeClients = <MDnsClient>[];
    var cancelled = false;

    void emit() {
      if (!cancelled && !controller.isClosed) {
        controller.add(cachedDevices);
      }
    }

    Map<String, String> parseTxt(String raw) {
      final result = <String, String>{};
      for (final line in raw.split('\n')) {
        final idx = line.indexOf('=');
        if (idx <= 0) continue;
        final key = line.substring(0, idx).trim();
        final value = line.substring(idx + 1).trim();
        if (key.isNotEmpty) result[key] = value;
      }
      return result;
    }

    String extractServiceName(String domainName) {
      const suffix = '._googlecast._tcp.local';
      final lower = domainName.toLowerCase();
      if (lower.endsWith(suffix)) {
        return domainName.substring(0, domainName.length - suffix.length);
      }
      if (lower.endsWith('$suffix.')) {
        return domainName.substring(0, domainName.length - suffix.length - 1);
      }
      return domainName;
    }

    bool isLikelyVpnInterface(String name) {
      final lower = name.toLowerCase();
      return lower.startsWith('tailscale') ||
          lower.startsWith('wg') ||
          lower.startsWith('tun') ||
          lower.startsWith('tap') ||
          lower.startsWith('utun');
    }

    Future<void> resolvePtr(MDnsClient mdns, String domainName) async {
      if (cancelled) return;
      try {
        // Query SRV and TXT in parallel; TXT is optional so a dropped TXT
        // packet never prevents discovering the speaker.
        final srvFuture = () async {
          await for (final record in mdns.lookup<SrvResourceRecord>(
            ResourceRecordQuery.service(domainName),
            timeout: const Duration(seconds: 2),
          )) {
            return record;
          }
          return null;
        }();
        final txtFuture = () async {
          final map = <String, String>{};
          await for (final txt in mdns.lookup<TxtResourceRecord>(
            ResourceRecordQuery.text(domainName),
            timeout: const Duration(seconds: 2),
          )) {
            map.addAll(parseTxt(txt.text));
            break;
          }
          return map;
        }();

        final srv = await srvFuture;
        if (srv == null || cancelled) return;
        final attrs = await txtFuture;
        if (cancelled) return;

        String? ip;
        await for (final addr in mdns.lookup<IPAddressResourceRecord>(
          ResourceRecordQuery.addressIPv4(srv.target),
          timeout: const Duration(seconds: 2),
        )) {
          ip = addr.address.address;
          break;
        }
        if (ip == null || ip.isEmpty || cancelled) return;

        final serviceName = extractServiceName(domainName);
        var displayName = [attrs['md'], attrs['fn']].whereType<String>().join(' - ');
        if (displayName.isEmpty) displayName = serviceName;

        final device = CastDevice(
          serviceName: serviceName,
          name: displayName,
          port: srv.port,
          host: ip,
          extras: attrs,
        );
        _cachedDevices[device.id] = device;
        emit();
      } catch (e) {
        _logger.fine("mDNS resolve failed for $domainName: $e");
      }
    }

    /// Runs a single fresh-client mDNS scan across all non-loopback IPv4
    /// interfaces. Using a fresh [MDnsClient] per round avoids `multicast_dns`'s
    /// internal PTR cache short-circuiting subsequent queries, so speakers that
    /// missed an earlier Wi-Fi multicast packet are reliably picked up.
    Future<void> runFreshRound() async {
      if (cancelled) return;
      final interfaces = await NetworkInterface.list(
        includeLoopback: false,
        type: InternetAddressType.IPv4,
      );
      final ipMulticastIfOption = Platform.isWindows ? 9 : 32;
      final roundClients = <MDnsClient>[];

      try {
        for (final iface in interfaces) {
          if (cancelled) break;
          if (iface.addresses.isEmpty || isLikelyVpnInterface(iface.name)) {
            continue;
          }
          final ifaceAddr = iface.addresses.first;
          try {
            final mdns = MDnsClient(
              rawDatagramSocketFactory: (
                dynamic host,
                int port, {
                bool? reuseAddress,
                bool? reusePort,
                int? ttl,
              }) async {
                final sock = await RawDatagramSocket.bind(
                  host,
                  port,
                  reuseAddress: true,
                  // Windows does not support SO_REUSEPORT.
                  reusePort: !Platform.isWindows,
                  ttl: ttl ?? 255,
                );
                try {
                  sock.setRawOption(
                    RawSocketOption(
                      0, // IPPROTO_IP
                      ipMulticastIfOption,
                      Uint8List.fromList(ifaceAddr.rawAddress),
                    ),
                  );
                } catch (e) {
                  _logger.fine(
                    "Could not set IP_MULTICAST_IF on ${iface.name}: $e",
                  );
                }
                return sock;
              },
            );
            await mdns.start(interfacesFactory: (_) async => [iface]);
            if (cancelled) {
              mdns.stop();
              break;
            }
            roundClients.add(mdns);
            activeClients.add(mdns);
          } catch (e) {
            _logger.fine(
              "Skipping mDNS on interface ${iface.name} (${ifaceAddr.address}): $e",
            );
          }
        }

        if (cancelled || roundClients.isEmpty) return;

        await Future.wait(roundClients.map((mdns) async {
          final seen = <String>{};
          final tasks = <Future<void>>[];
          await for (final ptr in mdns.lookup<PtrResourceRecord>(
            ResourceRecordQuery.serverPointer('_googlecast._tcp.local'),
            timeout: const Duration(milliseconds: 2500),
          )) {
            if (cancelled) break;
            if (seen.add(ptr.domainName)) {
              tasks.add(resolvePtr(mdns, ptr.domainName));
            }
          }
          await Future.wait(tasks);
        }));
      } catch (e) {
        _logger.warning("Google Cast multicast_dns scan failed: $e");
      } finally {
        for (final mdns in roundClients) {
          activeClients.remove(mdns);
          try {
            mdns.stop();
          } catch (_) {}
        }
        emit();
      }
    }

    controller = StreamController<List<CastDevice>>(
      onListen: () async {
        if (cachedDevices.isNotEmpty) {
          emit();
        }
        var round = 0;
        while (!cancelled) {
          round++;
          await runFreshRound();
          if (cancelled) break;
          // Run 3 rapid initial bursts to catch speakers that missed a Wi-Fi
          // multicast packet, then refresh every 5s while the menu stays open.
          final delay = round < 3
              ? const Duration(milliseconds: 400)
              : const Duration(seconds: 5);
          await Future<void>.delayed(delay);
        }
      },
      onCancel: () {
        cancelled = true;
        for (final mdns in List<MDnsClient>.from(activeClients)) {
          try {
            mdns.stop();
          } catch (_) {}
        }
        activeClients.clear();
      },
    );

    return controller.stream;
  }

  Future<List<CastDevice>> search({Duration timeout = const Duration(seconds: 5)}) async {
    if (!kIsWeb && (Platform.isLinux || Platform.isWindows)) {
      final sub = watchDevices().listen((_) {});
      try {
        await Future<void>.delayed(timeout);
      } finally {
        await sub.cancel();
      }
      return cachedDevices;
    }
    final results = await CastDiscoveryService().search(timeout: timeout);
    for (final device in results) {
      _cachedDevices[device.id] = device;
    }
    return cachedDevices;
  }

  /// Connects to [targetDevice] and either rejoins [appIdOverride] (or the
  /// Jellyfin Cast receiver app) if already running on the speaker, or launches
  /// it fresh. Set [sendIdentify] to false for non-Jellyfin receivers like
  /// [defaultMediaReceiverAppId].
  Future<CastConnectOutcome> connect(
    CastDevice targetDevice, {
    String? appIdOverride,
    bool sendIdentify = true,
  }) async {
    Future<void> ensureServerInfo() async {
      _serverInfo ??= await _jellyfinApiHelper.loadServerPublicInfo();
    }

    Future<void> ensureDeviceId() async {
      _senderDeviceId ??= await getDeviceInfo(
        deviceId: FinampSettingsHelper.finampSettings.deviceId,
      ).then((info) => info.id);
    }

    Future<String> resolveTargetAppId() async {
      if (appIdOverride != null) return appIdOverride;
      if (_appId == null) {
        try {
          final userInfo = await _jellyfinApiHelper.getUser();
          _appId = userInfo.configuration?.castReceiverId ?? defaultCastAppId;
        } catch (e) {
          _logger.warning("Failed to fetch user castReceiverId; using default: $e");
          _appId = defaultCastAppId;
        }
      }
      return _appId!;
    }

    late CastConnectOutcome outcome;

    Future<void> setupReceiver(CastDevice device) async {
      final results = await Future.wait([resolveTargetAppId(), _acquireSession(device)]);
      final targetAppId = results[0] as String;
      outcome = await _joinOrLaunch(targetAppId);
    }

    // serverInfo and deviceId are only needed for Jellyfin receiver messages,
    // so fetch them concurrently while acquiring/joining/launching the receiver.
    await Future.wait([
      if (sendIdentify) ensureServerInfo(),
      if (sendIdentify) ensureDeviceId(),
      setupReceiver(targetDevice),
    ]);

    if (sendIdentify) {
      // Notify the Jellyfin receiver of our sender credentials/device identity.
      identify();
    }

    return outcome;
  }

  /// Checks whether [targetAppId] is already running on the speaker via
  /// `GET_STATUS` on `receiver-0`. If so, rejoins its existing transport
  /// without interrupting playback; otherwise launches it.
  Future<CastConnectOutcome> _joinOrLaunch(String targetAppId) async {
    _log("Checking receiver status for existing app $targetAppId");
    sendControlMessage("GET_STATUS");

    try {
      await for (final GoogleCastPayload payload in _session!.messageStream.timeout(const Duration(seconds: 3))) {
        if (payload["type"] != "RECEIVER_STATUS") continue;
        final apps = payload["status"]?["applications"] as List<dynamic>? ?? [];
        for (final app in apps) {
          if (app is Map && app["appId"] == targetAppId) {
            final transportId = app["transportId"] as String?;
            if (transportId != null && transportId.isNotEmpty) {
              _connectAppTransport(transportId);
              _log("Rejoined existing app $targetAppId (transport=$transportId)");
              return CastConnectOutcome.rejoined;
            }
          }
        }
        // Receiver responded and our app is not running — launch it.
        break;
      }
    } on TimeoutException {
      _log("GET_STATUS timed out; proceeding to launch $targetAppId");
    }

    await _launch(targetAppId);
    return CastConnectOutcome.launched;
  }

  Future<void> _acquireSession(CastDevice targetDevice) async {
    if (_session != null) {
      if (targetDevice.id == _device?.id && ready) {
        _log("Reusing existing session");
        return;
      }
      await disconnect();
    }

    _log("Connecting to ${targetDevice.friendlyName}");
    _session = await _sessionManager.startSession(targetDevice);
    _device = targetDevice;
    _lastVolume = null;

    final session = _session!;
    _messageStream = session.messageStream;

    _messageLogSubscription = session.messageStream.listen((payload) {
      if (payload["type"] == "error") {
        _logger.warning("Received Cast error: ${payload["message"]}");
      } else if (payload["type"] == "playbackerror") {
        _logger.warning("Received Cast playback error: ${payload["message"]}");
      } else if (payload["type"] == "LOAD_FAILED" || payload["type"] == "LOAD_CANCELLED") {
        _logger.warning("Cast media load failed/cancelled: $payload");
      } else if (payload["type"] == "MEDIA_STATUS") {
        final statuses = payload["status"] as List<dynamic>?;
        if (statuses != null && statuses.isNotEmpty && statuses.first is Map) {
          final first = statuses.first as Map;
          _logger.fine(
            "Cast MEDIA_STATUS: playerState=${first["playerState"]}, "
            "idleReason=${first["idleReason"]}, "
            "extendedState=${(first["extendedStatus"] as Map?)?["playerState"]}",
          );
        }
      } else if (payload["type"] == "RECEIVER_STATUS") {
        final rawStatus = payload["status"];
        if (rawStatus is Map) {
          final status = GoogleCastReceiverStatus.fromJson(Map<String, dynamic>.from(rawStatus));
          if (status.volume.level != null || status.volume.muted != null) {
            _lastVolume = status.volume;
          }
        }
      }
      _logger.finest("<-- $payload");
    });

    _receiverStatusStream = session.messageStream
        .where((payload) => payload["type"] == "RECEIVER_STATUS")
        .map((payload) {
          final rawStatus = payload["status"];
          return GoogleCastReceiverStatus.fromJson(
            rawStatus is Map ? Map<String, dynamic>.from(rawStatus) : const {},
          );
        });

    _stateSubscription = session.stateStream.listen(
      (state) {
        _logger.finest("Session state: $state");
        if (state == CastSessionState.closed) {
          _disconnected();
        }
      },
      onError: (Object error) {
        _logger.warning("Session errored: $error");
        _disconnected();
      },
      onDone: () {
        _log("Session stream ended");
        _disconnected();
      },
      cancelOnError: true,
    );

    _log("Connected");
  }

  void _connectAppTransport(String transportId) {
    final session = _session;
    if (session == null) return;
    _appTransportId = transportId;
    // Connect directly to the launched/rejoined app's transportId rather than
    // relying on cast_plus's internal _transportId, which latches permanently
    // onto the first RECEIVER_STATUS (e.g. Nest Hub's Backdrop idle screen).
    session.socket.sendMessage(CastSession.kNamespaceConnection, session.sessionId, transportId, {
      "type": "CONNECT",
    });
  }

  Future<void> _launch(String targetAppId) async {
    _log("Launching app $targetAppId");
    // https://docs.rs/crate/gcast/0.1.5/source/PROTOCOL.md#314
    sendControlMessage("LAUNCH", {"appId": targetAppId});

    await for (final GoogleCastPayload payload in _session!.messageStream.timeout(const Duration(seconds: 15))) {
      switch (payload["type"]) {
        // https://docs.rs/crate/gcast/0.1.5/source/PROTOCOL.md#328
        case "LAUNCH_ERROR":
          final reason = payload["reason"]?.toString() ?? "UNKNOWN";
          _logger.warning("Failed to launch application: $reason");
          throw StateError("Failed to launch Cast receiver: $reason");
        // https://docs.rs/crate/gcast/0.1.5/source/PROTOCOL.md#323
        case "RECEIVER_STATUS":
          final apps = payload["status"]?["applications"] as List<dynamic>? ?? [];
          for (final app in apps) {
            if (app is Map && app["appId"] == targetAppId) {
              final transportId = app["transportId"] as String?;
              if (transportId != null && transportId.isNotEmpty) {
                _connectAppTransport(transportId);
                _log("Launched app $targetAppId (transport=$transportId)");
                return;
              }
            }
          }
      }
    }
  }

  Future<void> disconnect() async {
    final session = _session;
    if (session == null) return;
    final sessionId = session.sessionId;
    _log("Disconnecting");
    try {
      await _sessionManager.endSession(sessionId);
    } catch (e) {
      _logger.warning("Error ending Cast session $sessionId: $e");
    } finally {
      _disconnected();
    }
  }

  void _disconnected() {
    if (_session == null && _device == null) return;
    unawaited(_messageLogSubscription?.cancel());
    _messageLogSubscription = null;
    unawaited(_stateSubscription?.cancel());
    _stateSubscription = null;
    _receiverStatusStream = null;
    _messageStream = null;
    _appTransportId = null;
    _session = null;
    _device = null;
    _lastVolume = null;
    _log("Disconnected");
    _disconnectController.add(null);
  }

  Stream<GoogleCastPayload> subscribeTo(String type) {
    if (_messageStream == null) throw StateError("NOT_READY");

    return _messageStream!
        .where((payload) => payload["type"] == type)
        .map((payload) {
          final data = payload["data"];
          return data is Map ? Map<String, dynamic>.from(data) : const <String, dynamic>{};
        });
  }

  Stream<GoogleCastReceiverVolume> subscribeVolume() {
    if (_receiverStatusStream == null) throw StateError("NOT_READY");
    return _receiverStatusStream!.map((payload) => payload.volume);
  }

  /// Streams raw `MEDIA_STATUS` payloads from the Cast media namespace so
  /// callers can observe exact `PLAYING`/`BUFFERING`/`PAUSED`/`IDLE` state
  /// transitions and `currentTime` without waiting for Jellyfin's slower
  /// `playbackprogress` timer.
  Stream<GoogleCastPayload> subscribeMediaStatus() {
    if (_messageStream == null) throw StateError("NOT_READY");
    return _messageStream!.where((payload) => payload["type"] == "MEDIA_STATUS");
  }

  /// Streams raw Cast payloads matching top-level `payload["type"] == type`
  /// (e.g. `QUEUE_ITEM_IDS` on `urn:x-cast:com.google.cast.media`).
  Stream<GoogleCastPayload> subscribeRawType(String type) {
    if (_messageStream == null) throw StateError("NOT_READY");
    return _messageStream!.where((payload) => payload["type"] == type);
  }

  // ref: https://github.com/jellyfin/jellyfin-chromecast/blob/f8e263eaf02b57e495330f5022b0e6b58918928b/src/components/jellyfinActions.ts#L95
  Stream<GoogleCastPlaybackProgress> subscribePlayback() {
    if (_messageStream == null) throw StateError("NOT_READY");
    const playbackCommands = {
      "playbackprogress",
      "playbackstart",
      "playbackstop",
      "repeatmodechange",
      "volumechange",
      "playstatechange",
    };

    return _messageStream!
        .where((payload) => playbackCommands.contains(payload["type"]))
        .map((payload) {
          final eventType = payload["type"] as String;
          final rawData = payload["data"];
          final data = rawData is Map ? Map<String, dynamic>.from(rawData) : const <String, dynamic>{};
          return GoogleCastPlaybackProgress.fromMessage(eventType, data);
        });
  }

  bool isReadyOn(CastDevice device) => ready && _device?.id == device.id;

  // https://github.com/jellyfin/jellyfin-chromecast/blob/f8e263eaf02b57e495330f5022b0e6b58918928b/src/components/maincontroller.ts#L525
  void sendMessage(String command, [GoogleCastPayload options = const {}]) {
    if (!ready) {
      _logger.warning("Failed to send message '$command': not ready");
      throw StateError("NOT_READY");
    }
    final user = _finampUserHelper.currentUser;
    if (user == null || _serverInfo == null || _device == null) {
      _logger.warning("Failed to send message '$command': missing user/server/device context");
      throw StateError("NOT_READY");
    }

    // https://github.com/jellyfin/jellyfin-web/blob/948d792677b62ac5afe28813fed827c5e24b7090/src/plugins/chromecastPlayer/plugin.js#L323
    final GoogleCastPayload payload = {
      "command": command,
      "options": options,
      "userId": user.id,
      "deviceId": _senderDeviceId,
      "accessToken": user.accessToken,
      "serverAddress": user.baseURL,
      "serverId": user.serverId,
      "serverVersion": _serverInfo!.version,
      "receiverName": _device!.friendlyName,
    };

    _sendMessage(messageNamespace, payload);
  }

  void sendControlMessage(String type, [GoogleCastPayload options = const {}]) {
    final session = _session;
    if (session == null) {
      _logger.warning("Failed to send control message '$type': no active session");
      return;
    }
    final payload = <String, dynamic>{"type": type, ...options};
    _logger.finest("--> [${CastSession.kNamespaceReceiver} -> receiver-0]: $payload");
    // Receiver namespace commands (LAUNCH, SET_VOLUME, GET_STATUS, STOP) MUST
    // target 'receiver-0', not the launched app's transportId (which
    // CastSession.sendMessage() defaults to after launch).
    session.socket.sendMessage(CastSession.kNamespaceReceiver, session.sessionId, "receiver-0", payload);
  }

  /// Sends a standard Cast Media namespace command (`urn:x-cast:com.google.cast.media`)
  /// to the launched receiver app's transport.
  void sendMediaMessage(String type, [GoogleCastPayload options = const {}]) {
    if (!ready) {
      _logger.warning("Failed to send media message '$type': not ready");
      throw StateError("NOT_READY");
    }
    _sendMessage(CastSession.kNamespaceMedia, {"type": type, ...options});
  }

  /// Requests the receiver's current `MEDIA_STATUS` (track, `currentTime`,
  /// `playerState`, `mediaSessionId`).
  void getMediaStatus() {
    if (!ready) return;
    _sendMessage(CastSession.kNamespaceMedia, {"type": "GET_STATUS"});
  }

  void _sendMessage(String namespace, GoogleCastPayload payload) {
    final session = _session;
    final transportId = _appTransportId;
    if (session == null || transportId == null) {
      _logger.warning("Failed to send [$namespace]: no active app transport");
      throw StateError("NOT_READY");
    }
    _logger.finest("--> [$namespace -> $transportId]: $payload");
    session.socket.sendMessage(namespace, session.sessionId, transportId, payload);
  }

  // ---- Cast receiver volume controls ----
  // Volume is handled on the Cast receiver namespace, not the Jellyfin app namespace.
  // https://docs.rs/crate/gcast/0.1.5/source/PROTOCOL.md#367

  void mute() => _setVolume(const GoogleCastReceiverVolume(muted: true));

  void unmute([double? volumeLevel]) => _setVolume(GoogleCastReceiverVolume(muted: false, level: volumeLevel));

  void setVolume(double level) => _setVolume(GoogleCastReceiverVolume(level: level.clamp(0.0, 1.0)));

  void _setVolume(GoogleCastReceiverVolume volume) {
    final payload = volume.toJson();
    if (payload.isEmpty) return;
    sendControlMessage("SET_VOLUME", {"volume": payload});
  }

  // ---- jellyfin-chromecast commands ----
  // https://github.com/jellyfin/jellyfin-chromecast/blob/f8e263eaf02b57e495330f5022b0e6b58918928b/src/components/commandHandler.ts#L27

  void identify() => sendMessage("Identify");

  void playNow(List<GoogleCastMediaItem> items, {int? startPositionTicks}) {
    final options = <String, dynamic>{
      "items": items.map((e) => e.toJson()).toList(),
      if (startPositionTicks != null && startPositionTicks > 0) "startPositionTicks": startPositionTicks,
    };
    sendMessage("PlayNow", options);
  }

  void playNext(List<GoogleCastMediaItem> items) => _loadMedia("PlayNext", items);

  void playLast(List<GoogleCastMediaItem> items) => _loadMedia("PlayLast", items);

  void shuffle(GoogleCastMediaItem item) => _loadMedia("Shuffle", [item]);

  void instantMix(GoogleCastMediaItem item) => _loadMedia("InstantMix", [item]);

  void _loadMedia(String command, List<GoogleCastMediaItem> items) {
    sendMessage(command, {"items": items.map((e) => e.toJson()).toList()});
  }

  /// Seeks to [seconds] on the receiver.
  /// `commandHandler.ts` multiplies `options.position` by `TicksPerSecond`.
  void seek(double seconds) => sendMessage("Seek", {"position": seconds});

  void pause() => sendMessage("Pause");

  void unpause() => sendMessage("Unpause");

  void togglePause() => sendMessage("PlayPause");

  void stop() => sendMessage("Stop");

  void nextTrack() => sendMessage("NextTrack");

  void previousTrack() => sendMessage("PreviousTrack");

  /// Sets repeat mode (`"RepeatNone"`, `"RepeatAll"`, `"RepeatOne"`).
  void setRepeatMode(String repeatMode) => sendMessage("SetRepeatMode", {"RepeatMode": repeatMode});

  void _log(String message) {
    _logger.fine('[${_session?.sessionId} on "${_device?.friendlyName}"]: $message');
  }
}
