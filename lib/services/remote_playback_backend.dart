import 'dart:async';

import 'package:cast_plus/cast.dart';
import 'package:finamp/extensions/cast_extensions.dart';
import 'package:finamp/models/finamp_models.dart';
import 'package:finamp/models/google_cast_models.dart';
import 'package:finamp/models/jellyfin_models.dart';
import 'package:finamp/services/finamp_user_helper.dart';
import 'package:finamp/services/google_cast.dart';
import 'package:finamp/services/jellyfin_api_helper.dart';
import 'package:finamp/services/queue_service.dart';
import 'package:get_it/get_it.dart';
import 'package:logging/logging.dart';

/// Abstraction for a remote playback transport (e.g. Google Cast, future DLNA
/// or FCast) driven by [RemoteSessionService].
///
/// Implementing this interface lets [RemoteSessionService] share queue
/// mirroring, local↔remote handoff, optimistic UI state, volume anti-bounce,
/// and audio-handler routing across different remote playback protocols.
abstract class RemotePlaybackBackend {
  /// Stable identifier for the active remote target (used as
  /// [RemoteSessionService.activeSessionId]).
  String get id;

  /// Human-readable device name shown in the player screen and output menu.
  String get deviceName;

  /// Jellyfin-style command names supported by this target (e.g.
  /// `"SetRepeatMode"`, `"SetVolume"`).
  List<String> get supportedCommands;

  /// Initial volume level (`0..100`) if already known at connect time.
  int? get initialVolumeLevel;

  /// Live state updates mapped into [SessionInfo] snapshots.
  Stream<SessionInfo> get stateStream;

  /// Emits when the underlying transport disconnects unexpectedly.
  Stream<void> get onDisconnected;

  /// Probes whether an already-running session on the remote target is
  /// actively playing or paused media (used on Cast session rejoin so Finamp
  /// picks up the speaker's state instead of overwriting it).
  Future<bool> probeActivePlayback({Duration timeout = const Duration(milliseconds: 1500)});

  Future<void> playQueue(List<FinampQueueItem> items, {Duration? startPosition});

  /// Replaces only the upcoming items (after the currently playing track)
  /// without interrupting the active track. Returns `true` if supported and
  /// applied incrementally, or `false` to fall back to re-sending [playQueue].
  Future<bool> replaceUpcomingQueue(List<BaseItemDto> upcomingItems) async => false;

  Future<void> sendItems(List<BaseItemDto> items, {required bool asNext});

  Future<void> playPause();

  Future<void> pause();

  Future<void> unpause();

  Future<void> next();

  Future<void> previous();

  Future<void> stop();

  Future<void> seek(Duration position);

  Future<void> setRepeatMode(String jellyfinRepeatMode);

  /// Sets volume (`0..100`).
  Future<void> setVolume(int level);

  Future<void> disconnect();
}

/// [RemotePlaybackBackend] backed by a pure-Dart [GoogleCast] (`cast_plus`)
/// session talking to the `jellyfin-chromecast` receiver app.
class GoogleCastRemoteBackend implements RemotePlaybackBackend {
  GoogleCastRemoteBackend({
    required GoogleCast googleCast,
    required CastDevice device,
    QueueService? queueService,
    FinampUserHelper? finampUserHelper,
    JellyfinApiHelper? jellyfinApiHelper,
  }) : _googleCast = googleCast,
       _device = device,
       _queueService = queueService ?? GetIt.instance<QueueService>(),
       _finampUserHelper = finampUserHelper ?? GetIt.instance<FinampUserHelper>(),
       _jellyfinApiHelper = jellyfinApiHelper ?? GetIt.instance<JellyfinApiHelper>() {
    _startSubscriptions();
  }

  static const String idPrefix = "gcast:";

  static String sessionIdFor(CastDevice device) => "$idPrefix${device.id}";

  final _log = Logger("GoogleCastRemoteBackend");
  final GoogleCast _googleCast;
  final CastDevice _device;
  final QueueService _queueService;
  final FinampUserHelper _finampUserHelper;
  final JellyfinApiHelper _jellyfinApiHelper;

  final _stateController = StreamController<SessionInfo>.broadcast();
  final _disconnectController = StreamController<void>.broadcast();
  final Map<String, BaseItemDto> _remoteItemCache = {};
  final Set<String> _inFlightItemFetches = {};

  StreamSubscription<GoogleCastPlaybackProgress>? _playbackSub;
  StreamSubscription<GoogleCastPayload>? _mediaStatusSub;
  StreamSubscription<GoogleCastReceiverVolume>? _volumeSub;
  StreamSubscription<void>? _disconnectSub;

  String? _activeJellyfinItemId;
  BaseItemDto? _nowPlayingItem;
  int? _positionTicks;
  DateTime? _positionUpdatedAt;
  bool _isPaused = true;
  bool _isMuted = false;
  int? _volumeLevel;
  String? _repeatMode;
  bool _awaitingPlayConfirmation = false;
  bool _disposed = false;

  CastDevice get device => _device;

  @override
  String get id => sessionIdFor(_device);

  @override
  String get deviceName => _device.friendlyName;

  @override
  List<String> get supportedCommands => const [
    "Play",
    "PlayNext",
    "PlayState",
    "SetRepeatMode",
    "SetVolume",
    "Mute",
    "Unmute",
  ];

  @override
  int? get initialVolumeLevel {
    final level = _googleCast.lastVolume?.level;
    return level == null ? _volumeLevel : (level.clamp(0.0, 1.0) * 100).round();
  }

  @override
  Stream<SessionInfo> get stateStream => _stateController.stream;

  @override
  Stream<void> get onDisconnected => _disconnectController.stream;

  void _startSubscriptions() {
    final seededVolume = _googleCast.lastVolume;
    if (seededVolume != null) {
      if (seededVolume.level != null) {
        _volumeLevel = (seededVolume.level!.clamp(0.0, 1.0) * 100).round();
      }
      if (seededVolume.muted != null) {
        _isMuted = seededVolume.muted!;
      }
    }

    _playbackSub = _googleCast.subscribePlayback().listen(
      _handlePlaybackProgress,
      onError: (Object e) => _log.warning("Cast playback stream error: $e"),
    );

    _mediaStatusSub = _googleCast.subscribeMediaStatus().listen(
      _handleMediaStatus,
      onError: (Object e) => _log.warning("Cast media status stream error: $e"),
    );

    _volumeSub = _googleCast.subscribeVolume().listen(
      _handleVolumeUpdate,
      onError: (Object e) => _log.warning("Cast volume stream error: $e"),
    );

    _disconnectSub = _googleCast.onDisconnected.listen((_) {
      if (!_disposed) {
        _disconnectController.add(null);
      }
    });
  }

  void _handlePlaybackProgress(GoogleCastPlaybackProgress progress) {
    if (_disposed) return;

    // While waiting for a newly pushed queue to actually start playing on the
    // Cast receiver, ignore stale playbackstop / volumechange echoes (which
    // report PositionTicks: 0 and would prematurely clear the settling spinner
    // or reset the handoff position to 0:00).
    if (_awaitingPlayConfirmation) {
      if (progress.volumeLevel != null) _volumeLevel = progress.volumeLevel;
      if (progress.repeatMode != null) _repeatMode = progress.repeatMode;
      final isRealStart = progress.eventType == "playbackstart" || progress.eventType == "playbackprogress";
      if (!isRealStart) return;
      _awaitingPlayConfirmation = false;
    }

    if (progress.eventType == "playbackstop" && progress.itemId == null) {
      _nowPlayingItem = null;
      _positionTicks = null;
      _isPaused = true;
    } else {
      if (progress.itemId != null) {
        _activeJellyfinItemId = progress.itemId;
        final resolved = _resolveLocalItem(progress.itemId!);
        if (resolved != null) {
          _nowPlayingItem = resolved;
        } else {
          unawaited(_fetchRemoteItem(progress.itemId!));
        }
      }
      if (progress.positionTicks != null) {
        _positionTicks = progress.positionTicks;
        _positionUpdatedAt = DateTime.now();
      }
      _isPaused = progress.isPaused;
      _isMuted = progress.isMuted;
      if (progress.volumeLevel != null) {
        _volumeLevel = progress.volumeLevel;
      }
      if (progress.repeatMode != null) {
        _repeatMode = progress.repeatMode;
      }
    }

    _emitState();
  }

  void _handleMediaStatus(GoogleCastPayload payload) {
    if (_disposed) return;
    final statuses = payload["status"];
    if (statuses is! List || statuses.isEmpty || statuses.first is! Map) return;
    final status = Map<String, dynamic>.from(statuses.first as Map);
    final playerState = status["playerState"] as String?;

    // Extract itemId from media.customData if present.
    final media = status["media"];
    String? itemId;
    if (media is Map) {
      final customData = media["customData"];
      if (customData is Map && customData["itemId"] is String) {
        itemId = customData["itemId"] as String;
      }
    }

    if (playerState == "PLAYING" || playerState == "PAUSED") {
      if (itemId != null) {
        _nowPlayingItem = _resolveLocalItem(itemId) ?? _nowPlayingItem;
      }
      final currentTime = status["currentTime"];
      if (currentTime is num) {
        _positionTicks = (currentTime * 10000000).round();
        _positionUpdatedAt = DateTime.now();
      }
      _isPaused = playerState == "PAUSED";
      if (_awaitingPlayConfirmation && playerState == "PLAYING") {
        _awaitingPlayConfirmation = false;
      }
      if (!_awaitingPlayConfirmation) {
        _emitState();
      }
    }
  }

  void _handleVolumeUpdate(GoogleCastReceiverVolume volume) {
    if (_disposed) return;
    if (volume.level != null) {
      _volumeLevel = (volume.level!.clamp(0.0, 1.0) * 100).round();
    }
    if (volume.muted != null) {
      _isMuted = volume.muted!;
    }
    // Don't emit a full playback state snapshot while waiting for a pushed
    // queue to start playing — that would clear RemoteSessionService's
    // settling state prematurely.
    if (!_awaitingPlayConfirmation) {
      _emitState();
    }
  }

  void _emitState() {
    if (_disposed || _stateController.isClosed) return;
    _stateController.add(_buildSessionInfo());
  }

  SessionInfo buildInitialSessionInfo() => _buildSessionInfo();

  int? _effectivePositionTicks() {
    final base = _positionTicks;
    if (base == null) return null;
    if (_isPaused || _positionUpdatedAt == null) return base;
    final elapsedTicks = DateTime.now().difference(_positionUpdatedAt!).inMicroseconds * 10;
    final estimated = base + elapsedTicks;
    final maxTicks = _nowPlayingItem?.runTimeTicks;
    if (maxTicks != null && estimated > maxTicks) return maxTicks;
    return estimated;
  }

  SessionInfo _buildSessionInfo() {
    final user = _finampUserHelper.currentUser;
    final nowIso = DateTime.now().toUtc().toIso8601String();
    final nowPlaying = _nowPlayingItem;
    return SessionInfo(
      id: id,
      serverId: user?.serverId,
      userId: user?.id ?? "",
      client: "Google Cast",
      deviceName: _device.friendlyName,
      deviceType: _device.model ?? "Google Cast",
      deviceId: _device.id,
      lastActivityDate: nowIso,
      lastPlaybackCheckIn: nowIso,
      isActive: true,
      supportsMediaControl: true,
      supportsRemoteControl: true,
      hasCustomDeviceName: false,
      supportedCommands: supportedCommands,
      nowPlayingItem: nowPlaying,
      nowPlayingQueue: nowPlaying != null ? [QueueItem(id: nowPlaying.id.raw)] : null,
      playState: PlayerStateInfo(
        positionTicks: _effectivePositionTicks(),
        canSeek: true,
        isPaused: _isPaused,
        isMuted: _isMuted,
        volumeLevel: _volumeLevel,
        repeatMode: _repeatMode,
      ),
    );
  }

  BaseItemDto? _resolveLocalItem(String itemId) {
    final normalized = _normalizeId(itemId);
    final cached = _remoteItemCache[normalized];
    if (cached != null) return cached;
    final queue = _queueService.getQueue();
    for (final entry in queue.fullQueue) {
      if (_normalizeId(entry.baseItemId.raw) == normalized) {
        return entry.baseItem;
      }
    }
    return null;
  }

  Future<void> _fetchRemoteItem(String itemId) async {
    final normalized = _normalizeId(itemId);
    if (_remoteItemCache.containsKey(normalized) || !_inFlightItemFetches.add(normalized)) {
      return;
    }
    try {
      final fetched = await _jellyfinApiHelper.getItems(itemIds: [BaseItemId(itemId)]);
      if (_disposed) return;
      if (fetched != null && fetched.isNotEmpty) {
        final item = fetched.first;
        _remoteItemCache[normalized] = item;
        if (_activeJellyfinItemId != null && _normalizeId(_activeJellyfinItemId!) == normalized) {
          _nowPlayingItem = item;
          if (!_awaitingPlayConfirmation) {
            _emitState();
          }
        }
      }
    } catch (e) {
      _log.warning("Failed to fetch remote Cast item metadata for $itemId: $e");
    } finally {
      _inFlightItemFetches.remove(normalized);
    }
  }

  static String _normalizeId(String id) => id.replaceAll("-", "").toLowerCase();

  List<GoogleCastMediaItem> _toCastItems(List<BaseItemDto> items) {
    final serverId = _finampUserHelper.currentUser?.serverId ?? "";
    return items.map((item) => GoogleCastMediaItem.fromBaseItemDto(item, serverId: serverId)).toList();
  }

  @override
  Future<bool> probeActivePlayback({Duration timeout = const Duration(milliseconds: 1500)}) async {
    final completer = Completer<bool>();
    late final StreamSubscription<GoogleCastPayload> sub;
    sub = _googleCast.subscribeMediaStatus().listen((payload) {
      final statuses = payload["status"];
      if (statuses is List && statuses.isNotEmpty && statuses.first is Map) {
        final first = statuses.first as Map;
        final state = first["playerState"] as String?;
        if (state == "PLAYING" || state == "PAUSED" || state == "BUFFERING") {
          if (!completer.isCompleted) completer.complete(true);
          return;
        }
      }
      if (!completer.isCompleted) completer.complete(false);
    });
    _googleCast.getMediaStatus();
    try {
      return await completer.future.timeout(timeout, onTimeout: () => false);
    } finally {
      await sub.cancel();
    }
  }

  @override
  Future<void> playQueue(List<FinampQueueItem> items, {Duration? startPosition}) async {
    if (items.isEmpty) return;
    final castItems = _toCastItems(items.map((e) => e.baseItem).toList());
    final startTicks = startPosition == null ? null : startPosition.inMilliseconds * 10000;
    _nowPlayingItem = items.first.baseItem;
    _positionTicks = startTicks ?? 0;
    _isPaused = true;
    _awaitingPlayConfirmation = true;
    _googleCast.playNow(castItems, startPositionTicks: startTicks);
    // Do NOT emit synthetically here: let RemoteSessionService hold its
    // settling/loading state at startPosition until the Cast receiver actually
    // reports PLAYING / playbackstart.
  }

  @override
  Future<bool> replaceUpcomingQueue(List<BaseItemDto> upcomingItems) async => false;

  @override
  Future<void> sendItems(List<BaseItemDto> items, {required bool asNext}) async {
    if (items.isEmpty) return;
    final castItems = _toCastItems(items);
    if (asNext) {
      _googleCast.playNext(castItems);
    } else {
      _googleCast.playLast(castItems);
    }
  }

  @override
  Future<void> playPause() async => _googleCast.togglePause();

  @override
  Future<void> pause() async => _googleCast.pause();

  @override
  Future<void> unpause() async => _googleCast.unpause();

  @override
  Future<void> next() async => _googleCast.nextTrack();

  @override
  Future<void> previous() async => _googleCast.previousTrack();

  @override
  Future<void> stop() async => _googleCast.stop();

  @override
  Future<void> seek(Duration position) async {
    _googleCast.seek(position.inMilliseconds / 1000.0);
  }

  @override
  Future<void> setRepeatMode(String jellyfinRepeatMode) async {
    _repeatMode = jellyfinRepeatMode;
    _googleCast.setRepeatMode(jellyfinRepeatMode);
  }

  @override
  Future<void> setVolume(int level) async {
    final clamped = level.clamp(0, 100);
    _volumeLevel = clamped;
    _googleCast.setVolume(clamped / 100.0);
  }

  @override
  Future<void> disconnect() async {
    if (_disposed) return;
    _disposed = true;
    await _playbackSub?.cancel();
    _playbackSub = null;
    await _mediaStatusSub?.cancel();
    _mediaStatusSub = null;
    await _volumeSub?.cancel();
    _volumeSub = null;
    await _disconnectSub?.cancel();
    _disconnectSub = null;
    await _googleCast.disconnect();
    await _stateController.close();
    await _disconnectController.close();
  }
}
