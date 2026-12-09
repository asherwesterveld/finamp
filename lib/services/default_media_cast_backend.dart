import 'dart:async';

import 'package:cast_plus/cast.dart';
import 'package:finamp/extensions/cast_extensions.dart';
import 'package:finamp/models/finamp_models.dart';
import 'package:finamp/models/google_cast_models.dart';
import 'package:finamp/models/jellyfin_models.dart';
import 'package:finamp/services/finamp_settings_helper.dart';
import 'package:finamp/services/finamp_user_helper.dart';
import 'package:finamp/services/google_cast.dart';
import 'package:finamp/services/jellyfin_api_helper.dart';
import 'package:finamp/services/queue_service.dart';
import 'package:finamp/services/remote_playback_backend.dart';
import 'package:get_it/get_it.dart';
import 'package:logging/logging.dart';

/// [RemotePlaybackBackend] backed by Google Cast's built-in Default Media
/// Receiver (`CC1AD845`) over the standard CastV2 `urn:x-cast:com.google.cast.media`
/// namespace (100% pure-Dart via `cast_plus`, no Google Play Services).
///
/// Compared to [GoogleCastRemoteBackend] (`F007D354` / `jellyfin-chromecast`),
/// this launches in <0.5s, sends Finamp's stream URLs directly without extra
/// Jellyfin API round-trips from the speaker, and uses native Cast queue
/// commands (`QUEUE_LOAD`, `QUEUE_UPDATE`, `QUEUE_INSERT`).
class DefaultMediaCastBackend implements RemotePlaybackBackend {
  DefaultMediaCastBackend({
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

  static String sessionIdFor(CastDevice device) => "${GoogleCastRemoteBackend.idPrefix}${device.id}";

  /// Cast Default Media Receiver caps QUEUE_LOAD payload sizes; keep batches
  /// comfortably within CastV2's 64KB message limit.
  static const int _maxQueueLoadItems = 50;

  final _log = Logger("DefaultMediaCastBackend");
  final GoogleCast _googleCast;
  final CastDevice _device;
  final QueueService _queueService;
  final FinampUserHelper _finampUserHelper;
  final JellyfinApiHelper _jellyfinApiHelper;

  final _stateController = StreamController<SessionInfo>.broadcast();
  final _disconnectController = StreamController<void>.broadcast();
  final Map<String, BaseItemDto> _remoteItemCache = {};
  final Set<String> _inFlightItemFetches = {};

  StreamSubscription<GoogleCastPayload>? _mediaStatusSub;
  StreamSubscription<GoogleCastReceiverVolume>? _volumeSub;
  StreamSubscription<void>? _disconnectSub;

  int? _mediaSessionId;
  int? _currentCastQueueItemId;
  List<int> _castQueueItemIds = const [];
  List<QueueItem> _remoteQueueItems = const [];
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

  void _handleMediaStatus(GoogleCastPayload payload) {
    if (_disposed) return;
    final statuses = payload["status"];
    if (statuses is! List || statuses.isEmpty || statuses.first is! Map) {
      if (!_awaitingPlayConfirmation && _nowPlayingItem != null) {
        _mediaSessionId = null;
        _nowPlayingItem = null;
        _positionTicks = null;
        _isPaused = true;
        _emitState();
      }
      return;
    }

    final status = Map<String, dynamic>.from(statuses.first as Map);
    final rawSessionId = status["mediaSessionId"];
    if (rawSessionId is num) {
      _mediaSessionId = rawSessionId.toInt();
    }

    final rawCurrentItemId = status["currentItemId"];
    if (rawCurrentItemId is num) {
      _currentCastQueueItemId = rawCurrentItemId.toInt();
    }

    final rawItems = status["items"];
    if (rawItems is List) {
      final parsedCastIds = <int>[];
      final parsedQueueItems = <QueueItem>[];
      for (final entry in rawItems.whereType<Map<dynamic, dynamic>>()) {
        final rawId = entry["itemId"];
        if (rawId is num) {
          parsedCastIds.add(rawId.toInt());
        }
        final itemMedia = entry["media"];
        if (itemMedia is Map) {
          final customData = itemMedia["customData"];
          if (customData is Map && customData["itemId"] is String) {
            parsedQueueItems.add(
              QueueItem(
                id: customData["itemId"] as String,
                playlistItemId: rawId is num ? "cast_${rawId.toInt()}" : null,
              ),
            );
          }
        }
      }
      _castQueueItemIds = parsedCastIds;
      if (parsedQueueItems.isNotEmpty) {
        _remoteQueueItems = parsedQueueItems;
      }
    }

    final playerState = status["playerState"] as String?;
    final idleReason = status["idleReason"] as String?;
    final castRepeat = status["repeatMode"] as String?;
    if (castRepeat != null) {
      _repeatMode = _castRepeatToJellyfin(castRepeat);
    }

    final media = status["media"];
    String? jellyfinItemId;
    if (media is Map) {
      final customData = media["customData"];
      if (customData is Map && customData["itemId"] is String) {
        jellyfinItemId = customData["itemId"] as String;
      }
    }

    if (playerState == "PLAYING" || playerState == "PAUSED") {
      final prevItemId = _nowPlayingItem?.id.raw;
      if (jellyfinItemId != null) {
        _activeJellyfinItemId = jellyfinItemId;
        final resolved = _resolveLocalItem(jellyfinItemId);
        if (resolved != null) {
          _nowPlayingItem = resolved;
        } else {
          // Cross-device rejoin: another controller started this Cast session
          // with a track that isn't in this device's local queue. Fetch its
          // full Jellyfin metadata so the Now Playing UI updates cleanly.
          unawaited(_fetchRemoteItem(jellyfinItemId));
        }
      }
      final trackChanged = jellyfinItemId != null && prevItemId != null && _normalizeId(jellyfinItemId) != _normalizeId(prevItemId);
      final currentTime = status["currentTime"];
      if (currentTime is num) {
        final reportedTicks = (currentTime * ticksPerSecond).round();
        final currentEffective = _effectivePositionTicks();
        // Cast receivers often emit 2-3 `PLAYING` status messages with
        // `currentTime: 0` during the first ~1.5s while the audio pipeline
        // primes; ignore small backwards regressions on the same playing track
        // so the progress bar doesn't flicker between 0:00 and 0:01.
        final isStartJitter = !trackChanged &&
            !_isPaused &&
            playerState == "PLAYING" &&
            currentEffective != null &&
            reportedTicks < currentEffective &&
            (currentEffective - reportedTicks) < 25000000; // 2.5s
        if (!isStartJitter) {
          _positionTicks = reportedTicks;
          _positionUpdatedAt = DateTime.now();
        }
      }
      _isPaused = playerState == "PAUSED";
      if (_awaitingPlayConfirmation && playerState == "PLAYING") {
        _awaitingPlayConfirmation = false;
      }
      if (!_awaitingPlayConfirmation) {
        _emitState();
      }
    } else if (playerState == "IDLE" && idleReason == "FINISHED") {
      if (!_awaitingPlayConfirmation) {
        _nowPlayingItem = null;
        _positionTicks = null;
        _isPaused = true;
        _emitState();
      }
    } else if (playerState == "IDLE" && idleReason == "ERROR") {
      _log.warning("Default Media Receiver reported playback ERROR: $status");
      _awaitingPlayConfirmation = false;
      _isPaused = true;
      _emitState();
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
    if (!_awaitingPlayConfirmation) {
      _emitState();
    }
  }

  void _emitState() {
    if (_disposed || _stateController.isClosed) return;
    _stateController.add(buildInitialSessionInfo());
  }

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

  SessionInfo buildInitialSessionInfo() {
    final user = _finampUserHelper.currentUser;
    final nowIso = DateTime.now().toUtc().toIso8601String();
    final nowPlaying = _nowPlayingItem;
    final effectiveQueue = _remoteQueueItems.isNotEmpty
        ? _remoteQueueItems
        : (nowPlaying != null
            ? [
                QueueItem(
                  id: nowPlaying.id.raw,
                  playlistItemId: _currentCastQueueItemId != null
                      ? "cast_$_currentCastQueueItemId"
                      : null,
                ),
              ]
            : null);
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
      nowPlayingQueue: effectiveQueue,
      playlistItemId: _currentCastQueueItemId != null
          ? "cast_$_currentCastQueueItemId"
          : null,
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

  static String _jellyfinRepeatToCast(String repeatMode) => switch (repeatMode) {
    "RepeatAll" => "REPEAT_ALL",
    "RepeatOne" => "REPEAT_SINGLE",
    _ => "REPEAT_OFF",
  };

  static String _castRepeatToJellyfin(String repeatMode) => switch (repeatMode) {
    "REPEAT_ALL" || "REPEAT_ALL_AND_SHUFFLE" => "RepeatAll",
    "REPEAT_SINGLE" => "RepeatOne",
    _ => "RepeatNone",
  };

  static const _directPlayMimeByContainer = <String, String>{
    "flac": "audio/flac",
    "mp3": "audio/mpeg",
    "aac": "audio/aac",
    "m4a": "audio/mp4",
    "mp4": "audio/mp4",
    "ogg": "audio/ogg",
    "opus": "audio/ogg",
    "wav": "audio/wav",
    "webm": "audio/webm",
  };

  Map<String, dynamic> _buildQueueItem(BaseItemDto item, {Duration? startPosition}) {
    final user = _finampUserHelper.currentUser!;
    final baseUri = Uri.parse(user.baseURL);
    final container = item.container?.toLowerCase();
    final directMime = container == null ? null : _directPlayMimeByContainer[container];
    final shouldTranscode = FinampSettingsHelper.finampSettings.shouldTranscode || directMime == null;

    final String contentType;
    final List<String> pathSegments;
    final Map<String, String> queryParams = Map<String, String>.from(baseUri.queryParameters);
    queryParams["api_key"] = user.accessToken;

    if (shouldTranscode) {
      pathSegments = [...baseUri.pathSegments, "Audio", item.id.raw, "stream.mp3"];
      queryParams["audioCodec"] = "mp3";
      queryParams["audioBitRate"] = FinampSettingsHelper.finampSettings.transcodeBitrate.toString();
      contentType = "audio/mpeg";
    } else {
      pathSegments = [...baseUri.pathSegments, "Audio", item.id.raw, "stream.$container"];
      queryParams["static"] = "true";
      queryParams["mediaSourceId"] = item.id.raw;
      contentType = directMime;
    }

    final streamUri = baseUri.replace(pathSegments: pathSegments, queryParameters: queryParams);

    final imageItemId = item.albumPrimaryImageTag != null && item.albumId != null
        ? item.albumId!.raw
        : item.id.raw;
    final imageTag = item.albumPrimaryImageTag ?? item.imageTags?["Primary"];
    final imageUrl = imageTag != null
        ? baseUri
              .replace(
                pathSegments: [...baseUri.pathSegments, "Items", imageItemId, "Images", "Primary"],
                queryParameters: {"tag": imageTag},
              )
              .toString()
        : null;

    final durationSeconds = item.runTimeTicks != null ? item.runTimeTicks! / ticksPerSecond : null;

    return {
      "autoplay": true,
      "preloadTime": 5,
      if (startPosition != null && startPosition > Duration.zero)
        "startTime": startPosition.inMilliseconds / 1000.0,
      "media": {
        "contentId": streamUri.toString(),
        "streamType": "BUFFERED",
        "contentType": contentType,
        if (durationSeconds != null) "duration": durationSeconds,
        "metadata": {
          "metadataType": 3, // MUSIC_TRACK
          "title": item.name ?? "",
          if (item.artists != null && item.artists!.isNotEmpty) "artist": item.artists!.join(", "),
          if (item.album != null) "albumName": item.album,
          if (item.albumArtist != null) "albumArtist": item.albumArtist,
          if (item.indexNumber != null) "trackNumber": item.indexNumber,
          if (item.parentIndexNumber != null) "discNumber": item.parentIndexNumber,
          if (imageUrl != null)
            "images": [
              {"url": imageUrl},
            ],
        },
        "customData": {"itemId": item.id.raw},
      },
    };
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
    final capped = items.take(_maxQueueLoadItems).toList();
    final castItems = <Map<String, dynamic>>[
      for (var i = 0; i < capped.length; i++)
        _buildQueueItem(capped[i].baseItem, startPosition: i == 0 ? startPosition : null),
    ];

    final loopMode = _queueService.loopMode;
    final repeatMode = switch (loopMode) {
      FinampLoopMode.all => "REPEAT_ALL",
      FinampLoopMode.one => "REPEAT_SINGLE",
      FinampLoopMode.none => "REPEAT_OFF",
    };

    _nowPlayingItem = capped.first.baseItem;
    _positionTicks = startPosition == null ? 0 : startPosition.inMilliseconds * 10000;
    _isPaused = true;
    _awaitingPlayConfirmation = true;

    _googleCast.sendMediaMessage("QUEUE_LOAD", {
      "items": castItems,
      "startIndex": 0,
      "repeatMode": repeatMode,
    });
  }

  Future<List<int>> _fetchAllCastQueueItemIds(int sessionId) async {
    final completer = Completer<List<int>>();
    late final StreamSubscription<GoogleCastPayload> sub;
    sub = _googleCast.subscribeRawType("QUEUE_ITEM_IDS").listen((payload) {
      final raw = payload["itemIds"];
      if (raw is List) {
        final ids = raw.whereType<num>().map((e) => e.toInt()).toList();
        if (!completer.isCompleted) completer.complete(ids);
      }
    });
    _googleCast.sendMediaMessage("QUEUE_GET_ITEM_IDS", {"mediaSessionId": sessionId});
    try {
      return await completer.future.timeout(const Duration(seconds: 2), onTimeout: () => _castQueueItemIds);
    } finally {
      await sub.cancel();
    }
  }

  @override
  Future<bool> replaceUpcomingQueue(List<BaseItemDto> upcomingItems) async {
    final sessionId = _mediaSessionId;
    final currentCastId = _currentCastQueueItemId;
    if (sessionId == null || currentCastId == null) return false;
    final allIds = await _fetchAllCastQueueItemIds(sessionId);
    final currentIdx = allIds.indexOf(currentCastId);
    if (currentIdx == -1) return false;

    final staleUpcomingIds = allIds.sublist(currentIdx + 1);
    if (staleUpcomingIds.isNotEmpty) {
      _googleCast.sendMediaMessage("QUEUE_REMOVE", {
        "mediaSessionId": sessionId,
        "itemIds": staleUpcomingIds,
      });
    }

    if (upcomingItems.isNotEmpty) {
      final newItems = upcomingItems.take(_maxQueueLoadItems - 1).map(_buildQueueItem).toList();
      _googleCast.sendMediaMessage("QUEUE_INSERT", {
        "mediaSessionId": sessionId,
        "items": newItems,
      });
    }
    return true;
  }

  @override
  Future<void> sendItems(List<BaseItemDto> items, {required bool asNext}) async {
    final sessionId = _mediaSessionId;
    if (sessionId == null || items.isEmpty) return;
    final castItems = items.take(_maxQueueLoadItems).map(_buildQueueItem).toList();

    int? insertBefore;
    if (asNext && _currentCastQueueItemId != null) {
      final idx = _castQueueItemIds.indexOf(_currentCastQueueItemId!);
      if (idx != -1 && idx + 1 < _castQueueItemIds.length) {
        insertBefore = _castQueueItemIds[idx + 1];
      }
    }

    _googleCast.sendMediaMessage("QUEUE_INSERT", {
      "mediaSessionId": sessionId,
      "items": castItems,
      if (insertBefore != null) "insertBefore": insertBefore,
    });
  }

  @override
  Future<void> playPause() async {
    if (_isPaused) {
      await unpause();
    } else {
      await pause();
    }
  }

  @override
  Future<void> pause() async {
    final sessionId = _mediaSessionId;
    if (sessionId == null) return;
    _googleCast.sendMediaMessage("PAUSE", {"mediaSessionId": sessionId});
  }

  @override
  Future<void> unpause() async {
    final sessionId = _mediaSessionId;
    if (sessionId == null) return;
    _googleCast.sendMediaMessage("PLAY", {"mediaSessionId": sessionId});
  }

  @override
  Future<void> next() async {
    final sessionId = _mediaSessionId;
    if (sessionId == null) return;
    _positionTicks = 0;
    _positionUpdatedAt = null;
    _googleCast.sendMediaMessage("QUEUE_UPDATE", {"mediaSessionId": sessionId, "jump": 1});
  }

  @override
  Future<void> previous() async {
    final sessionId = _mediaSessionId;
    if (sessionId == null) return;
    _positionTicks = 0;
    _positionUpdatedAt = null;
    _googleCast.sendMediaMessage("QUEUE_UPDATE", {"mediaSessionId": sessionId, "jump": -1});
  }

  @override
  Future<void> stop() async {
    final sessionId = _mediaSessionId;
    if (sessionId == null) return;
    _googleCast.sendMediaMessage("STOP", {"mediaSessionId": sessionId});
  }

  @override
  Future<void> seek(Duration position) async {
    final sessionId = _mediaSessionId;
    if (sessionId == null) return;
    _positionTicks = position.inMilliseconds * 10000;
    _positionUpdatedAt = DateTime.now();
    _googleCast.sendMediaMessage("SEEK", {
      "mediaSessionId": sessionId,
      "currentTime": position.inMilliseconds / 1000.0,
    });
  }

  @override
  Future<void> setRepeatMode(String jellyfinRepeatMode) async {
    _repeatMode = jellyfinRepeatMode;
    final sessionId = _mediaSessionId;
    if (sessionId == null) return;
    _googleCast.sendMediaMessage("QUEUE_UPDATE", {
      "mediaSessionId": sessionId,
      "repeatMode": _jellyfinRepeatToCast(jellyfinRepeatMode),
    });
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
