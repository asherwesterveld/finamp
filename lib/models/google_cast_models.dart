import 'package:finamp/models/jellyfin_models.dart';

typedef GoogleCastPayload = Map<String, dynamic>;

/// Playback progress/state event emitted by the jellyfin-chromecast receiver
/// over the `urn:x-cast:com.connectsdk` channel.
///
/// Ref: https://github.com/jellyfin/jellyfin-chromecast/blob/f8e263eaf02b57e495330f5022b0e6b58918928b/src/helpers.ts#L112
class GoogleCastPlaybackProgress {
  const GoogleCastPlaybackProgress({
    required this.eventType,
    this.itemId,
    required this.isPaused,
    required this.isMuted,
    this.positionTicks,
    this.volumeLevel,
    this.repeatMode,
    this.nextMediaType,
  });

  /// The raw Cast message type (e.g. `playbackprogress`, `playbackstart`,
  /// `playbackstop`, `playstatechange`, `repeatmodechange`, `volumechange`).
  final String eventType;
  final String? itemId;
  final bool isPaused;
  final bool isMuted;
  final int? positionTicks;
  final int? volumeLevel;
  final String? repeatMode;
  final String? nextMediaType;

  factory GoogleCastPlaybackProgress.fromMessage(String eventType, GoogleCastPayload data) {
    final rawPlayState = data["PlayState"];
    final playState = rawPlayState is Map ? Map<String, dynamic>.from(rawPlayState) : const <String, dynamic>{};

    final rawItemId = data["ItemId"] ?? playState["ItemId"];
    final itemId = rawItemId is String && rawItemId.isNotEmpty ? rawItemId : null;

    final rawTicks = playState["PositionTicks"];
    final positionTicks = rawTicks is num ? rawTicks.round() : null;

    final rawVolume = playState["VolumeLevel"];
    final volumeLevel = rawVolume is num ? rawVolume.round() : null;

    return GoogleCastPlaybackProgress(
      eventType: eventType,
      itemId: itemId,
      isPaused: playState["IsPaused"] == true,
      isMuted: playState["IsMuted"] == true,
      positionTicks: positionTicks,
      volumeLevel: volumeLevel,
      repeatMode: playState["RepeatMode"] as String?,
      nextMediaType: data["NextMediaType"] as String?,
    );
  }
}

/// Minimal Jellyfin BaseItemDto payload expected by the jellyfin-chromecast
/// receiver for `PlayNow` / `PlayNext` / `PlayLast` commands.
///
/// Ref: https://github.com/jellyfin/jellyfin-web/blob/ed4417b7de88bce02992f0ab91cde230c05d9fed/src/plugins/chromecastPlayer/plugin.js#L306
class GoogleCastMediaItem {
  const GoogleCastMediaItem({
    required this.id,
    required this.serverId,
    required this.name,
    required this.type,
    required this.mediaType,
    required this.isFolder,
  });

  final String id;
  final String serverId;
  final String name;
  final String type;
  final String mediaType;
  final bool isFolder;

  factory GoogleCastMediaItem.fromBaseItemDto(BaseItemDto item, {required String serverId}) {
    return GoogleCastMediaItem(
      id: item.id.raw,
      serverId: item.serverId ?? serverId,
      name: item.name ?? "",
      type: item.type ?? "Audio",
      mediaType: item.mediaType ?? "Audio",
      isFolder: item.isFolder ?? false,
    );
  }

  GoogleCastPayload toJson() => {
    "Id": id,
    "ServerId": serverId,
    "Name": name,
    "Type": type,
    "MediaType": mediaType,
    "IsFolder": isFolder,
  };
}

class GoogleCastReceiverVolume {
  const GoogleCastReceiverVolume({this.level, this.muted});

  /// Receiver volume level in `0.0..1.0`.
  final double? level;
  final bool? muted;

  factory GoogleCastReceiverVolume.fromJson(GoogleCastPayload json) {
    final rawLevel = json["level"];
    return GoogleCastReceiverVolume(
      level: rawLevel is num ? rawLevel.toDouble() : null,
      muted: json["muted"] as bool?,
    );
  }

  GoogleCastPayload toJson() => {
    if (level != null) "level": level,
    if (muted != null) "muted": muted,
  };
}

class GoogleCastReceiverStatus {
  const GoogleCastReceiverStatus({required this.volume});

  final GoogleCastReceiverVolume volume;

  factory GoogleCastReceiverStatus.fromJson(GoogleCastPayload json) {
    final rawVolume = json["volume"];
    final volumeMap = rawVolume is Map ? Map<String, dynamic>.from(rawVolume) : const <String, dynamic>{};
    return GoogleCastReceiverStatus(volume: GoogleCastReceiverVolume.fromJson(volumeMap));
  }
}
