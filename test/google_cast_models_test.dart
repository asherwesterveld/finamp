import 'package:finamp/models/google_cast_models.dart';
import 'package:finamp/models/jellyfin_models.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  group('GoogleCastPlaybackProgress.fromMessage', () {
    test('parses complete playbackprogress payload', () {
      final progress = GoogleCastPlaybackProgress.fromMessage('playbackprogress', {
        'ItemId': 'abc123',
        'NextMediaType': 'Audio',
        'PlayState': {
          'PositionTicks': 123450000,
          'IsPaused': false,
          'IsMuted': false,
          'VolumeLevel': 75,
          'RepeatMode': 'RepeatAll',
        },
      });

      expect(progress.eventType, 'playbackprogress');
      expect(progress.itemId, 'abc123');
      expect(progress.positionTicks, 123450000);
      expect(progress.isPaused, isFalse);
      expect(progress.isMuted, isFalse);
      expect(progress.volumeLevel, 75);
      expect(progress.repeatMode, 'RepeatAll');
      expect(progress.nextMediaType, 'Audio');
    });

    test('handles sparse playbackstop payload without throwing', () {
      final progress = GoogleCastPlaybackProgress.fromMessage('playbackstop', {});

      expect(progress.eventType, 'playbackstop');
      expect(progress.itemId, isNull);
      expect(progress.positionTicks, isNull);
      expect(progress.isPaused, isFalse);
      expect(progress.isMuted, isFalse);
      expect(progress.volumeLevel, isNull);
      expect(progress.repeatMode, isNull);
    });

    test('handles double PositionTicks and VolumeLevel safely', () {
      final progress = GoogleCastPlaybackProgress.fromMessage('playbackprogress', {
        'ItemId': 'track-1',
        'PlayState': {'PositionTicks': 50000000.4, 'VolumeLevel': 42.6, 'IsPaused': true},
      });

      expect(progress.positionTicks, 50000000);
      expect(progress.volumeLevel, 43);
      expect(progress.isPaused, isTrue);
    });
  });

  group('GoogleCastMediaItem', () {
    test('serializes PascalCase keys expected by jellyfin-chromecast', () {
      final dto = BaseItemDto(
        id: const BaseItemId('item-42'),
        serverId: 'srv-1',
        name: 'Test Song',
        type: 'Audio',
        mediaType: 'Audio',
        isFolder: false,
      );

      final item = GoogleCastMediaItem.fromBaseItemDto(dto, serverId: 'fallback-srv');
      expect(item.toJson(), {
        'Id': 'item-42',
        'ServerId': 'srv-1',
        'Name': 'Test Song',
        'Type': 'Audio',
        'MediaType': 'Audio',
        'IsFolder': false,
      });
    });

    test('falls back to provided serverId and Audio defaults', () {
      final dto = BaseItemDto(id: const BaseItemId('item-99'));
      final item = GoogleCastMediaItem.fromBaseItemDto(dto, serverId: 'srv-fallback');

      expect(item.toJson(), {
        'Id': 'item-99',
        'ServerId': 'srv-fallback',
        'Name': '',
        'Type': 'Audio',
        'MediaType': 'Audio',
        'IsFolder': false,
      });
    });
  });

  group('GoogleCastReceiverStatus', () {
    test('parses RECEIVER_STATUS volume block', () {
      final status = GoogleCastReceiverStatus.fromJson({
        'volume': {'level': 0.65, 'muted': false},
      });

      expect(status.volume.level, closeTo(0.65, 1e-6));
      expect(status.volume.muted, isFalse);
    });

    test('omits null fields in GoogleCastReceiverVolume.toJson', () {
      expect(const GoogleCastReceiverVolume(level: 0.5).toJson(), {'level': 0.5});
      expect(const GoogleCastReceiverVolume(muted: true).toJson(), {'muted': true});
      expect(const GoogleCastReceiverVolume().toJson(), isEmpty);
    });
  });
}
