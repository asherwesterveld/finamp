import 'dart:io';

import 'package:finamp/components/finamp_app_bar_back_button.dart';
import 'package:finamp/components/PlaybackReportingSettingsScreen/discord_rpc_icon_selector.dart';
import 'package:finamp/components/PlaybackReportingSettingsScreen/enabled_discord_rpc.dart';
import 'package:finamp/l10n/app_localizations.dart';
import 'package:finamp/services/finamp_settings_helper.dart';
import 'package:finamp/services/google_cast.dart';
import 'package:finamp/services/remote_session_service.dart';
import 'package:flutter/material.dart';
import 'package:get_it/get_it.dart';

import '../components/PlaybackReportingSettingsScreen/enable_playon_toggle.dart';
import '../components/PlaybackReportingSettingsScreen/periodic_playback_session_update_frequency_editor.dart';
import '../components/PlaybackReportingSettingsScreen/play_on_reconnection_delay_editor.dart';
import '../components/PlaybackReportingSettingsScreen/play_on_stale_delay_editor.dart';
import '../components/PlaybackReportingSettingsScreen/report_queue_to_server_toggle.dart';

class PlaybackReportingSettingsScreen extends StatefulWidget {
  const PlaybackReportingSettingsScreen({super.key});
  static const routeName = "/settings/playback-reporting";
  @override
  State<PlaybackReportingSettingsScreen> createState() => _PlaybackReportingSettingsScreenState();
}

class _PlaybackReportingSettingsScreenState extends State<PlaybackReportingSettingsScreen> {
  @override
  Widget build(BuildContext context) {
    bool hasRpcSupport = Platform.isWindows || Platform.isMacOS || Platform.isLinux;

    return Scaffold(
      appBar: AppBar(
        title: Text(AppLocalizations.of(context)!.playbackReportingSettingsTitle),
        leading: FinampAppBarBackButton(),
        actions: [
          FinampSettingsHelper.makeSettingsResetButtonWithDialog(context, () {
            setState(() {
              FinampSettingsHelper.resetPlaybackReportingSettings();
            });
          }),
        ],
      ),
      body: ListView(
        padding: const EdgeInsets.only(bottom: 200.0),
        children: [
          const EnablePlayonToggle(),
          const _GoogleCastReceiverModeToggle(),
          const PeriodicPlaybackSessionUpdateFrequencyEditor(),
          const ReportQueueToServerToggle(),
          const PlayOnStaleDelayEditor(),
          const PlayOnReconnectionDelayEditor(),
          if (hasRpcSupport) const Divider(),
          if (hasRpcSupport) const EnabledDiscordRpc(),
          if (hasRpcSupport) const DiscordRpcIconSelector(),
        ],
      ),
    );
  }
}

class _GoogleCastReceiverModeToggle extends StatelessWidget {
  const _GoogleCastReceiverModeToggle();

  @override
  Widget build(BuildContext context) {
    final googleCast = GetIt.instance<GoogleCast>();
    return ValueListenableBuilder<GoogleCastReceiverMode>(
      valueListenable: googleCast.receiverMode,
      builder: (context, mode, _) {
        final useDefault = mode == GoogleCastReceiverMode.defaultMediaReceiver;
        return SwitchListTile.adaptive(
          title: const Text("Google Cast: Default Media Receiver (CC1AD845)"),
          subtitle: Text(
            useDefault
                ? "Fast connect (<0.5s) & native Cast queue via CC1AD845. Turn off to use Jellyfin Cast receiver (F007D354)."
                : "Using Jellyfin Cast receiver (F007D354) — branded screen & Jellyfin Dashboard session.",
          ),
          value: useDefault,
          onChanged: (value) async {
            final nextMode = value
                ? GoogleCastReceiverMode.defaultMediaReceiver
                : GoogleCastReceiverMode.jellyfinReceiver;
            final remote = GetIt.instance<RemoteSessionService>();
            if (remote.isGoogleCast) {
              await remote.disconnect();
            }
            await googleCast.setReceiverMode(nextMode);
          },
        );
      },
    );
  }
}
