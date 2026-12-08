package com.unicornsonlsd.finamp

import android.media.MediaRoute2Info
import android.media.MediaRoute2ProviderService
import android.media.MediaRouter2
import android.media.RouteDiscoveryPreference
import android.media.RoutingSessionInfo
import android.os.Build
import android.os.Bundle
import android.util.Log
import androidx.annotation.RequiresApi
import java.lang.ref.WeakReference

/**
 * Pure-AOSP Android MediaRoute2ProviderService (API 30+, no Google Play
 * Services) that publishes Finamp's active remote playback target (Google Cast
 * or Jellyfin Play On) to Android's SystemUI Media Card & Output Switcher so
 * the system media control shows the remote speaker name and volume slider
 * instead of "This phone".
 */
@RequiresApi(Build.VERSION_CODES.R)
class FinampMediaRoute2ProviderService : MediaRoute2ProviderService() {

    data class RemoteRouteState(
        val id: String,
        val name: String,
        val volume: Int,
    )

    interface Listener {
        fun onSystemRemoteVolumeChanged(volume: Int)
        fun onSystemRemoteReleased()
    }

    companion object {
        private const val TAG = "FinampMediaRoute2"
        const val FEATURE_REMOTE_PLAYBACK = "com.unicornsonlsd.finamp.REMOTE_PLAYBACK"

        @Volatile
        private var instanceRef: WeakReference<FinampMediaRoute2ProviderService>? = null

        @Volatile
        private var currentRoute: RemoteRouteState? = null

        @Volatile
        private var activeSessionId: String? = null

        @Volatile
        var listener: Listener? = null

        fun setRemoteRoute(id: String, name: String, volume: Int) {
            val clamped = volume.coerceIn(0, 100)
            val prev = currentRoute
            currentRoute = RemoteRouteState(id = id, name = name, volume = clamped)
            val service = instanceRef?.get() ?: return
            service.publishCurrentRoute()
            if (prev != null && prev.id == id) {
                service.updateActiveSessionVolume(clamped)
            }
        }

        fun clearRemoteRoute() {
            currentRoute = null
            val service = instanceRef?.get() ?: return
            service.releaseActiveSessionInternal()
            service.publishCurrentRoute()
        }
    }

    override fun onCreate() {
        super.onCreate()
        instanceRef = WeakReference(this)
        publishCurrentRoute()
    }

    override fun onDestroy() {
        releaseActiveSessionInternal()
        if (instanceRef?.get() === this) {
            instanceRef = null
        }
        super.onDestroy()
    }

    private fun publishCurrentRoute() {
        val route = currentRoute
        if (route == null) {
            notifyRoutes(emptyList())
            return
        }
        val builder = MediaRoute2Info.Builder(route.id, route.name)
            .addFeature(FEATURE_REMOTE_PLAYBACK)
            .setConnectionState(MediaRoute2Info.CONNECTION_STATE_CONNECTED)
            .setVolumeHandling(MediaRoute2Info.PLAYBACK_VOLUME_VARIABLE)
            .setVolumeMax(100)
            .setVolume(route.volume)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            builder.setType(MediaRoute2Info.TYPE_REMOTE_SPEAKER)
        }
        notifyRoutes(listOf(builder.build()))
    }

    private fun updateActiveSessionVolume(volume: Int) {
        val sessionId = activeSessionId ?: return
        val route = currentRoute ?: return
        val session = RoutingSessionInfo.Builder(sessionId, packageName)
            .setName(route.name)
            .addSelectedRoute(route.id)
            .setVolumeHandling(MediaRoute2Info.PLAYBACK_VOLUME_VARIABLE)
            .setVolumeMax(100)
            .setVolume(volume)
            .build()
        notifySessionUpdated(session)
    }

    private fun releaseActiveSessionInternal() {
        val sessionId = activeSessionId ?: return
        activeSessionId = null
        try {
            notifySessionReleased(sessionId)
        } catch (e: Exception) {
            Log.w(TAG, "Failed to release routing session $sessionId", e)
        }
    }

    override fun onCreateSession(
        requestId: Long,
        packageName: String,
        routeId: String,
        sessionHints: Bundle?,
    ) {
        val route = currentRoute
        if (route == null || route.id != routeId) {
            notifyRequestFailed(requestId, REASON_ROUTE_NOT_AVAILABLE)
            return
        }
        val sessionId = "finamp-remote-${route.id}"
        activeSessionId = sessionId
        val session = RoutingSessionInfo.Builder(sessionId, packageName)
            .setName(route.name)
            .addSelectedRoute(route.id)
            .setVolumeHandling(MediaRoute2Info.PLAYBACK_VOLUME_VARIABLE)
            .setVolumeMax(100)
            .setVolume(route.volume)
            .build()
        Log.i(TAG, "Created MediaRouter2 routing session $sessionId for '${route.name}'")
        notifySessionCreated(requestId, session)
    }

    override fun onReleaseSession(requestId: Long, sessionId: String) {
        if (activeSessionId == sessionId) {
            activeSessionId = null
        }
        notifySessionReleased(sessionId)
        // Only notify Flutter to disconnect if the user released the session
        // from Android's SystemUI Output Switcher (currentRoute is still set).
        if (currentRoute != null) {
            Log.i(TAG, "SystemUI released routing session $sessionId; notifying Flutter to disconnect")
            currentRoute = null
            publishCurrentRoute()
            listener?.onSystemRemoteReleased()
        }
    }

    override fun onSelectRoute(requestId: Long, sessionId: String, routeId: String) {
        notifyRequestFailed(requestId, REASON_REJECTED)
    }

    override fun onDeselectRoute(requestId: Long, sessionId: String, routeId: String) {
        notifyRequestFailed(requestId, REASON_REJECTED)
    }

    override fun onTransferToRoute(requestId: Long, sessionId: String, routeId: String) {
        notifyRequestFailed(requestId, REASON_REJECTED)
    }

    override fun onSetRouteVolume(requestId: Long, routeId: String, volume: Int) {
        val clamped = volume.coerceIn(0, 100)
        val route = currentRoute
        if (route != null && route.id == routeId) {
            currentRoute = route.copy(volume = clamped)
            publishCurrentRoute()
            updateActiveSessionVolume(clamped)
            listener?.onSystemRemoteVolumeChanged(clamped)
        }
    }

    override fun onSetSessionVolume(requestId: Long, sessionId: String, volume: Int) {
        val clamped = volume.coerceIn(0, 100)
        val route = currentRoute
        if (route != null && activeSessionId == sessionId) {
            currentRoute = route.copy(volume = clamped)
            publishCurrentRoute()
            updateActiveSessionVolume(clamped)
            listener?.onSystemRemoteVolumeChanged(clamped)
        }
    }
}

/**
 * Helper used by [MainActivity] on Android 11+ (API 30+) to transfer Finamp's
 * app-level [MediaRouter2] onto the route published by
 * [FinampMediaRoute2ProviderService] whenever remote playback starts, and back
 * to the system route on disconnect.
 */
@RequiresApi(Build.VERSION_CODES.R)
class FinampMediaRouter2Bridge(
    private val router2: MediaRouter2,
    private val mainExecutor: java.util.concurrent.Executor,
) {
    private var pendingTargetRouteId: String? = null
    private var registered = false

    private val routeCallback = object : MediaRouter2.RouteCallback() {
        override fun onRoutesAdded(routes: MutableList<MediaRoute2Info>) = tryTransferPending(routes)
        override fun onRoutesChanged(routes: MutableList<MediaRoute2Info>) = tryTransferPending(routes)
    }

    private fun ensureRegistered() {
        if (registered) return
        registered = true
        val pref = RouteDiscoveryPreference.Builder(
            listOf(FinampMediaRoute2ProviderService.FEATURE_REMOTE_PLAYBACK),
            /* activeScan = */ true,
        ).build()
        router2.registerRouteCallback(mainExecutor, routeCallback, pref)
    }

    private fun tryTransferPending(routes: List<MediaRoute2Info>) {
        val targetId = pendingTargetRouteId ?: return
        val match = routes.firstOrNull {
            it.id == targetId || it.id.endsWith(":$targetId")
        } ?: return
        pendingTargetRouteId = null
        router2.transferTo(match)
    }

    fun activateRemoteRoute(id: String, name: String, volume: Int) {
        ensureRegistered()
        FinampMediaRoute2ProviderService.setRemoteRoute(id, name, volume)
        pendingTargetRouteId = id
        tryTransferPending(router2.routes)
    }

    fun clearRemoteRoute() {
        pendingTargetRouteId = null
        FinampMediaRoute2ProviderService.clearRemoteRoute()
        val systemRoute = router2.systemController.selectedRoutes.firstOrNull()
        if (systemRoute != null) {
            router2.transferTo(systemRoute)
        }
    }

    fun dispose() {
        if (registered) {
            registered = false
            router2.unregisterRouteCallback(routeCallback)
        }
    }
}
