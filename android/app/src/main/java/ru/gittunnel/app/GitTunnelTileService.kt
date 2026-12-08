package ru.gittunnel.app

import android.app.PendingIntent
import android.content.Intent
import android.net.VpnService
import android.os.Build
import android.service.quicksettings.Tile
import android.service.quicksettings.TileService
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch

/**
 * Android Quick Settings Tile (шторка уведомлений):
 * позволяет включать и выключать GitTunnel на лету поверх Telegram / YouTube!
 */
class GitTunnelTileService : TileService() {

    private var scope: CoroutineScope? = null

    override fun onStartListening() {
        super.onStartListening()
        scope?.cancel()
        scope = CoroutineScope(SupervisorJob() + Dispatchers.Main).apply {
            launch {
                TunnelState.state.collect { st ->
                    updateTile(st.status)
                }
            }
        }
    }

    override fun onStopListening() {
        scope?.cancel()
        scope = null
        super.onStopListening()
    }

    override fun onClick() {
        super.onClick()
        val cur = TunnelState.state.value.status
        if (cur == ConnectionStatus.CONNECTED || cur == ConnectionStatus.CONNECTING) {
            val stop = Intent(this, GitTunnelVpnService::class.java).apply {
                action = GitTunnelVpnService.ACTION_STOP
            }
            startService(stop)
            return
        }

        val prep = VpnService.prepare(this)
        if (prep == null) {
            val start = Intent(this, GitTunnelVpnService::class.java).apply {
                action = GitTunnelVpnService.ACTION_START
            }
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                startForegroundService(start)
            } else {
                startService(start)
            }
        } else {
            // Need one-time system VPN approval -> open MainActivity cleanly.
            val open = Intent(this, MainActivity::class.java).apply {
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            }
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
                val pi = PendingIntent.getActivity(this, 0, open, PendingIntent.FLAG_IMMUTABLE)
                startActivityAndCollapse(pi)
            } else {
                @Suppress("DEPRECATION")
                startActivityAndCollapse(open)
            }
        }
    }

    private fun updateTile(status: ConnectionStatus) {
        val tile = qsTile ?: return
        when (status) {
            ConnectionStatus.CONNECTED -> {
                tile.state = Tile.STATE_ACTIVE
                tile.label = "GitTunnel ON"
            }
            ConnectionStatus.CONNECTING -> {
                tile.state = Tile.STATE_ACTIVE
                tile.label = "Подключение..."
            }
            else -> {
                tile.state = Tile.STATE_INACTIVE
                tile.label = "GitTunnel"
            }
        }
        tile.updateTile()
    }
}
