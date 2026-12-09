package ru.gittunnel.app

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.ConnectivityManager
import android.net.LocalServerSocket
import android.net.VpnService
import android.os.Build
import android.os.ParcelFileDescriptor
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.json.JSONObject
import java.io.BufferedReader
import java.io.File
import java.io.InputStreamReader
import java.net.HttpURLConnection
import java.net.Inet4Address
import java.net.InetAddress
import java.net.URL
import java.util.Locale
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

class GitTunnelVpnService : VpnService() {

    companion object {
        const val ACTION_START = "ru.gittunnel.v2.START"
        const val ACTION_STOP = "ru.gittunnel.v2.STOP"
        private const val CHANNEL_ID = "gittunnel_v2_vpn_channel"
        private const val NOTIF_ID = 102
        private const val CONTROL_ADDR = "127.0.0.1:18082"
    }

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val runSeq = AtomicLong(0L)
    private var tunPfd: ParcelFileDescriptor? = null
    private var coreProc: Process? = null
    private var fdServer: LocalServerSocket? = null
    private var statsJob: Job? = null
    private var runnerJob: Job? = null

    override fun onCreate() {
        super.onCreate()
        ensureChannel()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_STOP -> {
                stopTunnel()
                return START_NOT_STICKY
            }
            ACTION_START, null -> {
                startForegroundSafe(buildNotification("Подключение к Mos.Hub..."))
                startTunnel()
                return START_STICKY
            }
        }
        return START_NOT_STICKY
    }

    private fun startTunnel() {
        val myRunId = runSeq.incrementAndGet()
        runnerJob?.cancel()
        runnerJob = null
        stopResourcesOnly()
        TunnelState.setConnecting()
        TunnelState.appendLog("[android] Запуск VPN-сервиса...")

        runnerJob = scope.launch {
            try {
                val profile = ConfigStore.load(this@GitTunnelVpnService)
                if (profile.repo.isBlank() || profile.token.isBlank()) {
                    throw IllegalStateException("Укажите репозиторий (user/repo.git) и токен доступа во вкладке «Настройки» (или вставьте ссылку gittunnel:// из ПК)")
                }
                val coreBin = File(applicationInfo.nativeLibraryDir, "libgittunnel.so")
                if (!coreBin.exists()) {
                    throw IllegalStateException("Ядро не найдено: ${coreBin.absolutePath}")
                }
                coreBin.setExecutable(true)

                // 0. Resolve gitServer + collect real Android network DNS BEFORE establishing TUN!
                // Go compiled with CGO=0 cannot read Android's netd (no /etc/resolv.conf),
                // so resolving via Android's native resolver guarantees hub.mos.ru works on Wi-Fi & LTE!
                val rawHost = profile.gitServer.ifBlank { "hub.mos.ru" }
                    .removePrefix("https://").removePrefix("http://").substringBefore("/").substringBefore(":")
                val cm = getSystemService(ConnectivityManager::class.java)
                val dnsList = runCatching {
                    val lp = cm?.getLinkProperties(cm.activeNetwork)
                    lp?.dnsServers?.mapNotNull { it.hostAddress }?.filter { it.isNotBlank() }.orEmpty()
                }.getOrDefault(emptyList())

                val resolvedIp = runCatching {
                    val addrs = InetAddress.getAllByName(rawHost)
                    (addrs.firstOrNull { it is Inet4Address } ?: addrs.firstOrNull())?.hostAddress ?: ""
                }.getOrDefault("")
                val regHost = if (rawHost.startsWith("hub.")) "registry-$rawHost" else "registry.$rawHost"
                val resolvedRegIp = runCatching {
                    val addrs = InetAddress.getAllByName(regHost)
                    (addrs.firstOrNull { it is Inet4Address } ?: addrs.firstOrNull())?.hostAddress ?: ""
                }.getOrDefault("")
                val hostMapEntries = mutableListOf<String>()
                if (resolvedIp.isNotBlank()) {
                    hostMapEntries.add("$rawHost=$resolvedIp")
                    TunnelState.appendLog("[android] DNS: $rawHost -> $resolvedIp")
                }
                if (resolvedRegIp.isNotBlank()) {
                    hostMapEntries.add("$regHost=$resolvedRegIp")
                    TunnelState.appendLog("[android] DNS: $regHost -> $resolvedRegIp")
                }

                // 1. Build Android TUN interface excluding our own package so hub.mos.ru NEVER loops!
                val builder = Builder()
                    .setSession("GitTunnel V2")
                    .setMtu(1500)
                    .addAddress("10.10.0.1", 24)
                    .addRoute("0.0.0.0", 0)
                    .addDnsServer("1.1.1.1")
                    .addDnsServer("8.8.8.8")
                    .setBlocking(true)

                runCatching { builder.addDisallowedApplication(packageName) }

                val pfd = builder.establish()
                    ?: throw IllegalStateException("Не удалось создать TUN (нет разрешения VPN)")
                if (runSeq.get() != myRunId) {
                    runCatching { pfd.close() }
                    return@launch
                }
                tunPfd = pfd

                // 2. Start abstract LocalServerSocket BEFORE launching Go core to hand off TUN fd via SCM_RIGHTS.
                val sockName = "gittunnel_v2_tun_${System.currentTimeMillis()}"
                val serverSock = LocalServerSocket(sockName)
                fdServer = serverSock

                launch(Dispatchers.IO) {
                    try {
                        val client = serverSock.accept()
                        client.setFileDescriptorsForSend(arrayOf(pfd.fileDescriptor))
                        client.outputStream.write(byteArrayOf(0x47))
                        client.outputStream.flush()
                        client.close()
                    } catch (e: Exception) {
                        TunnelState.appendLog("[android] fd handoff: ${e.message}")
                    } finally {
                        runCatching { serverSock.close() }
                    }
                }

                // 3. Spawn embedded Go gVisor + GitTunnel core!
                val args = mutableListOf(
                    coreBin.absolutePath,
                    "-mode", "client",
                    "-listen", "127.0.0.1:1080",
                    "-transport", profile.transport.ifBlank { "registry" },
                    "-gitserver", profile.gitServer.ifBlank { "hub.mos.ru" },
                    "-userandrepo", profile.repo,
                    "-http-user", profile.httpUser.ifBlank { "oauth2" },
                    "-branch", profile.branch.ifBlank { "gt2" },
                    "-tun-sock", sockName,
                    "-control-addr", CONTROL_ADDR,
                    "-stats", "0"
                )
                if (profile.pollMs > 0) {
                    args.add("-poll")
                    args.add("${profile.pollMs}ms")
                }

                val pb = ProcessBuilder(args)
                pb.redirectErrorStream(true)
                pb.environment()["GITTUNNEL_TOKEN"] = profile.token
                pb.environment()["GITTUNNEL_PSK"] = profile.psk
                val caDir = when {
                    File("/apex/com.android.conscrypt/cacerts").isDirectory -> "/apex/com.android.conscrypt/cacerts"
                    else -> "/system/etc/security/cacerts"
                }
                pb.environment()["SSL_CERT_DIR"] = caDir
                if (dnsList.isNotEmpty()) {
                    pb.environment()["GITTUNNEL_DNS"] = dnsList.joinToString(",")
                } else {
                    pb.environment()["GITTUNNEL_DNS"] = "77.88.8.8,8.8.8.8,1.1.1.1"
                }
                if (hostMapEntries.isNotEmpty()) {
                    pb.environment()["GITTUNNEL_HOST_MAP"] = hostMapEntries.joinToString(",")
                }

                val proc = pb.start()
                if (runSeq.get() != myRunId) {
                    runCatching { proc.destroy() }
                    return@launch
                }
                coreProc = proc
                TunnelState.appendLog("[android] Ядро запущено (${profile.transport} -> ${profile.gitServer})")

                // Start live stats & notification updater
                statsJob = launch { pollStatsLoop() }

                // Stream Go core stdout/stderr into live log viewer
                var lastErrorLine = ""
                BufferedReader(InputStreamReader(proc.inputStream)).use { reader ->
                    while (isActive) {
                        val line = reader.readLine() ?: break
                        TunnelState.appendLog(line)
                        if (line.contains("ready |", ignoreCase = true) || line.contains("netstack active", ignoreCase = true)) {
                            TunnelState.setConnected()
                            updateNotification("Подключено • ${profile.gitServer}")
                        }
                        if (line.contains("failed", ignoreCase = true) || line.contains("error", ignoreCase = true) || line.contains("fatal", ignoreCase = true)) {
                            lastErrorLine = line
                        }
                    }
                }

                val code = proc.waitFor()
                if (runSeq.get() == myRunId && isActive && TunnelState.state.value.status != ConnectionStatus.DISCONNECTED) {
                    if (code == 0 && lastErrorLine.isBlank()) {
                        TunnelState.appendLog("[android] Ядро штатно остановлено (код 0)")
                        TunnelState.setDisconnected()
                    } else {
                        val msg = lastErrorLine.ifBlank { "Ядро завершилось с кодом $code" }
                        TunnelState.setError(msg)
                    }
                    stopResourcesOnly()
                    stopForeground(STOP_FOREGROUND_REMOVE)
                    stopSelf()
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (runSeq.get() != myRunId) return@launch
                val msg = e.message ?: "Ошибка запуска VPN"
                TunnelState.appendLog("[android] Ошибка: $msg")
                TunnelState.setError(msg)
                stopResourcesOnly()
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
            }
        }
    }

    private suspend fun pollStatsLoop() {
        while (scope.isActive) {
            delay(1000)
            try {
                val conn = (URL("http://$CONTROL_ADDR/api/status").openConnection() as HttpURLConnection).apply {
                    connectTimeout = 800
                    readTimeout = 800
                }
                if (conn.responseCode == 200) {
                    val body = conn.inputStream.bufferedReader().readText()
                    conn.disconnect()
                    val j = JSONObject(body)
                    val st = j.optJSONObject("stats") ?: JSONObject()
                    val rx = j.optDouble("rx_mbps", 0.0)
                    val tx = j.optDouble("tx_mbps", 0.0)
                    val pushMs = st.optLong("AvgPushMs", 0L)
                    val pollMs = st.optLong("AvgPollMs", 0L)
                    val streams = st.optInt("ActiveStreams", 0)
                    val rl = st.optLong("RateLimits", 0L)
                    val retx = st.optLong("Retransmits", 0L)
                    val batches = st.optLong("TxBatches", 0L) + st.optLong("RxBatches", 0L)
                    val errs = st.optLong("PushErrors", 0L) + st.optLong("PollErrors", 0L)

                    TunnelState.updateStats(
                        transportName = j.optString("transport_name", ""),
                        uptimeSec = j.optLong("uptime_sec", 0L),
                        txMbps = tx,
                        rxMbps = rx,
                        avgPushMs = pushMs,
                        avgPollMs = pollMs,
                        activeStreams = streams,
                        rateLimits = rl,
                        retransmits = retx,
                        totalBatches = batches,
                        totalErrors = errs
                    )
                    val notifText = String.format(
                        Locale.US,
                        "↓ %.2f Mbps • ↑ %.2f Mbps • %dms",
                        rx, tx, pushMs.coerceAtLeast(pollMs)
                    )
                    updateNotification(notifText)
                } else {
                    conn.disconnect()
                }
            } catch (_: Exception) {
                // Core still initializing
            }
        }
    }

    private fun stopResourcesOnly() {
        statsJob?.cancel()
        statsJob = null

        runCatching { fdServer?.close() }
        fdServer = null

        val p = coreProc
        coreProc = null
        if (p != null) {
            runCatching {
                p.destroy()
                if (!p.waitFor(1500, TimeUnit.MILLISECONDS)) {
                    p.destroyForcibly()
                }
            }
        }

        runCatching { tunPfd?.close() }
        tunPfd = null
    }

    private fun stopTunnel() {
        runSeq.incrementAndGet()
        TunnelState.setDisconnected()
        TunnelState.appendLog("[android] Отключение VPN...")
        runnerJob?.cancel()
        runnerJob = null
        stopResourcesOnly()
        stopForeground(STOP_FOREGROUND_REMOVE)
        stopSelf()
    }

    override fun onRevoke() {
        stopTunnel()
        super.onRevoke()
    }

    override fun onDestroy() {
        runSeq.incrementAndGet()
        stopResourcesOnly()
        if (TunnelState.state.value.status != ConnectionStatus.ERROR) {
            TunnelState.setDisconnected()
        }
        scope.cancel()
        super.onDestroy()
    }

    private fun ensureChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val nm = getSystemService(NotificationManager::class.java)
            val ch = NotificationChannel(
                CHANNEL_ID,
                "GitTunnel VPN",
                NotificationManager.IMPORTANCE_LOW
            ).apply {
                description = "Статус защищённого туннеля GitTunnel"
                setShowBadge(false)
            }
            nm.createNotificationChannel(ch)
        }
    }

    private fun startForegroundSafe(notification: Notification) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            startForeground(NOTIF_ID, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE)
        } else {
            startForeground(NOTIF_ID, notification)
        }
    }

    private fun updateNotification(text: String) {
        val nm = getSystemService(NotificationManager::class.java)
        nm.notify(NOTIF_ID, buildNotification(text))
    }

    private fun buildNotification(contentText: String): Notification {
        val openIntent = PendingIntent.getActivity(
            this, 0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT
        )
        val stopIntent = PendingIntent.getService(
            this, 1,
            Intent(this, GitTunnelVpnService::class.java).apply { action = ACTION_STOP },
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT
        )

        val builder = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            Notification.Builder(this, CHANNEL_ID)
        } else {
            @Suppress("DEPRECATION")
            Notification.Builder(this)
        }
        return builder
            .setContentTitle("GitTunnel Turbo")
            .setContentText(contentText)
            .setSmallIcon(R.drawable.ic_vpn_tile)
            .setOngoing(true)
            .setContentIntent(openIntent)
            .addAction(Notification.Action.Builder(null, "Отключить", stopIntent).build())
            .build()
    }
}
