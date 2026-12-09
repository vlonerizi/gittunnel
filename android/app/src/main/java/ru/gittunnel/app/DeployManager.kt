package ru.gittunnel.app

import android.content.Context
import android.net.ConnectivityManager
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.json.JSONObject
import java.io.BufferedReader
import java.io.File
import java.io.InputStreamReader
import java.net.Inet4Address
import java.net.InetAddress
import java.util.concurrent.TimeUnit

data class DeployReport(
    val osPretty: String = "",
    val arch: String = "",
    val v2BinExists: Boolean = false,
    val v2SvcActive: Boolean = false,
    val v1SvcActive: Boolean = false,
    val warpInstalled: Boolean = false,
    val warpActive: Boolean = false,
    val warpProxyPort: Int = 0,
    val directGitCode: String = "",
    val directRegCode: String = "",
    val directOK: Boolean = false,
    val warpOK: Boolean = false,
    val usingWarpProxy: String = ""
)

data class DeployUiState(
    val state: String = "idle", // "idle" | "running" | "success" | "error"
    val action: String = "",
    val step: Int = 0,
    val totalSteps: Int = 0,
    val stepTitle: String = "",
    val summary: String = "",
    val error: String = "",
    val report: DeployReport = DeployReport(),
    val logs: List<String> = emptyList()
)

object DeployManager {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val _state = MutableStateFlow(DeployUiState())
    val state: StateFlow<DeployUiState> = _state.asStateFlow()

    @Volatile
    private var activeProc: Process? = null
    private var activeJob: Job? = null

    fun start(
        context: Context,
        host: String,
        port: Int,
        user: String,
        password: String,
        action: String,
        autoWarp: Boolean,
        forceReinstall: Boolean,
        skipChecks: Boolean = false,
        removeWarp: Boolean,
        profile: TunnelProfile
    ): String? {
        if (_state.value.state == "running") {
            return "Операция уже выполняется — дождитесь завершения или нажмите «Отмена»"
        }
        val cleanHost = host.trim()
        val cleanUser = user.trim().ifBlank { "root" }
        val cleanPort = if (port in 1..65535) port else 22
        if (cleanHost.isEmpty()) {
            return "Укажите IP или домен VPS-сервера"
        }
        if (password.isBlank()) {
            return "Укажите SSH-пароль сервера"
        }
        if (action == "deploy") {
            if (profile.repo.isBlank()) {
                return "Сначала укажите репозиторий (user/repo.git) во вкладке «Настройки»"
            }
            if (profile.token.isBlank()) {
                return "Сначала укажите токен доступа (glpat-...) во вкладке «Настройки»"
            }
        }

        // Persist ONLY non-secret host/port/user (NEVER password!)
        ConfigStore.saveDeployPrefs(context, DeployPrefs(cleanHost, cleanPort, cleanUser))

        val totalSteps = if (action == "check" || action == "uninstall") 3 else 6
        _state.value = DeployUiState(
            state = "running",
            action = action,
            step = 0,
            totalSteps = totalSteps,
            stepTitle = "Подготовка подключения...",
            logs = emptyList()
        )

        val appCtx = context.applicationContext
        activeJob = scope.launch {
            try {
                val coreBin = File(appCtx.applicationInfo.nativeLibraryDir, "libgittunnel.so")
                if (!coreBin.exists()) {
                    throw IllegalStateException("Ядро не найдено: ${coreBin.absolutePath}")
                }
                coreBin.setExecutable(true)

                val cm = appCtx.getSystemService(ConnectivityManager::class.java)
                val dnsList = runCatching {
                    val lp = cm?.getLinkProperties(cm.activeNetwork)
                    lp?.dnsServers?.mapNotNull { it.hostAddress }?.filter { it.isNotBlank() }.orEmpty()
                }.getOrDefault(emptyList())

                val hostOnly = cleanHost.substringBefore(":")
                val resolvedHostIp = runCatching {
                    val addrs = InetAddress.getAllByName(hostOnly)
                    (addrs.firstOrNull { it is Inet4Address } ?: addrs.firstOrNull())?.hostAddress ?: ""
                }.getOrDefault("")

                val pb = ProcessBuilder(coreBin.absolutePath, "-deploy-cli")
                pb.redirectErrorStream(false)
                val caDir = when {
                    File("/apex/com.android.conscrypt/cacerts").isDirectory -> "/apex/com.android.conscrypt/cacerts"
                    else -> "/system/etc/security/cacerts"
                }
                pb.environment()["SSL_CERT_DIR"] = caDir
                pb.environment()["GITTUNNEL_DNS"] = if (dnsList.isNotEmpty()) {
                    dnsList.joinToString(",")
                } else {
                    "77.88.8.8,8.8.8.8,1.1.1.1"
                }
                if (resolvedHostIp.isNotBlank() && resolvedHostIp != hostOnly) {
                    pb.environment()["GITTUNNEL_HOST_MAP"] = "$hostOnly=$resolvedHostIp"
                }

                val proc = pb.start()
                activeProc = proc

                // Pass SSH password & config strictly via stdin JSON (never in cmdline args or disk!)
                val reqJson = JSONObject().apply {
                    put("host", cleanHost)
                    put("port", cleanPort)
                    put("user", cleanUser)
                    put("password", password)
                    put("action", action)
                    put("auto_warp", autoWarp)
                    put("force_reinstall", forceReinstall)
                    put("skip_checks", skipChecks)
                    put("remove_warp", removeWarp)
                    put("transport", profile.transport.ifBlank { "registry" })
                    put("gitserver", profile.gitServer.ifBlank { "hub.mos.ru" })
                    put("repo", profile.repo)
                    put("token", profile.token)
                    put("http_user", profile.httpUser.ifBlank { "oauth2" })
                    put("psk", profile.psk)
                    put("branch", profile.branch.ifBlank { "gt2" })
                }.toString()

                proc.outputStream.use { os ->
                    os.write(reqJson.toByteArray(Charsets.UTF_8))
                    os.flush()
                }

                // Drain stderr into logs without corrupting stdout NDJSON stream
                val stderrJob = launch(Dispatchers.IO) {
                    runCatching {
                        BufferedReader(InputStreamReader(proc.errorStream, Charsets.UTF_8)).use { br ->
                            while (isActive) {
                                val errLine = br.readLine() ?: break
                                if (errLine.isNotBlank()) {
                                    appendLog("[core] $errLine")
                                }
                            }
                        }
                    }
                }

                BufferedReader(InputStreamReader(proc.inputStream, Charsets.UTF_8)).use { reader ->
                    while (isActive) {
                        val line = reader.readLine() ?: break
                        if (line.isBlank()) continue
                        handleEventLine(line)
                    }
                }
                stderrJob.join()
                val exitCode = proc.waitFor()
                activeProc = null

                // Ensure terminal state is reflected even if process exited abruptly
                if (_state.value.state == "running") {
                    _state.update { cur ->
                        if (exitCode == 0) {
                            cur.copy(state = "success", summary = cur.summary.ifBlank { "Операция завершена успешно" })
                        } else {
                            cur.copy(state = "error", error = cur.error.ifBlank { "Процесс деплоя завершился с кодом $exitCode" })
                        }
                    }
                }
            } catch (e: Exception) {
                activeProc = null
                if (_state.value.state == "running") {
                    val msg = e.message ?: "Ошибка выполнения"
                    appendLog("ОШИБКА: $msg")
                    _state.update { it.copy(state = "error", error = msg) }
                }
            }
        }
        return null
    }

    fun cancel() {
        val p = activeProc
        activeProc = null
        if (p != null) {
            runCatching {
                p.destroy()
                if (!p.waitFor(1000, TimeUnit.MILLISECONDS)) {
                    p.destroyForcibly()
                }
            }
        }
        activeJob?.cancel()
        activeJob = null
        if (_state.value.state == "running") {
            appendLog("Операция отменена пользователем")
            _state.update { it.copy(state = "error", error = "Операция отменена пользователем") }
        }
    }

    private fun appendLog(line: String) {
        _state.update { cur ->
            val updated = (cur.logs + line).takeLast(300)
            cur.copy(logs = updated)
        }
    }

    private fun handleEventLine(raw: String) {
        runCatching {
            val ev = JSONObject(raw)
            val type = ev.optString("type", "")
            if (type == "log") {
                val line = ev.optString("line", "")
                if (line.isNotEmpty()) appendLog(line)
                return
            }
            val st = ev.optJSONObject("status") ?: return
            val repObj = st.optJSONObject("report")
            val report = if (repObj != null) {
                DeployReport(
                    osPretty = repObj.optString("os_pretty", ""),
                    arch = repObj.optString("arch", ""),
                    v2BinExists = repObj.optBoolean("v2_bin_exists", false),
                    v2SvcActive = repObj.optBoolean("v2_svc_active", false),
                    v1SvcActive = repObj.optBoolean("v1_svc_active", false),
                    warpInstalled = repObj.optBoolean("warp_installed", false),
                    warpActive = repObj.optBoolean("warp_active", false),
                    warpProxyPort = repObj.optInt("warp_proxy_port", 0),
                    directGitCode = repObj.optString("direct_git_code", ""),
                    directRegCode = repObj.optString("direct_reg_code", ""),
                    directOK = repObj.optBoolean("direct_ok", false),
                    warpOK = repObj.optBoolean("warp_ok", false),
                    usingWarpProxy = repObj.optString("using_warp_proxy", "")
                )
            } else {
                _state.value.report
            }
            _state.update { cur ->
                cur.copy(
                    state = st.optString("state", cur.state),
                    action = st.optString("action", cur.action),
                    step = st.optInt("step", cur.step),
                    totalSteps = st.optInt("total_steps", cur.totalSteps),
                    stepTitle = st.optString("step_title", cur.stepTitle),
                    summary = st.optString("summary", cur.summary),
                    error = st.optString("error", cur.error),
                    report = report
                )
            }
        }.onFailure {
            appendLog(raw)
        }
    }
}
