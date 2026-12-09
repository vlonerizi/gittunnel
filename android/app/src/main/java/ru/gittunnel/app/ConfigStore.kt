package ru.gittunnel.app

import android.content.Context
import android.util.Base64
import org.json.JSONObject

data class TunnelProfile(
    val transport: String = "registry",
    val gitServer: String = "hub.mos.ru",
    val repo: String = "",
    val token: String = "",
    val httpUser: String = "oauth2",
    val psk: String = "",
    val branch: String = "gt2",
    val pollMs: Int = 0
) {
    fun encodeShareUri(): String {
        val obj = JSONObject().apply {
            put("transport", transport)
            put("gitserver", gitServer)
            put("repo", repo)
            put("token", token)
            put("http_user", httpUser)
            put("psk", psk)
            put("branch", branch)
            put("listen", "127.0.0.1:1080")
            put("poll_ms", pollMs)
        }
        val b64 = Base64.encodeToString(
            obj.toString().toByteArray(Charsets.UTF_8),
            Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING
        )
        return "gittunnel://$b64"
    }

    companion object {
        fun decodeShareUri(rawInput: String): TunnelProfile {
            val s = rawInput.trim()
            val jsonStr = if (s.startsWith("gittunnel://")) {
                val payload = s.removePrefix("gittunnel://")
                val bytes = Base64.decode(payload, Base64.URL_SAFE or Base64.NO_WRAP)
                String(bytes, Charsets.UTF_8)
            } else {
                s
            }
            val obj = JSONObject(jsonStr)
            return TunnelProfile(
                transport = obj.optString("transport", "registry").ifBlank { "registry" },
                gitServer = obj.optString("gitserver", "hub.mos.ru").ifBlank { "hub.mos.ru" },
                repo = obj.optString("repo", ""),
                token = obj.optString("token", ""),
                httpUser = obj.optString("http_user", "oauth2").ifBlank { "oauth2" },
                psk = obj.optString("psk", ""),
                branch = obj.optString("branch", "gt2").ifBlank { "gt2" },
                pollMs = obj.optInt("poll_ms", 0)
            )
        }
    }
}

data class DeployPrefs(
    val host: String = "",
    val port: Int = 22,
    val user: String = "root"
)

object ConfigStore {
    private const val PREFS = "gittunnel_v2_prefs"

    fun loadDeployPrefs(context: Context): DeployPrefs {
        val sp = context.getSharedPreferences(PREFS, Context.MODE_PRIVATE)
        return DeployPrefs(
            host = sp.getString("deploy_host", "") ?: "",
            port = sp.getInt("deploy_port", 22).let { if (it in 1..65535) it else 22 },
            user = (sp.getString("deploy_user", "root") ?: "root").ifBlank { "root" }
        )
    }

    // Stores ONLY non-secret SSH target hints (NEVER the SSH password!).
    fun saveDeployPrefs(context: Context, prefs: DeployPrefs) {
        context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit()
            .putString("deploy_host", prefs.host.trim())
            .putInt("deploy_port", if (prefs.port in 1..65535) prefs.port else 22)
            .putString("deploy_user", prefs.user.trim().ifBlank { "root" })
            .apply()
    }

    fun load(context: Context): TunnelProfile {
        val sp = context.getSharedPreferences(PREFS, Context.MODE_PRIVATE)
        if (!sp.contains("initialized")) {
            val def = TunnelProfile()
            save(context, def)
            return def
        }
        var tr = sp.getString("transport", "registry") ?: "registry"
        // One-time auto-upgrade from older v2.1 packages default to v2.2 low-ping registry!
        if (!sp.getBoolean("migrated_v22_registry", false)) {
            if (tr == "packages") {
                tr = "registry"
            }
            sp.edit().putString("transport", tr).putBoolean("migrated_v22_registry", true).apply()
        }
        return TunnelProfile(
            transport = tr,
            gitServer = sp.getString("gitserver", "hub.mos.ru") ?: "hub.mos.ru",
            repo = sp.getString("repo", "") ?: "",
            token = sp.getString("token", "") ?: "",
            httpUser = sp.getString("http_user", "oauth2") ?: "oauth2",
            psk = sp.getString("psk", "") ?: "",
            branch = sp.getString("branch", "gt2") ?: "gt2",
            pollMs = sp.getInt("poll_ms", 0)
        )
    }

    fun save(context: Context, p: TunnelProfile) {
        context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit()
            .putBoolean("initialized", true)
            .putString("transport", p.transport.trim())
            .putString("gitserver", p.gitServer.trim())
            .putString("repo", p.repo.trim())
            .putString("token", p.token.trim())
            .putString("http_user", p.httpUser.trim().ifBlank { "oauth2" })
            .putString("psk", p.psk.trim())
            .putString("branch", p.branch.trim().ifBlank { "gt2" })
            .putInt("poll_ms", p.pollMs)
            .apply()
    }
}
