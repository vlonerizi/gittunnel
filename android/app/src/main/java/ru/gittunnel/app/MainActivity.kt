package ru.gittunnel.app

import android.Manifest
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.net.VpnService
import android.os.Build
import android.os.Bundle
import android.widget.Toast
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.Checkbox
import androidx.compose.material3.CheckboxDefaults
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.SwitchDefaults
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.darkColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.text.input.VisualTransformation
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.content.ContextCompat
import java.util.Locale

private val BgDark = Color(0xFF0B101B)
private val CardDark = Color(0xFF131B2C)
private val CardBorder = Color(0xFF21304D)
private val TextMain = Color(0xFFEDF2FF)
private val TextMuted = Color(0xFF8A99B8)
private val AccentGreen = Color(0xFF22D382)
private val AccentAmber = Color(0xFFF5B92D)
private val AccentRed = Color(0xFFF44354)
private val AccentBlue = Color(0xFF3B82F6)

class MainActivity : ComponentActivity() {

    private val vpnPermissionLauncher = registerForActivityResult(
        ActivityResultContracts.StartActivityForResult()
    ) { res ->
        if (res.resultCode == RESULT_OK) {
            launchVpnService()
        } else {
            Toast.makeText(this, "Нужно разрешение на создание VPN", Toast.LENGTH_SHORT).show()
        }
    }

    private val notifPermissionLauncher = registerForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) { /* optional */ }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            if (ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS)
                != PackageManager.PERMISSION_GRANTED
            ) {
                notifPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }

        setContent {
            MaterialTheme(
                colorScheme = darkColorScheme(
                    background = BgDark,
                    surface = CardDark,
                    primary = AccentBlue,
                    onBackground = TextMain,
                    onSurface = TextMain
                )
            ) {
                GitTunnelScreen(
                    context = this,
                    onToggle = { handleToggle() }
                )
            }
        }
    }

    private fun handleToggle() {
        val cur = TunnelState.state.value.status
        if (cur == ConnectionStatus.CONNECTED || cur == ConnectionStatus.CONNECTING) {
            val stop = Intent(this, GitTunnelVpnService::class.java).apply {
                action = GitTunnelVpnService.ACTION_STOP
            }
            startService(stop)
            return
        }

        val prep = VpnService.prepare(this)
        if (prep != null) {
            vpnPermissionLauncher.launch(prep)
        } else {
            launchVpnService()
        }
    }

    private fun launchVpnService() {
        val intent = Intent(this, GitTunnelVpnService::class.java).apply {
            action = GitTunnelVpnService.ACTION_START
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            startForegroundService(intent)
        } else {
            startService(intent)
        }
    }
}

@Composable
private fun GitTunnelScreen(context: Context, onToggle: () -> Unit) {
    val ui by TunnelState.state.collectAsState()
    var tab by remember { mutableIntStateOf(0) }
    var profile by remember { mutableStateOf(ConfigStore.load(context)) }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .background(
                Brush.verticalGradient(listOf(Color(0xFF14213A), BgDark))
            )
            .statusBarsPadding()
            .padding(horizontal = 16.dp, vertical = 12.dp)
    ) {
        // Header
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.SpaceBetween,
            verticalAlignment = Alignment.CenterVertically
        ) {
            Text(
                text = "⚡ GitTunnel V2",
                color = TextMain,
                fontSize = 20.sp,
                fontWeight = FontWeight.Bold
            )
            Surface(
                color = AccentBlue.copy(alpha = 0.16f),
                shape = RoundedCornerShape(999.dp),
                border = BorderStroke(1.dp, AccentBlue.copy(alpha = 0.35f))
            ) {
                Text(
                    text = profile.transport.uppercase(Locale.US),
                    color = Color(0xFF8BC1FF),
                    fontSize = 11.sp,
                    fontWeight = FontWeight.SemiBold,
                    modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp)
                )
            }
        }

        Spacer(Modifier.height(14.dp))

        // Navigation Tabs
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(12.dp))
                .background(CardDark)
                .border(1.dp, CardBorder, RoundedCornerShape(12.dp))
                .padding(4.dp),
            horizontalArrangement = Arrangement.spacedBy(4.dp)
        ) {
            listOf("Главная", "Сервер", "Настройки", "Логи").forEachIndexed { idx, title ->
                val selected = tab == idx
                Box(
                    modifier = Modifier
                        .weight(1f)
                        .clip(RoundedCornerShape(9.dp))
                        .background(if (selected) Color(0xFF1F2D49) else Color.Transparent)
                        .clickable { tab = idx }
                        .padding(vertical = 9.dp),
                    contentAlignment = Alignment.Center
                ) {
                    Text(
                        text = title,
                        color = if (selected) TextMain else TextMuted,
                        fontSize = 12.sp,
                        maxLines = 1,
                        fontWeight = FontWeight.SemiBold
                    )
                }
            }
        }

        Spacer(Modifier.height(14.dp))

        when (tab) {
            0 -> MainTab(context, ui, profile, onToggle) { imported ->
                profile = imported
                ConfigStore.save(context, imported)
            }
            1 -> ServerDeployTab(context, profile)
            2 -> SettingsTab(context, profile) { updated ->
                profile = updated
                ConfigStore.save(context, updated)
                Toast.makeText(context, "Настройки сохранены", Toast.LENGTH_SHORT).show()
            }
            3 -> LogsTab(context, ui.logs)
        }
    }
}

@Composable
private fun MainTab(
    context: Context,
    ui: TunnelUiState,
    profile: TunnelProfile,
    onToggle: () -> Unit,
    onImportProfile: (TunnelProfile) -> Unit
) {
    val ringColor = when (ui.status) {
        ConnectionStatus.CONNECTED -> AccentGreen
        ConnectionStatus.CONNECTING -> AccentAmber
        ConnectionStatus.ERROR -> AccentRed
        ConnectionStatus.DISCONNECTED -> Color(0xFF33476E)
    }
    val statusText = when (ui.status) {
        ConnectionStatus.CONNECTED -> "VPN Подключён"
        ConnectionStatus.CONNECTING -> "Подключение к Mos.Hub..."
        ConnectionStatus.ERROR -> "Ошибка подключения"
        ConnectionStatus.DISCONNECTED -> "Отключён"
    }
    val btnLabel = when (ui.status) {
        ConnectionStatus.CONNECTED -> "ВЫКЛ"
        ConnectionStatus.CONNECTING -> "..."
        ConnectionStatus.ERROR -> "ПОВТОР"
        ConnectionStatus.DISCONNECTED -> "ВКЛ"
    }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState()),
        horizontalAlignment = Alignment.CenterHorizontally
    ) {
        Spacer(Modifier.height(14.dp))

        // Giant Power Toggle Button
        Box(
            modifier = Modifier
                .size(152.dp)
                .clip(CircleShape)
                .background(
                    Brush.radialGradient(
                        listOf(ringColor.copy(alpha = 0.22f), Color(0xFF101829))
                    )
                )
                .border(3.dp, ringColor, CircleShape)
                .clickable { onToggle() },
            contentAlignment = Alignment.Center
        ) {
            Column(horizontalAlignment = Alignment.CenterHorizontally) {
                val iconTint = if (ui.status == ConnectionStatus.DISCONNECTED) TextMuted else ringColor
                Canvas(modifier = Modifier.size(44.dp)) {
                    val stroke = Stroke(width = 4.2.dp.toPx(), cap = StrokeCap.Round)
                    val inset = 5.dp.toPx()
                    drawArc(
                        color = iconTint,
                        startAngle = -55f,
                        sweepAngle = 290f,
                        useCenter = false,
                        topLeft = Offset(inset, inset),
                        size = Size(size.width - inset * 2, size.height - inset * 2),
                        style = stroke
                    )
                    drawLine(
                        color = iconTint,
                        start = Offset(size.width / 2f, 2.dp.toPx()),
                        end = Offset(size.width / 2f, size.height / 2f),
                        strokeWidth = 4.2.dp.toPx(),
                        cap = StrokeCap.Round
                    )
                }
                Spacer(Modifier.height(6.dp))
                Text(
                    text = btnLabel,
                    color = iconTint,
                    fontSize = 13.sp,
                    fontWeight = FontWeight.Bold,
                    letterSpacing = 1.sp
                )
            }
        }

        Spacer(Modifier.height(14.dp))
        Text(
            text = statusText,
            color = if (ui.status == ConnectionStatus.CONNECTED) AccentGreen else TextMain,
            fontSize = 17.sp,
            fontWeight = FontWeight.Bold
        )
        Text(
            text = if (profile.repo.isNotBlank()) "${profile.gitServer} • ${profile.repo}" else "Укажите репозиторий и токен в Настройках",
            color = TextMuted,
            fontSize = 12.sp
        )

        if (ui.error.isNotBlank()) {
            Spacer(Modifier.height(10.dp))
            Card(
                colors = CardDefaults.cardColors(containerColor = AccentRed.copy(alpha = 0.14f)),
                border = BorderStroke(1.dp, AccentRed.copy(alpha = 0.4f)),
                shape = RoundedCornerShape(12.dp),
                modifier = Modifier.fillMaxWidth()
            ) {
                Text(
                    text = ui.error,
                    color = Color(0xFFFFA3AC),
                    fontSize = 12.sp,
                    modifier = Modifier.padding(12.dp)
                )
            }
        }

        Spacer(Modifier.height(18.dp))

        // Live 2x2 Metrics Grid
        Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            MetricCard(
                title = "Скачивание (RX)",
                value = String.format(Locale.US, "%.2f Mbps", ui.rxMbps),
                sub = "poll: ${ui.avgPollMs} ms",
                modifier = Modifier.weight(1f)
            )
            MetricCard(
                title = "Отдача (TX)",
                value = String.format(Locale.US, "%.2f Mbps", ui.txMbps),
                sub = "push: ${ui.avgPushMs} ms",
                modifier = Modifier.weight(1f)
            )
        }
        Spacer(Modifier.height(10.dp))
        Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            MetricCard(
                title = "Потоки",
                value = ui.activeStreams.toString(),
                sub = formatUptime(ui.uptimeSec),
                modifier = Modifier.weight(1f)
            )
            MetricCard(
                title = "Стабильность",
                value = if (ui.totalErrors == 0L) "OK" else "${ui.totalErrors} err",
                sub = "429: ${ui.rateLimits} • retx: ${ui.retransmits} • pkts: ${ui.totalBatches}",
                valueColor = if (ui.totalErrors == 0L) AccentGreen else AccentAmber,
                modifier = Modifier.weight(1f)
            )
        }

        Spacer(Modifier.height(14.dp))

        // Info card about Quick Settings Tile
        Card(
            colors = CardDefaults.cardColors(containerColor = CardDark),
            border = BorderStroke(1.dp, CardBorder),
            shape = RoundedCornerShape(14.dp),
            modifier = Modifier.fillMaxWidth()
        ) {
            Column(modifier = Modifier.padding(14.dp)) {
                Text("Весь трафик + DNS через туннель", color = TextMain, fontWeight = FontWeight.SemiBold, fontSize = 13.sp)
                Spacer(Modifier.height(4.dp))
                Text(
                    "Telegram, YouTube и браузер работают автоматически. Также добавьте плитку «GitTunnel» в шторку Android для переключения в 1 тап!",
                    color = TextMuted,
                    fontSize = 12.sp,
                    lineHeight = 16.sp
                )
            }
        }

        Spacer(Modifier.height(12.dp))

        // Quick sync with Windows app
        Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
            OutlinedButton(
                onClick = {
                    val cm = context.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                    val clip = cm.primaryClip?.getItemAt(0)?.text?.toString()
                    if (clip.isNullOrBlank()) {
                        Toast.makeText(context, "Буфер обмена пуст", Toast.LENGTH_SHORT).show()
                    } else {
                        try {
                            val decoded = TunnelProfile.decodeShareUri(clip)
                            onImportProfile(decoded)
                            Toast.makeText(context, "Конфиг импортирован из буфера!", Toast.LENGTH_SHORT).show()
                        } catch (e: Exception) {
                            Toast.makeText(context, "В буфере не gittunnel:// ссылка", Toast.LENGTH_SHORT).show()
                        }
                    }
                },
                border = BorderStroke(1.dp, CardBorder),
                shape = RoundedCornerShape(10.dp),
                modifier = Modifier.weight(1f)
            ) {
                Text("Вставить из ПК", color = TextMain, fontSize = 12.sp)
            }
            OutlinedButton(
                onClick = {
                    val cm = context.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                    cm.setPrimaryClip(ClipData.newPlainText("gittunnel", profile.encodeShareUri()))
                    Toast.makeText(context, "Ссылка gittunnel:// скопирована", Toast.LENGTH_SHORT).show()
                },
                border = BorderStroke(1.dp, CardBorder),
                shape = RoundedCornerShape(10.dp),
                modifier = Modifier.weight(1f)
            ) {
                Text("Скопировать", color = TextMain, fontSize = 12.sp)
            }
        }
    }
}

@Composable
private fun MetricCard(
    title: String,
    value: String,
    sub: String,
    valueColor: Color = TextMain,
    modifier: Modifier = Modifier
) {
    Card(
        colors = CardDefaults.cardColors(containerColor = CardDark),
        border = BorderStroke(1.dp, CardBorder),
        shape = RoundedCornerShape(12.dp),
        modifier = modifier
    ) {
        Column(modifier = Modifier.padding(12.dp)) {
            Text(title, color = TextMuted, fontSize = 11.sp)
            Spacer(Modifier.height(4.dp))
            Text(value, color = valueColor, fontSize = 18.sp, fontWeight = FontWeight.Bold)
            Text(sub, color = TextMuted, fontSize = 11.sp)
        }
    }
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun ServerDeployTab(
    context: Context,
    profile: TunnelProfile
) {
    val dep by DeployManager.state.collectAsState()
    val savedPrefs = remember { ConfigStore.loadDeployPrefs(context) }

    var host by remember { mutableStateOf(savedPrefs.host) }
    var portStr by remember { mutableStateOf(savedPrefs.port.toString()) }
    var user by remember { mutableStateOf(savedPrefs.user) }
    var password by remember { mutableStateOf("") }
    var showPass by remember { mutableStateOf(false) }
    var autoWarp by remember { mutableStateOf(true) }
    var forceReinstall by remember { mutableStateOf(true) }
    var skipChecks by remember { mutableStateOf(false) }
    var showUninstallDialog by remember { mutableStateOf(false) }
    var removeWarpOnUninstall by remember { mutableStateOf(false) }

    val running = dep.state == "running"

    val fieldColors = OutlinedTextFieldDefaults.colors(
        focusedBorderColor = AccentBlue,
        unfocusedBorderColor = CardBorder,
        focusedTextColor = TextMain,
        unfocusedTextColor = TextMain,
        focusedLabelColor = AccentBlue,
        unfocusedLabelColor = TextMuted
    )

    if (showUninstallDialog) {
        AlertDialog(
            onDismissRequest = { showUninstallDialog = false },
            containerColor = CardDark,
            titleContentColor = TextMain,
            textContentColor = TextMuted,
            title = { Text("Удалить обход с VPS?", fontWeight = FontWeight.Bold) },
            text = {
                Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text(
                        "С сервера ${host.ifBlank { "VPS" }} будут удалены ТОЛЬКО файлы GitTunnel V2: gittunnel-v2.service, /etc/gittunnel-v2.env и /usr/local/bin/gittunnel-v2.\n\nСторонние сервисы, порты, firewall и V1 останутся нетронутыми.",
                        fontSize = 13.sp,
                        lineHeight = 18.sp
                    )
                    Row(
                        verticalAlignment = Alignment.CenterVertically,
                        modifier = Modifier
                            .fillMaxWidth()
                            .clickable { removeWarpOnUninstall = !removeWarpOnUninstall }
                    ) {
                        Checkbox(
                            checked = removeWarpOnUninstall,
                            onCheckedChange = { removeWarpOnUninstall = it },
                            colors = CheckboxDefaults.colors(
                                checkedColor = AccentRed,
                                uncheckedColor = TextMuted
                            )
                        )
                        Text(
                            "Также удалить Cloudflare WARP (только если в proxy-режиме)",
                            color = TextMain,
                            fontSize = 12.sp,
                            lineHeight = 16.sp
                        )
                    }
                }
            },
            confirmButton = {
                Button(
                    onClick = {
                        showUninstallDialog = false
                        val err = DeployManager.start(
                            context = context,
                            host = host,
                            port = portStr.toIntOrNull() ?: 22,
                            user = user,
                            password = password,
                            action = "uninstall",
                            autoWarp = false,
                            forceReinstall = false,
                            removeWarp = removeWarpOnUninstall,
                            profile = profile
                        )
                        if (err != null) {
                            Toast.makeText(context, err, Toast.LENGTH_LONG).show()
                        }
                    },
                    colors = ButtonDefaults.buttonColors(containerColor = AccentRed)
                ) {
                    Text("Удалить", color = Color.White, fontWeight = FontWeight.Bold)
                }
            },
            dismissButton = {
                TextButton(onClick = { showUninstallDialog = false }) {
                    Text("Отмена", color = TextMuted)
                }
            }
        )
    }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState()),
        verticalArrangement = Arrangement.spacedBy(10.dp)
    ) {
        Card(
            colors = CardDefaults.cardColors(containerColor = CardDark),
            border = BorderStroke(1.dp, CardBorder),
            shape = RoundedCornerShape(14.dp),
            modifier = Modifier.fillMaxWidth()
        ) {
            Column(
                modifier = Modifier.padding(12.dp),
                verticalArrangement = Arrangement.spacedBy(10.dp)
            ) {
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp), modifier = Modifier.fillMaxWidth()) {
                    OutlinedTextField(
                        value = host,
                        onValueChange = { host = it },
                        label = { Text("IP или домен VPS") },
                        singleLine = true,
                        enabled = !running,
                        colors = fieldColors,
                        modifier = Modifier.weight(2.1f)
                    )
                    OutlinedTextField(
                        value = portStr,
                        onValueChange = { portStr = it.filter { c -> c.isDigit() }.take(5) },
                        label = { Text("Порт") },
                        singleLine = true,
                        enabled = !running,
                        colors = fieldColors,
                        modifier = Modifier.weight(1f)
                    )
                }

                Row(horizontalArrangement = Arrangement.spacedBy(8.dp), modifier = Modifier.fillMaxWidth()) {
                    OutlinedTextField(
                        value = user,
                        onValueChange = { user = it },
                        label = { Text("Пользователь") },
                        singleLine = true,
                        enabled = !running,
                        colors = fieldColors,
                        modifier = Modifier.weight(1f)
                    )
                    OutlinedTextField(
                        value = password,
                        onValueChange = { password = it },
                        label = { Text("Пароль SSH") },
                        singleLine = true,
                        enabled = !running,
                        visualTransformation = if (showPass) VisualTransformation.None else PasswordVisualTransformation(),
                        colors = fieldColors,
                        modifier = Modifier.weight(1.45f)
                    )
                }

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text("Авто-WARP proxy при блокировке прямого доступа", color = TextMuted, fontSize = 12.sp, modifier = Modifier.weight(1f))
                    Switch(
                        checked = autoWarp,
                        onCheckedChange = { autoWarp = it },
                        enabled = !running,
                        colors = SwitchDefaults.colors(checkedThumbColor = Color.White, checkedTrackColor = AccentGreen)
                    )
                }

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text("Обновить бинарник, если уже установлен", color = TextMuted, fontSize = 12.sp, modifier = Modifier.weight(1f))
                    Switch(
                        checked = forceReinstall,
                        onCheckedChange = { forceReinstall = it },
                        enabled = !running,
                        colors = SwitchDefaults.colors(checkedThumbColor = Color.White, checkedTrackColor = AccentGreen)
                    )
                }

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text("Без проверки Mos.Hub (VPN / белые списки)", color = TextMuted, fontSize = 12.sp, modifier = Modifier.weight(1f))
                    Switch(
                        checked = skipChecks,
                        onCheckedChange = { skipChecks = it },
                        enabled = !running,
                        colors = SwitchDefaults.colors(checkedThumbColor = Color.White, checkedTrackColor = AccentGreen)
                    )
                }

                Row(horizontalArrangement = Arrangement.spacedBy(8.dp), modifier = Modifier.fillMaxWidth()) {
                    Button(
                        onClick = {
                            val err = DeployManager.start(
                                context = context,
                                host = host,
                                port = portStr.toIntOrNull() ?: 22,
                                user = user,
                                password = password,
                                action = "deploy",
                                autoWarp = autoWarp,
                                forceReinstall = forceReinstall,
                                skipChecks = skipChecks,
                                removeWarp = false,
                                profile = profile
                            )
                            if (err != null) Toast.makeText(context, err, Toast.LENGTH_LONG).show()
                        },
                        enabled = !running,
                        colors = ButtonDefaults.buttonColors(containerColor = AccentBlue),
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier.weight(1f)
                    ) {
                        Text("Установить", color = Color.White, fontWeight = FontWeight.Bold, fontSize = 13.sp)
                    }
                    OutlinedButton(
                        onClick = {
                            val err = DeployManager.start(
                                context = context,
                                host = host,
                                port = portStr.toIntOrNull() ?: 22,
                                user = user,
                                password = password,
                                action = "check",
                                autoWarp = false,
                                forceReinstall = false,
                                removeWarp = false,
                                profile = profile
                            )
                            if (err != null) Toast.makeText(context, err, Toast.LENGTH_LONG).show()
                        },
                        enabled = !running,
                        border = BorderStroke(1.dp, CardBorder),
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier.weight(1f)
                    ) {
                        Text("Проверить", color = TextMain, fontSize = 13.sp)
                    }
                }

                Row(horizontalArrangement = Arrangement.spacedBy(8.dp), modifier = Modifier.fillMaxWidth()) {
                    OutlinedButton(
                        onClick = { showPass = !showPass },
                        border = BorderStroke(1.dp, CardBorder),
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier.weight(1f)
                    ) {
                        Text(if (showPass) "Скрыть пароль" else "Показать пароль", color = TextMuted, fontSize = 11.5.sp)
                    }
                    if (running) {
                        OutlinedButton(
                            onClick = { DeployManager.cancel() },
                            border = BorderStroke(1.dp, AccentAmber),
                            shape = RoundedCornerShape(10.dp),
                            modifier = Modifier.weight(1f)
                        ) {
                            Text("Отмена", color = AccentAmber, fontWeight = FontWeight.Bold, fontSize = 12.sp)
                        }
                    }
                }

                HorizontalDivider(color = CardBorder)

                OutlinedButton(
                    onClick = {
                        if (host.isBlank() || password.isBlank()) {
                            Toast.makeText(context, "Укажите IP и SSH-пароль сервера", Toast.LENGTH_SHORT).show()
                        } else {
                            removeWarpOnUninstall = false
                            showUninstallDialog = true
                        }
                    },
                    enabled = !running,
                    border = BorderStroke(1.dp, AccentRed.copy(alpha = 0.55f)),
                    colors = ButtonDefaults.outlinedButtonColors(containerColor = AccentRed.copy(alpha = 0.10f)),
                    shape = RoundedCornerShape(10.dp),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Text("Удалить обход с VPS", color = Color(0xFFFF8E99), fontWeight = FontWeight.SemiBold, fontSize = 13.sp)
                }
            }
        }

        if (dep.state != "idle" || dep.logs.isNotEmpty()) {
            Card(
                colors = CardDefaults.cardColors(containerColor = CardDark),
                border = BorderStroke(1.dp, CardBorder),
                shape = RoundedCornerShape(14.dp),
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(
                    modifier = Modifier.padding(12.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Text(
                            text = dep.stepTitle.ifBlank { "Выполнение..." },
                            color = TextMain,
                            fontSize = 12.sp,
                            fontWeight = FontWeight.SemiBold,
                            modifier = Modifier.weight(1f)
                        )
                        Text(
                            text = "${dep.step}/${dep.totalSteps.coerceAtLeast(1)}",
                            color = TextMuted,
                            fontSize = 11.sp
                        )
                    }

                    val progress = when {
                        dep.state == "success" -> 1f
                        dep.totalSteps > 0 -> (dep.step.toFloat() / dep.totalSteps.toFloat()).coerceIn(0f, 1f)
                        else -> 0f
                    }
                    LinearProgressIndicator(
                        progress = { progress },
                        color = if (dep.state == "error") AccentRed else AccentGreen,
                        trackColor = Color(0xFF0D1424),
                        modifier = Modifier
                            .fillMaxWidth()
                            .height(6.dp)
                            .clip(RoundedCornerShape(999.dp))
                    )

                    val rep = dep.report
                    if (rep.osPretty.isNotBlank()) {
                        FlowRow(
                            horizontalArrangement = Arrangement.spacedBy(6.dp),
                            verticalArrangement = Arrangement.spacedBy(6.dp),
                            modifier = Modifier.fillMaxWidth()
                        ) {
                            DiagChip("${rep.osPretty}${if (rep.arch.isNotBlank()) " (${rep.arch})" else ""}", TextMuted, CardBorder)
                            when {
                                rep.directOK -> DiagChip("Прямой трафик OK", AccentGreen, AccentGreen.copy(alpha = 0.45f))
                                rep.usingWarpProxy.isNotBlank() -> DiagChip("WARP ${rep.usingWarpProxy.removePrefix("socks5://")}", AccentGreen, AccentGreen.copy(alpha = 0.45f))
                                rep.warpOK && rep.warpProxyPort > 0 -> DiagChip("WARP :${rep.warpProxyPort} OK", AccentGreen, AccentGreen.copy(alpha = 0.45f))
                                rep.directGitCode.isNotBlank() -> {
                                    val g = rep.directGitCode.trimStart('0')
                                    val rg = rep.directRegCode.trimStart('0')
                                    val label = if (g.isEmpty() && rg.isEmpty()) "Прямой: нет доступа" else "Прямой: HTTP ${g.ifEmpty { "—" }}/${rg.ifEmpty { "—" }}"
                                    DiagChip(label, AccentAmber, AccentAmber.copy(alpha = 0.45f))
                                }
                            }
                            if (rep.v2SvcActive) {
                                DiagChip("gittunnel-v2 активен", AccentGreen, AccentGreen.copy(alpha = 0.45f))
                            } else {
                                DiagChip("gittunnel-v2 не запущен", TextMuted, CardBorder)
                            }
                            if (rep.v1SvcActive) {
                                DiagChip("V1 не тронут", TextMuted, CardBorder)
                            }
                        }
                    }

                    if (dep.state == "success" && dep.summary.isNotBlank()) {
                        Card(
                            colors = CardDefaults.cardColors(containerColor = AccentGreen.copy(alpha = 0.12f)),
                            border = BorderStroke(1.dp, AccentGreen.copy(alpha = 0.4f)),
                            shape = RoundedCornerShape(10.dp),
                            modifier = Modifier.fillMaxWidth()
                        ) {
                            Text(
                                text = dep.summary,
                                color = Color(0xFF8AF5C3),
                                fontSize = 12.sp,
                                lineHeight = 16.sp,
                                modifier = Modifier.padding(10.dp)
                            )
                        }
                    }

                    if (dep.state == "error" && dep.error.isNotBlank()) {
                        Card(
                            colors = CardDefaults.cardColors(containerColor = AccentRed.copy(alpha = 0.14f)),
                            border = BorderStroke(1.dp, AccentRed.copy(alpha = 0.45f)),
                            shape = RoundedCornerShape(10.dp),
                            modifier = Modifier.fillMaxWidth()
                        ) {
                            Text(
                                text = dep.error,
                                color = Color(0xFFFFA3AC),
                                fontSize = 12.sp,
                                lineHeight = 16.sp,
                                modifier = Modifier.padding(10.dp)
                            )
                        }
                    }

                    Card(
                        colors = CardDefaults.cardColors(containerColor = Color(0xFF070B13)),
                        border = BorderStroke(1.dp, CardBorder),
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier
                            .fillMaxWidth()
                            .heightIn(min = 120.dp, max = 220.dp)
                    ) {
                        Column(
                            modifier = Modifier
                                .fillMaxWidth()
                                .verticalScroll(rememberScrollState())
                                .padding(9.dp)
                        ) {
                            Text(
                                text = if (dep.logs.isEmpty()) "Ожидание вывода..." else dep.logs.joinToString("\n"),
                                color = Color(0xFFB7C8E6),
                                fontFamily = FontFamily.Monospace,
                                fontSize = 10.5.sp,
                                lineHeight = 14.sp
                            )
                        }
                    }

                    OutlinedButton(
                        onClick = {
                            val cm = context.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                            cm.setPrimaryClip(ClipData.newPlainText("gittunnel-deploy-logs", dep.logs.joinToString("\n")))
                            Toast.makeText(context, "Лог деплоя скопирован", Toast.LENGTH_SHORT).show()
                        },
                        border = BorderStroke(1.dp, CardBorder),
                        shape = RoundedCornerShape(10.dp),
                        modifier = Modifier.fillMaxWidth()
                    ) {
                        Text("Копировать лог деплоя", color = TextMain, fontSize = 12.sp)
                    }
                }
            }
        }
    }
}

@Composable
private fun DiagChip(text: String, textColor: Color, borderColor: Color) {
    Surface(
        color = Color(0xFF0D1424),
        border = BorderStroke(1.dp, borderColor),
        shape = RoundedCornerShape(8.dp)
    ) {
        Text(
            text = text,
            color = textColor,
            fontSize = 11.sp,
            modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp)
        )
    }
}

@Composable
private fun SettingsTab(
    context: Context,
    initial: TunnelProfile,
    onSave: (TunnelProfile) -> Unit
) {
    var transport by remember(initial) { mutableStateOf(initial.transport) }
    var server by remember(initial) { mutableStateOf(initial.gitServer) }
    var repo by remember(initial) { mutableStateOf(initial.repo) }
    var token by remember(initial) { mutableStateOf(initial.token) }
    var psk by remember(initial) { mutableStateOf(initial.psk) }
    var branch by remember(initial) { mutableStateOf(initial.branch) }
    var pollStr by remember(initial) { mutableStateOf(initial.pollMs.toString()) }
    var showSecrets by remember { mutableStateOf(false) }

    val fieldColors = OutlinedTextFieldDefaults.colors(
        focusedBorderColor = AccentBlue,
        unfocusedBorderColor = CardBorder,
        focusedTextColor = TextMain,
        unfocusedTextColor = TextMain,
        focusedLabelColor = AccentBlue,
        unfocusedLabelColor = TextMuted
    )

    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState()),
        verticalArrangement = Arrangement.spacedBy(10.dp)
    ) {
        // Transport selector chips
        Text("Транспорт", color = TextMuted, fontSize = 12.sp)
        Row(horizontalArrangement = Arrangement.spacedBy(6.dp), modifier = Modifier.fillMaxWidth()) {
            listOf(
                "registry" to "Registry V2",
                "packages" to "Packages",
                "https" to "Git HTTP/2"
            ).forEach { (id, label) ->
                val active = transport == id
                Surface(
                    color = if (active) AccentBlue.copy(alpha = 0.22f) else CardDark,
                    border = BorderStroke(1.dp, if (active) AccentBlue else CardBorder),
                    shape = RoundedCornerShape(10.dp),
                    modifier = Modifier
                        .weight(1f)
                        .clickable { transport = id }
                ) {
                    Box(Modifier.padding(vertical = 10.dp), contentAlignment = Alignment.Center) {
                        Text(label, color = if (active) TextMain else TextMuted, fontSize = 12.sp, fontWeight = FontWeight.SemiBold)
                    }
                }
            }
        }

        OutlinedTextField(
            value = server,
            onValueChange = { server = it },
            label = { Text("Сервер (hub.mos.ru)") },
            singleLine = true,
            colors = fieldColors,
            modifier = Modifier.fillMaxWidth()
        )
        OutlinedTextField(
            value = repo,
            onValueChange = { repo = it },
            label = { Text("Репозиторий (user/repo.git)") },
            singleLine = true,
            colors = fieldColors,
            modifier = Modifier.fillMaxWidth()
        )
        OutlinedTextField(
            value = token,
            onValueChange = { token = it },
            label = { Text("Токен доступа (glpat-...)") },
            singleLine = true,
            visualTransformation = if (showSecrets) VisualTransformation.None else PasswordVisualTransformation(),
            colors = fieldColors,
            modifier = Modifier.fillMaxWidth()
        )
        OutlinedTextField(
            value = psk,
            onValueChange = { psk = it },
            label = { Text("Ключ шифрования PSK") },
            singleLine = true,
            visualTransformation = if (showSecrets) VisualTransformation.None else PasswordVisualTransformation(),
            colors = fieldColors,
            modifier = Modifier.fillMaxWidth()
        )
        Row(horizontalArrangement = Arrangement.spacedBy(10.dp), modifier = Modifier.fillMaxWidth()) {
            OutlinedTextField(
                value = branch,
                onValueChange = { branch = it },
                label = { Text("Префикс") },
                singleLine = true,
                colors = fieldColors,
                modifier = Modifier.weight(1f)
            )
            OutlinedTextField(
                value = pollStr,
                onValueChange = { pollStr = it.filter { c -> c.isDigit() } },
                label = { Text("Poll мс (0=авто)") },
                singleLine = true,
                colors = fieldColors,
                modifier = Modifier.weight(1f)
            )
        }

        Row(horizontalArrangement = Arrangement.spacedBy(8.dp), modifier = Modifier.fillMaxWidth()) {
            OutlinedButton(
                onClick = { showSecrets = !showSecrets },
                border = BorderStroke(1.dp, CardBorder),
                shape = RoundedCornerShape(10.dp),
                modifier = Modifier.weight(1f)
            ) {
                Text(if (showSecrets) "Скрыть ключи" else "Показать ключи", color = TextMain, fontSize = 12.sp)
            }
            Button(
                onClick = {
                    onSave(
                        TunnelProfile(
                            transport = transport,
                            gitServer = server,
                            repo = repo,
                            token = token,
                            httpUser = "oauth2",
                            psk = psk,
                            branch = branch.ifBlank { "gt2" },
                            pollMs = pollStr.toIntOrNull() ?: 0
                        )
                    )
                },
                colors = ButtonDefaults.buttonColors(containerColor = AccentBlue),
                shape = RoundedCornerShape(10.dp),
                modifier = Modifier.weight(1f)
            ) {
                Text("Сохранить", color = Color.White, fontWeight = FontWeight.Bold)
            }
        }
    }
}

@Composable
private fun LogsTab(context: Context, logs: List<String>) {
    Column(modifier = Modifier.fillMaxSize()) {
        Card(
            colors = CardDefaults.cardColors(containerColor = Color(0xFF070B13)),
            border = BorderStroke(1.dp, CardBorder),
            shape = RoundedCornerShape(12.dp),
            modifier = Modifier
                .fillMaxWidth()
                .weight(1f)
        ) {
            Column(
                modifier = Modifier
                    .fillMaxSize()
                    .verticalScroll(rememberScrollState())
                    .padding(10.dp)
            ) {
                Text(
                    text = if (logs.isEmpty()) "Логов пока нет. Нажмите ВКЛ на главной вкладке." else logs.joinToString("\n"),
                    color = Color(0xFFB7C8E6),
                    fontFamily = FontFamily.Monospace,
                    fontSize = 11.sp,
                    lineHeight = 15.sp
                )
            }
        }
        Spacer(Modifier.height(10.dp))
        Row(horizontalArrangement = Arrangement.spacedBy(8.dp), modifier = Modifier.fillMaxWidth()) {
            OutlinedButton(
                onClick = {
                    val cm = context.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                    cm.setPrimaryClip(ClipData.newPlainText("gittunnel-logs", logs.joinToString("\n")))
                    Toast.makeText(context, "Логи скопированы", Toast.LENGTH_SHORT).show()
                },
                border = BorderStroke(1.dp, CardBorder),
                modifier = Modifier.weight(1f)
            ) {
                Text("Копировать", color = TextMain)
            }
            OutlinedButton(
                onClick = { TunnelState.clearLogs() },
                border = BorderStroke(1.dp, CardBorder),
                modifier = Modifier.weight(1f)
            ) {
                Text("Очистить", color = TextMain)
            }
        }
    }
}

private fun formatUptime(sec: Long): String {
    if (sec <= 0L) return "время: —"
    val h = sec / 3600
    val m = (sec % 3600) / 60
    val s = sec % 60
    return if (h > 0) "время: ${h}ч ${m}м ${s}с" else "время: ${m}м ${s}с"
}
