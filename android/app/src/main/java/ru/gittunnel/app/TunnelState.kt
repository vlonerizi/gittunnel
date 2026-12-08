package ru.gittunnel.app

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update

enum class ConnectionStatus {
    DISCONNECTED,
    CONNECTING,
    CONNECTED,
    ERROR
}

data class TunnelUiState(
    val status: ConnectionStatus = ConnectionStatus.DISCONNECTED,
    val error: String = "",
    val transportName: String = "",
    val uptimeSec: Long = 0,
    val txMbps: Double = 0.0,
    val rxMbps: Double = 0.0,
    val avgPushMs: Long = 0,
    val avgPollMs: Long = 0,
    val activeStreams: Int = 0,
    val rateLimits: Long = 0,
    val retransmits: Long = 0,
    val totalBatches: Long = 0,
    val totalErrors: Long = 0,
    val logs: List<String> = emptyList()
)

object TunnelState {
    private val _state = MutableStateFlow(TunnelUiState())
    val state: StateFlow<TunnelUiState> = _state.asStateFlow()

    fun setConnecting() {
        _state.update {
            it.copy(
                status = ConnectionStatus.CONNECTING,
                error = "",
                txMbps = 0.0,
                rxMbps = 0.0,
                uptimeSec = 0
            )
        }
    }

    fun setConnected(transportName: String = "") {
        _state.update {
            it.copy(
                status = ConnectionStatus.CONNECTED,
                error = "",
                transportName = transportName.ifBlank { it.transportName }
            )
        }
    }

    fun setDisconnected() {
        _state.update {
            it.copy(
                status = ConnectionStatus.DISCONNECTED,
                error = "",
                txMbps = 0.0,
                rxMbps = 0.0,
                activeStreams = 0,
                uptimeSec = 0
            )
        }
    }

    fun setError(message: String) {
        _state.update {
            it.copy(
                status = ConnectionStatus.ERROR,
                error = message,
                txMbps = 0.0,
                rxMbps = 0.0
            )
        }
    }

    fun updateStats(
        transportName: String,
        uptimeSec: Long,
        txMbps: Double,
        rxMbps: Double,
        avgPushMs: Long,
        avgPollMs: Long,
        activeStreams: Int,
        rateLimits: Long,
        retransmits: Long,
        totalBatches: Long,
        totalErrors: Long
    ) {
        _state.update {
            it.copy(
                status = ConnectionStatus.CONNECTED,
                error = "",
                transportName = transportName.ifBlank { it.transportName },
                uptimeSec = uptimeSec,
                txMbps = txMbps,
                rxMbps = rxMbps,
                avgPushMs = avgPushMs,
                avgPollMs = avgPollMs,
                activeStreams = activeStreams,
                rateLimits = rateLimits,
                retransmits = retransmits,
                totalBatches = totalBatches,
                totalErrors = totalErrors
            )
        }
    }

    fun appendLog(line: String) {
        if (line.isBlank()) return
        _state.update { cur ->
            val next = (cur.logs + line).takeLast(200)
            cur.copy(logs = next)
        }
    }

    fun clearLogs() {
        _state.update { it.copy(logs = emptyList()) }
    }
}
