package air.drop.app

import android.annotation.SuppressLint
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageManager
import android.net.wifi.WpsInfo
import android.net.wifi.p2p.WifiP2pConfig
import android.net.wifi.p2p.WifiP2pDevice
import android.net.wifi.p2p.WifiP2pInfo
import android.net.wifi.p2p.WifiP2pManager
import android.net.wifi.p2p.nsd.WifiP2pDnsSdServiceInfo
import android.net.wifi.p2p.nsd.WifiP2pDnsSdServiceRequest
import android.os.Handler
import android.os.Looper
import androidx.core.content.ContextCompat
import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread

/**
 * Передача без сети и без Google-сервисов: штатный Wi-Fi Direct (WifiP2pManager) из самого Android.
 * Обнаружение — DNS-SD (устройства объявляют сервис _airdrop._tcp), данные — TCP внутри Wi-Fi Direct группы,
 * поверх — тот же SecureChannel, что и для LAN. На принимающем устройстве Android показывает
 * системный запрос на подключение — его нужно принять.
 *
 * Порядок при отправке: removeGroup → discoverPeers (устройство должно быть в списке пиров) → connect.
 * Когда группа создана, владелец группы принимает TCP на P2P_PORT, второй участник подключается к нему
 * (адрес владельца, а если система его не сообщила — стандартный 192.168.49.1).
 */
@SuppressLint("MissingPermission")
class WifiDirectLink(
    ctx: Context,
    private val settings: Settings,
    private val cb: Callbacks,
) {
    interface Callbacks {
        fun onPeerFound(address: String, id: String, name: String, type: DeviceType)
        fun onIncoming(conn: Connection)
        fun onError(source: String, message: String?)
    }

    companion object {
        const val SERVICE_TYPE = "_airdrop._tcp"
        const val P2P_PORT = 47476 // внутренний порт внутри Wi-Fi Direct группы
        private const val GO_DEFAULT_IP = "192.168.49.1" // адрес владельца группы по умолчанию в Android
        private const val ACCEPT_TIMEOUT_MS = 40_000
        private const val CLIENT_TIMEOUT_MS = 30_000L

        fun reasonName(r: Int) = when (r) {
            WifiP2pManager.P2P_UNSUPPORTED -> "P2P_UNSUPPORTED"
            WifiP2pManager.BUSY -> "BUSY"
            WifiP2pManager.NO_SERVICE_REQUESTS -> "NO_SERVICE_REQUESTS"
            else -> "ERROR($r)"
        }
    }

    private class Pending { val result = CompletableFuture<Connection>() }

    private val app = ctx.applicationContext
    private val handler = Handler(Looper.getMainLooper())
    private val manager = app.getSystemService(Context.WIFI_P2P_SERVICE) as? WifiP2pManager
    val supported: Boolean = manager != null && app.packageManager.hasSystemFeature(PackageManager.FEATURE_WIFI_DIRECT)

    private var channel: WifiP2pManager.Channel? = null
    private var registered = false
    @Volatile private var discovering = false
    @Volatile private var advertising = false
    @Volatile private var pending: Pending? = null
    @Volatile private var live = false
    @Volatile private var acceptSocket: ServerSocket? = null
    private val establishing = AtomicBoolean(false)

    /** Номер попытки: устаревший поток не должен разрушать группу, созданную новой попыткой. */
    private val gen = AtomicInteger()

    private val receiver = object : BroadcastReceiver() {
        override fun onReceive(c: Context, i: Intent) {
            when (i.action) {
                WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION -> {
                    val st = i.getIntExtra(WifiP2pManager.EXTRA_WIFI_STATE, -1)
                    DebugLog.add("p2p state: " + if (st == WifiP2pManager.WIFI_P2P_STATE_ENABLED) "ENABLED" else "DISABLED")
                    cb.onError("state", if (st == WifiP2pManager.WIFI_P2P_STATE_DISABLED) "WIFI_P2P_DISABLED" else null)
                }
                WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION -> requestInfo(0)
            }
        }
    }

    /** Информация о группе иногда приходит раньше, чем назначен адрес, поэтому при пустом адресе спрашиваем ещё раз. */
    private fun requestInfo(attempt: Int) {
        val ch = channel ?: return
        try {
            manager?.requestConnectionInfo(ch) { info ->
                if (info != null && info.groupFormed) {
                    if (info.groupOwnerAddress == null && !info.isGroupOwner && attempt < 3) {
                        handler.postDelayed({ requestInfo(attempt + 1) }, 500)
                    } else onGroupFormed(info)
                }
            }
        } catch (_: SecurityException) { }
    }

    @Synchronized
    private fun ensure(): Pair<WifiP2pManager, WifiP2pManager.Channel>? {
        val m = manager ?: return null
        if (!supported) return null
        var ch = channel
        if (ch == null) {
            ch = try { m.initialize(app, Looper.getMainLooper()) { channel = null } } catch (_: SecurityException) { null }
            channel = ch
        }
        if (ch == null) return null
        if (!registered) {
            registered = true
            val f = IntentFilter().apply {
                addAction(WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION)
                addAction(WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION)
            }
            ContextCompat.registerReceiver(app, receiver, f, ContextCompat.RECEIVER_NOT_EXPORTED)
        }
        return m to ch
    }

    private fun action(source: String, onFail: () -> Unit = {}) = object : WifiP2pManager.ActionListener {
        override fun onSuccess() { cb.onError(source, null) }
        override fun onFailure(reason: Int) {
            DebugLog.add("p2p $source failed: ${reasonName(reason)}")
            cb.onError(source, "$source: ${reasonName(reason)}")
            onFail()
        }
    }

    // ---------- объявление себя ----------

    fun startAdvertising() {
        val (m, ch) = ensure() ?: return
        if (advertising) return
        advertising = true
        val txt = mapOf("i" to settings.deviceId, "t" to settings.deviceType.code, "n" to settings.name.value)
        val info = WifiP2pDnsSdServiceInfo.newInstance("ad" + settings.deviceId.take(10), SERVICE_TYPE, txt)
        try {
            m.clearLocalServices(ch, null)
            m.addLocalService(ch, info, object : WifiP2pManager.ActionListener {
                override fun onSuccess() { DebugLog.add("p2p advertising on"); cb.onError("advertise", null) }
                override fun onFailure(reason: Int) {
                    advertising = false
                    DebugLog.add("p2p advertise failed: ${reasonName(reason)}")
                    cb.onError("advertise", "advertise: ${reasonName(reason)}")
                }
            })
        } catch (_: SecurityException) {
            advertising = false
            cb.onError("advertise", "MISSING_PERMISSION")
        }
    }

    fun stopAdvertising() {
        advertising = false
        val (m, ch) = ensure() ?: return
        try { m.clearLocalServices(ch, null) } catch (_: Exception) { }
    }

    // ---------- поиск других ----------

    fun startDiscovery() {
        val (m, ch) = ensure() ?: return
        if (discovering) return
        discovering = true
        try {
            m.setDnsSdResponseListeners(
                ch,
                WifiP2pManager.DnsSdServiceResponseListener { _, _, _ -> },
                WifiP2pManager.DnsSdTxtRecordListener { _, txt, dev -> handleTxt(txt, dev) },
            )
        } catch (_: SecurityException) { }
        DebugLog.add("p2p discovery on")
        refreshDiscovery()
    }

    /** Поиск в Wi-Fi Direct сам останавливается через ~2 минуты, поэтому его периодически перезапускаем. */
    fun refreshDiscovery() {
        if (!discovering || pending != null || establishing.get() || live) return
        val (m, ch) = ensure() ?: return
        try {
            m.clearServiceRequests(ch, null)
            m.addServiceRequest(ch, WifiP2pDnsSdServiceRequest.newInstance(), action("discover"))
            m.discoverServices(ch, action("discover"))
        } catch (_: SecurityException) {
            cb.onError("discover", "MISSING_PERMISSION")
        }
    }

    fun stopDiscovery() {
        discovering = false
        val (m, ch) = ensure() ?: return
        try {
            m.clearServiceRequests(ch, null)
            m.stopPeerDiscovery(ch, null)
        } catch (_: Exception) { }
    }

    private fun handleTxt(txt: Map<String, String>, dev: WifiP2pDevice) {
        val id = txt["i"] ?: return
        if (id == settings.deviceId || id.length < 8) return
        cb.onPeerFound(dev.deviceAddress, id, Settings.clean(txt["n"] ?: "").ifEmpty { "?" }, DeviceType.from(txt["t"]))
    }

    // ---------- соединение ----------

    /** Отправитель: запросить соединение с устройством. Получателю Android покажет запрос — его нужно принять. */
    fun connect(address: String): CompletableFuture<Connection> {
        val p = Pending()
        val pair = ensure()
        if (pair == null) {
            p.result.completeExceptionally(IOException("wifi direct unavailable"))
            return p.result
        }
        val (m, ch) = pair
        gen.incrementAndGet()
        runCatching { acceptSocket?.close() } // устаревшее ожидание приёма не должно мешать новой попытке
        pending = p
        DebugLog.add("p2p connect to $address")

        fun doConnect(retry: Int) {
            if (pending !== p) return
            try {
                val cfg = WifiP2pConfig().apply {
                    deviceAddress = address
                    wps.setup = WpsInfo.PBC
                    groupOwnerIntent = 0
                }
                m.connect(ch, cfg, object : WifiP2pManager.ActionListener {
                    override fun onSuccess() { DebugLog.add("p2p connect request sent, waiting for the other device") }
                    override fun onFailure(reason: Int) {
                        DebugLog.add("p2p connect failed: ${reasonName(reason)} (try ${retry + 1})")
                        if (reason == WifiP2pManager.BUSY && retry < 2) handler.postDelayed({ doConnect(retry + 1) }, 1500)
                        else fail(p, IOException("wifi direct: ${reasonName(reason)}"))
                    }
                })
            } catch (_: SecurityException) {
                fail(p, IOException("MISSING_PERMISSION"))
            }
        }

        // сброс старой группы → поиск пиров (устройство должно быть в текущем списке) → connect
        val afterDiscover = { handler.postDelayed({ doConnect(0) }, 1200) }
        val discover = {
            try {
                m.discoverPeers(ch, object : WifiP2pManager.ActionListener {
                    override fun onSuccess() { afterDiscover() }
                    override fun onFailure(reason: Int) {
                        DebugLog.add("p2p discoverPeers failed: ${reasonName(reason)}")
                        afterDiscover()
                    }
                })
            } catch (_: SecurityException) { fail(p, IOException("MISSING_PERMISSION")) }
        }
        try {
            m.removeGroup(ch, object : WifiP2pManager.ActionListener {
                override fun onSuccess() { discover() }
                override fun onFailure(reason: Int) { discover() }
            })
        } catch (_: SecurityException) { discover() }
        return p.result
    }

    /** Отмена ожидания (пользователь отменил или время вышло). */
    fun cancelConnect() {
        gen.incrementAndGet()
        pending = null
        runCatching { acceptSocket?.close() }
        val (m, ch) = ensure() ?: return
        try { m.cancelConnect(ch, null) } catch (_: Exception) { }
        removeGroup()
    }

    private fun fail(p: Pending, e: Exception) {
        if (pending === p) pending = null
        p.result.completeExceptionally(e)
        try { channel?.let { manager?.cancelConnect(it, null) } } catch (_: Exception) { }
    }

    private fun onGroupFormed(info: WifiP2pInfo) {
        if (live || !establishing.compareAndSet(false, true)) return
        val p = pending
        val myGen = gen.get()
        DebugLog.add("p2p group formed: owner=${info.isGroupOwner}, ip=${info.groupOwnerAddress?.hostAddress}, outgoing=${p != null}")
        thread(isDaemon = true, name = "p2p-establish") {
            try {
                val sock: Socket
                if (info.isGroupOwner) {
                    val ss = ServerSocket()
                    try {
                        ss.reuseAddress = true
                        ss.bind(InetSocketAddress(P2P_PORT))
                        ss.soTimeout = ACCEPT_TIMEOUT_MS
                        acceptSocket = ss
                        sock = ss.accept()
                    } finally { try { ss.close() } catch (_: Exception) { }; if (acceptSocket === ss) acceptSocket = null }
                } else {
                    val host = info.groupOwnerAddress?.hostAddress ?: GO_DEFAULT_IP
                    sock = connectWithRetry(host, P2P_PORT, CLIENT_TIMEOUT_MS)
                }
                sock.tcpNoDelay = true
                sock.soTimeout = 150_000
                live = true
                DebugLog.add("p2p data link up")
                val conn = Connection(sock.getInputStream(), sock.getOutputStream(), {
                    live = false
                    advertising = false // группа сбрасывает объявление сервиса — Engine объявит заново
                    try { sock.close() } catch (_: Exception) { }
                    removeGroup()
                }, !info.isGroupOwner)
                if (p != null) {
                    if (pending === p) pending = null
                    if (!p.result.complete(conn)) conn.close()
                } else cb.onIncoming(conn)
            } catch (e: Exception) {
                DebugLog.add("p2p data link failed: ${e.javaClass.simpleName}: ${e.message}")
                if (p != null) fail(p, e)
                if (gen.get() == myGen) removeGroup()
            } finally {
                establishing.set(false)
            }
        }
    }

    private fun connectWithRetry(host: String, port: Int, totalMs: Long): Socket {
        val end = System.currentTimeMillis() + totalMs
        var last: Exception? = null
        while (System.currentTimeMillis() < end) {
            val s = Socket()
            try {
                s.connect(InetSocketAddress(host, port), 3000)
                return s
            } catch (e: Exception) {
                last = e
                try { s.close() } catch (_: Exception) { }
                Thread.sleep(600)
            }
        }
        throw last ?: IOException("timeout")
    }

    fun removeGroup() {
        val (m, ch) = ensure() ?: return
        try { m.removeGroup(ch, null) } catch (_: Exception) { }
    }

    /** Полная остановка (выход из приложения). */
    fun release() {
        stopAdvertising(); stopDiscovery(); cancelConnect()
    }
}
