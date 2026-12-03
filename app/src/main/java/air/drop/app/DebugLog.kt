package air.drop.app

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

/** Журнал событий в памяти (последние 300 строк): Настройки → «Журнал» → «Копировать». */
object DebugLog {
    private val fmt = SimpleDateFormat("HH:mm:ss", Locale.US)
    private val _lines = MutableStateFlow<List<String>>(emptyList())
    val lines: StateFlow<List<String>> = _lines.asStateFlow()

    @Synchronized
    fun add(msg: String) {
        _lines.value = (_lines.value + "${fmt.format(Date())} $msg").takeLast(300)
    }

    @Synchronized
    fun clear() { _lines.value = emptyList() }

    fun text(): String = _lines.value.joinToString("\n")
}
