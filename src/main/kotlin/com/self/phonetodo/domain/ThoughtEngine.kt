package com.self.phonetodo.domain

import com.self.phonetodo.model.THOUGHT_DATA_VERSION
import com.self.phonetodo.model.Thought
import com.self.phonetodo.model.ThoughtData
import java.time.Instant
import java.time.ZoneId

/**
 * Pure domain helpers and LWW tombstone merge engine for Thoughts ("思考").
 */
object ThoughtEngine {

    const val TOMBSTONE_TTL_MS = 30L * 86_400_000L

    private val DIVIDER_LINE_REGEX = Regex("""^[—\-=·\s]{2,}.*[—\-=·\s]{2,}$""")

    /** Pinned topics first, then most recently updated, then most recently created. */
    fun sortThoughts(thoughts: List<Thought>): List<Thought> =
        thoughts.sortedWith(
            compareByDescending<Thought> { it.pinned }
                .thenByDescending { it.updatedAt }
                .thenByDescending { it.createdAt }
                .thenBy { it.id },
        )

    /**
     * Extracts a clean single-line preview for collapsed cards.
     * Prefers the first substantive line (skipping pure date-divider lines when possible).
     */
    fun previewLine(content: String): String {
        val lines = content.lineSequence()
            .map { it.trim().replace(Regex("""\s+"""), " ") }
            .filter { it.isNotEmpty() }
            .toList()
        if (lines.isEmpty()) return ""
        return lines.firstOrNull { !DIVIDER_LINE_REGEX.matches(it) } ?: lines.first()
    }

    /** Formats a lightweight date divider such as "—— 12月1日 ——". */
    fun formatDateDivider(
        nowMs: Long = System.currentTimeMillis(),
        zoneId: ZoneId = ZoneId.systemDefault(),
    ): String {
        val date = Instant.ofEpochMilli(nowMs).atZone(zoneId).toLocalDate()
        return "—— ${date.monthValue}月${date.dayOfMonth}日 ——"
    }

    /**
     * Inserts a date divider cleanly at [cursorIndex] (clamped to [0, content.length])
     * and returns the updated text plus the recommended new cursor position right after the divider.
     */
    fun insertDateDivider(
        content: String,
        cursorIndex: Int = content.length,
        nowMs: Long = System.currentTimeMillis(),
        zoneId: ZoneId = ZoneId.systemDefault(),
    ): Pair<String, Int> {
        val divider = formatDateDivider(nowMs, zoneId)
        val safeCursor = cursorIndex.coerceIn(0, content.length)
        val before = content.substring(0, safeCursor)
        val after = content.substring(safeCursor)

        val leadingBreak = when {
            before.isEmpty() -> ""
            before.endsWith("\n\n") -> ""
            before.endsWith("\n") -> "\n"
            else -> "\n\n"
        }
        val trailingBreak = when {
            after.startsWith("\n") -> ""
            else -> "\n"
        }
        val inserted = "$leadingBreak$divider$trailingBreak"
        val nextText = before + inserted + after
        val nextCursor = (before.length + inserted.length).coerceAtMost(nextText.length)
        return nextText to nextCursor
    }

    /** Order-insensitive semantic equality for sync loop termination. */
    fun isSemanticallyEqual(a: ThoughtData, b: ThoughtData): Boolean {
        if (a.thoughts.size != b.thoughts.size) return false
        return a.thoughts.associateBy { it.id } == b.thoughts.associateBy { it.id }
    }

    /** Deterministic per-item LWW + deletedAt tombstone merge with 30-day pruning. */
    fun merge(
        local: ThoughtData,
        remote: ThoughtData,
        nowMs: Long = System.currentTimeMillis(),
    ): ThoughtData {
        val cutoff = nowMs - TOMBSTONE_TTL_MS
        val byId = LinkedHashMap<String, Thought>()
        for (item in local.thoughts) {
            byId[item.id] = item
        }
        for (remoteItem in remote.thoughts) {
            val localItem = byId[remoteItem.id]
            if (localItem == null) {
                byId[remoteItem.id] = remoteItem
            } else {
                val lTime = maxOf(localItem.updatedAt, localItem.deletedAt ?: 0L, localItem.createdAt)
                val rTime = maxOf(remoteItem.updatedAt, remoteItem.deletedAt ?: 0L, remoteItem.createdAt)
                byId[remoteItem.id] = if (rTime > lTime) remoteItem else localItem
            }
        }
        val merged = byId.values
            .filter { it.deletedAt == null || it.deletedAt >= cutoff }
            .sortedWith(
                compareByDescending<Thought> { it.pinned }
                    .thenByDescending { it.updatedAt }
                    .thenByDescending { it.createdAt }
                    .thenBy { it.id },
            )
        return ThoughtData(
            version = THOUGHT_DATA_VERSION,
            thoughts = merged,
        )
    }
}
