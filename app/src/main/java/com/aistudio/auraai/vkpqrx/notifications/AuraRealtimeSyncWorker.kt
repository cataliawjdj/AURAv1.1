package Shabaz.aura.ai.notifications

import android.content.Context
import android.util.Log
import androidx.work.Constraints
import androidx.work.CoroutineWorker
import androidx.work.ExistingPeriodicWorkPolicy
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.PeriodicWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import Shabaz.aura.ai.data.cloud.AuraCloudRepository
import Shabaz.aura.ai.data.cloud.AuraTokenCloudRepository
import Shabaz.aura.ai.data.cloud.AuraTokenPolicy
import com.google.firebase.auth.FirebaseAuth
import java.util.concurrent.TimeUnit

/**
 * Periodic & immediate background RTDB sync worker:
 * - Verifies 24h token balance reset against RTDB server clock
 * - Posts God-style notifications for any newly granted rewards, notices, or global broadcasts
 *   (strictly once per user) even when the app UI is backgrounded or closed.
 */
class AuraRealtimeSyncWorker(
    appContext: Context,
    params: WorkerParameters,
) : CoroutineWorker(appContext, params) {

    override suspend fun doWork(): Result {
        val uid = FirebaseAuth.getInstance().currentUser?.uid
        if (uid.isNullOrBlank()) return Result.success()

        val cloud = AuraCloudRepository()
        val tokenCloud = AuraTokenCloudRepository()
        val prefs = applicationContext.getSharedPreferences("admin-notices", Context.MODE_PRIVATE)

        // 1. Check 24h wallet cycle reset in background
        runCatching {
            val (wallet, serverNowMs) = tokenCloud.ensureWalletAndCheckResetWithServerTime(uid)
            val cyclePrefKey = "last_notified_reset_cycle:$uid"
            val lastNotifiedCycle = prefs.getLong(cyclePrefKey, 0L)
            if (wallet.cycleStartedAt > 0L) {
                if (lastNotifiedCycle in 1L until wallet.cycleStartedAt &&
                    wallet.freeUsedInCycle == 0L &&
                    (serverNowMs - wallet.cycleStartedAt) < AuraTokenPolicy.CYCLE_DURATION_MS
                ) {
                    prefs.edit().putLong(cyclePrefKey, wallet.cycleStartedAt).apply()
                    AuraGodNotificationRenderer.postDailyReset(
                        context = applicationContext,
                        uid = uid,
                        freeAllowance = wallet.freeAllowance,
                        cycleKey = wallet.cycleStartedAt.toString(),
                    )
                } else if (lastNotifiedCycle == 0L) {
                    prefs.edit().putLong(cyclePrefKey, wallet.cycleStartedAt).apply()
                }
            }
        }.onFailure { e ->
            Log.w("AuraSyncWorker", "Background wallet check failed: ${e.message}")
        }

        // 2. Sync pending per-user notifications
        runCatching {
            val pending = tokenCloud.userNotificationsHistory(uid, limit = 20)
                .filter { !it.dismissed && !it.inAppShown }
                .sortedBy { it.createdAt }
            for (notif in pending) {
                val pushKey = "notif_${notif.id}"
                if (markPushedOnce(prefs, uid, pushKey)) {
                    AuraGodNotificationRenderer.postUserNotice(
                        context = applicationContext,
                        notificationId = notif.id.hashCode(),
                        title = notif.title,
                        message = notif.message,
                        type = notif.type,
                        tokenAmount = notif.tokenAmount,
                        deepLink = notif.deepLink,
                        uid = uid,
                        userNotificationId = notif.id,
                    )
                }
            }
        }

        // 3. Sync whole-app global broadcasts (strictly one-time per user)
        runCatching {
            val seenLocal = prefs.getStringSet("seen_broadcast_keys:$uid", emptySet()).orEmpty()
            val pushedLocal = prefs.getStringSet("pushed_broadcast_keys:$uid", emptySet()).orEmpty()
            val controls = runCatching {
                AuraCloudRepository().run {
                    val userSnap = Shabaz.aura.ai.data.cloud.AuraRealtimeDatabase.read(
                        Shabaz.aura.ai.data.cloud.FirebaseContract.Paths.adminUserControls(uid),
                    )
                    (userSnap?.get("seenBroadcasts") as? Map<*, *>)?.keys?.mapNotNull { it as? String }?.toSet().orEmpty()
                }
            }.getOrDefault(emptySet())
            val allKnownSeen = seenLocal + controls

            val platform = cloud.platformSettings()
            val allAnnouncements = buildList {
                addAll(cloud.announcements(limit = 50).filter { it.published && it.title.isNotBlank() && it.body.isNotBlank() })
                if (platform.announcementTitle.isNotBlank() && platform.announcementBody.isNotBlank()) {
                    add(
                        AuraCloudRepository.Announcement(
                            id = "platform",
                            title = platform.announcementTitle.trim(),
                            body = platform.announcementBody.trim(),
                            level = platform.announcementLevel,
                            published = true,
                            createdAt = platform.updatedAt,
                            isPopup = true,
                        ),
                    )
                }
            }

            allAnnouncements.forEach { ann ->
                val key = broadcastKeyFor(ann)
                if (key !in allKnownSeen && "push_$key" !in pushedLocal && key !in pushedLocal) {
                    if (markPushedOnce(prefs, uid, "push_$key")) {
                        AuraGodNotificationRenderer.postBroadcast(
                            context = applicationContext,
                            notificationId = key.hashCode(),
                            title = ann.title,
                            body = ann.body,
                            level = ann.level,
                            broadcastKey = key,
                            uid = uid,
                            ctaLabel = ann.ctaLabel,
                            ctaUrl = ann.ctaUrl,
                        )
                    }
                }
            }
        }

        return Result.success()
    }

    private fun markPushedOnce(prefs: android.content.SharedPreferences, uid: String, key: String): Boolean {
        val current = prefs.getStringSet("pushed_broadcast_keys:$uid", emptySet()).orEmpty().toMutableSet()
        if (!current.add(key)) return false
        prefs.edit().putStringSet("pushed_broadcast_keys:$uid", current).apply()
        return true
    }

    private fun broadcastKeyFor(announcement: AuraCloudRepository.Announcement): String {
        val safeId = announcement.id.replace(Regex("[^A-Za-z0-9_:-]"), "_").ifBlank { "global" }
        val contentHash = (
            31 * announcement.title.trim().hashCode() +
                17 * announcement.body.trim().hashCode() +
                announcement.level.trim().lowercase().hashCode()
            ).toUInt().toString(36)
        return "ann_${safeId}_$contentHash"
    }

    companion object {
        private const val WORK_PERIODIC = "aura_realtime_sync_periodic"
        private const val WORK_IMMEDIATE = "aura_realtime_sync_immediate"

        fun schedule(context: Context, triggerImmediate: Boolean = false) {
            val constraints = Constraints.Builder()
                .setRequiredNetworkType(NetworkType.CONNECTED)
                .build()
            val manager = WorkManager.getInstance(context)
            val periodic = PeriodicWorkRequestBuilder<AuraRealtimeSyncWorker>(15, TimeUnit.MINUTES)
                .setConstraints(constraints)
                .build()
            manager.enqueueUniquePeriodicWork(
                WORK_PERIODIC,
                ExistingPeriodicWorkPolicy.KEEP,
                periodic,
            )
            if (triggerImmediate) {
                val immediate = OneTimeWorkRequestBuilder<AuraRealtimeSyncWorker>()
                    .setConstraints(constraints)
                    .build()
                manager.enqueueUniqueWork(
                    WORK_IMMEDIATE,
                    ExistingWorkPolicy.REPLACE,
                    immediate,
                )
            }
        }
    }
}
