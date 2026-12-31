package Shabaz.aura.ai.data.update

import android.Manifest
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.BitmapFactory
import android.os.Build
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.ui.platform.LocalContext
import androidx.core.app.NotificationCompat
import androidx.core.app.NotificationManagerCompat
import androidx.core.content.ContextCompat
import Shabaz.aura.ai.AppContainer
import Shabaz.aura.ai.AppNotifications
import Shabaz.aura.ai.MainActivity
import Shabaz.aura.ai.R
import Shabaz.aura.ai.ui.AuraDeepLinks
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map

private const val CHANNEL_APP_UPDATES = "aura_app_updates"
private const val PREFS_UPDATE_NOTIF = "app-update-notifications"

/**
 * Observes `app_updates/latest` in Firebase Realtime Database for the signed-in user,
 * updating [UpdateManager] immediately and posting a deduplicated local notification
 * when a newer enabled release is published.
 */
@Composable
internal fun RealtimeAppUpdateObserver(
    container: AppContainer,
    userId: String?,
) {
    val context = LocalContext.current

    LaunchedEffect(userId) {
        if (userId.isNullOrBlank()) return@LaunchedEffect
        val prefs = context.getSharedPreferences(PREFS_UPDATE_NOTIF, Context.MODE_PRIVATE)
        val notifEnabledFlow = container.settings.settings
            .map { it.notificationsEnabled }
            .distinctUntilChanged()

        try {
            combine(
                container.updates.repository.observeLatestRelease(),
                notifEnabledFlow,
            ) { release, notificationsEnabled ->
                release to notificationsEnabled
            }.catch {
                // Silent resilience when offline or permission changes
            }.collect { (release, notificationsEnabled) ->
                container.updates.onRealtimeReleaseChanged(release)

                val installedCode = container.updates.installedVersionCode()
                val notifId = "aura_app_update_latest".hashCode()
                if (release == null ||
                    !UpdateInstallPolicy.isUpdateAvailable(installedCode, release) ||
                    !UpdateInstallPolicy.supportsDeviceAbi(release.supportedAbis, Build.SUPPORTED_ABIS.toList())
                ) {
                    NotificationManagerCompat.from(context).cancel(notifId)
                    return@collect
                }

                if (notificationsEnabled && markUpdateNotifiedOnce(prefs, release.id)) {
                    val isMandatory = release.isMandatoryFor(installedCode)
                    val title = if (isMandatory) {
                        "Required Aura Update · v${release.versionName}"
                    } else {
                        "Aura Update Available · v${release.versionName}"
                    }
                    val body = release.changelog.lineSequence()
                        .map { it.trim().removePrefix("-").removePrefix("*").trim() }
                        .firstOrNull { it.isNotBlank() }
                        ?: "Build ${release.versionCode} is ready to install."
                    postUpdateNotification(
                        context = context,
                        notificationId = notifId,
                        title = title,
                        message = body,
                        mandatory = isMandatory,
                    )
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            // Silent resilience
        }
    }
}

private fun markUpdateNotifiedOnce(prefs: android.content.SharedPreferences, releaseId: String): Boolean {
    val key = "notified:$releaseId"
    if (prefs.getBoolean(key, false)) return false
    prefs.edit().putBoolean(key, true).apply()
    return true
}

private fun postUpdateNotification(
    context: Context,
    notificationId: Int,
    title: String,
    message: String,
    mandatory: Boolean,
) {
    Shabaz.aura.ai.notifications.AuraGodNotificationRenderer.postUpdateNotification(
        context = context,
        notificationId = notificationId,
        title = title,
        message = message,
        mandatory = mandatory,
    )
}
