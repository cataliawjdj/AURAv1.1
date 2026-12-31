package Shabaz.aura.ai.notifications

import android.content.Context
import android.util.Log
import Shabaz.aura.ai.data.cloud.AuraCloudRepository
import Shabaz.aura.ai.data.cloud.AuraNotificationType
import Shabaz.aura.ai.data.cloud.AuraTokenCloudRepository
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.messaging.FirebaseMessaging
import com.google.firebase.messaging.FirebaseMessagingService
import com.google.firebase.messaging.RemoteMessage
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch

class AuraFirebaseMessagingService : FirebaseMessagingService() {

    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    override fun onNewToken(token: String) {
        super.onNewToken(token)
        if (token.isBlank()) return
        getSharedPreferences("aura_fcm_prefs", Context.MODE_PRIVATE)
            .edit()
            .putString("fcm_token", token)
            .apply()
        val uid = FirebaseAuth.getInstance().currentUser?.uid
        if (!uid.isNullOrBlank()) {
            serviceScope.launch {
                runCatching { AuraCloudRepository().syncFcmToken(uid, token) }
            }
        }
        subscribeDefaultTopics()
    }

    override fun onMessageReceived(message: RemoteMessage) {
        super.onMessageReceived(message)
        val data = message.data
        val title = data["title"]?.trim().takeUnless { it.isNullOrEmpty() }
            ?: message.notification?.title?.trim().orEmpty().ifBlank { "Aura AI" }
        val body = data["body"]?.trim().takeUnless { it.isNullOrEmpty() }
            ?: data["message"]?.trim().takeUnless { it.isNullOrEmpty() }
            ?: message.notification?.body?.trim().orEmpty()
        if (body.isBlank()) return

        val uid = FirebaseAuth.getInstance().currentUser?.uid.orEmpty()
        val typeKey = data["type"].orEmpty().trim().lowercase()
        val level = data["level"].orEmpty().trim().lowercase().ifBlank { "info" }
        val broadcastKey = data["broadcastKey"].orEmpty().trim()
            .ifBlank { data["announcementId"]?.trim()?.takeIf { it.isNotBlank() }?.let { "fcm_ann_$it" }.orEmpty() }
        val userNotifId = data["notificationId"].orEmpty().trim()
        val tokenAmount = data["tokenAmount"]?.toLongOrNull() ?: 0L
        val deepLink = data["deepLink"].orEmpty().trim()
        val ctaLabel = data["ctaLabel"].orEmpty().trim()
        val ctaUrl = data["ctaUrl"].orEmpty().trim()

        // Enforce strictly one-time delivery per user for broadcast / announcement pushes
        val dedupPrefs = getSharedPreferences("admin-notices", Context.MODE_PRIVATE)
        val scopeId = uid.ifBlank { "device" }
        val effectiveKey = when {
            broadcastKey.isNotBlank() -> broadcastKey
            userNotifId.isNotBlank() -> "notif_$userNotifId"
            typeKey == "broadcast" || message.from?.contains("aura_broadcasts") == true ->
                "fcm_bc_${(title + "|" + body).hashCode().toUInt().toString(36)}"
            else -> ""
        }
        if (effectiveKey.isNotBlank()) {
            val seen = dedupPrefs.getStringSet("seen_broadcast_keys:$scopeId", emptySet()).orEmpty()
            val pushed = dedupPrefs.getStringSet("pushed_broadcast_keys:$scopeId", emptySet()).orEmpty()
            if (effectiveKey in seen || effectiveKey in pushed) {
                return
            }
            dedupPrefs.edit()
                .putStringSet("pushed_broadcast_keys:$scopeId", pushed + effectiveKey)
                .apply()
        }

        val notificationId = when {
            userNotifId.isNotBlank() -> userNotifId.hashCode()
            effectiveKey.isNotBlank() -> effectiveKey.hashCode()
            else -> (title + "|" + body).hashCode()
        }

        when {
            typeKey == "broadcast" || broadcastKey.isNotBlank() || message.from?.contains("aura_broadcasts") == true -> {
                AuraGodNotificationRenderer.postBroadcast(
                    context = applicationContext,
                    notificationId = notificationId,
                    title = title,
                    body = body,
                    level = level,
                    broadcastKey = effectiveKey,
                    uid = uid,
                    ctaLabel = ctaLabel,
                    ctaUrl = ctaUrl,
                )
            }
            typeKey == AuraNotificationType.PAID_TOKEN_REWARD.key ||
                typeKey == AuraNotificationType.BONUS_TOKEN_REWARD.key ||
                typeKey == AuraNotificationType.ACCOUNT_STATUS.key ||
                typeKey == AuraNotificationType.APPEAL_UPDATE.key ||
                typeKey == AuraNotificationType.ADMIN_NOTICE.key -> {
                val parsedType = AuraNotificationType.fromKey(typeKey)
                if (uid.isNotBlank() && userNotifId.isNotBlank()) {
                    serviceScope.launch {
                        runCatching { AuraTokenCloudRepository().markNotificationShown(uid, userNotifId) }
                    }
                }
                AuraGodNotificationRenderer.postUserNotice(
                    context = applicationContext,
                    notificationId = notificationId,
                    title = title,
                    message = body,
                    type = parsedType,
                    tokenAmount = tokenAmount,
                    deepLink = deepLink,
                    uid = uid,
                    userNotificationId = userNotifId,
                    broadcastKey = effectiveKey,
                )
            }
            else -> {
                AuraGodNotificationRenderer.post(
                    context = applicationContext,
                    AuraGodNotificationRenderer.Payload(
                        notificationId = notificationId,
                        channelId = AuraGodNotificationRenderer.CHANNEL_BROADCASTS,
                        badgeText = "AURA AI",
                        subtitle = "Instant Cloud Update",
                        title = title,
                        body = body,
                        deepLink = deepLink,
                        ctaUrl = ctaUrl,
                        ctaLabel = ctaLabel,
                        broadcastKey = effectiveKey,
                        uid = uid,
                        primaryActionLabel = "Open Aura",
                    ),
                )
            }
        }
    }

    companion object {
        fun subscribeDefaultTopics() {
            runCatching {
                val messaging = FirebaseMessaging.getInstance()
                messaging.subscribeToTopic("aura_all_users")
                messaging.subscribeToTopic("aura_broadcasts")
            }.onFailure { e ->
                Log.w("AuraFcm", "Topic subscription deferred: ${e.message}")
            }
        }
    }
}
