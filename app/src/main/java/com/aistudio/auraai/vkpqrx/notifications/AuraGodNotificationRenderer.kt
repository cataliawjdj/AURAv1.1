package Shabaz.aura.ai.notifications

import android.Manifest
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.graphics.Canvas
import android.graphics.Color
import android.graphics.Paint
import android.graphics.PorterDuff
import android.graphics.PorterDuffXfermode
import android.graphics.Rect
import android.net.Uri
import android.os.Build
import android.view.View
import android.widget.RemoteViews
import androidx.core.app.NotificationCompat
import androidx.core.app.NotificationManagerCompat
import androidx.core.content.ContextCompat
import Shabaz.aura.ai.AppNotifications
import Shabaz.aura.ai.MainActivity
import Shabaz.aura.ai.R
import Shabaz.aura.ai.data.cloud.AuraNotificationType
import Shabaz.aura.ai.data.cloud.AuraTokenPolicy
import Shabaz.aura.ai.ui.AuraDeepLinks

internal object AuraGodNotificationRenderer {
    const val CHANNEL_BROADCASTS = "aura_god_broadcasts"
    const val CHANNEL_REWARDS = "aura_god_rewards"
    const val CHANNEL_ACCOUNT = "aura_god_account"
    const val CHANNEL_SUPPORT = "aura_support_chat"
    const val CHANNEL_UPDATES = "aura_app_updates"

    data class Payload(
        val notificationId: Int,
        val channelId: String,
        val badgeText: String,
        val subtitle: String,
        val title: String,
        val body: String,
        val accentColorInt: Int = 0xFF2563EB.toInt(),
        val tokenHighlight: String? = null,
        val tokenLabel: String = "TOKEN WALLET UPDATE",
        val deepLink: String = "",
        val supportConversationId: String = "",
        val ctaUrl: String = "",
        val ctaLabel: String = "",
        val broadcastKey: String = "",
        val userNotificationId: String = "",
        val uid: String = "",
        val primaryActionLabel: String = "",
        val dismissActionLabel: String = "Got it",
    )

    fun ensureChannels(context: Context) {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return
        val manager = context.getSystemService(NotificationManager::class.java) ?: return
        val specs = listOf(
            NotificationChannel(
                CHANNEL_BROADCASTS,
                "Global Broadcasts",
                NotificationManager.IMPORTANCE_HIGH,
            ).apply {
                description = "App-wide announcements and important updates from Aura AI"
                enableLights(true)
                lightColor = 0xFF2563EB.toInt()
                enableVibration(true)
                vibrationPattern = longArrayOf(0L, 110L, 70L, 150L)
                lockscreenVisibility = NotificationCompat.VISIBILITY_PUBLIC
                setShowBadge(true)
            },
            NotificationChannel(
                CHANNEL_REWARDS,
                "Token Rewards & Resets",
                NotificationManager.IMPORTANCE_HIGH,
            ).apply {
                description = "Token wallet rewards, bonus credits, and 24-hour daily resets"
                enableLights(true)
                lightColor = 0xFF10B981.toInt()
                enableVibration(true)
                vibrationPattern = longArrayOf(0L, 90L, 60L, 140L, 60L, 180L)
                lockscreenVisibility = NotificationCompat.VISIBILITY_PUBLIC
                setShowBadge(true)
            },
            NotificationChannel(
                CHANNEL_ACCOUNT,
                "Account & Security",
                NotificationManager.IMPORTANCE_HIGH,
            ).apply {
                description = "Direct account notices, restrictions, and appeal decisions"
                enableLights(true)
                lightColor = 0xFFF59E0B.toInt()
                enableVibration(true)
                vibrationPattern = longArrayOf(0L, 140L, 80L, 140L)
                lockscreenVisibility = NotificationCompat.VISIBILITY_PUBLIC
                setShowBadge(true)
            },
            NotificationChannel(
                CHANNEL_SUPPORT,
                "Support Messages",
                NotificationManager.IMPORTANCE_HIGH,
            ).apply {
                description = "Replies from Aura Support"
                enableLights(true)
                lightColor = 0xFF06B6D4.toInt()
                enableVibration(true)
                vibrationPattern = longArrayOf(0L, 100L, 60L, 120L)
                lockscreenVisibility = NotificationCompat.VISIBILITY_PRIVATE
                setShowBadge(true)
            },
            NotificationChannel(
                CHANNEL_UPDATES,
                "App Updates",
                NotificationManager.IMPORTANCE_HIGH,
            ).apply {
                description = "New Aura AI build releases"
                enableLights(true)
                lightColor = 0xFF7C3AED.toInt()
                enableVibration(true)
                vibrationPattern = longArrayOf(0L, 110L, 70L, 140L)
                lockscreenVisibility = NotificationCompat.VISIBILITY_PUBLIC
                setShowBadge(true)
            },
        )
        manager.createNotificationChannels(specs)
    }

    fun canPost(context: Context): Boolean {
        if (!AppNotifications.enabled(context)) return false
        if (!NotificationManagerCompat.from(context).areNotificationsEnabled()) return false
        if (Build.VERSION.SDK_INT >= 33 &&
            ContextCompat.checkSelfPermission(context, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            return false
        }
        return true
    }

    fun post(context: Context, payload: Payload) {
        if (!canPost(context)) return
        ensureChannels(context)

        val safeTitle = payload.title.trim().ifBlank { "Aura AI" }
        val safeBody = payload.body.trim().ifBlank { "Open Aura AI to view details." }
        val packageName = context.packageName
        val circularAvatar = circularLogoBitmap(context)

        val collapsed = RemoteViews(packageName, R.layout.notification_aura_god_collapsed).apply {
            setTextViewText(R.id.god_notif_badge_collapsed, payload.badgeText.uppercase())
            setTextViewText(R.id.god_notif_title_collapsed, safeTitle)
            setTextViewText(R.id.god_notif_body_collapsed, safeBody)
            if (!payload.tokenHighlight.isNullOrBlank()) {
                setViewVisibility(R.id.god_notif_token_collapsed, View.VISIBLE)
                setTextViewText(R.id.god_notif_token_collapsed, payload.tokenHighlight)
            } else {
                setViewVisibility(R.id.god_notif_token_collapsed, View.GONE)
            }
        }

        val expanded = RemoteViews(packageName, R.layout.notification_aura_god_expanded).apply {
            if (circularAvatar != null) {
                setImageViewBitmap(R.id.god_notif_avatar, circularAvatar)
            }
            setTextViewText(R.id.god_notif_subtitle, payload.subtitle)
            setTextViewText(R.id.god_notif_badge, payload.badgeText.uppercase())
            setTextViewText(R.id.god_notif_title, safeTitle)
            setTextViewText(R.id.god_notif_body, safeBody)
            if (!payload.tokenHighlight.isNullOrBlank()) {
                setViewVisibility(R.id.god_notif_token_row, View.VISIBLE)
                setTextViewText(R.id.god_notif_token_label, payload.tokenLabel.uppercase())
                setTextViewText(R.id.god_notif_token_amount, payload.tokenHighlight)
            } else {
                setViewVisibility(R.id.god_notif_token_row, View.GONE)
            }
        }

        val openIntent = buildContentIntent(context, payload)
        val contentPendingIntent = PendingIntent.getActivity(
            context,
            payload.notificationId,
            openIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )

        val builder = NotificationCompat.Builder(context, payload.channelId)
            .setSmallIcon(R.drawable.ic_notification_aura)
            .setContentTitle(safeTitle)
            .setContentText(safeBody.take(160))
            .setSubText(payload.badgeText)
            .setColor(payload.accentColorInt)
            .setStyle(NotificationCompat.DecoratedCustomViewStyle())
            .setCustomContentView(collapsed)
            .setCustomBigContentView(expanded)
            .setContentIntent(contentPendingIntent)
            .setPriority(NotificationCompat.PRIORITY_HIGH)
            .setCategory(NotificationCompat.CATEGORY_MESSAGE)
            .setVisibility(
                if (payload.channelId == CHANNEL_SUPPORT) {
                    NotificationCompat.VISIBILITY_PRIVATE
                } else {
                    NotificationCompat.VISIBILITY_PUBLIC
                },
            )
            .setDefaults(NotificationCompat.DEFAULT_SOUND or NotificationCompat.DEFAULT_LIGHTS)
            .setAutoCancel(true)
            .setOnlyAlertOnce(true)

        if (circularAvatar != null) {
            builder.setLargeIcon(circularAvatar)
        }

        // Primary action button (CTA URL if provided, else deep link into app)
        val safeUrl = payload.ctaUrl.trim().takeIf {
            it.startsWith("https://", ignoreCase = true) || it.startsWith("http://", ignoreCase = true)
        }
        if (safeUrl != null) {
            val urlIntent = Intent(Intent.ACTION_VIEW, Uri.parse(safeUrl)).apply {
                flags = Intent.FLAG_ACTIVITY_NEW_TASK
            }
            val urlPending = PendingIntent.getActivity(
                context,
                payload.notificationId xor 0x31F2,
                urlIntent,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
            )
            builder.addAction(
                0,
                payload.ctaLabel.ifBlank { "Open Link" },
                urlPending,
            )
        } else if (payload.primaryActionLabel.isNotBlank()) {
            builder.addAction(0, payload.primaryActionLabel, contentPendingIntent)
        }

        // Secondary acknowledge / dismiss action that also persists one-time seen state
        if (payload.broadcastKey.isNotBlank() || payload.userNotificationId.isNotBlank()) {
            val markSeenIntent = Intent(context, AuraNotificationActionReceiver::class.java).apply {
                action = AuraNotificationActionReceiver.ACTION_MARK_SEEN
                putExtra(AuraNotificationActionReceiver.EXTRA_NOTIFICATION_ID, payload.notificationId)
                putExtra(AuraNotificationActionReceiver.EXTRA_UID, payload.uid)
                putExtra(AuraNotificationActionReceiver.EXTRA_BROADCAST_KEY, payload.broadcastKey)
                putExtra(AuraNotificationActionReceiver.EXTRA_USER_NOTIF_ID, payload.userNotificationId)
            }
            val markSeenPending = PendingIntent.getBroadcast(
                context,
                payload.notificationId xor 0x5A17,
                markSeenIntent,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
            )
            builder.addAction(0, payload.dismissActionLabel.ifBlank { "Got it" }, markSeenPending)
        }

        AppNotifications.post(context, payload.notificationId, builder.build())
    }

    fun postBroadcast(
        context: Context,
        notificationId: Int,
        title: String,
        body: String,
        level: String,
        broadcastKey: String,
        uid: String,
        ctaLabel: String = "",
        ctaUrl: String = "",
    ) {
        val normalized = level.trim().lowercase()
        val accent = when (normalized) {
            "critical", "error" -> 0xFFDC2626.toInt()
            "warning", "warn" -> 0xFFD97706.toInt()
            "success" -> 0xFF059669.toInt()
            else -> 0xFF2563EB.toInt()
        }
        val badge = when (normalized) {
            "critical", "error" -> "CRITICAL"
            "warning", "warn" -> "IMPORTANT"
            "success" -> "ANNOUNCEMENT"
            else -> "GLOBAL BROADCAST"
        }
        post(
            context,
            Payload(
                notificationId = notificationId,
                channelId = CHANNEL_BROADCASTS,
                badgeText = badge,
                subtitle = "Aura Global Broadcast",
                title = title.ifBlank { "Aura AI Announcement" },
                body = body,
                accentColorInt = accent,
                ctaLabel = ctaLabel,
                ctaUrl = ctaUrl,
                broadcastKey = broadcastKey,
                uid = uid,
                primaryActionLabel = "Open Aura",
                dismissActionLabel = "Got it",
            ),
        )
    }

    fun postUserNotice(
        context: Context,
        notificationId: Int,
        title: String,
        message: String,
        type: AuraNotificationType,
        tokenAmount: Long = 0L,
        deepLink: String = "",
        uid: String = "",
        userNotificationId: String = "",
        broadcastKey: String = "",
    ) {
        val isReward = type == AuraNotificationType.PAID_TOKEN_REWARD ||
            type == AuraNotificationType.BONUS_TOKEN_REWARD
        val channelId = if (isReward) CHANNEL_REWARDS else CHANNEL_ACCOUNT
        val badge = when (type) {
            AuraNotificationType.PAID_TOKEN_REWARD -> "PAID TOKENS"
            AuraNotificationType.BONUS_TOKEN_REWARD -> "BONUS TOKENS"
            AuraNotificationType.APPEAL_UPDATE -> "APPEAL UPDATE"
            AuraNotificationType.ACCOUNT_STATUS -> "ACCOUNT STATUS"
            AuraNotificationType.BROADCAST -> "GLOBAL BROADCAST"
            AuraNotificationType.ADMIN_NOTICE -> "ACCOUNT NOTICE"
        }
        val accent = when (type) {
            AuraNotificationType.PAID_TOKEN_REWARD -> 0xFF059669.toInt()
            AuraNotificationType.BONUS_TOKEN_REWARD -> 0xFFD97706.toInt()
            AuraNotificationType.APPEAL_UPDATE -> 0xFF0891B2.toInt()
            AuraNotificationType.ACCOUNT_STATUS -> 0xFFD97706.toInt()
            else -> 0xFF2563EB.toInt()
        }
        val resolvedDeepLink = deepLink.ifBlank {
            if (isReward) AuraDeepLinks.TARGET_PROFILE_TOKENS else ""
        }
        val tokenBadge = if (tokenAmount > 0L) "+${AuraTokenPolicy.format(tokenAmount)}" else null
        post(
            context,
            Payload(
                notificationId = notificationId,
                channelId = channelId,
                badgeText = badge,
                subtitle = if (isReward) "Aura Token Wallet" else "Aura Account Update",
                title = title.ifBlank { "Aura AI Update" },
                body = message,
                accentColorInt = accent,
                tokenHighlight = tokenBadge,
                tokenLabel = if (type == AuraNotificationType.PAID_TOKEN_REWARD) "PAID TOKEN GRANT" else "BONUS TOKEN REWARD",
                deepLink = resolvedDeepLink,
                uid = uid,
                userNotificationId = userNotificationId,
                broadcastKey = broadcastKey,
                primaryActionLabel = if (isReward) "View Tokens" else "Open Aura",
                dismissActionLabel = "Got it",
            ),
        )
    }

    fun postDailyReset(
        context: Context,
        uid: String,
        freeAllowance: Long,
        cycleKey: String,
    ) {
        val formatted = AuraTokenPolicy.format(freeAllowance)
        post(
            context,
            Payload(
                notificationId = ("reset_${uid}_$cycleKey").hashCode(),
                channelId = CHANNEL_REWARDS,
                badgeText = "24H RESET",
                subtitle = "Daily Free Token Cycle Refreshed",
                title = "Your 24-Hour Free Tokens Are Ready",
                body = "Your daily allowance has refreshed with $formatted free tokens in your Aura AI wallet.",
                accentColorInt = 0xFF059669.toInt(),
                tokenHighlight = "+$formatted FREE",
                tokenLabel = "DAILY 24H WALLET RESET",
                deepLink = AuraDeepLinks.TARGET_PROFILE_TOKENS,
                uid = uid,
                primaryActionLabel = "Open Chat",
            ),
        )
    }

    fun postSupportNotification(
        context: Context,
        notificationId: Int,
        title: String,
        message: String,
        deepLink: String,
        conversationId: String,
    ) {
        post(
            context,
            Payload(
                notificationId = notificationId,
                channelId = CHANNEL_SUPPORT,
                badgeText = "SUPPORT",
                subtitle = "Aura Support Conversation",
                title = title,
                body = message,
                accentColorInt = 0xFF06B6D4.toInt(),
                deepLink = deepLink,
                supportConversationId = conversationId,
                primaryActionLabel = "Reply",
            ),
        )
    }

    fun postUpdateNotification(
        context: Context,
        notificationId: Int,
        title: String,
        message: String,
        mandatory: Boolean = false,
    ) {
        post(
            context,
            Payload(
                notificationId = notificationId,
                channelId = CHANNEL_UPDATES,
                badgeText = if (mandatory) "REQUIRED UPDATE" else "NEW BUILD",
                subtitle = "Aura Cloud Release",
                title = title,
                body = message,
                accentColorInt = 0xFF7C3AED.toInt(),
                deepLink = AuraDeepLinks.TARGET_APP_UPDATE,
                primaryActionLabel = "Update Now",
            ),
        )
    }

    private fun buildContentIntent(context: Context, payload: Payload): Intent =
        Intent(context, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
            if (payload.deepLink.isNotBlank()) {
                putExtra(AuraDeepLinks.EXTRA_DEEP_LINK, payload.deepLink)
            }
            if (payload.supportConversationId.isNotBlank()) {
                putExtra(AuraDeepLinks.EXTRA_SUPPORT_CID, payload.supportConversationId)
            }
        }

    private fun circularLogoBitmap(context: Context): Bitmap? = runCatching {
        val src = BitmapFactory.decodeResource(context.resources, R.drawable.aura_logo) ?: return null
        val size = minOf(src.width, src.height)
        val out = Bitmap.createBitmap(size, size, Bitmap.Config.ARGB_8888)
        val canvas = Canvas(out)
        val paint = Paint(Paint.ANTI_ALIAS_FLAG)
        val rect = Rect(0, 0, size, size)
        canvas.drawARGB(0, 0, 0, 0)
        paint.color = Color.WHITE
        canvas.drawCircle(size / 2f, size / 2f, size / 2f, paint)
        paint.xfermode = PorterDuffXfermode(PorterDuff.Mode.SRC_IN)
        val left = (src.width - size) / 2
        val top = (src.height - size) / 2
        canvas.drawBitmap(src, Rect(left, top, left + size, top + size), rect, paint)
        out
    }.getOrNull()
}
