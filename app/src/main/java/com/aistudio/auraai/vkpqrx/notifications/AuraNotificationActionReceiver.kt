package Shabaz.aura.ai.notifications

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import androidx.core.app.NotificationManagerCompat
import Shabaz.aura.ai.data.cloud.AuraCloudRepository
import Shabaz.aura.ai.data.cloud.AuraTokenCloudRepository
import com.google.firebase.auth.FirebaseAuth
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch

class AuraNotificationActionReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action != ACTION_MARK_SEEN) return
        val notifId = intent.getIntExtra(EXTRA_NOTIFICATION_ID, 0)
        if (notifId != 0) {
            NotificationManagerCompat.from(context).cancel(notifId)
        }
        val uid = intent.getStringExtra(EXTRA_UID)?.takeIf { it.isNotBlank() }
            ?: FirebaseAuth.getInstance().currentUser?.uid.orEmpty()
        val broadcastKey = intent.getStringExtra(EXTRA_BROADCAST_KEY).orEmpty()
        val userNotifId = intent.getStringExtra(EXTRA_USER_NOTIF_ID).orEmpty()

        if (uid.isNotBlank() && broadcastKey.isNotBlank()) {
            val prefs = context.getSharedPreferences("admin-notices", Context.MODE_PRIVATE)
            val next = prefs.getStringSet("seen_broadcast_keys:$uid", emptySet()).orEmpty().toMutableSet()
            if (next.add(broadcastKey)) {
                prefs.edit().putStringSet("seen_broadcast_keys:$uid", next).apply()
            }
        }

        val pendingResult = goAsync()
        CoroutineScope(SupervisorJob() + Dispatchers.IO).launch {
            try {
                if (uid.isNotBlank() && broadcastKey.isNotBlank()) {
                    runCatching { AuraCloudRepository().markBroadcastSeen(uid, broadcastKey) }
                }
                if (uid.isNotBlank() && userNotifId.isNotBlank()) {
                    runCatching { AuraTokenCloudRepository().markNotificationRead(uid, userNotifId) }
                }
            } finally {
                pendingResult.finish()
            }
        }
    }

    companion object {
        const val ACTION_MARK_SEEN = "Shabaz.aura.ai.notifications.ACTION_MARK_SEEN"
        const val EXTRA_NOTIFICATION_ID = "extra_notif_id"
        const val EXTRA_UID = "extra_uid"
        const val EXTRA_BROADCAST_KEY = "extra_broadcast_key"
        const val EXTRA_USER_NOTIF_ID = "extra_user_notif_id"
    }
}
