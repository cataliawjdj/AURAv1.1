package Shabaz.aura.ai.data.cloud

import com.google.firebase.functions.FirebaseFunctions
import com.google.firebase.functions.FirebaseFunctionsException
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withTimeout

internal object AuraAdminCallables {
    private val functions by lazy { FirebaseFunctions.getInstance(FirebaseContract.FUNCTIONS_REGION) }

    @Volatile
    private var functionsMarkedUnavailableAtMs: Long = 0L

    private const val RETRY_COOLDOWN_MS = 5 * 60 * 1000L

    fun isKnownUnavailable(): Boolean =
        functionsMarkedUnavailableAtMs > 0L &&
            (System.currentTimeMillis() - functionsMarkedUnavailableAtMs) < RETRY_COOLDOWN_MS

    fun markUnavailable() {
        functionsMarkedUnavailableAtMs = System.currentTimeMillis()
    }

    fun isMissingBackendError(error: Throwable): Boolean {
        val fnError = generateSequence(error) { it.cause }
            .filterIsInstance<FirebaseFunctionsException>()
            .firstOrNull()
        if (fnError != null) {
            return fnError.code in setOf(
                FirebaseFunctionsException.Code.NOT_FOUND,
                FirebaseFunctionsException.Code.UNIMPLEMENTED,
                FirebaseFunctionsException.Code.FAILED_PRECONDITION,
                FirebaseFunctionsException.Code.UNAVAILABLE,
                FirebaseFunctionsException.Code.INTERNAL,
            )
        }
        val msg = error.message.orEmpty()
        return msg.contains("NOT_FOUND", ignoreCase = true) ||
            msg.contains("UNIMPLEMENTED", ignoreCase = true) ||
            msg.contains("404", ignoreCase = true) ||
            msg.contains("Cloud Function", ignoreCase = true)
    }

    suspend fun call(name: String, data: Map<String, Any?>): Map<*, *> {
        require(name in FirebaseContract.Callables.ALL) { "Callable $name is not in the Firebase contract." }
        val result = withTimeout(5_000L) {
            functions.getHttpsCallable(name).call(data).await().getData()
        }
        return result as? Map<*, *>
            ?: error("Callable $name returned an invalid response.")
    }

    suspend fun <T> callOrFallback(
        name: String,
        data: Map<String, Any?>,
        onCallableSuccess: (Map<*, *>) -> T,
        fallback: suspend () -> T,
    ): T {
        if (!isKnownUnavailable()) {
            try {
                val res = call(name, data)
                return onCallableSuccess(res)
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                if (isMissingBackendError(e)) {
                    markUnavailable()
                } else {
                    // Also allow RTDB fallback if Cloud Functions are not configured on this project
                    markUnavailable()
                }
            }
        }
        return fallback()
    }
}
