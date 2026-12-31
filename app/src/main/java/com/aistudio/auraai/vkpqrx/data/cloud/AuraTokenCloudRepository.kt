package Shabaz.aura.ai.data.cloud

import android.util.Log
import com.google.firebase.database.DataSnapshot
import com.google.firebase.database.DatabaseError
import com.google.firebase.database.DatabaseException
import com.google.firebase.database.DatabaseReference
import com.google.firebase.database.FirebaseDatabase
import com.google.firebase.database.MutableData
import com.google.firebase.database.Query
import com.google.firebase.database.ServerValue
import com.google.firebase.database.Transaction
import com.google.firebase.functions.FirebaseFunctions
import java.security.MessageDigest
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withTimeout

/**
 * RTDB-backed token repository.
 * Prefers trusted Cloud Functions when deployed, and executes atomic RTDB transactions
 * + server-clock checks directly against Firebase Realtime Database when functions are unavailable.
 */
class AuraTokenCloudRepository internal constructor(
    private val database: FirebaseDatabase,
    private val functions: FirebaseFunctions,
) {
    constructor() : this(
        AuraRealtimeDatabase.instance(),
        FirebaseFunctions.getInstance(FirebaseContract.FUNCTIONS_REGION),
    )

    private fun ref(path: String): DatabaseReference = database.getReference(path)

    private suspend fun readMap(path: String): Map<String, Any?>? =
        ref(path).get().await().value.asStringMap()

    private suspend fun callCallableOrFallback(
        name: String,
        data: Map<String, Any?>,
        fallback: suspend () -> Map<String, Any?>,
    ): Map<String, Any?> {
        if (!AuraAdminCallables.isKnownUnavailable()) {
            try {
                require(name in FirebaseContract.Callables.ALL) { "Callable $name is not in the Firebase contract." }
                val result = withTimeout(5_000L) {
                    functions.getHttpsCallable(name).call(data).await().getData()
                }
                return result.asStringMap()
                    ?: error("Callable $name returned an invalid response.")
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                AuraAdminCallables.markUnavailable()
                Log.i("AuraTokenCloud", "Callable $name unavailable (${e.message}); using direct RTDB.")
            }
        }
        return fallback()
    }

    // --------------------------------------------------------- wallet mapping

    fun observeWallet(uid: String): Flow<TokenWallet> = callbackFlow {
        if (uid.isBlank()) {
            trySend(TokenWallet())
            close()
            return@callbackFlow
        }
        val walletRef = ref(FirebaseContract.Paths.wallet(uid))
        val registration = walletRef
            .addValueEventListener(object : com.google.firebase.database.ValueEventListener {
                override fun onDataChange(snapshot: DataSnapshot) {
                    val wallet = snapshot.value.asStringMap()?.let(::walletFromMap)
                        ?: fallbackWallets[uid]
                        ?: TokenWallet()
                    fallbackWallets[uid] = wallet
                    trySend(wallet)
                }

                override fun onCancelled(error: DatabaseError) {
                    val cached = fallbackWallets[uid]
                    if (cached != null) trySend(cached)
                    close(error.toException())
                }
            })
        awaitClose { walletRef.removeEventListener(registration) }
    }

    suspend fun getWallet(uid: String): TokenWallet {
        if (uid.isBlank()) return TokenWallet()
        return runCatching {
            readMap(FirebaseContract.Paths.wallet(uid))?.let(::walletFromMap)
        }.getOrNull()?.also { fallbackWallets[uid] = it }
            ?: fallbackWallets[uid]
            ?: TokenWallet()
    }

    /**
     * Ensures the user's 24-hour wallet exists, verifies the 24-hour reset window against
     * Firebase RTDB's server clock (`.info/serverTimeOffset`), and atomically resets when due.
     */
    suspend fun ensureWalletAndCheckReset(uid: String): TokenWallet =
        ensureWalletAndCheckResetWithServerTime(uid).first

    suspend fun ensureWalletAndCheckResetWithServerTime(uid: String): Pair<TokenWallet, Long> {
        require(uid.isNotBlank()) { "Account ID is required." }
        if (!AuraAdminCallables.isKnownUnavailable()) {
            try {
                val response = withTimeout(5_000L) {
                    functions.getHttpsCallable(FirebaseContract.Callables.ENSURE_WALLET_AND_CHECK_RESET)
                        .call(mapOf("uid" to uid)).await().getData().asStringMap()
                }
                val walletData = response?.get("wallet").asStringMap()
                val serverNowMs = response?.get("serverNowMs").asLong()
                if (walletData != null && serverNowMs > 0L) {
                    val parsed = walletFromMap(walletData)
                    fallbackWallets[uid] = parsed
                    return parsed to serverNowMs
                }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                AuraAdminCallables.markUnavailable()
                Log.i("AuraTokenCloud", "Callable wallet check unavailable (${e.message}); checking directly via RTDB.")
            }
        }
        return ensureWalletDirectlyInRtdb(uid)
    }

    private suspend fun ensureWalletDirectlyInRtdb(uid: String): Pair<TokenWallet, Long> {
        val nowMs = AuraRealtimeDatabase.serverNowMs(timeoutMs = 2_500L)
        val userMap = runCatching { readMap(FirebaseContract.Paths.user(uid)) }.getOrNull()
        val platformMap = runCatching { readMap(FirebaseContract.Paths.adminConfig("platform")) }.getOrNull()

        val userLimit = userMap?.get("dailyLimitTokens").asLongOrNull()?.takeIf { it >= 0L }
        val platformLimit = platformMap?.get("dailyTokenLimit").asLongOrNull()?.takeIf { it >= 0L }
        val extraDaily = userMap?.get("extraDailyTokens").asLong().coerceAtLeast(0L)
        val baseAllowance = userLimit ?: platformLimit ?: AuraTokenPolicy.DEFAULT_FREE_DAILY_TOKENS
        val effectiveAllowance = (baseAllowance + extraDaily).coerceAtLeast(0L)

        var didReset = false
        val walletRef = ref(FirebaseContract.Paths.wallet(uid))
        val resultWallet: TokenWallet = try {
            val (_, txWallet) = AuraRealtimeDatabase.transactResult(
                reference = walletRef,
                update = { currentData ->
                    val currentMap = currentData.value.asStringMap()
                    val currentWallet = currentMap?.let(::walletFromMap)
                    val prepared = prepareWalletState(
                        raw = currentWallet,
                        rawMap = currentMap,
                        effectiveAllowance = effectiveAllowance,
                        nowMs = nowMs,
                    )
                    didReset = prepared.didReset
                    currentData.value = prepared.wallet.toRtdbMap(updatedAtMs = nowMs, updatedBy = uid)
                    Transaction.success(currentData)
                },
                extract = { snap ->
                    snap?.value.asStringMap()?.let(::walletFromMap)
                },
            )
            txWallet ?: prepareWalletState(
                raw = userMap?.get("wallet").asStringMap()?.let(::walletFromMap) ?: fallbackWallets[uid],
                rawMap = userMap?.get("wallet").asStringMap(),
                effectiveAllowance = effectiveAllowance,
                nowMs = nowMs,
            ).wallet
        } catch (e: DatabaseException) {
            if (isPermissionDenied(e)) {
                Log.w("AuraTokenCloud", "RTDB rules denied client write to wallet for $uid; computing verified read state.", e)
                val readWallet = userMap?.get("wallet").asStringMap()?.let(::walletFromMap)
                    ?: fallbackWallets[uid]
                prepareWalletState(
                    raw = readWallet,
                    rawMap = userMap?.get("wallet").asStringMap(),
                    effectiveAllowance = effectiveAllowance,
                    nowMs = nowMs,
                ).wallet
            } else {
                throw e
            }
        }

        fallbackWallets[uid] = resultWallet

        if (didReset) {
            val today = Instant.ofEpochMilli(nowMs).atZone(ZoneOffset.UTC).toLocalDate().toString()
            runCatching {
                val resetTxId = "rst_${uid}_${today}"
                ref(FirebaseContract.Paths.tokenTransaction(resetTxId)).setValue(
                    mapOf(
                        "uid" to uid,
                        "type" to TokenTransactionType.RESET.key,
                        "category" to TokenCategory.FREE_DAILY.key,
                        "amount" to resultWallet.freeAllowance,
                        "freeDelta" to resultWallet.freeAllowance,
                        "referralDelta" to 0L,
                        "bonusDelta" to 0L,
                        "paidDelta" to 0L,
                        "balanceAfterFree" to resultWallet.freeRemaining,
                        "balanceAfterReferral" to resultWallet.referralBalance,
                        "balanceAfterBonus" to resultWallet.bonusBalance,
                        "balanceAfterPaid" to resultWallet.paidBalance,
                        "reason" to "24-hour daily free token cycle reset",
                        "grantSource" to AuraTokenPolicy.GRANT_SOURCE_SYSTEM,
                        "clientCreatedAt" to nowMs,
                        "createdAt" to ServerValue.TIMESTAMP,
                    ),
                ).await()
            }
        }

        return resultWallet to nowMs
    }

    // --------------------------------------------------- grant & deduct (admin)

    suspend fun grantTokens(
        uid: String,
        category: TokenCategory,
        amount: Long,
        reason: String,
        adminEmail: String,
        expiresAtMs: Long? = null,
    ): String {
        require(uid.isNotBlank()) { "Target user ID is required." }
        require(category == TokenCategory.BONUS || category == TokenCategory.PAID) {
            "Only Bonus or Paid tokens may be granted by administrators."
        }
        require(amount > 0L) { "Token amount must be greater than zero." }
        require(amount <= 1_000_000_000L) { "Token amount exceeds the allowed maximum per grant." }
        val cleanReason = reason.trim().ifBlank {
            if (category == TokenCategory.PAID) "Granted by administrator" else "Bonus reward from Aura AI"
        }.take(400)

        val args = linkedMapOf<String, Any?>(
            "uid" to uid,
            "category" to category.key,
            "amount" to amount,
            "reason" to cleanReason,
            "adminEmail" to adminEmail,
            "expiresAtMs" to expiresAtMs,
        )
        val response = callCallableOrFallback(FirebaseContract.Callables.GRANT_TOKENS, args) {
            grantTokensDirectlyInRtdb(uid, category, amount, cleanReason, adminEmail, expiresAtMs)
        }
        return response["notificationId"] as? String
            ?: error("grantTokens must return the notificationId.")
    }

    private suspend fun grantTokensDirectlyInRtdb(
        uid: String,
        category: TokenCategory,
        amount: Long,
        reason: String,
        adminEmail: String,
        expiresAtMs: Long?,
    ): Map<String, Any?> {
        val nowMs = AuraRealtimeDatabase.serverNowMs()
        if (category == TokenCategory.BONUS && expiresAtMs != null && expiresAtMs <= nowMs) {
            error("Bonus expiry must be in the future.")
        }
        var updatedWallet: TokenWallet? = null
        val (_, txWallet) = AuraRealtimeDatabase.transactResult(
            reference = ref(FirebaseContract.Paths.wallet(uid)),
            update = { currentData ->
                val map = currentData.value.asStringMap()
                val base = prepareWalletState(
                    raw = map?.let(::walletFromMap),
                    rawMap = map,
                    effectiveAllowance = map?.get(FirebaseContract.Wallet.FREE_ALLOWANCE).asLongOrNull()
                        ?: AuraTokenPolicy.DEFAULT_FREE_DAILY_TOKENS,
                    nowMs = nowMs,
                ).wallet
                val granted = if (category == TokenCategory.BONUS) {
                    val mergedExpiry = when {
                        expiresAtMs != null && base.bonusExpiresAt != null -> maxOf(base.bonusExpiresAt, expiresAtMs)
                        expiresAtMs != null -> expiresAtMs
                        else -> base.bonusExpiresAt
                    }
                    base.copy(
                        bonusBalance = base.bonusBalance + amount,
                        bonusExpiresAt = mergedExpiry,
                        totalBonusGranted = base.totalBonusGranted + amount,
                        totalAdminGranted = base.totalAdminGranted + amount,
                    )
                } else {
                    base.copy(
                        paidBalance = base.paidBalance + amount,
                        totalPaidGranted = base.totalPaidGranted + amount,
                        totalAdminGranted = base.totalAdminGranted + amount,
                    )
                }
                updatedWallet = granted
                currentData.value = granted.toRtdbMap(updatedAtMs = nowMs, updatedBy = adminEmail)
                Transaction.success(currentData)
            },
            extract = { snap -> snap?.value.asStringMap()?.let(::walletFromMap) },
        )
        val finalWallet = txWallet ?: updatedWallet ?: getWallet(uid)
        fallbackWallets[uid] = finalWallet

        val txId = "grant_${UUID.randomUUID().toString().replace("-", "").take(18)}"
        ref(FirebaseContract.Paths.tokenTransaction(txId)).setValue(
            mapOf(
                "uid" to uid,
                "type" to if (category == TokenCategory.PAID) TokenTransactionType.GRANT_PAID.key else TokenTransactionType.GRANT_BONUS.key,
                "category" to category.key,
                "amount" to amount,
                "freeDelta" to 0L,
                "referralDelta" to 0L,
                "bonusDelta" to if (category == TokenCategory.BONUS) amount else 0L,
                "paidDelta" to if (category == TokenCategory.PAID) amount else 0L,
                "balanceAfterFree" to finalWallet.freeRemaining,
                "balanceAfterReferral" to finalWallet.referralBalance,
                "balanceAfterBonus" to finalWallet.bonusBalance,
                "balanceAfterPaid" to finalWallet.paidBalance,
                "reason" to reason,
                "grantSource" to AuraTokenPolicy.GRANT_SOURCE_ADMIN,
                "adminEmail" to adminEmail,
                "expiresAt" to (expiresAtMs ?: 0L),
                "clientCreatedAt" to nowMs,
                "createdAt" to ServerValue.TIMESTAMP,
            ),
        ).await()

        val notifId = "notif_${txId}"
        val notifType = if (category == TokenCategory.PAID) {
            AuraNotificationType.PAID_TOKEN_REWARD
        } else {
            AuraNotificationType.BONUS_TOKEN_REWARD
        }
        val title = if (category == TokenCategory.PAID) "Paid Tokens Added!" else "Bonus Tokens Awarded!"
        val message = "+${AuraTokenPolicy.format(amount)} ${category.label} added to your wallet. $reason"
        ref(FirebaseContract.Paths.notification(uid, notifId)).setValue(
            mapOf(
                "targetUserId" to uid,
                "title" to title,
                "message" to message,
                "type" to notifType.key,
                "tokenAmount" to amount,
                "deepLink" to "open_profile_tokens",
                "createdAt" to ServerValue.TIMESTAMP,
                "clientCreatedAt" to nowMs,
                "createdBy" to adminEmail,
                "delivered" to true,
                "inAppShown" to false,
                "read" to false,
                "dismissed" to false,
            ),
        ).await()

        return mapOf("notificationId" to notifId)
    }

    suspend fun deductTokensFromScope(
        uid: String,
        scope: TokenDeductScope,
        amount: Long,
        reason: String,
        adminEmail: String,
    ): TokenWallet {
        require(uid.isNotBlank()) { "Target user ID is required." }
        require(amount > 0L) { "Deduction amount must be greater than zero." }
        val cleanReason = reason.trim().ifBlank { "Adjusted by administrator" }.take(400)
        callCallableOrFallback(
            FirebaseContract.Callables.DEDUCT_TOKENS_FROM_SCOPE,
            mapOf(
                "uid" to uid,
                "scope" to scope.key,
                "amount" to amount,
                "reason" to cleanReason,
                "adminEmail" to adminEmail,
            ),
        ) {
            deductTokensDirectlyInRtdb(uid, scope, amount, cleanReason, adminEmail)
        }
        return getWallet(uid)
    }

    private suspend fun deductTokensDirectlyInRtdb(
        uid: String,
        scope: TokenDeductScope,
        amount: Long,
        reason: String,
        adminEmail: String,
    ): Map<String, Any?> {
        val nowMs = AuraRealtimeDatabase.serverNowMs()
        var debitFree = 0L
        var debitReferral = 0L
        var debitBonus = 0L
        var debitPaid = 0L
        var insufficient = false

        val (_, finalWallet) = AuraRealtimeDatabase.transactResult(
            reference = ref(FirebaseContract.Paths.wallet(uid)),
            update = { currentData ->
                val map = currentData.value.asStringMap()
                val base = prepareWalletState(
                    raw = map?.let(::walletFromMap),
                    rawMap = map,
                    effectiveAllowance = map?.get(FirebaseContract.Wallet.FREE_ALLOWANCE).asLongOrNull()
                        ?: AuraTokenPolicy.DEFAULT_FREE_DAILY_TOKENS,
                    nowMs = nowMs,
                ).wallet
                debitFree = 0L
                debitReferral = 0L
                debitBonus = 0L
                debitPaid = 0L
                insufficient = false

                val next = when (scope) {
                    TokenDeductScope.FREE_DAILY -> {
                        if (base.freeRemaining < amount) { insufficient = true; return@transactResult Transaction.abort() }
                        debitFree = amount
                        base.copy(
                            freeRemaining = base.freeRemaining - amount,
                            freeUsedInCycle = base.freeUsedInCycle + amount,
                            totalFreeConsumed = base.totalFreeConsumed + amount,
                            totalAdminDeducted = base.totalAdminDeducted + amount,
                        )
                    }
                    TokenDeductScope.REFERRAL -> {
                        if (base.referralBalance < amount) { insufficient = true; return@transactResult Transaction.abort() }
                        debitReferral = amount
                        base.copy(
                            referralBalance = base.referralBalance - amount,
                            totalReferralConsumed = base.totalReferralConsumed + amount,
                            totalAdminDeducted = base.totalAdminDeducted + amount,
                        )
                    }
                    TokenDeductScope.BONUS -> {
                        val effBonus = base.effectiveBonus(nowMs)
                        if (effBonus < amount) { insufficient = true; return@transactResult Transaction.abort() }
                        debitBonus = amount
                        val remBonus = (effBonus - amount).coerceAtLeast(0L)
                        base.copy(
                            bonusBalance = remBonus,
                            bonusExpiresAt = if (remBonus == 0L) null else base.bonusExpiresAt,
                            totalBonusConsumed = base.totalBonusConsumed + amount,
                            totalAdminDeducted = base.totalAdminDeducted + amount,
                        )
                    }
                    TokenDeductScope.PAID -> {
                        if (base.paidBalance < amount) { insufficient = true; return@transactResult Transaction.abort() }
                        debitPaid = amount
                        base.copy(
                            paidBalance = base.paidBalance - amount,
                            totalPaidConsumed = base.totalPaidConsumed + amount,
                            totalAdminDeducted = base.totalAdminDeducted + amount,
                        )
                    }
                    TokenDeductScope.AUTO -> {
                        if (base.totalAvailable(nowMs) < amount) { insufficient = true; return@transactResult Transaction.abort() }
                        var rem = amount
                        debitFree = minOf(base.freeRemaining, rem); rem -= debitFree
                        debitReferral = minOf(base.referralBalance, rem); rem -= debitReferral
                        val effBonus = base.effectiveBonus(nowMs)
                        debitBonus = minOf(effBonus, rem); rem -= debitBonus
                        debitPaid = minOf(base.paidBalance, rem)
                        val newBonus = effBonus - debitBonus
                        base.copy(
                            freeRemaining = base.freeRemaining - debitFree,
                            freeUsedInCycle = base.freeUsedInCycle + debitFree,
                            totalFreeConsumed = base.totalFreeConsumed + debitFree,
                            referralBalance = base.referralBalance - debitReferral,
                            totalReferralConsumed = base.totalReferralConsumed + debitReferral,
                            bonusBalance = newBonus,
                            bonusExpiresAt = if (newBonus == 0L) null else base.bonusExpiresAt,
                            totalBonusConsumed = base.totalBonusConsumed + debitBonus,
                            paidBalance = base.paidBalance - debitPaid,
                            totalPaidConsumed = base.totalPaidConsumed + debitPaid,
                            totalAdminDeducted = base.totalAdminDeducted + amount,
                        )
                    }
                }
                currentData.value = next.toRtdbMap(updatedAtMs = nowMs, updatedBy = adminEmail)
                Transaction.success(currentData)
            },
            extract = { snap -> snap?.value.asStringMap()?.let(::walletFromMap) },
        )
        if (insufficient) {
            error("Amount exceeds available balance in ${scope.label}.")
        }
        val wallet = finalWallet ?: getWallet(uid)
        fallbackWallets[uid] = wallet
        val txId = "ded_${UUID.randomUUID().toString().replace("-", "").take(18)}"
        ref(FirebaseContract.Paths.tokenTransaction(txId)).setValue(
            mapOf(
                "uid" to uid,
                "type" to TokenTransactionType.DEDUCT.key,
                "category" to when (scope) {
                    TokenDeductScope.PAID -> TokenCategory.PAID.key
                    TokenDeductScope.BONUS -> TokenCategory.BONUS.key
                    TokenDeductScope.REFERRAL -> TokenCategory.REFERRAL.key
                    else -> TokenCategory.FREE_DAILY.key
                },
                "amount" to -amount,
                "freeDelta" to -debitFree,
                "referralDelta" to -debitReferral,
                "bonusDelta" to -debitBonus,
                "paidDelta" to -debitPaid,
                "balanceAfterFree" to wallet.freeRemaining,
                "balanceAfterReferral" to wallet.referralBalance,
                "balanceAfterBonus" to wallet.bonusBalance,
                "balanceAfterPaid" to wallet.paidBalance,
                "reason" to reason,
                "grantSource" to AuraTokenPolicy.GRANT_SOURCE_ADMIN,
                "adminEmail" to adminEmail,
                "clientCreatedAt" to nowMs,
                "createdAt" to ServerValue.TIMESTAMP,
            ),
        ).await()
        return mapOf("debited" to true)
    }

    suspend fun deductTokens(
        uid: String,
        category: TokenCategory,
        amount: Long,
        reason: String,
        adminEmail: String,
    ): TokenWallet = deductTokensFromScope(
        uid = uid,
        scope = when (category) {
            TokenCategory.FREE_DAILY -> TokenDeductScope.FREE_DAILY
            TokenCategory.REFERRAL -> TokenDeductScope.REFERRAL
            TokenCategory.BONUS -> TokenDeductScope.BONUS
            TokenCategory.PAID -> TokenDeductScope.PAID
        },
        amount = amount,
        reason = reason,
        adminEmail = adminEmail,
    )

    // --------------------------------------------------- idempotent consumption

    /**
     * Atomically consumes tokens in priority order (Free -> Referral -> Bonus -> Paid)
     * with idempotency tracking under `tokenTransactions`.
     */
    suspend fun consumeTokensIdempotent(
        requestId: String,
        uid: String,
        totalTokens: Long,
        model: String,
        provider: String,
        createdAtMs: Long = System.currentTimeMillis(),
    ): Boolean {
        val safeRequestId = requestId.trim()
            .replace(Regex("[^a-zA-Z0-9._-]"), "_")
            .take(120)
        if (uid.isBlank() || safeRequestId.isBlank() || totalTokens <= 0L) return false
        val response = callCallableOrFallback(
            FirebaseContract.Callables.CONSUME_TOKENS_IDEMPOTENT,
            mapOf(
                "requestId" to safeRequestId,
                "uid" to uid,
                "totalTokens" to totalTokens,
                "model" to model,
                "provider" to provider,
                "createdAtMs" to createdAtMs,
            ),
        ) {
            consumeTokensDirectlyInRtdb(safeRequestId, uid, totalTokens, model, provider, createdAtMs)
        }
        return response["consumed"] as? Boolean ?: false
    }

    private suspend fun consumeTokensDirectlyInRtdb(
        requestId: String,
        uid: String,
        totalTokens: Long,
        model: String,
        provider: String,
        createdAtMs: Long,
    ): Map<String, Any?> {
        val txHash = sha256Hex("$uid:$requestId").take(32)
        val txId = "use_$txHash"
        val txRef = ref(FirebaseContract.Paths.tokenTransaction(txId))
        val alreadyExists = runCatching { txRef.get().await().exists() }.getOrDefault(false)
        if (alreadyExists) {
            return mapOf("consumed" to false)
        }

        val nowMs = AuraRealtimeDatabase.serverNowMs(timeoutMs = 2_000L)
        var debitFree = 0L
        var debitReferral = 0L
        var debitBonus = 0L
        var debitPaid = 0L

        val (committed, finalWallet) = try {
            AuraRealtimeDatabase.transactResult(
                reference = ref(FirebaseContract.Paths.wallet(uid)),
                update = { currentData ->
                    val map = currentData.value.asStringMap()
                    val base = prepareWalletState(
                        raw = map?.let(::walletFromMap),
                        rawMap = map,
                        effectiveAllowance = map?.get(FirebaseContract.Wallet.FREE_ALLOWANCE).asLongOrNull()
                            ?: AuraTokenPolicy.DEFAULT_FREE_DAILY_TOKENS,
                        nowMs = nowMs,
                    ).wallet
                    var remaining = totalTokens
                    debitFree = minOf(base.freeRemaining, remaining); remaining -= debitFree
                    debitReferral = minOf(base.referralBalance, remaining); remaining -= debitReferral
                    val effBonus = base.effectiveBonus(nowMs)
                    debitBonus = minOf(effBonus, remaining); remaining -= debitBonus
                    debitPaid = minOf(base.paidBalance, remaining)
                    val newBonus = effBonus - debitBonus
                    val next = base.copy(
                        freeRemaining = base.freeRemaining - debitFree,
                        freeUsedInCycle = base.freeUsedInCycle + debitFree,
                        totalFreeConsumed = base.totalFreeConsumed + debitFree,
                        referralBalance = base.referralBalance - debitReferral,
                        totalReferralConsumed = base.totalReferralConsumed + debitReferral,
                        bonusBalance = newBonus,
                        bonusExpiresAt = if (newBonus == 0L) null else base.bonusExpiresAt,
                        totalBonusConsumed = base.totalBonusConsumed + debitBonus,
                        paidBalance = base.paidBalance - debitPaid,
                        totalPaidConsumed = base.totalPaidConsumed + debitPaid,
                    )
                    currentData.value = next.toRtdbMap(updatedAtMs = nowMs, updatedBy = uid)
                    Transaction.success(currentData)
                },
                extract = { snap -> snap?.value.asStringMap()?.let(::walletFromMap) },
            )
        } catch (e: DatabaseException) {
            if (isPermissionDenied(e)) {
                // Local mirror deduction so user's remaining balance stays accurate if server rules aren't updated yet
                val base = fallbackWallets[uid] ?: TokenWallet()
                var remaining = totalTokens
                debitFree = minOf(base.freeRemaining, remaining); remaining -= debitFree
                debitReferral = minOf(base.referralBalance, remaining); remaining -= debitReferral
                val effBonus = base.effectiveBonus(nowMs)
                debitBonus = minOf(effBonus, remaining); remaining -= debitBonus
                debitPaid = minOf(base.paidBalance, remaining)
                val newBonus = effBonus - debitBonus
                val next = base.copy(
                    freeRemaining = base.freeRemaining - debitFree,
                    freeUsedInCycle = base.freeUsedInCycle + debitFree,
                    totalFreeConsumed = base.totalFreeConsumed + debitFree,
                    referralBalance = base.referralBalance - debitReferral,
                    totalReferralConsumed = base.totalReferralConsumed + debitReferral,
                    bonusBalance = newBonus,
                    bonusExpiresAt = if (newBonus == 0L) null else base.bonusExpiresAt,
                    totalBonusConsumed = base.totalBonusConsumed + debitBonus,
                    paidBalance = base.paidBalance - debitPaid,
                    totalPaidConsumed = base.totalPaidConsumed + debitPaid,
                )
                fallbackWallets[uid] = next
                return mapOf("consumed" to true)
            }
            throw e
        }

        if (!committed) return mapOf("consumed" to false)
        val wallet = finalWallet ?: getWallet(uid)
        fallbackWallets[uid] = wallet

        val actualDebited = debitFree + debitReferral + debitBonus + debitPaid
        if (actualDebited <= 0L) return mapOf("consumed" to false)

        val primaryCategory = when {
            debitFree >= debitReferral && debitFree >= debitBonus && debitFree >= debitPaid -> TokenCategory.FREE_DAILY
            debitReferral >= debitBonus && debitReferral >= debitPaid -> TokenCategory.REFERRAL
            debitBonus >= debitPaid -> TokenCategory.BONUS
            else -> TokenCategory.PAID
        }

        runCatching {
            val claimedTx = AuraRealtimeDatabase.transact(txRef) { txData ->
                if (txData.value != null) return@transact Transaction.abort()
                txData.value = mapOf(
                    "uid" to uid,
                    "type" to TokenTransactionType.CONSUME.key,
                    "category" to primaryCategory.key,
                    "amount" to -actualDebited,
                    "freeDelta" to -debitFree,
                    "referralDelta" to -debitReferral,
                    "bonusDelta" to -debitBonus,
                    "paidDelta" to -debitPaid,
                    "balanceAfterFree" to wallet.freeRemaining,
                    "balanceAfterReferral" to wallet.referralBalance,
                    "balanceAfterBonus" to wallet.bonusBalance,
                    "balanceAfterPaid" to wallet.paidBalance,
                    "reason" to "$model via $provider",
                    "model" to model,
                    "provider" to provider,
                    "clientCreatedAt" to createdAtMs,
                    "createdAt" to ServerValue.TIMESTAMP,
                )
                Transaction.success(txData)
            }
            if (claimedTx) {
                val day = Instant.ofEpochMilli(createdAtMs).atZone(ZoneOffset.UTC).toLocalDate().toString()
                val dayRef = ref(FirebaseContract.Paths.dailyUsage(uid, day))
                AuraRealtimeDatabase.transact(dayRef) { dayData ->
                    val existing = dayData.value.asStringMap().orEmpty()
                    dayData.value = mapOf(
                        "totalTokens" to (existing["totalTokens"].asLong() + actualDebited),
                        "freeTokens" to (existing["freeTokens"].asLong() + debitFree),
                        "referralTokens" to (existing["referralTokens"].asLong() + debitReferral),
                        "bonusTokens" to (existing["bonusTokens"].asLong() + debitBonus),
                        "paidTokens" to (existing["paidTokens"].asLong() + debitPaid),
                        "requests" to maxOf(1L, existing["requests"].asLong()),
                    )
                    Transaction.success(dayData)
                }
            }
        }
        return mapOf("consumed" to true)
    }

    // --------------------------------------------------- history & analytics

    suspend fun userTransactions(uid: String, limit: Int = 100): List<TokenTransaction> {
        if (uid.isBlank() || limit <= 0) return emptyList()
        val snapshot = ref(FirebaseContract.Paths.TOKEN_TRANSACTIONS)
            .orderByChild("uid")
            .equalTo(uid)
            .limitToLast(maxOf(limit * 2, 200))
            .get()
            .await()
        return snapshot.children.mapNotNull { child ->
            child.value.asStringMap()?.let { it.toTokenTransaction(child.key.orEmpty()) }
        }.sortedByDescending { it.createdAt }.take(limit)
    }

    suspend fun userAnalytics(uid: String): UserTokenAnalytics {
        if (uid.isBlank()) return UserTokenAnalytics()
        val wallet = getWallet(uid)
        val usage = runCatching { readMap(FirebaseContract.Paths.userUsageRoot(uid)) }.getOrNull().orEmpty()
        val byDay = usage.mapNotNull { (date, raw) ->
            val map = raw.asStringMap() ?: return@mapNotNull null
            val total = map["totalTokens"].asLong()
            val free = map["freeTokens"].asLongOrNull() ?: total
            date to DailyUsagePoint(
                dateKey = date,
                totalTokens = total,
                freeTokens = free,
                bonusTokens = map["bonusTokens"].asLong(),
                paidTokens = map["paidTokens"].asLong(),
                referralTokens = map["referralTokens"].asLong(),
                requests = map["requests"].asLong(),
            )
        }.toMap()
        val today = LocalDate.now(ZoneOffset.UTC)
        val todayPoint = byDay[today.toString()]
        val last7 = (6 downTo 0).map { offset ->
            val key = today.minusDays(offset.toLong()).toString()
            byDay[key] ?: DailyUsagePoint(key, 0L)
        }
        val last30 = (29 downTo 0).map { offset ->
            val key = today.minusDays(offset.toLong()).toString()
            byDay[key] ?: DailyUsagePoint(key, 0L)
        }
        val activeDays = byDay.values.filter { it.totalTokens > 0L }
        val lifetimeFree = maxOf(wallet.totalFreeConsumed, byDay.values.sumOf { it.freeTokens })
        val lifetimeBonus = maxOf(wallet.totalBonusConsumed, byDay.values.sumOf { it.bonusTokens })
        val lifetimePaid = maxOf(wallet.totalPaidConsumed, byDay.values.sumOf { it.paidTokens })
        val lifetimeReferral = maxOf(wallet.totalReferralConsumed, byDay.values.sumOf { it.referralTokens })
        val lifetimeTotal = maxOf(activeDays.sumOf { it.totalTokens }, lifetimeFree + lifetimeReferral + lifetimeBonus + lifetimePaid)
        val last7Total = last7.sumOf { it.totalTokens }
        val last30Total = last30.sumOf { it.totalTokens }
        return UserTokenAnalytics(
            todayTotal = todayPoint?.totalTokens ?: 0L,
            todayFree = todayPoint?.freeTokens ?: 0L,
            todayBonus = todayPoint?.bonusTokens ?: 0L,
            todayPaid = todayPoint?.paidTokens ?: 0L,
            todayReferral = todayPoint?.referralTokens ?: 0L,
            last7Total = last7Total,
            last7AveragePerDay = last7Total / 7L,
            last7Points = last7,
            last30Total = last30Total,
            last30AveragePerDay = last30Total / 30L,
            last30Points = last30,
            lifetimeTotal = lifetimeTotal,
            lifetimeFree = lifetimeFree,
            lifetimeBonus = lifetimeBonus,
            lifetimePaid = lifetimePaid,
            lifetimeReferral = lifetimeReferral,
            lifetimeActiveDays = activeDays.size,
            lifetimeAveragePerActiveDay = if (activeDays.isNotEmpty()) lifetimeTotal / activeDays.size else 0L,
            totalAdminGranted = wallet.totalAdminGranted,
            totalAdminDeducted = wallet.totalAdminDeducted,
        )
    }

    suspend fun getOrCreateMyReferralCode(uid: String): String {
        require(uid.isNotBlank()) { "UID required" }
        val userMap = readMap(FirebaseContract.Paths.user(uid))
        val existingCode = userMap?.get("referralCode") as? String
        if (!existingCode.isNullOrBlank()) return existingCode

        val codeChars = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
        val randomPart = (1..6).map { codeChars.random() }.joinToString("")
        val newCode = "AURA-$randomPart"

        try {
            val updates = mapOf(
                FirebaseContract.Paths.user(uid) + "/referralCode" to newCode,
                FirebaseContract.Paths.referralCode(newCode) to mapOf("uid" to uid, "createdAt" to ServerValue.TIMESTAMP)
            )
            AuraRealtimeDatabase.updateMultiPath(updates)
            return newCode
        } catch (e: Exception) {
            Log.e("AuraTokenCloud", "Failed to create referral code", e)
            return newCode
        }
    }

    suspend fun applyReferralCode(uid: String, code: String): Result<String> {
        val cleanCode = code.trim().uppercase()
        if (cleanCode.isBlank()) return Result.failure(Exception("Please enter a referral code."))
        
        val userMap = readMap(FirebaseContract.Paths.user(uid))
        val alreadyUsed = userMap?.get("usedReferralCode") as? String
        if (!alreadyUsed.isNullOrBlank()) {
            return Result.failure(Exception("You have already used a referral code."))
        }

        val codeData = readMap(FirebaseContract.Paths.referralCode(cleanCode))
        val inviterUid = (codeData?.get("uid") as? String) ?: codeData?.values?.firstOrNull() as? String

        if (inviterUid.isNullOrBlank()) {
            return Result.failure(Exception("This referral code doesn't exist."))
        }
        if (inviterUid == uid) {
            return Result.failure(Exception("You cannot use your own referral code."))
        }

        val rewardAmount = 500_000L
        val nowMs = AuraRealtimeDatabase.serverNowMs()

        try {
            grantTokens(uid, TokenCategory.REFERRAL, rewardAmount, "Referral reward for using code $cleanCode", "system@aura.ai")
            grantTokens(inviterUid, TokenCategory.REFERRAL, rewardAmount, "Referral bonus for inviting user $uid", "system@aura.ai")

            val updates = mapOf(
                FirebaseContract.Paths.user(uid) + "/usedReferralCode" to cleanCode,
                FirebaseContract.Paths.referralForInviter(inviterUid, uid) to mapOf(
                    "referredUid" to uid,
                    "code" to cleanCode,
                    "reward" to rewardAmount,
                    "createdAt" to nowMs
                )
            )
            AuraRealtimeDatabase.updateMultiPath(updates)
            return Result.success("Referral code verified! 500,000 tokens credited to your wallet.")
        } catch (e: Exception) {
            return Result.failure(Exception("Unable to verify. Please try again: ${e.message}"))
        }
    }

    // --------------------------------------------------------- notifications

    suspend fun sendUserNotification(
        uid: String,
        title: String,
        message: String,
        type: AuraNotificationType,
        adminEmail: String,
        tokenAmount: Long = 0L,
        deepLink: String = "",
    ): String {
        require(uid.isNotBlank()) { "Account ID is required." }
        val cleanTitle = title.trim().take(120)
        val cleanMessage = message.trim().take(600)
        require(cleanTitle.isNotBlank() && cleanMessage.isNotBlank()) { "Title and message are required." }
        val response = callCallableOrFallback(
            FirebaseContract.Callables.SEND_USER_NOTIFICATION,
            mapOf(
                "uid" to uid,
                "title" to cleanTitle,
                "message" to cleanMessage,
                "type" to type.key,
                "adminEmail" to adminEmail,
                "tokenAmount" to tokenAmount,
                "deepLink" to deepLink,
            ),
        ) {
            val nowMs = AuraRealtimeDatabase.serverNowMs()
            val notificationId = "notif_${UUID.randomUUID().toString().replace("-", "").take(18)}"
            ref(FirebaseContract.Paths.notification(uid, notificationId)).setValue(
                mapOf(
                    "targetUserId" to uid,
                    "title" to cleanTitle,
                    "message" to cleanMessage,
                    "type" to type.key,
                    "tokenAmount" to tokenAmount,
                    "deepLink" to deepLink,
                    "createdAt" to ServerValue.TIMESTAMP,
                    "clientCreatedAt" to nowMs,
                    "createdBy" to adminEmail,
                    "delivered" to true,
                    "inAppShown" to false,
                    "read" to false,
                    "dismissed" to false,
                ),
            ).await()
            mapOf("notificationId" to notificationId)
        }
        return response["notificationId"] as? String
            ?: error("sendUserNotification must return the notificationId.")
    }

    fun observePendingNotifications(uid: String): Flow<List<UserNotificationRecord>> = callbackFlow {
        if (uid.isBlank()) {
            trySend(emptyList())
            close()
            return@callbackFlow
        }
        val listener = object : com.google.firebase.database.ValueEventListener {
            override fun onDataChange(snapshot: DataSnapshot) {
                trySend(
                    snapshot.children.mapNotNull { child ->
                        child.value.asStringMap()?.toUserNotification(child.key.orEmpty(), uid)
                    }.filter { !it.dismissed && !it.inAppShown }.sortedBy { it.createdAt },
                )
            }

            override fun onCancelled(error: DatabaseError) {
                close(error.toException())
            }
        }
        val notificationRef = ref(FirebaseContract.Paths.userNotifications(uid))
        notificationRef.addValueEventListener(listener)
        awaitClose { notificationRef.removeEventListener(listener) }
    }

    suspend fun userNotificationsHistory(uid: String, limit: Int = 50): List<UserNotificationRecord> {
        if (uid.isBlank() || limit <= 0) return emptyList()
        return ref(FirebaseContract.Paths.userNotifications(uid)).get().await().children
            .mapNotNull { child ->
                child.value.asStringMap()?.toUserNotification(child.key.orEmpty(), uid)
            }
            .sortedByDescending { it.createdAt }
            .take(limit)
    }

    suspend fun markNotificationShown(uid: String, notificationId: String): Boolean {
        if (uid.isBlank() || notificationId.isBlank()) return false
        val notificationRef = ref(FirebaseContract.Paths.notification(uid, notificationId))
        val current = notificationRef.get().await()
        if (!current.exists() || current.child("inAppShown").getValue(Boolean::class.java) == true ||
            current.child("dismissed").getValue(Boolean::class.java) == true
        ) return false

        val claimed = suspendCancellableCoroutine<Boolean> { continuation ->
            notificationRef.child("inAppShown").runTransaction(object : Transaction.Handler {
                override fun doTransaction(currentData: MutableData): Transaction.Result {
                    if (currentData.getValue(Boolean::class.java) == true) return Transaction.abort()
                    currentData.value = true
                    return Transaction.success(currentData)
                }

                override fun onComplete(error: DatabaseError?, committed: Boolean, currentData: DataSnapshot?) {
                    if (!continuation.isActive) return
                    if (error != null) continuation.resumeWithException(error.toException())
                    else continuation.resume(committed)
                }
            })
        }
        if (!claimed) return false
        runCatching { notificationRef.child("shownAt").setValue(ServerValue.TIMESTAMP).await() }
        return true
    }

    suspend fun markNotificationRead(uid: String, notificationId: String) {
        if (uid.isBlank() || notificationId.isBlank()) return
        val notificationRef = ref(FirebaseContract.Paths.notification(uid, notificationId))
        if (!notificationRef.get().await().exists()) return
        runCatching {
            notificationRef.child("inAppShown").setValue(true).await()
            notificationRef.child("read").setValue(true).await()
            notificationRef.child("readAt").setValue(ServerValue.TIMESTAMP).await()
        }
        deleteUserNotification(uid, notificationId)
    }

    suspend fun markNotificationDismissed(uid: String, notificationId: String) {
        if (uid.isBlank() || notificationId.isBlank()) return
        val notificationRef = ref(FirebaseContract.Paths.notification(uid, notificationId))
        if (!notificationRef.get().await().exists()) return
        runCatching {
            notificationRef.child("inAppShown").setValue(true).await()
            notificationRef.child("dismissed").setValue(true).await()
            notificationRef.child("dismissedAt").setValue(ServerValue.TIMESTAMP).await()
        }
        deleteUserNotification(uid, notificationId)
    }

    suspend fun deleteUserNotification(uid: String, notificationId: String) {
        if (uid.isBlank() || notificationId.isBlank()) return
        runCatching { ref(FirebaseContract.Paths.notification(uid, notificationId)).removeValue().await() }
    }

    suspend fun cleanupShownNotifications(uid: String) {
        if (uid.isBlank()) return
        runCatching {
            val items = ref(FirebaseContract.Paths.userNotifications(uid)).get().await()
            for (child in items.children) {
                val map = child.value.asStringMap() ?: continue
                if (map["inAppShown"] == true || map["dismissed"] == true || map["read"] == true) {
                    child.ref.removeValue().await()
                }
            }
        }
    }

    // ------------------------------------------------------------- appeals

    suspend fun submitAppeal(
        userId: String,
        fullName: String,
        verifiedEmail: String,
        message: String,
        accountStatusSnapshot: String = "blocked",
    ): AccountAppeal {
        require(userId.isNotBlank()) { "Account ID is required." }
        val cleanName = fullName.trim().take(120)
        val cleanMessage = message.trim().take(1500)
        require(cleanName.isNotBlank()) { "Please enter your full name." }
        require(cleanMessage.length >= 10) { "Please explain your situation clearly (at least 10 characters)." }
        val appeals = ref(FirebaseContract.Paths.ACCOUNT_APPEALS).orderByChild("userId").equalTo(userId).get().await()
        val hasOpenAppeal = appeals.children.any { child ->
            val values = child.value.asStringMap() ?: return@any false
            values["userId"] == userId &&
                AppealStatus.fromKey(values["status"] as? String) in setOf(AppealStatus.PENDING, AppealStatus.UNDER_REVIEW)
        }
        require(!hasOpenAppeal) {
            "You already have an active appeal. Please wait for an administrator to review it."
        }
        val appealRef = ref(FirebaseContract.Paths.ACCOUNT_APPEALS).push()
        val now = System.currentTimeMillis()
        val appeal = AccountAppeal(
            id = appealRef.key ?: error("Could not allocate appeal ID."),
            userId = userId,
            fullName = cleanName,
            verifiedEmail = verifiedEmail.trim(),
            message = cleanMessage,
            status = AppealStatus.PENDING,
            createdAt = now,
            accountStatusSnapshot = accountStatusSnapshot,
        )
        appealRef.setValue(appeal.toMap()).await()
        return appeal
    }

    fun userAppealsFlow(uid: String): Flow<List<AccountAppeal>> =
        if (uid.isBlank()) flowOf(emptyList())
        else appealFlow(ref(FirebaseContract.Paths.ACCOUNT_APPEALS).orderByChild("userId").equalTo(uid)) { it.userId == uid }

    fun appealsFlow(limit: Int = 200): Flow<List<AccountAppeal>> =
        if (limit <= 0) flowOf(emptyList())
        else appealFlow(ref(FirebaseContract.Paths.ACCOUNT_APPEALS).limitToLast(limit)) { true }.map { it.take(limit) }

    private fun appealFlow(query: Query, predicate: (AccountAppeal) -> Boolean): Flow<List<AccountAppeal>> = callbackFlow {
        val listener = object : com.google.firebase.database.ValueEventListener {
            override fun onDataChange(snapshot: DataSnapshot) {
                trySend(
                    snapshot.children.mapNotNull { child ->
                        child.value.asStringMap()?.toAppeal(child.key.orEmpty())
                    }.filter(predicate).sortedByDescending { it.createdAt },
                )
            }

            override fun onCancelled(error: DatabaseError) {
                close(error.toException())
            }
        }
        query.addValueEventListener(listener)
        awaitClose { query.removeEventListener(listener) }
    }

    suspend fun updateAppeal(
        appeal: AccountAppeal,
        newStatus: AppealStatus,
        adminResponse: String,
        adminEmail: String,
        unblockUser: Boolean,
    ) {
        val cleanReason = adminResponse.trim().take(800).ifBlank { "Reviewed by administrator." }
        val shouldUnblock = unblockUser && newStatus == AppealStatus.APPROVED
        callCallableOrFallback(
            FirebaseContract.Callables.REVIEW_ACCOUNT_APPEAL,
            mapOf(
                "appealId" to appeal.id,
                "decision" to when (newStatus) {
                    AppealStatus.APPROVED -> "approve"
                    AppealStatus.REJECTED -> "reject"
                    AppealStatus.UNDER_REVIEW -> "under_review"
                    else -> error("Only an active appeal can be reviewed.")
                },
                "reason" to cleanReason,
                "adminEmail" to adminEmail,
                "unblockUser" to shouldUnblock,
            ),
        ) {
            val nowMs = AuraRealtimeDatabase.serverNowMs()
            ref(FirebaseContract.Paths.accountAppeal(appeal.id)).updateChildren(
                mapOf(
                    "status" to newStatus.key,
                    "adminResponse" to cleanReason,
                    "reviewedBy" to adminEmail,
                    "reviewedAt" to ServerValue.TIMESTAMP,
                    "clientReviewedAt" to nowMs,
                ),
            ).await()
            if (shouldUnblock && appeal.userId.isNotBlank()) {
                AuraRealtimeDatabase.write(
                    FirebaseContract.Paths.user(appeal.userId),
                    mapOf("status" to "active", "freezeReason" to "", "aiEnabled" to true),
                )
                AuraRealtimeDatabase.write(
                    FirebaseContract.Paths.adminUserControls(appeal.userId),
                    mapOf("status" to "active", "freezeReason" to "", "aiEnabled" to true),
                )
            }
            if (appeal.userId.isNotBlank()) {
                sendUserNotification(
                    uid = appeal.userId,
                    title = "Appeal ${newStatus.label}",
                    message = cleanReason,
                    type = AuraNotificationType.APPEAL_UPDATE,
                    adminEmail = adminEmail,
                )
            }
            mapOf("updated" to true)
        }
    }

    // --------------------------------------------------- privacy-safe risk

    suspend fun recordInstallRiskSignal(uid: String, installHash: String) {
        if (uid.isBlank() || installHash.isBlank()) return
        callCallableOrFallback(
            FirebaseContract.Callables.RECORD_INSTALL_RISK_SIGNAL,
            mapOf("uid" to uid, "installHash" to installHash),
        ) {
            val nowMs = AuraRealtimeDatabase.serverNowMs(timeoutMs = 1_500L)
            runCatching {
                ref("${FirebaseContract.Paths.RISK_SIGNALS}/$installHash/$uid").setValue(
                    mapOf("uid" to uid, "seenAt" to nowMs),
                ).await()
                ref(FirebaseContract.Paths.userRiskProfile(uid)).updateChildren(
                    mapOf("installHash" to installHash, "lastCheckedAt" to nowMs),
                ).await()
            }
            mapOf("ok" to true)
        }
    }

    suspend fun userRiskSignal(uid: String): AccountRiskSignal {
        if (uid.isBlank()) return AccountRiskSignal()
        val result = callCallableOrFallback(
            FirebaseContract.Callables.GET_USER_RISK_SIGNAL,
            mapOf("uid" to uid),
        ) {
            runCatching { readMap(FirebaseContract.Paths.userRiskProfile(uid)) }.getOrNull().orEmpty()
        }
        return AccountRiskSignal(
            installHash = (result["installHash"] as? String).orEmpty(),
            riskScore = result["riskScore"].asLong().toInt().coerceIn(0, 100),
            riskFlags = (result["riskFlags"] as? List<*>).orEmpty().filterIsInstance<String>(),
            associatedAccountsCount = result["associatedAccountsCount"].asLong().toInt().coerceAtLeast(1),
            lastCheckedAt = result["lastCheckedAt"].asLong(),
        )
    }

    companion object {
        private val fallbackWallets = ConcurrentHashMap<String, TokenWallet>()

        private data class PreparedWalletResult(
            val wallet: TokenWallet,
            val didReset: Boolean,
        )

        private fun prepareWalletState(
            raw: TokenWallet?,
            rawMap: Map<String, Any?>?,
            effectiveAllowance: Long,
            nowMs: Long,
        ): PreparedWalletResult {
            val initial = raw ?: TokenWallet(
                freeAllowance = effectiveAllowance,
                freeRemaining = effectiveAllowance,
            )
            var freeAllowance = effectiveAllowance.coerceAtLeast(0L)
            var freeRemaining = initial.freeRemaining.coerceAtLeast(0L)
            var freeUsed = initial.freeUsedInCycle.coerceAtLeast(0L)
            var cycleStartedAt = initial.cycleStartedAt.coerceAtLeast(0L)
            var nextResetAt = initial.nextResetAt.coerceAtLeast(0L)
            var bonusBalance = initial.bonusBalance.coerceAtLeast(0L)
            var bonusExpiresAt = initial.bonusExpiresAt
            var didReset = false

            if (nextResetAt <= 0L && freeAllowance > 0L) {
                val hasExplicitFree = rawMap?.containsKey(FirebaseContract.Wallet.FREE_REMAINING) == true
                if (raw == null || !hasExplicitFree) {
                    freeRemaining = freeAllowance
                } else {
                    freeRemaining = minOf(freeRemaining, freeAllowance)
                }
                freeUsed = 0L
                cycleStartedAt = nowMs
                nextResetAt = nowMs + AuraTokenPolicy.CYCLE_DURATION_MS
            } else if (nextResetAt > 0L && nowMs >= nextResetAt) {
                val period = if (cycleStartedAt > 0L && nextResetAt > cycleStartedAt) {
                    nextResetAt - cycleStartedAt
                } else {
                    AuraTokenPolicy.CYCLE_DURATION_MS
                }
                val cyclesElapsed = ((nowMs - nextResetAt) / period) + 1L
                cycleStartedAt = nextResetAt + (cyclesElapsed - 1L) * period
                nextResetAt += cyclesElapsed * period
                freeRemaining = freeAllowance
                freeUsed = 0L
                didReset = true
            } else if (initial.freeAllowance != freeAllowance && raw != null) {
                val delta = freeAllowance - initial.freeAllowance
                if (delta > 0L) {
                    freeRemaining += delta
                } else {
                    freeRemaining = (freeAllowance - freeUsed).coerceAtLeast(0L)
                }
            }

            if (bonusBalance > 0L && bonusExpiresAt != null && bonusExpiresAt > 0L && nowMs >= bonusExpiresAt) {
                bonusBalance = 0L
                bonusExpiresAt = null
            }
            if (bonusBalance == 0L) {
                bonusExpiresAt = null
            }

            return PreparedWalletResult(
                wallet = initial.copy(
                    freeAllowance = freeAllowance,
                    freeRemaining = freeRemaining,
                    freeUsedInCycle = freeUsed,
                    cycleStartedAt = cycleStartedAt,
                    nextResetAt = nextResetAt,
                    bonusBalance = bonusBalance,
                    bonusExpiresAt = bonusExpiresAt,
                ),
                didReset = didReset,
            )
        }

        private fun isPermissionDenied(e: Throwable): Boolean =
            e.message?.contains("permission", ignoreCase = true) == true ||
                e.message?.contains("denied", ignoreCase = true) == true

        private fun sha256Hex(input: String): String =
            MessageDigest.getInstance("SHA-256")
                .digest(input.toByteArray(Charsets.UTF_8))
                .joinToString("") { "%02x".format(it) }
    }
}

private fun TokenWallet.toRtdbMap(updatedAtMs: Long, updatedBy: String): Map<String, Any?> = mapOf(
    FirebaseContract.Wallet.FREE_ALLOWANCE to freeAllowance,
    FirebaseContract.Wallet.FREE_REMAINING to freeRemaining,
    FirebaseContract.Wallet.FREE_USED_IN_CYCLE to freeUsedInCycle,
    FirebaseContract.Wallet.CYCLE_STARTED_AT to cycleStartedAt,
    FirebaseContract.Wallet.NEXT_RESET_AT to nextResetAt,
    FirebaseContract.Wallet.REFERRAL_BALANCE to referralBalance,
    FirebaseContract.Wallet.BONUS_BALANCE to bonusBalance,
    FirebaseContract.Wallet.BONUS_EXPIRES_AT to (bonusExpiresAt ?: 0L),
    FirebaseContract.Wallet.PAID_BALANCE to paidBalance,
    FirebaseContract.Wallet.TOTAL_REFERRAL_GRANTED to totalReferralGranted,
    FirebaseContract.Wallet.TOTAL_REFERRAL_CONSUMED to totalReferralConsumed,
    FirebaseContract.Wallet.TOTAL_PAID_GRANTED to totalPaidGranted,
    FirebaseContract.Wallet.TOTAL_PAID_CONSUMED to totalPaidConsumed,
    FirebaseContract.Wallet.TOTAL_BONUS_GRANTED to totalBonusGranted,
    FirebaseContract.Wallet.TOTAL_BONUS_CONSUMED to totalBonusConsumed,
    FirebaseContract.Wallet.TOTAL_FREE_CONSUMED to totalFreeConsumed,
    FirebaseContract.Wallet.TOTAL_ADMIN_GRANTED to totalAdminGranted,
    FirebaseContract.Wallet.TOTAL_ADMIN_DEDUCTED to totalAdminDeducted,
    FirebaseContract.Wallet.UPDATED_AT to updatedAtMs,
    FirebaseContract.Wallet.UPDATED_BY to updatedBy,
)

private fun walletFromMap(data: Map<String, Any?>): TokenWallet {
    val allowance = (data[FirebaseContract.Wallet.FREE_ALLOWANCE].asLongOrNull() ?: AuraTokenPolicy.DEFAULT_FREE_DAILY_TOKENS)
        .coerceAtLeast(0L)
    return TokenWallet(
        freeAllowance = allowance,
        freeRemaining = (data[FirebaseContract.Wallet.FREE_REMAINING].asLongOrNull() ?: allowance).coerceAtLeast(0L),
        freeUsedInCycle = data[FirebaseContract.Wallet.FREE_USED_IN_CYCLE].asLong(),
        cycleStartedAt = data[FirebaseContract.Wallet.CYCLE_STARTED_AT].asLong(),
        nextResetAt = data[FirebaseContract.Wallet.NEXT_RESET_AT].asLong(),
        referralBalance = data[FirebaseContract.Wallet.REFERRAL_BALANCE].asLong(),
        bonusBalance = data[FirebaseContract.Wallet.BONUS_BALANCE].asLong(),
        bonusExpiresAt = data[FirebaseContract.Wallet.BONUS_EXPIRES_AT].asLongOrNull()?.takeIf { it > 0L },
        paidBalance = data[FirebaseContract.Wallet.PAID_BALANCE].asLong(),
        totalReferralGranted = data[FirebaseContract.Wallet.TOTAL_REFERRAL_GRANTED].asLong(),
        totalReferralConsumed = data[FirebaseContract.Wallet.TOTAL_REFERRAL_CONSUMED].asLong(),
        totalPaidGranted = data[FirebaseContract.Wallet.TOTAL_PAID_GRANTED].asLong(),
        totalPaidConsumed = data[FirebaseContract.Wallet.TOTAL_PAID_CONSUMED].asLong(),
        totalBonusGranted = data[FirebaseContract.Wallet.TOTAL_BONUS_GRANTED].asLong(),
        totalBonusConsumed = data[FirebaseContract.Wallet.TOTAL_BONUS_CONSUMED].asLong(),
        totalFreeConsumed = data[FirebaseContract.Wallet.TOTAL_FREE_CONSUMED].asLong(),
        totalAdminGranted = data[FirebaseContract.Wallet.TOTAL_ADMIN_GRANTED].asLong(),
        totalAdminDeducted = data[FirebaseContract.Wallet.TOTAL_ADMIN_DEDUCTED].asLong(),
    )
}

private fun Map<String, Any?>.toTokenTransaction(id: String): TokenTransaction {
    return TokenTransaction(
        id = id,
        uid = this["uid"] as? String ?: "",
        type = TokenTransactionType.fromKey(this["type"] as? String),
        category = TokenCategory.fromKey(this["category"] as? String),
        amount = this["amount"].asLong(),
        freeDelta = this["freeDelta"].asLong(),
        referralDelta = this["referralDelta"].asLong(),
        bonusDelta = this["bonusDelta"].asLong(),
        paidDelta = this["paidDelta"].asLong(),
        balanceAfterFree = this["balanceAfterFree"].asLong(),
        balanceAfterReferral = this["balanceAfterReferral"].asLong(),
        balanceAfterBonus = this["balanceAfterBonus"].asLong(),
        balanceAfterPaid = this["balanceAfterPaid"].asLong(),
        reason = this["reason"] as? String ?: "",
        grantSource = this["grantSource"] as? String ?: "",
        adminEmail = this["adminEmail"] as? String ?: "",
        model = this["model"] as? String ?: "",
        provider = this["provider"] as? String ?: "",
        expiresAt = this["expiresAt"].asLongOrNull()?.takeIf { it > 0L },
        createdAt = (this["createdAt"].asLongOrNull() ?: this["clientCreatedAt"].asLong()).coerceAtLeast(0L),
    )
}

private fun Map<String, Any?>.toUserNotification(id: String, uid: String): UserNotificationRecord =
    UserNotificationRecord(
        id = id,
        targetUserId = (this["targetUserId"] as? String).orEmpty().ifBlank { uid },
        title = this["title"] as? String ?: "",
        message = this["message"] as? String ?: "",
        type = AuraNotificationType.fromKey(this["type"] as? String),
        tokenAmount = this["tokenAmount"].asLong(),
        deepLink = this["deepLink"] as? String ?: "",
        createdAt = (this["createdAt"].asLongOrNull() ?: this["clientCreatedAt"].asLong()).coerceAtLeast(0L),
        createdBy = this["createdBy"] as? String ?: "",
        delivered = this["delivered"] as? Boolean ?: true,
        inAppShown = this["inAppShown"] as? Boolean ?: false,
        read = this["read"] as? Boolean ?: false,
        dismissed = this["dismissed"] as? Boolean ?: false,
        pushSentAt = this["pushSentAt"].asLong(),
    )

private fun Map<String, Any?>.toAppeal(id: String): AccountAppeal =
    AccountAppeal(
        id = id,
        userId = this["userId"] as? String ?: "",
        fullName = this["fullName"] as? String ?: "",
        verifiedEmail = this["verifiedEmail"] as? String ?: "",
        message = this["message"] as? String ?: "",
        status = AppealStatus.fromKey(this["status"] as? String),
        adminResponse = this["adminResponse"] as? String ?: "",
        reviewedBy = this["reviewedBy"] as? String ?: "",
        createdAt = (this["createdAt"].asLongOrNull() ?: this["clientCreatedAt"].asLong()).coerceAtLeast(0L),
        reviewedAt = (this["reviewedAt"].asLongOrNull() ?: this["clientReviewedAt"].asLong()).coerceAtLeast(0L),
        accountStatusSnapshot = this["accountStatusSnapshot"] as? String ?: "blocked",
    )

private fun AccountAppeal.toMap(): Map<String, Any?> = mapOf(
    "userId" to userId,
    "fullName" to fullName,
    "verifiedEmail" to verifiedEmail,
    "message" to message,
    "status" to status.key,
    "adminResponse" to adminResponse,
    "reviewedBy" to reviewedBy,
    "accountStatusSnapshot" to accountStatusSnapshot,
    "createdAt" to ServerValue.TIMESTAMP,
    "clientCreatedAt" to createdAt,
    "reviewedAt" to 0L,
)

private fun Any?.asStringMap(): Map<String, Any?>? {
    val map = this as? Map<*, *> ?: return null
    return map.entries.mapNotNull { (key, value) ->
        (key as? String)?.let { it to value }
    }.toMap()
}

private fun Any?.asLongOrNull(): Long? = (this as? Number)?.toLong()
private fun Any?.asLong(): Long = asLongOrNull() ?: 0L
