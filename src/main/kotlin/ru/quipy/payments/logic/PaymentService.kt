package ru.quipy.payments.logic

import ru.quipy.payments.api.PaymentCreatedEvent
import java.time.Duration
import java.util.*

interface PaymentService {
    /**
     * Submit payment request to some external service.
     */
    suspend fun submitPaymentRequest(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long)

    suspend fun submitPaymentRequest(created: PaymentCreatedEvent, paymentStartedAt: Long, deadline: Long) =
        submitPaymentRequest(created.paymentId, created.amount, paymentStartedAt, deadline)
}

/**
 * Adapter for external payment system. Represents the account in the external system.
 *
 * !!! You can extend the interface with additional methods if needed. !!!

 */
interface PaymentExternalSystemAdapter {
    suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long)
    suspend fun performPaymentAsync(created: PaymentCreatedEvent, paymentStartedAt: Long, deadline: Long) =
        performPaymentAsync(created.paymentId, created.amount, paymentStartedAt, deadline)

    fun name(): String

    fun price(): Int

    fun isEnabled(): Boolean
}

/**
 * Describes properties of payment-provider accounts.
 */
data class PaymentAccountProperties(
    val serviceName: String,
    val accountName: String,
    val parallelRequests: Int,
    val rateLimitPerSec: Int,
    val price: Int,
    val averageProcessingTime: Duration = Duration.ofSeconds(11),
    val enabled: Boolean,
)

/**
 * Describes response from external service.
 */
class ExternalSysResponse(
    val transactionId: String,
    val paymentId: String,
    val result: Boolean,
    val message: String? = null,
)
