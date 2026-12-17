package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.future.asDeferred
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.HttpUrl.Companion.toHttpUrl
import org.slf4j.LoggerFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.custom.PaymentAccountScheduler
import ru.quipy.custom.PaymentTask
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.net.HttpURLConnection.HTTP_CLIENT_TIMEOUT
import java.net.SocketTimeoutException
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.coroutines.cancellation.CancellationException


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
    private val jdbcDispatcher: CoroutineDispatcher,
    rateWindow: Duration = Duration.ofMillis(1000),
    private val admission: PaymentAdmission? = null,
    private val retryMinAmount: Int = 0,
    private val providerTimeoutMillis: Long = 0,
    private val minAmount: Int = 0,
) : PaymentExternalSystemAdapter, AutoCloseable {

    private enum class RetryReason { TEMPORARY_ERROR, PROVIDER_TIMEOUT }

    companion object {
        private const val MAX_TEMPORARY_ERROR_RETRIES = 1
        private const val MAX_PROVIDER_TIMEOUT_RETRIES = 2
        private const val RESPONSE_RESERVE_MILLIS = 200
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
        private val client = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(10))
            .build()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val sendWindow = admission?.sendWindow
        ?: SlidingWindowRateLimiter(properties.rateLimitPerSec.toLong(), rateWindow)

    private val processUrl = "http://$paymentProviderHostPort/external/process".toHttpUrl().newBuilder()
        .addQueryParameter("serviceName", serviceName)
        .addQueryParameter("token", token)
        .addQueryParameter("accountName", accountName)
        .build()

    private val retryCounters = RetryReason.entries.associateWith { reason ->
        meterRegistry.counter(
            "payment.http.retries", "service", serviceName, "account", accountName,
            "reason", reason.name.lowercase(),
        )
    }
    private val responseLatency = latencyTimer("response")
    private val timeoutLatency = latencyTimer("provider_timeout")
    private val transportErrorLatency = latencyTimer("transport_error")

    private fun latencyTimer(outcome: String) = Timer.builder("payment.http.response")
        .description("Time from starting a payment HTTP call to receiving response headers")
        .tags("service", serviceName, "account", accountName, "outcome", outcome)
        .publishPercentiles(0.5, 0.9, 0.99)
        .register(meterRegistry)

    private val scheduler = PaymentAccountScheduler(
        properties = properties,
        paymentHandler = ::performPayment,
        failureHandler = ::recordFailure
    )

    private val queueWait = Timer.builder("payment.queue.wait")
        .tag("account", accountName).register(meterRegistry)

    init {
        Gauge.builder("payment.queue.size", scheduler) { it.queueSize().toDouble() }
            .tag("account", accountName).register(meterRegistry)
        Gauge.builder("payment.active", scheduler) { it.activePayments().toDouble() }
            .tag("account", accountName).register(meterRegistry)
    }

    private suspend fun recordFailure(task: PaymentTask, reason: String) {
        admission?.release(task.paymentId)
        meterRegistry.counter("payment.rejected", "account", accountName, "reason", reason).increment()
        val transactionId = UUID.randomUUID()
        withContext(jdbcDispatcher) {
            paymentESService.update(task.paymentId) {
                it.logSubmission(false, transactionId, now(), Duration.ofMillis(now() - task.paymentStartedAt))
            }
            paymentESService.update(task.paymentId) {
                it.logProcessing(false, now(), transactionId, reason)
            }
        }
    }

    override fun close() = scheduler.close()

    override suspend fun performPaymentAsync(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long
    ) {
        val task = PaymentTask(paymentId, amount, paymentStartedAt, deadline)
        if (minAmount > 0 && amount < minAmount) {
            recordFailure(task, "Payment amount below minimum")
            return
        }
        scheduler.submit(task)
    }


    private suspend fun performPayment(task: PaymentTask) {
        val paymentId = task.paymentId
        val transactionId = UUID.randomUUID()
        try {
            withContext(jdbcDispatcher) {
                paymentESService.update(paymentId) {
                    it.logSubmission(
                        success = true,
                        transactionId,
                        now(),
                        Duration.ofMillis(now() - task.paymentStartedAt)
                    )
                }
            }
            val result = try {
                sendPayment(task, transactionId)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
                val reason = if (e is HttpTimeoutException || e is SocketTimeoutException) "Request timeout." else e.message
                ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, reason)
            }

            logger.debug(
                "[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, " +
                        "succeeded: ${result.result}, message: ${result.message}"
            )
            withContext(jdbcDispatcher) {
                paymentESService.update(paymentId) {
                    it.logProcessing(result.result, now(), transactionId, reason = result.message)
                }
            }
        } finally {
            admission?.release(paymentId)
        }
    }

    private suspend fun sendPayment(task: PaymentTask, transactionId: UUID): ExternalSysResponse {
        val txId = transactionId.toString()
        val paymentId = task.paymentId.toString()
        val url = processUrl.newBuilder()
            .addQueryParameter("transactionId", txId)
            .addQueryParameter("paymentId", paymentId)
            .addQueryParameter("amount", task.amount.toString())
            .build()
        var retries = 0
        var retryReason: RetryReason? = null
        while (true) {
            val remainingMillis = task.deadline - now()
            if (remainingMillis <= 0) throw SocketTimeoutException("Payment deadline expired")

            val response = withTimeoutOrNull(remainingMillis) {
                sendWindow.awaitPermit(task.deadline)
                if (retryReason == null) {
                    admission?.release(task.paymentId)
                    queueWait.record(Duration.ofMillis((now() - task.paymentStartedAt).coerceAtLeast(0)))
                }
                val requestUrl = url.newBuilder()
                if (providerTimeoutMillis > 0) {
                    val timeout = minOf(providerTimeoutMillis, task.deadline - now() - RESPONSE_RESERVE_MILLIS)
                    if (timeout <= 0) throw SocketTimeoutException("Payment deadline expired")
                    requestUrl.addQueryParameter("timeout", Duration.ofMillis(timeout).toString())
                }
                val request = HttpRequest.newBuilder(requestUrl.build().toUri())
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build()
                retryReason?.let { retryCounters.getValue(it).increment() }
                exchange(request)
            } ?: throw HttpTimeoutException("Payment deadline expired")

            val body = try {
                mapper.readValue(response.body(), ExternalSysResponse::class.java)
            } catch (e: IOException) {
                logger.error("[$accountName] Payment parse error, txId=$txId, payment=$paymentId", e)
                return ExternalSysResponse(txId, paymentId, false, e.message)
            }
            if (body.result || body.transactionId != txId || body.paymentId != paymentId || now() >= task.deadline) {
                return body
            }
            retryReason = when {
                providerTimeoutMillis > 0 && response.statusCode() == HTTP_CLIENT_TIMEOUT && body.message == "Timeout" &&
                    retries < MAX_PROVIDER_TIMEOUT_RETRIES -> RetryReason.PROVIDER_TIMEOUT
                body.message == "Temporary error" && retries < MAX_TEMPORARY_ERROR_RETRIES &&
                    task.amount >= retryMinAmount -> RetryReason.TEMPORARY_ERROR
                else -> return body
            }
            retries++
        }
    }

    private suspend fun exchange(request: HttpRequest): HttpResponse<ByteArray> {
        val bodyHandler = HttpResponse.BodyHandlers.ofByteArray()
        val startedAt = System.nanoTime()
        val exchange = client.sendAsync(request) { info ->
            val timer = if (info.statusCode() == HTTP_CLIENT_TIMEOUT) timeoutLatency else responseLatency
            timer.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
            bodyHandler.apply(info)
        }
        try {
            return exchange.asDeferred().await()
        } catch (e: CancellationException) {
            exchange.cancel(true)
            throw e
        } catch (e: IOException) {
            transportErrorLatency.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
            throw e
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

fun now() = System.currentTimeMillis()
