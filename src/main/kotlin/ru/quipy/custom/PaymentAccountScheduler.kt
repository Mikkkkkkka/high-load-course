package ru.quipy.custom

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import ru.quipy.payments.api.PaymentCreatedEvent
import ru.quipy.payments.logic.PaymentAccountProperties
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.cancellation.CancellationException

data class PaymentTask(
    val paymentId: UUID,
    val amount: Int,
    val paymentStartedAt: Long,
    val deadline: Long,
    val created: PaymentCreatedEvent? = null,
)

class PaymentAccountScheduler(
    properties: PaymentAccountProperties,
    private val paymentHandler: suspend (PaymentTask) -> Unit,
    private val failureHandler: suspend (PaymentTask, String) -> Unit,
    queueCapacity: Int = 1_000,
) : AutoCloseable {
    init {
        require(properties.rateLimitPerSec > 0)
        require(properties.parallelRequests > 0)
    }

    private val logger = LoggerFactory.getLogger(javaClass)
    private val queued = AtomicInteger()
    private val active = AtomicInteger()
    @Volatile
    private var closed = false

    private val workerJob = SupervisorJob()
    private val scope = CoroutineScope(workerJob + Dispatchers.Default)
    private val queue = Channel<PaymentTask>(capacity = queueCapacity)

    init {
        repeat(properties.parallelRequests) {
            scope.launch {
                for (task in queue) {
                    queued.decrementAndGet()
                    processQueue(task)
                }
            }
        }
    }

    suspend fun submit(task: PaymentTask) {
        queued.incrementAndGet()
        val result = queue.trySend(task)
        if (result.isFailure) {
            queued.decrementAndGet()
            fail(task, if (result.isClosed) "Payment scheduler stopped" else "Payment queue full")
        }
    }

    private suspend fun processQueue(task: PaymentTask) {
        active.incrementAndGet()
        try {
            when {
                closed -> fail(task, "Payment scheduler stopped")
                System.currentTimeMillis() >= task.deadline -> fail(task, "Payment deadline expired")
                else -> paymentHandler(task)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Payment {} failed", task.paymentId, e)
            fail(task, "Payment execution failed")
        } finally {
            active.decrementAndGet()
        }
    }

    private suspend fun fail(task: PaymentTask, reason: String) {
        try {
            failureHandler(task, reason)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Could not record failure for payment {}", task.paymentId, e)
        }
    }

    fun queueSize(): Int = queued.get()
    fun activePayments(): Int = active.get()

    @Synchronized
    override fun close() {
        if (closed) return
        closed = true
        queue.close()
        workerJob.complete()
    }
}
