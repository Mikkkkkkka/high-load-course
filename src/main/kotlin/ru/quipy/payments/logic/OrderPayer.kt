package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

@Service
class OrderPayer(
    meterRegistry: MeterRegistry,
    private val paymentAdmission: PaymentAdmission,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    @param:Qualifier("paymentJdbcDispatcher") private val jdbcDispatcher: CoroutineDispatcher,
    @Value("\${payment.jdbc.parallelism:16}") parallelism: Int,
    @Value("\${payment.preparation.queue-capacity:1024}") queueCapacity: Int,
) {
    private data class PaymentPreparation(
        val orderId: UUID,
        val amount: Int,
        val paymentId: UUID,
        val createdAt: Long,
        val deadline: Long,
    )

    private val logger = LoggerFactory.getLogger(javaClass)
    private val workers = SupervisorJob()
    private val queue = Channel<PaymentPreparation>(queueCapacity)
    private val queued = AtomicInteger()
    private val active = AtomicInteger()
    private val rejected = meterRegistry.counter("payment.preparation.rejected")

    init {
        require(parallelism > 0)
        require(queueCapacity > 0)
        Gauge.builder("payment_executor_queue_size", queued) { it.get().toDouble() }.register(meterRegistry)
        Gauge.builder("payment_executor_active_jobs", active) { it.get().toDouble() }.register(meterRegistry)

        val scope = CoroutineScope(workers + Dispatchers.Default)
        repeat(parallelism) {
            scope.launch {
                for (task in queue) {
                    queued.decrementAndGet()
                    prepare(task)
                }
            }
        }
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long? {
        val task = PaymentPreparation(orderId, amount, paymentId, System.currentTimeMillis(), deadline)
        queued.incrementAndGet()
        if (queue.trySend(task).isSuccess) return task.createdAt

        queued.decrementAndGet()
        rejected.increment()
        return null
    }

    private suspend fun prepare(task: PaymentPreparation) {
        active.incrementAndGet()
        try {
            withContext(jdbcDispatcher) {
                paymentESService.create { it.create(task.paymentId, task.orderId, task.amount) }
            }
            paymentService.submitPaymentRequest(task.paymentId, task.amount, task.createdAt, task.deadline)
        } catch (e: CancellationException) {
            paymentAdmission.release(task.paymentId)
            throw e
        } catch (e: Exception) {
            paymentAdmission.release(task.paymentId)
            logger.error("Could not prepare payment {}", task.paymentId, e)
        } finally {
            active.decrementAndGet()
        }
    }

    @PreDestroy
    fun close() {
        queue.close()
        workers.complete()
        runBlocking { workers.join() }
    }
}
