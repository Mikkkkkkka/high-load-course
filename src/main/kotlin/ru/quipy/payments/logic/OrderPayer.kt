package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(
    meterRegistry: MeterRegistry,
    private val paymentAdmission: PaymentAdmission,
    @Value("\${payment.service-name}") serviceName: String,
) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val executorWait = meterRegistry.paymentStageTimer(serviceName, "submission_queue")
    private val creationTime = meterRegistry.paymentStageTimer(serviceName, "create_payment")

    private val paymentExecutor = ThreadPoolExecutor(
        16,
        16,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(8_000),
        NamedThreadFactory("payment-submission-executor"),
        CallerBlockingRejectedExecutionHandler()
    )

    init {
        Gauge.builder(
            "payment_executor_queue_size",
            paymentExecutor
        ) { executor ->
            executor.queue.size.toDouble()
        }
            .tag("service", serviceName)
            .register(meterRegistry)

        Gauge.builder(
            "payment_executor_active_threads",
            paymentExecutor
        ) { executor ->
            executor.activeCount.toDouble()
        }
            .tag("service", serviceName)
            .register(meterRegistry)
    }

    @PreDestroy
    fun close() = paymentExecutor.shutdown()

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        val enqueuedAt = System.nanoTime()
        paymentExecutor.submit {
            executorWait.record(System.nanoTime() - enqueuedAt, TimeUnit.NANOSECONDS)
            try {
                val sample = Timer.start()
                val createdEvent = try {
                    paymentESService.create { it.create(paymentId, orderId, amount) }
                } finally {
                    sample.stop(creationTime)
                }
                logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
            } catch (e: Exception) {
                paymentAdmission.release(paymentId)
                throw e
            }
        }
        return createdAt
    }
}
