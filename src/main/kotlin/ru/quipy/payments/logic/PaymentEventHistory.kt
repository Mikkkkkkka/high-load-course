package ru.quipy.payments.logic

import org.springframework.stereotype.Component
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import ru.quipy.core.AggregateRegistry
import ru.quipy.core.EventSourcingProperties
import ru.quipy.core.EventSourcingService
import ru.quipy.core.exceptions.DuplicateEventIdException
import ru.quipy.custom.PaymentTask
import ru.quipy.database.EventStore
import ru.quipy.domain.Event
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.EventMapper
import ru.quipy.payments.api.PAYMENT_EVENTS_TABLE
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentCreatedEvent
import ru.quipy.payments.api.PaymentProcessedEvent
import ru.quipy.payments.api.PaymentSubmittedEvent
import java.time.Duration
import java.util.UUID

@Component
class PaymentEventHistory(
    aggregateRegistry: AggregateRegistry,
    private val properties: EventSourcingProperties,
    private val eventMapper: EventMapper,
    private val eventStore: EventStore,
    transactionManager: PlatformTransactionManager,
    private val batcher: PaymentEventBatcher,
) {
    init {
        require(!batcher.enabled || !properties.batchEnabled) { "Enable only one event batch writer" }
    }
    internal data class Submission(val event: PaymentSubmittedEvent, val amount: Int?)

    private val batchTransaction = TransactionTemplate(transactionManager)
    private val service = EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>(
        PaymentAggregate::class, aggregateRegistry, eventMapper, properties,
        object : EventStore by eventStore {
            override fun insertEventRecords(aggregateTableName: String, eventRecords: List<EventRecord>) {
                // Roll back before Tiny ES retries an optimistic version conflict.
                batchTransaction.executeWithoutResult { eventStore.insertEventRecords(aggregateTableName, eventRecords) }
            }
        },
    )

    private val requiresReplay get() = properties.sagasEnabled || properties.snapshotsEnabled
    private val useBatcher get() = batcher.enabled && !requiresReplay

    internal suspend fun recordCreation(paymentId: UUID, orderId: UUID, amount: Int): PaymentCreatedEvent {
        if (!useBatcher) return service.create { it.create(paymentId, orderId, amount) }
        val created = PaymentCreatedEvent(paymentId, orderId, amount)
        batcher.append(created.toRecord(paymentId, 1))
        return created
    }

    internal suspend fun recordSubmission(task: PaymentTask, transactionId: UUID): Submission {
        val created = task.created
        if (useBatcher && created != null) {
            val submitted = created.submissionFor(task, transactionId, success = true)
            try {
                batcher.append(submitted.toRecord(task.paymentId, created.version + 1))
                return Submission(submitted, created.amount)
            } catch (_: DuplicateEventIdException) {
                // Another transaction updated this aggregate. Use the existing replay path.
            }
        }
        var amount: Int? = null
        val event = service.update(task.paymentId) { state ->
            amount = state.amount
            state.submissionFor(task, transactionId, success = true)
        }
        return Submission(event, amount)
    }

    internal suspend fun recordResult(submission: Submission, success: Boolean, reason: String?) {
        val (submitted, amount) = submission
        val processedAt = now()
        if (!requiresReplay && amount != null) {
            val result = submitted.result(success, processedAt, amount, reason)
            try {
                // Match Tiny ES's event encoding. The unique stream version guards concurrent appends.
                val record = result.toRecord(result.paymentId, submitted.version + 1)
                if (useBatcher) batcher.append(record) else eventStore.insertEventRecord(PAYMENT_EVENTS_TABLE, record)
                return
            } catch (_: DuplicateEventIdException) {
                // An intervening event won the next version. Replay and let Tiny ES retry as usual.
            }
        }
        service.update(submitted.paymentId) { it.logProcessing(success, processedAt, submitted.transactionId, reason) }
    }

    internal suspend fun recordFailure(task: PaymentTask, transactionId: UUID, reason: String) {
        val created = task.created
        if (useBatcher && created != null) {
            val submitted = created.submissionFor(task, transactionId, success = false)
            val result = submitted.result(false, now(), created.amount, reason)
            try {
                batcher.append(
                    submitted.toRecord(task.paymentId, created.version + 1),
                    result.toRecord(task.paymentId, created.version + 2),
                )
                return
            } catch (_: DuplicateEventIdException) {
                // The pair is atomic. Rebuild both events from current state on conflict.
            }
        }
        if (requiresReplay) {
            service.update(task.paymentId) { it.submissionFor(task, transactionId, success = false) }
            service.update(task.paymentId) { it.logProcessing(false, now(), transactionId, reason) }
            return
        }

        val events: (PaymentAggregateState) -> List<Event<PaymentAggregate>> = { state ->
            val submitted = state.submissionFor(task, transactionId, success = false)
            listOf(submitted, submitted.result(false, now(), requireNotNull(state.amount), reason))
        }
        service.update(task.paymentId, command = events)
    }

    private fun PaymentAggregateState.submissionFor(task: PaymentTask, transactionId: UUID, success: Boolean): PaymentSubmittedEvent {
        val startedAt = now()
        return logSubmission(success, transactionId, startedAt, Duration.ofMillis(startedAt - task.paymentStartedAt))
    }

    private fun PaymentCreatedEvent.submissionFor(task: PaymentTask, transactionId: UUID, success: Boolean): PaymentSubmittedEvent {
        val startedAt = now()
        return PaymentSubmittedEvent(paymentId, success, orderId, transactionId, startedAt, Duration.ofMillis(startedAt - task.paymentStartedAt))
    }

    private fun Event<PaymentAggregate>.toRecord(paymentId: UUID, nextVersion: Long): EventRecord {
        version = nextVersion
        return EventRecord(
            id = "$paymentId-$version",
            aggregateId = paymentId,
            aggregateVersion = version,
            eventTitle = name,
            payload = requireNotNull(eventMapper.eventToString<PaymentAggregate>(this)),
            sagaContext = sagaContext,
        )
    }

    private fun PaymentSubmittedEvent.result(success: Boolean, processedAt: Long, amount: Int, reason: String?) =
        PaymentProcessedEvent(paymentId, success, orderId, startedAt, processedAt, amount, transactionId, reason, spentInQueueDuration)
}
