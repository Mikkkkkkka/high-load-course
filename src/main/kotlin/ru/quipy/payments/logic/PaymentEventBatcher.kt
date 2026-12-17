package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withContext
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import ru.quipy.core.exceptions.DuplicateEventIdException
import ru.quipy.database.EventStore
import ru.quipy.domain.EventRecord
import ru.quipy.payments.api.PAYMENT_EVENTS_TABLE
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TimeSource

@Component
class PaymentEventBatcher(
    private val eventStore: EventStore,
    transactionManager: PlatformTransactionManager,
    @param:Qualifier("paymentJdbcDispatcher") private val jdbcDispatcher: CoroutineDispatcher,
    meterRegistry: MeterRegistry,
    @param:Value("\${payment.event-batch.enabled}") val enabled: Boolean,
    @param:Value("\${payment.event-batch.size}") private val batchSize: Int,
    @param:Value("\${payment.event-batch.window-millis}") private val windowMillis: Long,
    @Value("\${payment.event-batch.queue-capacity}") queueCapacity: Int,
) {
    init {
        require(queueCapacity > 0)
        require(batchSize > 0)
        require(windowMillis > 0)
    }

    private class Append(val records: List<EventRecord>) {
        val committed = CompletableDeferred<Unit>()
    }

    private val requests = Channel<Append>(queueCapacity)
    private val transaction = TransactionTemplate(transactionManager)
    private val sizes = meterRegistry.summary("payment.event.batch.size")
    private val conflicts = meterRegistry.counter("payment.event.batch.conflicts")
    private val worker = if (enabled) CoroutineScope(Dispatchers.Default).launch { consume() } else null

    internal suspend fun append(vararg records: EventRecord) {
        check(enabled)
        val request = Append(records.toList())
        requests.send(request)
        request.committed.await()
    }

    private suspend fun consume() {
        for (first in requests) {
            val batch = mutableListOf(first)
            var size = first.records.size
            val until = TimeSource.Monotonic.markNow() + windowMillis.milliseconds
            while (size < batchSize) {
                val remaining = -until.elapsedNow()
                if (!remaining.isPositive()) break
                val next = requests.tryReceive().getOrNull()
                    ?: requests.receiveForBatch(remaining)
                    ?: break
                batch.add(next)
                size += next.records.size
            }
            withContext(jdbcDispatcher) { flush(batch) }
        }
    }

    private fun flush(batch: List<Append>) {
        val records = batch.flatMap { it.records }
        try {
            write(records)
            sizes.record(records.size.toDouble())
            batch.forEach { it.committed.complete(Unit) }
        } catch (conflict: DuplicateEventIdException) {
            conflicts.increment()
            if (batch.size == 1) {
                batch.single().committed.completeExceptionally(conflict)
                return
            }
            // The whole batch was rolled back. Isolate the conflict without splitting one payment's append.
            batch.forEach { request ->
                try {
                    write(request.records)
                    sizes.record(request.records.size.toDouble())
                    request.committed.complete(Unit)
                } catch (failure: Exception) {
                    request.committed.completeExceptionally(failure)
                }
            }
        } catch (failure: Exception) {
            batch.forEach { it.committed.completeExceptionally(failure) }
        }
    }

    private fun write(records: List<EventRecord>) {
        transaction.executeWithoutResult { eventStore.insertEventRecords(PAYMENT_EVENTS_TABLE, records) }
    }

    @PreDestroy
    fun close() {
        requests.close()
        runBlocking { worker?.join() }
    }
}

@OptIn(ExperimentalCoroutinesApi::class)
internal suspend fun <T : Any> ReceiveChannel<T>.receiveForBatch(remaining: Duration): T? = select {
    // Let the timer compete with taking the element, so it cannot cancel a completed receive.
    onReceiveCatching { it.getOrNull() }
    onTimeout(remaining) { null }
}
