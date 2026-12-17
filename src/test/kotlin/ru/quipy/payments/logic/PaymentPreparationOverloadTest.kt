package ru.quipy.payments.logic

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CoroutineDispatcher
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertTimeoutPreemptively
import org.mockito.Mockito.mock
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.header
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import ru.quipy.apigateway.APIController
import ru.quipy.core.EventSourcingService
import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.coroutines.CoroutineContext
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class PaymentPreparationOverloadTest {
    @Test
    fun `full preparation queue returns 429 without marking the rejected order in progress`() {
        val executor = Executors.newSingleThreadExecutor()
        val allowJdbc = CountDownLatch(1)
        val firstWriteDispatched = CountDownLatch(1)
        val jdbcDispatcher = object : CoroutineDispatcher() {
            override fun dispatch(context: CoroutineContext, block: Runnable) {
                executor.execute {
                    firstWriteDispatched.countDown()
                    allowJdbc.await()
                    block.run()
                }
            }
        }
        val registry = SimpleMeterRegistry()
        val admission = PaymentAdmission(
            enabled = false, rate = 11, windowMillis = 1000, processingReserveMillis = 2150, meterRegistry = registry,
        )
        @Suppress("UNCHECKED_CAST")
        val eventStore = mock(EventSourcingService::class.java) as EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>
        val payer = OrderPayer(registry, admission, eventStore, mock(PaymentService::class.java), jdbcDispatcher, 1, 1)
        try {
            val orders = OrderRepository()
            val mvc = MockMvcBuilders.standaloneSetup(APIController(orders, payer, admission)).build()
            val userId = UUID.randomUUID()
            fun newOrder() = orders.save(
                APIController.Order(UUID.randomUUID(), userId, System.currentTimeMillis(), APIController.OrderStatus.COLLECTING, 200),
            )
            fun pay(order: APIController.Order) = mvc.perform(
                post("/orders/{id}/payment", order.id).param("deadline", (System.currentTimeMillis() + 50_000).toString()),
            )

            pay(newOrder()).andExpect(status().isOk)
            assertTrue(firstWriteDispatched.await(5, TimeUnit.SECONDS))
            pay(newOrder()).andExpect(status().isOk)

            val overflow = newOrder()
            assertTimeoutPreemptively(Duration.ofSeconds(2)) {
                pay(overflow).andExpect(status().isTooManyRequests).andExpect(header().exists("Retry-After"))
            }
            assertEquals(APIController.OrderStatus.COLLECTING, orders.findById(overflow.id)?.status)
            assertEquals(1.0, registry.get("payment.preparation.rejected").counter().count())
        } finally {
            allowJdbc.countDown()
            payer.close()
            executor.shutdown()
            registry.close()
        }
    }
}
