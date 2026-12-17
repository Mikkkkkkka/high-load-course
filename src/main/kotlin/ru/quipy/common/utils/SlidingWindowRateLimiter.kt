package ru.quipy.common.utils

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.ArrayDeque
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
) : RateLimiter {
    init {
        require(rate > 0)
        require(!window.isNegative && !window.isZero)
    }

    private val windowNanos = window.toNanos()
    private val starts = ArrayDeque<Long>()
    private val lock = ReentrantLock(true)
    private val sendOrder = Mutex()

    override fun tick(): Boolean = lock.withLock { tryAcquire(System.nanoTime()) }

    fun estimatedDelayMillis(queuedAhead: Int): Long = lock.withLock {
        require(queuedAhead >= 0)
        val now = System.nanoTime()
        expire(now)
        val available = LongArray(rate.toInt()) { now }
        val free = available.size - starts.size
        starts.forEachIndexed { index, start -> available[free + index] = start + windowNanos }
        val candidateStart = available[queuedAhead % available.size] +
            queuedAhead / available.size * windowNanos
        val delay = (candidateStart - now).coerceAtLeast(0)
        TimeUnit.NANOSECONDS.toMillis(delay + 999_999)
    }

    suspend fun awaitPermit(deadline: Long) = sendOrder.withLock {
        while (true) {
            val remainingMillis = deadline - System.currentTimeMillis()
            if (remainingMillis <= 0) throw SocketTimeoutException("Payment deadline expired")
            val waitNanos = lock.withLock {
                val now = System.nanoTime()
                if (tryAcquire(now)) 0L else windowNanos - (now - starts.first)
            }
            if (waitNanos == 0L) return
            val waitMillis = TimeUnit.NANOSECONDS.toMillis(waitNanos - 1) + 1
            delay(minOf(waitMillis, remainingMillis))
        }
    }

    private fun tryAcquire(now: Long): Boolean {
        expire(now)
        if (starts.size.toLong() >= rate) return false
        starts.addLast(now)
        return true
    }

    private fun expire(now: Long) {
        while (starts.isNotEmpty() && now - starts.first >= windowNanos) starts.removeFirst()
    }
}
