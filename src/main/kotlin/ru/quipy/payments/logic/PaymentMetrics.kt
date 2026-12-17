package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer

internal fun MeterRegistry.paymentStageTimer(service: String, stage: String, account: String = "unassigned"): Timer =
    Timer.builder("payment.stage.duration")
        .tags("service", service, "stage", stage, "account", account)
        .publishPercentiles(0.5, 0.95, 0.99)
        .register(this)

internal fun MeterRegistry.paymentDeadlineTimer(service: String, stage: String, account: String = "unassigned"): Timer =
    Timer.builder("payment.deadline.remaining")
        .tags("service", service, "stage", stage, "account", account)
        .publishPercentiles(0.1, 0.5)
        .register(this)
