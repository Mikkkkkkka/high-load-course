package ru.quipy.payments.api

import ru.quipy.core.annotations.AggregateType
import ru.quipy.domain.Aggregate

internal const val PAYMENT_EVENTS_TABLE = "aggregate-payment"

@AggregateType(aggregateEventsTableName = PAYMENT_EVENTS_TABLE)
class PaymentAggregate : Aggregate
