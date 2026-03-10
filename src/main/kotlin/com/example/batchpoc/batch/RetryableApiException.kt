package com.example.batchpoc.batch

class RetryableApiException(
    message: String,
    cause: Throwable? = null
) : RuntimeException(message, cause)
