package com.example.batchpoc.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.task.TaskExecutor
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor

@Configuration
class BatchExecutorsConfig {

    @Bean(name = ["enrichmentTaskExecutor"])
    fun enrichmentTaskExecutor(): TaskExecutor {
        val exec = ThreadPoolTaskExecutor()
        exec.corePoolSize = 8
        exec.maxPoolSize = 16
        exec.queueCapacity = 200
        exec.setThreadNamePrefix("enrich-")
        /*exec.setWaitForTasksToCompleteOnShutdown(true)
        exec.setAwaitTerminationSeconds(30)*/
        exec.initialize()
        return exec
    }
}
