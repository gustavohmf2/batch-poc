package com.example.batchpoc.scheduler

import org.slf4j.LoggerFactory
import org.springframework.batch.core.Job
import org.springframework.batch.core.launch.JobLauncher
import org.springframework.batch.core.JobParametersBuilder
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.time.Instant

@Component
class EnrichmentJobScheduler(
    private val jobLauncher: JobLauncher,
    private val enrichCustomersJob: Job
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(fixedDelayString = "60000")
    fun runEnrichment() {
        val params = JobParametersBuilder()
            .addString("scheduledAt", Instant.now().toString())
            .toJobParameters()

        try {
            val exec = jobLauncher.run(enrichCustomersJob, params)
            log.info("Enrichment job disparado. executionId={}, status={}", exec.id, exec.status)
        } catch (e: Exception) {
            log.error("Falha ao disparar enrichment job: {}", e.message, e)
        }
    }
}
