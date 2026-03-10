package com.example.batchpoc.web

import org.springframework.batch.core.Job
import org.springframework.batch.core.JobExecution
import org.springframework.batch.core.explore.JobExplorer
import org.springframework.batch.core.launch.JobLauncher
import org.springframework.batch.core.JobParametersBuilder
import org.springframework.web.bind.annotation.*
import java.time.Instant

@RestController
@RequestMapping("/jobs")
class JobController(
    private val jobLauncher: JobLauncher,
    private val jobExplorer: JobExplorer,
    private val importCustomersJob: Job,
    private val enrichCustomersJob: Job
) {

    @PostMapping("/import")
    fun runImport(): Map<String, Any?> {
        val params = JobParametersBuilder()
            .addString("requestedAt", Instant.now().toString())
            .toJobParameters()

        val execution: JobExecution = jobLauncher.run(importCustomersJob, params)

        return mapOf(
            "jobName" to execution.jobInstance.jobName,
            "executionId" to execution.id,
            "status" to execution.status.toString(),
            "startTime" to execution.startTime,
            "endTime" to execution.endTime,
            "exitStatus" to execution.exitStatus.exitCode
        )
    }

    @PostMapping("/enrich")
    fun runEnrich(): Map<String, Any?> {
        val params = JobParametersBuilder()
            .addString("requestedAt", Instant.now().toString())
            .toJobParameters()

        val execution: JobExecution = jobLauncher.run(enrichCustomersJob, params)

        return mapOf(
            "jobName" to execution.jobInstance.jobName,
            "executionId" to execution.id,
            "status" to execution.status.toString(),
            "startTime" to execution.startTime,
            "endTime" to execution.endTime,
            "exitStatus" to execution.exitStatus.exitCode
        )
    }

    @GetMapping("/executions/{jobName}")
    fun listExecutions(@PathVariable jobName: String): List<Map<String, Any?>> {
        val instances = jobExplorer.getJobInstances(jobName, 0, 20)
        return instances.flatMap { instance ->
            jobExplorer.getJobExecutions(instance).map { exec ->
                mapOf(
                    "instanceId" to instance.id,
                    "executionId" to exec.id,
                    "status" to exec.status.toString(),
                    "startTime" to exec.startTime,
                    "endTime" to exec.endTime,
                    "exitStatus" to exec.exitStatus.exitCode
                )
            }
        }
    }
}
