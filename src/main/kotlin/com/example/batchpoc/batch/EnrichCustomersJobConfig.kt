package com.example.batchpoc.batch

import com.fasterxml.jackson.databind.ObjectMapper
import org.slf4j.LoggerFactory
import org.springframework.batch.core.Job
import org.springframework.batch.core.Step
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing
import org.springframework.batch.core.job.builder.JobBuilder
import org.springframework.batch.core.launch.support.RunIdIncrementer
import org.springframework.batch.core.repository.JobRepository
import org.springframework.batch.core.step.builder.StepBuilder
import org.springframework.batch.integration.async.AsyncItemProcessor
import org.springframework.batch.integration.async.AsyncItemWriter
import org.springframework.batch.item.ItemProcessor
import org.springframework.batch.item.database.BeanPropertyItemSqlParameterSourceProvider
import org.springframework.batch.item.database.JdbcBatchItemWriter
import org.springframework.batch.item.database.JdbcCursorItemReader
import org.springframework.batch.item.database.builder.JdbcCursorItemReaderBuilder
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.task.TaskExecutor
import org.springframework.http.HttpStatus
import org.springframework.retry.backoff.ExponentialBackOffPolicy
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.web.client.HttpClientErrorException
import org.springframework.web.client.HttpServerErrorException
import org.springframework.web.client.ResourceAccessException
import org.springframework.web.client.RestClient
import java.util.concurrent.Future
import javax.sql.DataSource

data class CustomerRow(val email: String, val name: String)

data class AgifyResponse(val name: String?, val age: Int?, val count: Int?)
data class GenderizeResponse(val name: String?, val gender: String?, val probability: Double?, val count: Int?)
data class NationalizeResponse(val name: String?, val country: List<CountryProb> = emptyList())
data class CountryProb(val country_id: String?, val probability: Double?)

data class CustomerEnrichment(
    val customerEmail: String,
    val predictedAge: Int?,
    val ageCount: Int?,
    val predictedGender: String?,
    val genderProbability: Double?,
    val genderCount: Int?,
    val topCountryId: String?,
    val topCountryProbability: Double?,
    val rawJson: String
)

@Configuration
@EnableBatchProcessing
class EnrichCustomersJobConfig {

    private val log = LoggerFactory.getLogger(javaClass)

    @Bean
    fun restClient(): RestClient =
        RestClient.builder().build()

    @Bean
    fun enrichmentBackOffPolicy(): ExponentialBackOffPolicy {
        return ExponentialBackOffPolicy().apply {
            initialInterval = 500L
            multiplier = 2.0
            maxInterval = 10_000L
        }
    }

    @Bean
    fun enrichCustomersJob(jobRepository: JobRepository, enrichCustomersStep: Step): Job {
        log.info("Start enrichCustomerJob")
        return JobBuilder("enrichCustomersJob", jobRepository)
            .incrementer(RunIdIncrementer())
            .start(enrichCustomersStep)
            .build()
    }

    @Bean
    fun enrichCustomersStep(
        jobRepository: JobRepository,
        transactionManager: PlatformTransactionManager,
        enrichReader: JdbcCursorItemReader<CustomerRow>,
        asyncEnrichProcessor: AsyncItemProcessor<CustomerRow, CustomerEnrichment>,
        asyncEnrichWriter: AsyncItemWriter<CustomerEnrichment>,
        enrichmentBackOffPolicy: ExponentialBackOffPolicy
    ): Step {
        log.info("Start enrichCustomersStep")
        return StepBuilder("enrichCustomersStep", jobRepository)
            .chunk<CustomerRow, Future<CustomerEnrichment>>(50, transactionManager)
            .reader(enrichReader)
            .processor(asyncEnrichProcessor)
            .writer(asyncEnrichWriter)
            .faultTolerant()
            .retry(RetryableApiException::class.java)
            .retryLimit(5)
            .backOffPolicy(enrichmentBackOffPolicy)
            // 4xx não-retryáveis (exceto 429, que vira RetryableApiException)
            .skip(HttpClientErrorException::class.java)
            .skipLimit(200)
            .build()
    }

    @Bean
    fun enrichReader(dataSource: DataSource): JdbcCursorItemReader<CustomerRow> {
        log.info("Start enrichReader")
        val sql = """
            SELECT c.email, c.name
            FROM customers c
            LEFT JOIN customer_enrichment e ON e.customer_email = c.email
            WHERE e.customer_email IS NULL
            ORDER BY c.id
        """.trimIndent()

        return JdbcCursorItemReaderBuilder<CustomerRow>()
            .name("enrichCustomerReader")
            .dataSource(dataSource)
            .sql(sql)
            .rowMapper { rs, _ -> CustomerRow(rs.getString("email"), rs.getString("name")) }
            .build()
    }

    @Bean
    fun enrichProcessor(restClient: RestClient, objectMapper: ObjectMapper): ItemProcessor<CustomerRow, CustomerEnrichment> {
        log.info("Start enrichProcessor")
        return ItemProcessor { row ->
            val firstName = row.name.trim().split("\\s+".toRegex()).firstOrNull()?.lowercase()
                ?: throw IllegalArgumentException("Nome vazio para ${row.email}")

            val agify = safeGet<AgifyResponse>(restClient, "https://api.agify.io?name=$firstName")
            val genderize = safeGet<GenderizeResponse>(restClient, "https://api.genderize.io?name=$firstName")
            val nationalize = safeGet<NationalizeResponse>(restClient, "https://api.nationalize.io?name=$firstName")

            val topCountry = nationalize?.country?.maxByOrNull { it.probability ?: 0.0 }

            val raw = mapOf(
                "agify" to agify,
                "genderize" to genderize,
                "nationalize" to nationalize
            )

            CustomerEnrichment(
                customerEmail = row.email,
                predictedAge = agify?.age,
                ageCount = agify?.count,
                predictedGender = genderize?.gender,
                genderProbability = genderize?.probability,
                genderCount = genderize?.count,
                topCountryId = topCountry?.country_id,
                topCountryProbability = topCountry?.probability,
                rawJson = objectMapper.writeValueAsString(raw)
            )
        }
    }

    @Bean
    fun asyncEnrichProcessor(
        enrichProcessor: ItemProcessor<CustomerRow, CustomerEnrichment>,
        @Qualifier("enrichmentTaskExecutor")
        taskExecutor: TaskExecutor
    ): AsyncItemProcessor<CustomerRow, CustomerEnrichment> {
        val async = AsyncItemProcessor<CustomerRow, CustomerEnrichment>()
        async.setDelegate(enrichProcessor)
        async.setTaskExecutor(taskExecutor)
        return async
    }

    @Bean
    fun asyncEnrichWriter(
        enrichWriter: JdbcBatchItemWriter<CustomerEnrichment>
    ): AsyncItemWriter<CustomerEnrichment> {
        val async = AsyncItemWriter<CustomerEnrichment>()
        async.setDelegate(enrichWriter)
        return async
    }

    @Bean
    fun enrichWriter(dataSource: DataSource): JdbcBatchItemWriter<CustomerEnrichment> {
        log.info("Start enrichWriter")
        return JdbcBatchItemWriter<CustomerEnrichment>().apply {
            setDataSource(dataSource)
            setSql(
                """
                MERGE INTO customer_enrichment (
                  customer_email,
                  predicted_age, age_count,
                  predicted_gender, gender_probability, gender_count,
                  top_country_id, top_country_probability,
                  raw_json
                ) KEY (customer_email)
                VALUES (
                  :customerEmail,
                  :predictedAge, :ageCount,
                  :predictedGender, :genderProbability, :genderCount,
                  :topCountryId, :topCountryProbability,
                  :rawJson
                )
                """.trimIndent()
            )
            setItemSqlParameterSourceProvider(BeanPropertyItemSqlParameterSourceProvider())
            afterPropertiesSet()
        }
    }

    private inline fun <reified T> safeGet(restClient: RestClient, url: String): T? {
        return try {
            restClient.get().uri(url).retrieve().body(T::class.java)
        } catch (e: HttpClientErrorException) {
            if (e.statusCode == HttpStatus.TOO_MANY_REQUESTS) {
                log.warn("Rate limit (429) em {}: {}", url, e.message)
                throw RetryableApiException("Rate limit (429) ao chamar $url", e)
            }
            throw e
        } catch (e: HttpServerErrorException) {
            throw RetryableApiException("Erro 5xx ao chamar $url", e)
        } catch (e: ResourceAccessException) {
            throw RetryableApiException("Falha de rede/timeout ao chamar $url", e)
        }
    }
}
