package com.example.batchpoc.batch

import com.example.batchpoc.domain.Customer
import org.slf4j.LoggerFactory
import org.springframework.batch.core.Job
import org.springframework.batch.core.Step
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing
import org.springframework.batch.core.job.builder.JobBuilder
import org.springframework.batch.core.launch.support.RunIdIncrementer
import org.springframework.batch.core.repository.JobRepository
import org.springframework.batch.core.step.builder.StepBuilder
import org.springframework.batch.item.ItemProcessor
import org.springframework.batch.item.database.BeanPropertyItemSqlParameterSourceProvider
import org.springframework.batch.item.database.JdbcBatchItemWriter
import org.springframework.batch.item.file.FlatFileItemReader
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder
import org.springframework.batch.item.file.mapping.BeanWrapperFieldSetMapper
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.io.ClassPathResource
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.transaction.PlatformTransactionManager
import javax.sql.DataSource

@Configuration
@EnableBatchProcessing
class ImportJobConfig {

    private val log = LoggerFactory.getLogger(javaClass)

    @Bean
    fun importCustomersJob(jobRepository: JobRepository, importCustomersStep: Step): Job {
        return JobBuilder("importCustomersJob", jobRepository)
            .incrementer(RunIdIncrementer())
            .start(importCustomersStep)
            .build()
    }

    @Bean
    fun importCustomersStep(
        jobRepository: JobRepository,
        transactionManager: PlatformTransactionManager,
        reader: FlatFileItemReader<Customer>,
        processor: ItemProcessor<Customer, Customer>,
        writer: JdbcBatchItemWriter<Customer>
    ): Step {
        return StepBuilder("importCustomersStep", jobRepository)
            .chunk<Customer, Customer>(100, transactionManager)
            .reader(reader)
            .processor(processor)
            .writer(writer)
            .faultTolerant()
            .skip(Exception::class.java)
            .skipLimit(50)
            .build()
    }

    @Bean
    fun reader(): FlatFileItemReader<Customer> {
        return FlatFileItemReaderBuilder<Customer>()
            .name("customerCsvReader")
            .resource(ClassPathResource("input/customers.csv"))
            .delimited()
            .delimiter(",")
            .names("email", "name", "age")
            .fieldSetMapper(
                BeanWrapperFieldSetMapper<Customer>().apply {
                    setTargetType(Customer::class.java)
                }
            )
            .linesToSkip(1)
            .build()
    }

    @Bean
    fun processor(jdbcTemplate: JdbcTemplate): ItemProcessor<Customer, Customer> {
        return ItemProcessor { item ->
            val normalized = item.copy(
                email = item.email.trim().lowercase(),
                name = item.name.trim()
            )

            require(normalized.email.contains("@")) { "Email inválido: ${normalized.email}" }
            require(normalized.age in 0..120) { "Idade inválida: ${normalized.age}" }

            val exists = jdbcTemplate.queryForObject(
                "select count(1) from customers where email = ?",
                Long::class.java,
                normalized.email
            ) ?: 0L

            if (exists > 0) {
                log.info("Ignorando duplicado (já existe): {}", normalized.email)
                null
            } else {
                normalized
            }
        }
    }

    @Bean
    fun writer(dataSource: DataSource): JdbcBatchItemWriter<Customer> {
        return JdbcBatchItemWriter<Customer>().apply {
            setDataSource(dataSource)
            setSql(
                """
                insert into customers (email, name, age)
                values (:email, :name, :age)
                """.trimIndent()
            )
            setItemSqlParameterSourceProvider(BeanPropertyItemSqlParameterSourceProvider())
            afterPropertiesSet()
        }
    }
}
