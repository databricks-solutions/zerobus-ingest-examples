package com.example.koog

import ai.koog.agents.core.agent.AIAgent
import ai.koog.agents.core.tools.ToolRegistry
import ai.koog.agents.features.opentelemetry.feature.OpenTelemetry
import ai.koog.prompt.executor.clients.openai.OpenAIClientSettings
import ai.koog.prompt.executor.clients.openai.OpenAILLMClient
import ai.koog.prompt.executor.llms.MultiLLMPromptExecutor
import ai.koog.prompt.llm.LLMCapability
import ai.koog.prompt.llm.LLMProvider
import ai.koog.prompt.llm.LLModel
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.util.concurrent.TimeUnit
import java.util.function.Supplier

private fun env(name: String): String = System.getenv(name) ?: error("missing environment variable $name")

/** Reads an option such as `--runs 5` from the command line. */
private fun option(args: Array<String>, name: String, default: String): String {
    val i = args.indexOf(name)
    return if (i >= 0 && i + 1 < args.size) args[i + 1] else default
}

fun main(args: Array<String>) = runBlocking<Unit> {
    val runs = option(args, "--runs", "5").toInt()
    val intervalMs = (option(args, "--interval", "2").toDouble() * 1000).toLong()

    val tableName = env("ZEROBUS_TABLE")
    val tokens = ZerobusTokenCache(
        workspaceUrl = env("DATABRICKS_WORKSPACE_URL"),
        tableName = tableName,
        clientId = env("DATABRICKS_CLIENT_ID"),
        clientSecret = env("DATABRICKS_CLIENT_SECRET"),
        workspaceId = env("ZEROBUS_WORKSPACE_ID"),
    )
    // One exporter for the app. OpenTelemetry Java calls the header supplier for each export request.
    val exporter = OtlpHttpSpanExporter.builder()
        .setEndpoint(env("ZEROBUS_SERVER_ENDPOINT").trimEnd('/') + "/v1/traces")
        .setHeaders(Supplier {
            mapOf(
                "authorization" to "Bearer ${tokens.accessToken()}",
                "x-databricks-zerobus-table-name" to tableName,
            )
        })
        .build()

    // The model: an OpenAI-compatible Chat Completions endpoint, through Koog's OpenAI client.
    val promptExecutor = MultiLLMPromptExecutor(
        OpenAILLMClient(env("MODEL_API_KEY"), OpenAIClientSettings(baseUrl = env("MODEL_BASE_URL"))),
    )
    val llmModel = LLModel(
        provider = LLMProvider.OpenAI,
        id = env("MODEL_ID"),
        capabilities = listOf(LLMCapability.Completion, LLMCapability.Tools, LLMCapability.OpenAIEndpoint.Completions),
        contextLength = 128_000,
    )

    try {
        for (i in 1..runs) {
            // Koog agents are single-use: create one for each run, with the shared exporter behind the wrapper.
            val agent = AIAgent(
                promptExecutor = promptExecutor,
                llmModel = llmModel,
                toolRegistry = ToolRegistry { tool(RollDieTool) },
                systemPrompt = "You roll dice. Call the roll_die tool, then say the number you rolled.",
            ) {
                install(OpenTelemetry) {
                    setServiceInfo("koog-zerobus", "0.0.1")
                    addSpanExporter(WaitingSpanExporter(exporter, tokens))
                    setShutdownOnAgentClose(true)
                }
            }
            val result = try {
                agent.run("Roll a die")
            } finally {
                agent.close()
            }
            println("run $i of $runs: $result")
            if (i < runs) delay(intervalMs)
        }
    } finally {
        // The app owns the shared exporter, the prompt executor, and the token cache, so it closes them after the last agent run.
        // Wait 10 seconds, the exporter's request timeout, so that the last export request can finish.
        Thread.sleep(10_000)
        exporter.shutdown().join(10, TimeUnit.SECONDS)
        promptExecutor.close()
        tokens.close()
    }
}
