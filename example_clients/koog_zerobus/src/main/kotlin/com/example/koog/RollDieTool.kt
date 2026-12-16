package com.example.koog

import ai.koog.agents.core.tools.Tool
import ai.koog.agents.core.tools.annotations.LLMDescription
import ai.koog.serialization.typeToken
import kotlinx.serialization.Serializable
import kotlin.random.Random

/** The agent's one tool: rolls a die and returns the number. */
object RollDieTool : Tool<RollDieTool.Args, String>(
    argsType = typeToken<Args>(),
    resultType = typeToken<String>(),
    name = "roll_die",
    description = "Rolls a die with the given number of sides and returns the number",
) {
    @Serializable
    data class Args(@property:LLMDescription("Number of sides") val sides: Int = 6)

    override suspend fun execute(args: Args): String =
        Random.nextInt(1, args.sides.coerceAtLeast(1) + 1).toString()
}
