package io.rhizome.gateway.graphql

import graphql.ExecutionInput
import graphql.ExecutionResult
import graphql.ExecutionResultImpl
import graphql.GraphQL
import graphql.GraphqlErrorBuilder
import graphql.execution.UnknownOperationException
import graphql.schema.GraphQLSchema
import kotlinx.coroutines.future.await
import java.util.concurrent.CompletionException

/** Suspend wrapper around graphql-java. The runtime is built once per process. */
class GraphQlEngine(schema: GraphQLSchema) {
    private val runtime: GraphQL = GraphQL.newGraphQL(schema).build()

    /**
     * Execute a GraphQL request. UnknownOperationException is reshaped into
     * the standard `{errors: [...]}` envelope (per GraphQL-over-HTTP contract)
     * rather than bubbled out as a 500.
     */
    suspend fun execute(
        query: String,
        variables: Map<String, Any?> = emptyMap(),
        operationName: String? = null,
    ): ExecutionResult {
        val input = ExecutionInput.newExecutionInput()
            .query(query)
            .variables(variables)
            .apply { if (operationName != null) operationName(operationName) }
            .build()
        return try {
            runtime.executeAsync(input).await()
        } catch (e: UnknownOperationException) {
            errorEnvelope(e.message ?: "unknown operation")
        } catch (e: CompletionException) {
            val cause = e.cause
            if (cause is UnknownOperationException) {
                errorEnvelope(cause.message ?: "unknown operation")
            } else {
                throw e
            }
        }
    }

    private fun errorEnvelope(message: String): ExecutionResult =
        ExecutionResultImpl.newExecutionResult()
            .addError(GraphqlErrorBuilder.newError().message(message).build())
            .build()
}
