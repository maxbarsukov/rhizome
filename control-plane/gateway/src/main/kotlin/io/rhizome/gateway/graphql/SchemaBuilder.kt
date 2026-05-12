package io.rhizome.gateway.graphql

import graphql.scalars.ExtendedScalars
import graphql.schema.DataFetchingEnvironment
import graphql.schema.GraphQLSchema
import graphql.schema.idl.RuntimeWiring
import graphql.schema.idl.SchemaGenerator
import graphql.schema.idl.SchemaParser
import graphql.schema.idl.TypeRuntimeWiring.newTypeWiring
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.future.future

/** null tx -> autocommit path in the resolver. */
@Suppress("UNCHECKED_CAST")
private fun txArgument(env: DataFetchingEnvironment): Map<String, Any?>? =
    env.getArgument<Map<String, Any?>>("tx")

@Suppress("UNCHECKED_CAST")
private fun requireTxArgument(env: DataFetchingEnvironment, mutationName: String): Map<String, Any?> =
    env.getArgument<Map<String, Any?>>("tx")
        ?: throw IllegalArgumentException("$mutationName: tx is required")

/** Bridges coroutine resolvers to graphql-java's CompletableFuture via an injectable scope. */
object SchemaBuilder {

    @Suppress("LongMethod", "ThrowsCount")
    fun build(
        resolvers: Resolvers,
        scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO),
    ): GraphQLSchema {
        val typeRegistry = SchemaParser().parse(GraphQlSdl)
        val wiring = RuntimeWiring.newRuntimeWiring()
            .scalar(ExtendedScalars.GraphQLLong)
            .type(
                newTypeWiring("Query")
                    .dataFetcher("vertex") { env ->
                        scope.future {
                            val id = (env.getArgument<Any>("id") as Number).toLong()
                            val tx = txArgument(env)
                            resolvers.vertex(id, tx)
                        }
                    }
                    .dataFetcher("traverse") { env ->
                        scope.future {
                            val from = (env.getArgument<Any>("from") as Number).toLong()
                            val direction = env.getArgument<Any?>("direction")
                            val depth = (env.getArgument<Any>("depth") as Number).toInt()
                            val edgeTypes = env.getArgument<List<String>?>("edgeTypes").orEmpty()
                            val tx = txArgument(env)
                            resolvers.traverse(from, direction, depth, edgeTypes, tx)
                        }
                    }
                    .dataFetcher("traversePaginated") { env ->
                        scope.future {
                            val from = (env.getArgument<Any>("from") as Number).toLong()
                            val direction = env.getArgument<Any?>("direction")
                            val depth = (env.getArgument<Any>("depth") as Number).toInt()
                            val edgeTypes = env.getArgument<List<String>?>("edgeTypes").orEmpty()
                            val limit = (env.getArgument<Any>("limit") as Number).toInt()
                            val pageToken = env.getArgument<String?>("pageToken").orEmpty()
                            val tx = txArgument(env)
                            resolvers.traversePaginated(from, direction, depth, edgeTypes, limit, pageToken, tx)
                        }
                    }
                    .dataFetcher("aggregate") { env ->
                        scope.future {
                            @Suppress("UNCHECKED_CAST")
                            val source = env.getArgument<Map<String, Any?>>("source")
                                ?: throw IllegalArgumentException("aggregate: source is required")

                            @Suppress("UNCHECKED_CAST")
                            val aggregators = env.getArgument<List<Map<String, Any?>>>("aggregators")
                                ?: throw IllegalArgumentException("aggregate: aggregators is required")
                            val groupBy = env.getArgument<String?>("groupBy").orEmpty()
                            val tx = txArgument(env)
                            resolvers.aggregate(source, aggregators, groupBy, tx)
                        }
                    },
            )
            .type(
                newTypeWiring("Mutation")
                    .dataFetcher("beginTransaction") { env ->
                        scope.future {
                            val isolation = env.getArgument<Any?>("isolation")
                            resolvers.beginTransaction(isolation)
                        }
                    }
                    .dataFetcher("commitTransaction") { env ->
                        scope.future {
                            val tx = requireTxArgument(env, "commitTransaction")
                            resolvers.commitTransaction(tx)
                        }
                    }
                    .dataFetcher("abortTransaction") { env ->
                        scope.future {
                            val tx = requireTxArgument(env, "abortTransaction")
                            resolvers.abortTransaction(tx)
                        }
                    }
                    .dataFetcher("createVertex") { env ->
                        scope.future {
                            @Suppress("UNCHECKED_CAST")
                            val input = env.getArgument<Map<String, Any?>>("input")
                                ?: throw IllegalArgumentException("createVertex: input is required")
                            val tx = txArgument(env)
                            resolvers.createVertex(input, tx)
                        }
                    }
                    .dataFetcher("createEdge") { env ->
                        scope.future {
                            @Suppress("UNCHECKED_CAST")
                            val input = env.getArgument<Map<String, Any?>>("input")
                                ?: throw IllegalArgumentException("createEdge: input is required")
                            val tx = txArgument(env)
                            resolvers.createEdge(input, tx)
                        }
                    }
                    .dataFetcher("deleteVertex") { env ->
                        scope.future {
                            val id = (env.getArgument<Any>("id") as Number).toLong()
                            val cascade = env.getArgument<Boolean?>("cascade") ?: true
                            val tx = txArgument(env)
                            resolvers.deleteVertex(id, cascade, tx)
                        }
                    }
                    .dataFetcher("deleteEdge") { env ->
                        scope.future {
                            val from = (env.getArgument<Any>("from") as Number).toLong()
                            val to = (env.getArgument<Any>("to") as Number).toLong()
                            val edgeType = env.getArgument<String>("edgeType")
                                ?: throw IllegalArgumentException("deleteEdge: edgeType is required")
                            val purge = env.getArgument<Boolean?>("purge") ?: false
                            val tx = txArgument(env)
                            resolvers.deleteEdge(from, to, edgeType, purge, tx)
                        }
                    }
                    .dataFetcher("restoreVertex") { env ->
                        scope.future {
                            val id = (env.getArgument<Any>("id") as Number).toLong()
                            val tx = txArgument(env)
                            resolvers.restoreVertex(id, tx)
                        }
                    }
                    .dataFetcher("restoreEdge") { env ->
                        scope.future {
                            val from = (env.getArgument<Any>("from") as Number).toLong()
                            val to = (env.getArgument<Any>("to") as Number).toLong()
                            val edgeType = env.getArgument<String>("edgeType")
                                ?: throw IllegalArgumentException("restoreEdge: edgeType is required")
                            val tx = txArgument(env)
                            resolvers.restoreEdge(from, to, edgeType, tx)
                        }
                    },
            )
            .build()
        return SchemaGenerator().makeExecutableSchema(typeRegistry, wiring)
    }
}
