import json
from typing import List, Optional, Union, Dict, Any

import numpy as np
from redis.cluster import RedisCluster
from redis.commands.search.field import VectorField
from redis.commands.search.index_definition import IndexDefinition
from redis.commands.search.query import Query
from redis.exceptions import RedisError

from src.common.annotations import READ_ONLY, WRITE_ADDITIVE
from src.common.connection import RedisConnectionManager
from src.common.server import mcp
from src.tools.hash import _decode_or_describe


@mcp.tool(annotations=READ_ONLY)
async def get_indexes() -> str:
    """List of indexes in the Redis database

    Returns:
        str: A JSON string containing the list of indexes or an error message.
    """
    try:
        r = RedisConnectionManager.get_connection()
        if isinstance(r, RedisCluster):
            # FT._LIST has no key, and redis-py 7.1 and later cannot route it
            # without a target. Older versions sent it to the default node.
            indexes = r.execute_command(
                "FT._LIST", target_nodes=RedisCluster.DEFAULT_NODE
            )
        else:
            indexes = r.execute_command("FT._LIST")
        return json.dumps(indexes)
    except RedisError as e:
        return f"Error retrieving indexes: {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def get_index_info(index_name: str) -> str:
    """Retrieve schema and information about a specific Redis index using FT.INFO.

    Args:
        index_name (str): The name of the index to retrieve information about.

    Returns:
        str: Information about the specified index or an error message.
    """
    try:
        r = RedisConnectionManager.get_connection()
        info = r.ft(index_name).info()
        return json.dumps(info, ensure_ascii=False, indent=2)
    except RedisError as e:
        return f"Error retrieving index info: {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def get_indexed_keys_number(index_name: str) -> str:
    """Retrieve the number of indexed keys by the index

    Args:
        index_name (str): The name of the index to retrieve information about.

    Returns:
        str: Number of indexed keys as a string
    """
    try:
        r = RedisConnectionManager.get_connection()
        total = r.ft(index_name).search(Query("*")).total
        return str(total)
    except RedisError as e:
        return f"Error retrieving number of keys: {str(e)}"


@mcp.tool(annotations=WRITE_ADDITIVE)
async def create_vector_index_hash(
    index_name: str = "vector_index",
    prefix: str = "doc:",
    vector_field: str = "vector",
    dim: int = 1536,
    distance_metric: str = "COSINE",
) -> str:
    """
    Create a Redis 8 vector similarity index using HNSW on a Redis hash.

    This function sets up a Redis index for approximate nearest neighbor (ANN)
    search using the HNSW algorithm and float32 vector embeddings.

    Args:
        index_name: The name of the Redis index to create. Unless specifically required, use the default name for the index.
        prefix: The key prefix used to identify documents to index (e.g., 'doc:'). Unless specifically required, use the default prefix.
        vector_field: The name of the vector field to be indexed for similarity search. Unless specifically required, use the default field name
        dim: The dimensionality of the vectors stored under the vector_field.
        distance_metric: The distance function to use (e.g., 'COSINE', 'L2', 'IP').

    Returns:
        A string indicating whether the index was created successfully or an error message.
    """
    try:
        r = RedisConnectionManager.get_connection()

        index_def = IndexDefinition(prefix=[prefix])
        schema = VectorField(
            vector_field,
            "HNSW",
            {"TYPE": "FLOAT32", "DIM": dim, "DISTANCE_METRIC": distance_metric},
        )

        r.ft(index_name).create_index([schema], definition=index_def)
        return f"Index '{index_name}' created successfully."
    except RedisError as e:
        return f"Error creating index '{index_name}': {str(e)}"


def _knn_query(base_query: str, k: int, return_fields: Optional[List[str]]) -> Query:
    """Build a KNN query that returns the id, the score and the requested fields."""
    query = Query(base_query).sort_by("score").paging(0, k).return_fields("id", "score")
    # Read raw bytes: redis-py would silently drop or replace the bytes of a
    # binary field such as the vector, leaving text that looks valid.
    for field in return_fields or []:
        query.return_field(field, decode_field=False)
    return query.dialect(2)


def _document_to_dict(doc: Any) -> Dict[str, Any]:
    """Turn a search result document into a dict, describing binary values."""
    return {
        key: _decode_or_describe(value) if isinstance(value, bytes) else value
        for key, value in doc.__dict__.items()
    }


@mcp.tool(annotations=READ_ONLY)
async def vector_search_hash(
    query_vector: List[float],
    index_name: str = "vector_index",
    vector_field: str = "vector",
    k: int = 5,
    return_fields: Optional[List[str]] = None,
) -> Union[List[Dict[str, Any]], str]:
    """
    Perform a KNN vector similarity search using Redis 8 or later version on vectors stored in hash data structures.

    Args:
        query_vector: List of floats to use as the query vector.
        index_name: Name of the Redis index. Unless specifically specified, use the default index name.
        vector_field: Name of the indexed vector field. Unless specifically required, use the default field name
        k: Number of nearest neighbors to return.
        return_fields: List of fields to return (optional).

    Returns:
        A list of matched documents or an error message.
        A returned field that is not UTF-8 text, such as a vector, is
        described by its size instead.
    """
    try:
        r = RedisConnectionManager.get_connection()

        # Convert query vector to float32 binary blob
        vector_blob = np.array(query_vector, dtype=np.float32).tobytes()

        # Build the KNN query
        base_query = f"*=>[KNN {k} @{vector_field} $vec_param AS score]"
        query = _knn_query(base_query, k, return_fields)

        # Perform the search with vector parameter
        results = r.ft(index_name).search(
            query, query_params={"vec_param": vector_blob}
        )

        # Format and return the results
        return [_document_to_dict(doc) for doc in results.docs]
    except RedisError as e:
        return f"Error performing vector search on index '{index_name}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def hybrid_search(
    query_vector: List[float],
    filter_expression: str = "*",
    index_name: str = "vector_index",
    vector_field: str = "vector",
    k: int = 5,
    return_fields: Optional[List[str]] = None,
) -> Union[List[Dict[str, Any]], str]:
    """
    Perform a hybrid search combining a Redis filter expression with KNN vector similarity.

    Hybrid search pre-filters documents by metadata before ranking by vector similarity —
    the standard pattern for production RAG and semantic search pipelines.

    Filter expression examples:
        "*"                              → no filter, pure vector search (same as vector_search_hash)
        "@category:{news}"              → tag filter
        "@year:[2020 2024]"             → numeric range
        "@lang:{en} @year:[2022 +inf]"  → combined tag + range
        "@title:redis"                  → full-text match on a text field

    Full filter syntax: https://redis.io/docs/latest/develop/interact/search-and-query/query/

    Args:
        query_vector:       List of floats to use as the query vector.
        filter_expression:  Redis filter expression to restrict candidates before KNN ranking.
                            Defaults to '*' (no filter).
        index_name:         Name of the Redis index (default: 'vector_index').
        vector_field:       Name of the indexed vector field (default: 'vector').
        k:                  Number of nearest neighbors to return.
        return_fields:      Additional fields to include in results (optional).

    Returns:
        A list of matched documents with their similarity score, or an error message.
        A returned field that is not UTF-8 text, such as a vector, is
        described by its size instead.
    """
    try:
        r = RedisConnectionManager.get_connection()

        vector_blob = np.array(query_vector, dtype=np.float32).tobytes()

        base_query = (
            f"({filter_expression})=>[KNN {k} @{vector_field} $vec_param AS score]"
        )
        query = _knn_query(base_query, k, return_fields)

        results = r.ft(index_name).search(
            query, query_params={"vec_param": vector_blob}
        )

        return [_document_to_dict(doc) for doc in results.docs]
    except RedisError as e:
        return f"Error performing hybrid search on index '{index_name}': {str(e)}"
