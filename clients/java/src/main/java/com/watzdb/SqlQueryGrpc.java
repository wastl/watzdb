package com.watzdb;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ClientCalls;

import java.util.ArrayList;
import java.util.List;

/**
 * Hand-written gRPC client helper for the SqlQuery RPC on WatzupProxy.
 *
 * The generated WatzupProxyGrpc stub does not include SqlQuery because the
 * Java proto sources were generated before the RPC was added to watzup.proto.
 * This class provides the same functionality using the standard gRPC API and
 * the hand-written {@link SqlProto} message classes.
 */
public final class SqlQueryGrpc {

    private SqlQueryGrpc() {}

    private static volatile MethodDescriptor<SqlProto.SqlQueryRequest,
            SqlProto.SqlQueryResponse> getSqlQueryMethod;

    public static MethodDescriptor<SqlProto.SqlQueryRequest,
            SqlProto.SqlQueryResponse> getSqlQueryMethod() {
        MethodDescriptor<SqlProto.SqlQueryRequest,
                SqlProto.SqlQueryResponse> result = getSqlQueryMethod;
        if (result == null) {
            synchronized (SqlQueryGrpc.class) {
                result = getSqlQueryMethod;
                if (result == null) {
                    result = getSqlQueryMethod =
                            MethodDescriptor.<SqlProto.SqlQueryRequest,
                                    SqlProto.SqlQueryResponse>newBuilder()
                                    .setType(MethodDescriptor.MethodType.UNARY)
                                    .setFullMethodName("watzdb.WatzupProxy/SqlQuery")
                                    .setRequestMarshaller(ProtoUtils.marshaller(
                                            SqlProto.SqlQueryRequest.getDefaultInstance()))
                                    .setResponseMarshaller(ProtoUtils.marshaller(
                                            SqlProto.SqlQueryResponse.getDefaultInstance()))
                                    .build();
                }
            }
        }
        return result;
    }

    /**
     * Execute an SQL query synchronously and return the raw response.
     *
     * @param channel the gRPC channel to use
     * @param sql     the SQL query string
     * @return the SqlQueryResponse
     */
    public static SqlProto.SqlQueryResponse sqlQuery(Channel channel, String sql) {
        SqlProto.SqlQueryRequest req = SqlProto.SqlQueryRequest.newBuilder()
                .setSql(sql)
                .build();
        return ClientCalls.blockingUnaryCall(
                channel, getSqlQueryMethod(), CallOptions.DEFAULT, req);
    }

    /**
     * Simple result holder for an SQL query response.
     */
    public static class SqlResult {
        public final List<String> columns;
        public final List<List<String>> rows;
        public final String errorMessage;

        public SqlResult(List<String> columns, List<List<String>> rows, String errorMessage) {
            this.columns = columns;
            this.rows = rows;
            this.errorMessage = errorMessage;
        }

        public boolean isOk() {
            return errorMessage == null || errorMessage.isEmpty();
        }
    }

    /**
     * Execute an SQL query and return a simplified {@link SqlResult}.
     *
     * @param channel the gRPC channel to use
     * @param sql     the SQL query string
     * @return a SqlResult with columns, rows, and optional error message
     */
    public static SqlResult query(Channel channel, String sql) {
        SqlProto.SqlQueryResponse resp = sqlQuery(channel, sql);
        if (!resp.isOk()) {
            return new SqlResult(new ArrayList<>(), new ArrayList<>(),
                    resp.getStatusMessage());
        }
        List<String> cols = new ArrayList<>(resp.getColumns());
        List<List<String>> rows = new ArrayList<>();
        for (SqlProto.SqlRow row : resp.getRows()) {
            List<String> vals = new ArrayList<>();
            for (SqlProto.SqlValue v : row.getValues()) {
                vals.add(v.getContent());
            }
            rows.add(vals);
        }
        return new SqlResult(cols, rows, null);
    }
}
