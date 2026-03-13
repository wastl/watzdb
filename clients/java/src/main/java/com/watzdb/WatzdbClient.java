package com.watzdb;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import watzdb.WatzupProxyGrpc;
import watzdb.Watzup;
import java.util.List;

public class WatzdbClient {

    private final ManagedChannel watzupChannel;

    public WatzdbClient(List<String> watzupEndpoints) {
        StringBuilder target = new StringBuilder();
        for (int i = 0; i < watzupEndpoints.size(); i++) {
            if (i > 0) target.append(",");
            target.append(watzupEndpoints.get(i));
        }
        this.watzupChannel = ManagedChannelBuilder.forTarget(target.toString())
                .defaultLoadBalancingPolicy("round_robin")
                .usePlaintext()
                .build();
    }

    public void put(String key, String value) {
        WatzupProxyGrpc.WatzupProxyBlockingStub stub = WatzupProxyGrpc.newBlockingStub(watzupChannel);
        watzdb.Common.PutRequest req = watzdb.Common.PutRequest.newBuilder()
                .setKey(key)
                .setValue(watzdb.Common.Value.newBuilder()
                        .setContent(ByteString.copyFromUtf8(value))
                        .setContentType(watzdb.Common.Value.ContentType.TEXT)
                        .build())
                .build();
        watzdb.Common.PutResponse resp = stub.put(req);
        if (resp.getStatus().getCode() != watzdb.Common.Status.Code.OK) {
            throw new RuntimeException("Put failed: " + resp.getStatus().getMessage());
        }
    }

    public String get(String key) {
        WatzupProxyGrpc.WatzupProxyBlockingStub stub = WatzupProxyGrpc.newBlockingStub(watzupChannel);
        watzdb.Common.GetRequest req = watzdb.Common.GetRequest.newBuilder().setKey(key).build();
        watzdb.Common.GetResponse resp = stub.get(req);
        if (resp.getStatus().getCode() != watzdb.Common.Status.Code.OK) {
            throw new RuntimeException("Get failed: " + resp.getStatus().getMessage());
        }
        return resp.getValue().getContent().toStringUtf8();
    }

    /**
     * Execute an SQL query and return the result.
     *
     * @param sql the SQL query string (CREATE TABLE, INSERT, SELECT, CREATE SEQUENCE)
     * @return a SqlResult with columns, rows, and optional error message
     */
    public SqlQueryGrpc.SqlResult sqlQuery(String sql) {
        return SqlQueryGrpc.query(watzupChannel, sql);
    }

    /**
     * Execute an SQL statement that does not return rows (CREATE TABLE, INSERT, CREATE SEQUENCE).
     *
     * @param sql the SQL statement
     * @throws RuntimeException if the statement fails
     */
    public void sqlExecute(String sql) {
        SqlQueryGrpc.SqlResult result = sqlQuery(sql);
        if (!result.isOk()) {
            throw new RuntimeException("SQL failed: " + result.errorMessage);
        }
    }

    public static void main(String[] args) {
        if (args.length < 3) {
            System.out.println("Usage: WatzdbClient <watzup_addr> <put|get|sql> <key|query> [value]");
            return;
        }
        WatzdbClient client = new WatzdbClient(List.of(args[0]));
        String cmd = args[1];

        switch (cmd) {
            case "put": {
                if (args.length < 4) {
                    System.out.println("Usage: WatzdbClient <addr> put <key> <value>");
                    return;
                }
                client.put(args[2], args[3]);
                break;
            }
            case "get": {
                String val = client.get(args[2]);
                System.out.println("Value: " + val);
                break;
            }
            case "sql": {
                // Join remaining args as the query (allows spaces without quoting)
                StringBuilder query = new StringBuilder();
                for (int i = 2; i < args.length; i++) {
                    if (i > 2) query.append(" ");
                    query.append(args[i]);
                }
                SqlQueryGrpc.SqlResult result = client.sqlQuery(query.toString());
                if (!result.isOk()) {
                    System.err.println("Error: " + result.errorMessage);
                    return;
                }
                if (!result.columns.isEmpty()) {
                    System.out.println(String.join("\t", result.columns));
                }
                for (List<String> row : result.rows) {
                    System.out.println(String.join("\t", row));
                }
                System.out.println("(" + result.rows.size() + " rows)");
                break;
            }
            default:
                System.out.println("Unknown command: " + cmd);
        }
    }
}
