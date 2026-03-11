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

    public static void main(String[] args) {
        if (args.length < 3) {
            System.out.println("Usage: WatzdbClient <watzup_addr> <put|get> <key> [value]");
            return;
        }

        WatzdbClient client = new WatzdbClient(List.of(args[0]));
        String cmd = args[1];
        String key = args[2];

        if ("put".equals(cmd)) {
            client.put(key, args[3]);
        } else if ("get".equals(cmd)) {
            String val = client.get(key);
            System.out.println("Value: " + val);
        }
    }
}
