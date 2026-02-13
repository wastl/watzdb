package com.watzdb;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import watzdb.WatzletGrpc;
import watzdb.WatzmannOuterClass;
import watzdb.WatzmannGrpc;
import watzdb.WatzletOuterClass;

import java.util.List;

public class WatzdbClient {
    private final ManagedChannel watzmannChannel;

    public WatzdbClient(List<String> watzmannEndpoints) {
        StringBuilder target = new StringBuilder();
        for (int i = 0; i < watzmannEndpoints.size(); i++) {
            if (i > 0) target.append(",");
            target.append(watzmannEndpoints.get(i));
        }
        this.watzmannChannel = ManagedChannelBuilder.forTarget(target.toString())
                .defaultLoadBalancingPolicy("round_robin")
                .usePlaintext()
                .build();
    }

    private WatzmannOuterClass.LookupResponse lookup(String key) {
        WatzmannGrpc.WatzmannBlockingStub stub = WatzmannGrpc.newBlockingStub(watzmannChannel);
        WatzmannOuterClass.LookupRequest req = WatzmannOuterClass.LookupRequest.newBuilder().setKey(key).build();
        return stub.lookup(req);
    }

    public void put(String key, String value) {
        WatzmannOuterClass.LookupResponse lookup = lookup(key);
        if (lookup.getLeaderAddress().isEmpty()) {
            throw new RuntimeException("No leader found for key: " + key);
        }
        ManagedChannel channel = ManagedChannelBuilder.forTarget(lookup.getLeaderAddress()).usePlaintext().build();
        WatzletGrpc.WatzletBlockingStub stub = WatzletGrpc.newBlockingStub(channel);
        WatzletOuterClass.PutRequest req = WatzletOuterClass.PutRequest.newBuilder()
                .setKey(key)
                .setValue(ByteString.copyFromUtf8(value))
                .build();
        stub.put(req);
        channel.shutdown();
    }

    public String get(String key) {
        WatzmannOuterClass.LookupResponse lookup = lookup(key);
        String target = lookup.getLeaderAddress().isEmpty() ? lookup.getFollowerAddresses(0) : lookup.getLeaderAddress();
        if (target.isEmpty()) {
            throw new RuntimeException("No nodes found for key: " + key);
        }
        ManagedChannel channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
        WatzletGrpc.WatzletBlockingStub stub = WatzletGrpc.newBlockingStub(channel);
        WatzletOuterClass.GetRequest req = WatzletOuterClass.GetRequest.newBuilder().setKey(key).build();
        WatzletOuterClass.GetResponse resp = stub.get(req);
        channel.shutdown();
        return resp.getValue().toStringUtf8();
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
