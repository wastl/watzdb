package com.watzdb;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import watzdb.WatzletGrpc;
import watzdb.Watzmann;
import watzdb.WatzupGrpc;
import watzdb.WatzletOuterClass;

import java.util.List;
import java.util.Random;

public class WatzdbClient {
    private final List<String> watzupAddresses;
    private final Random random = new Random();

    public WatzdbClient(List<String> watzupAddresses) {
        this.watzupAddresses = watzupAddresses;
    }

    private Watzmann.LookupResponse lookup(String key) {
        String addr = watzupAddresses.get(random.nextInt(watzupAddresses.size()));
        ManagedChannel channel = ManagedChannelBuilder.forTarget(addr).usePlaintext().build();
        WatzupGrpc.WatzupBlockingStub stub = WatzupGrpc.newBlockingStub(channel);
        Watzmann.LookupRequest req = Watzmann.LookupRequest.newBuilder().setKey(key).build();
        Watzmann.LookupResponse resp = stub.lookup(req);
        channel.shutdown();
        return resp;
    }

    public void put(String key, String value) {
        Watzmann.LookupResponse lookup = lookup(key);
        ManagedChannel channel = ManagedChannelBuilder.forTarget(lookup.getLeaderAddress()).usePlaintext().build();
        WatzletGrpc.WatzletBlockingStub stub = WatzletGrpc.newBlockingStub(channel);
        WatzletOuterClass.PutRequest req = WatzletOuterClass.PutRequest.newBuilder()
                .setKey(key)
                .setValue(value)
                .build();
        stub.put(req);
        channel.shutdown();
    }

    public String get(String key) {
        Watzmann.LookupResponse lookup = lookup(key);
        String target = lookup.getLeaderAddress().isEmpty() ? lookup.getFollowerAddresses(0) : lookup.getLeaderAddress();
        ManagedChannel channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
        WatzletGrpc.WatzletBlockingStub stub = WatzletGrpc.newBlockingStub(channel);
        WatzletOuterClass.GetRequest req = WatzletOuterClass.GetRequest.newBuilder().setKey(key).build();
        WatzletOuterClass.GetResponse resp = stub.get(req);
        channel.shutdown();
        return resp.getValue();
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
