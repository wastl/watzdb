package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "watzdb-client/proto"
)

type WatzdbClient struct {
	watzupAddresses []string
}

func (c *WatzdbClient) lookup(key string) (*pb.LookupResponse, error) {
	addr := c.watzupAddresses[0] // Simple pick first
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := pb.NewWatzupClient(conn)
	return client.Lookup(context.Background(), &pb.LookupRequest{Key: key})
}

func (c *WatzdbClient) Put(key string, value string) error {
	resp, err := c.lookup(key)
	if err != nil {
		return err
	}

	conn, err := grpc.Dial(resp.LeaderAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewWatzletClient(conn)
	_, err = client.Put(context.Background(), &pb.PutRequest{Key: key, Value: value})
	return err
}

func (c *WatzdbClient) Get(key string) (string, error) {
	resp, err := c.lookup(key)
	if err != nil {
		return "", err
	}

	target := resp.LeaderAddress
	if target == "" && len(resp.FollowerAddresses) > 0 {
		target = resp.FollowerAddresses[0]
	}

	conn, err := grpc.Dial(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "", err
	}
	defer conn.Close()

	client := pb.NewWatzletClient(conn)
	r, err := client.Get(context.Background(), &pb.GetRequest{Key: key})
	if err != nil {
		return "", err
	}
	return r.Value, nil
}

func main() {
	if len(os.Args) < 4 {
		fmt.Println("Usage: client <watzup_addr> <put|get> <key> [value]")
		return
	}

	client := &WatzdbClient{watzupAddresses: []string{os.Args[1]}}
	cmd := os.Args[2]
	key := os.Args[3]

	if cmd == "put" {
		err := client.Put(key, os.Args[4])
		if err != nil {
			log.Fatal(err)
		}
	} else if cmd == "get" {
		val, err := client.Get(key)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Value: %s\n", val)
	}
}
