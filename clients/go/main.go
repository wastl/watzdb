package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "watzdb-client/proto"
)

type WatzdbClient struct {
	conn *grpc.ClientConn
}

func NewWatzdbClient(watzmannAddresses []string) (*WatzdbClient, error) {
	target := strings.Join(watzmannAddresses, ",")
	conn, err := grpc.Dial(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin":{}}]}`),
	)
	if err != nil {
		return nil, err
	}
	return &WatzdbClient{conn: conn}, nil
}

func (c *WatzdbClient) lookup(key string) (*pb.LookupResponse, error) {
	client := pb.NewWatzmannClient(c.conn)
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
	_, err = client.Put(context.Background(), &pb.PutRequest{Key: key, Value: []byte(value)})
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
	return string(r.Value), nil
}

func main() {
	if len(os.Args) < 4 {
		fmt.Println("Usage: client <watzup_addr> <put|get> <key> [value]")
		return
	}

	client, err := NewWatzdbClient([]string{os.Args[1]})
	if err != nil {
		log.Fatal(err)
	}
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
