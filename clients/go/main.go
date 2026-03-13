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

func NewWatzdbClient(watzupAddresses []string) (*WatzdbClient, error) {
	target := strings.Join(watzupAddresses, ",")
	conn, err := grpc.Dial(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin":{}}]}`),
	)
	if err != nil {
		return nil, err
	}
	return &WatzdbClient{conn: conn}, nil
}

func (c *WatzdbClient) Put(key string, value string) error {
	client := pb.NewWatzupProxyClient(c.conn)
	_, err := client.Put(context.Background(), &pb.PutRequest{
		Key: key,
		Value: &pb.Value{
			Content:     []byte(value),
			ContentType: pb.Value_TEXT,
		},
	})
	return err
}

func (c *WatzdbClient) Get(key string) (string, error) {
	client := pb.NewWatzupProxyClient(c.conn)
	r, err := client.Get(context.Background(), &pb.GetRequest{Key: key})
	if err != nil {
		return "", err
	}
	return string(r.Value.Content), nil
}

// SqlQuery executes an SQL statement and returns the response.
func (c *WatzdbClient) SqlQuery(sql string) (*pb.SqlQueryResponse, error) {
	resp, err := pb.SqlQuery(c.conn, context.Background(), sql)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: client <watzup_addr> <put|get|sql> <key|query> [value]")
		return
	}
	client, err := NewWatzdbClient([]string{os.Args[1]})
	if err != nil {
		log.Fatal(err)
	}
	cmd := os.Args[2]

	switch cmd {
	case "put":
		if len(os.Args) < 5 {
			fmt.Println("Usage: client <addr> put <key> <value>")
			return
		}
		if err := client.Put(os.Args[3], os.Args[4]); err != nil {
			log.Fatal(err)
		}
	case "get":
		if len(os.Args) < 4 {
			fmt.Println("Usage: client <addr> get <key>")
			return
		}
		val, err := client.Get(os.Args[3])
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Value: %s\n", val)
	case "sql":
		if len(os.Args) < 4 {
			fmt.Println("Usage: client <addr> sql <query>")
			return
		}
		query := strings.Join(os.Args[3:], " ")
		resp, err := client.SqlQuery(query)
		if err != nil {
			log.Fatal(err)
		}
		if resp.Status != nil && resp.Status.Code != 0 {
			fmt.Printf("Error: %s\n", resp.Status.Message)
			return
		}
		// Print columns header
		if len(resp.Columns) > 0 {
			fmt.Println(strings.Join(resp.Columns, "\t"))
		}
		// Print rows
		for _, row := range resp.Rows {
			vals := make([]string, len(row.Values))
			for i, v := range row.Values {
				vals[i] = v.Content
			}
			fmt.Println(strings.Join(vals, "\t"))
		}
		fmt.Printf("(%d rows)\n", len(resp.Rows))
	default:
		fmt.Printf("Unknown command: %s\n", cmd)
	}
}
