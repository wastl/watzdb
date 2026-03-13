// Hand-written SQL types and gRPC client extension for WatzDB.
// These supplement the generated watzup.pb.go / watzup_grpc.pb.go files.
package proto

import (
	"context"
	"google.golang.org/grpc"
)

// SqlQueryRequest is the request message for the SqlQuery RPC.
type SqlQueryRequest struct {
	Sql string `protobuf:"bytes,1,opt,name=sql,proto3" json:"sql,omitempty"`
}

func (r *SqlQueryRequest) Reset()         {}
func (r *SqlQueryRequest) String() string { return r.Sql }
func (r *SqlQueryRequest) ProtoMessage()  {}

// SqlValue is a single cell value in a result row.
type SqlValue struct {
	Content     string `protobuf:"bytes,1,opt,name=content,proto3" json:"content,omitempty"`
	ContentType int32  `protobuf:"varint,2,opt,name=content_type,json=contentType,proto3" json:"content_type,omitempty"`
}

func (v *SqlValue) Reset()         {}
func (v *SqlValue) String() string { return v.Content }
func (v *SqlValue) ProtoMessage()  {}

// SqlRow is a single row in a query result.
type SqlRow struct {
	Values []*SqlValue `protobuf:"bytes,1,rep,name=values,proto3" json:"values,omitempty"`
}

func (r *SqlRow) Reset()         {}
func (r *SqlRow) String() string { return "" }
func (r *SqlRow) ProtoMessage()  {}

// SqlQueryResponse is the response message for the SqlQuery RPC.
type SqlQueryResponse struct {
	Status  *Status   `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	Columns []string  `protobuf:"bytes,2,rep,name=columns,proto3" json:"columns,omitempty"`
	Rows    []*SqlRow `protobuf:"bytes,3,rep,name=rows,proto3" json:"rows,omitempty"`
}

func (r *SqlQueryResponse) Reset()         {}
func (r *SqlQueryResponse) String() string { return "" }
func (r *SqlQueryResponse) ProtoMessage()  {}

const WatzupProxy_SqlQuery_FullMethodName = "/watzdb.WatzupProxy/SqlQuery"

// SqlQuery executes an SQL query via the WatzupProxy gRPC service.
func SqlQuery(cc grpc.ClientConnInterface, ctx context.Context, sql string) (*SqlQueryResponse, error) {
	req := &SqlQueryRequest{Sql: sql}
	resp := &SqlQueryResponse{}
	err := cc.Invoke(ctx, WatzupProxy_SqlQuery_FullMethodName, req, resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}
