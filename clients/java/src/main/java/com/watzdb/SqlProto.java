package com.watzdb;

import com.google.protobuf.*;
import java.util.List;
import java.util.ArrayList;

/**
 * Hand-written proto message classes for the SQL API.
 *
 * These supplement the generated watzdb.Watzup classes which were generated
 * before SqlQuery was added to watzup.proto.
 */
public final class SqlProto {

    private SqlProto() {}

    // -------------------------------------------------------------------------
    // SqlQueryRequest
    // -------------------------------------------------------------------------

    public static final class SqlQueryRequest extends GeneratedMessageV3 {
        private static final long serialVersionUID = 0L;
        private String sql_ = "";

        private SqlQueryRequest() {}

        private SqlQueryRequest(Builder builder) {
            super(builder);
            this.sql_ = builder.sql_;
        }

        public static SqlQueryRequest getDefaultInstance() {
            return new SqlQueryRequest();
        }

        public String getSql() { return sql_; }

        @Override
        public Parser<SqlQueryRequest> getParserForType() { return PARSER; }

        @Override
        public SqlQueryRequest getDefaultInstanceForType() { return getDefaultInstance(); }

        @Override
        protected FieldAccessorTable internalGetFieldAccessorTable() {
            return null;
        }

        @Override
        public com.google.protobuf.Descriptors.Descriptor getDescriptorForType() { return null; }

        @Override
        protected Message.Builder newBuilderForType(BuilderParent parent) { return newBuilder(); }

        @Override
        public Builder newBuilderForType() { return newBuilder(); }

        @Override
        public Builder toBuilder() { return newBuilder().mergeFrom(this); }

        public static Builder newBuilder() { return new Builder(); }

        public static Builder newBuilder(SqlQueryRequest prototype) {
            return newBuilder().mergeFrom(prototype);
        }

        @Override
        public void writeTo(CodedOutputStream output) throws java.io.IOException {
            if (!sql_.isEmpty()) {
                output.writeString(1, sql_);
            }
        }

        @Override
        public int getSerializedSize() {
            int size = 0;
            if (!sql_.isEmpty()) {
                size += CodedOutputStream.computeStringSize(1, sql_);
            }
            return size;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) return true;
            if (!(obj instanceof SqlQueryRequest)) return false;
            return sql_.equals(((SqlQueryRequest) obj).sql_);
        }

        @Override
        public int hashCode() { return sql_.hashCode(); }

        private static final Parser<SqlQueryRequest> PARSER = new AbstractParser<SqlQueryRequest>() {
            @Override
            public SqlQueryRequest parsePartialFrom(CodedInputStream input,
                    ExtensionRegistryLite extensionRegistry) throws InvalidProtocolBufferException {
                Builder builder = newBuilder();
                try {
                    builder.mergeFrom(input, extensionRegistry);
                } catch (InvalidProtocolBufferException e) {
                    throw e.setUnfinishedMessage(builder.buildPartial());
                } catch (java.io.IOException e) {
                    throw new InvalidProtocolBufferException(e).setUnfinishedMessage(builder.buildPartial());
                }
                return builder.buildPartial();
            }
        };

        public static final class Builder extends GeneratedMessageV3.Builder<Builder> {
            private String sql_ = "";

            @Override
            protected FieldAccessorTable internalGetFieldAccessorTable() { return null; }

            @Override
            public com.google.protobuf.Descriptors.Descriptor getDescriptorForType() { return null; }

            @Override
            public SqlQueryRequest getDefaultInstanceForType() { return SqlQueryRequest.getDefaultInstance(); }

            @Override
            public SqlQueryRequest build() { return new SqlQueryRequest(this); }

            @Override
            public SqlQueryRequest buildPartial() { return build(); }

            @Override
            public Builder clone() { return new Builder().setSql(sql_); }

            public Builder setSql(String sql) { this.sql_ = sql; return this; }

            public Builder mergeFrom(SqlQueryRequest other) {
                if (!other.sql_.isEmpty()) this.sql_ = other.sql_;
                return this;
            }

            @Override
            public Builder mergeFrom(Message other) {
                if (other instanceof SqlQueryRequest) return mergeFrom((SqlQueryRequest) other);
                return this;
            }

            @Override
            public Builder mergeFrom(CodedInputStream input, ExtensionRegistryLite extensionRegistry)
                    throws java.io.IOException {
                int tag;
                while ((tag = input.readTag()) != 0) {
                    if (tag == 10) { sql_ = input.readStringRequireUtf8(); }
                    else { input.skipField(tag); }
                }
                return this;
            }
        }
    }

    // -------------------------------------------------------------------------
    // SqlValue (maps to watzdb.Value - simplified)
    // -------------------------------------------------------------------------

    public static final class SqlValue {
        private final String content;
        public SqlValue(String content) { this.content = content; }
        public String getContent() { return content; }
    }

    // -------------------------------------------------------------------------
    // SqlRow
    // -------------------------------------------------------------------------

    public static final class SqlRow {
        private final List<SqlValue> values;
        public SqlRow(List<SqlValue> values) { this.values = values; }
        public List<SqlValue> getValues() { return values; }
    }

    // -------------------------------------------------------------------------
    // SqlQueryResponse
    // -------------------------------------------------------------------------

    public static final class SqlQueryResponse extends GeneratedMessageV3 {
        private static final long serialVersionUID = 0L;
        private int statusCode_ = 0;
        private String statusMessage_ = "";
        private List<String> columns_ = new ArrayList<>();
        private List<SqlRow> rows_ = new ArrayList<>();

        private SqlQueryResponse() {}

        private SqlQueryResponse(Builder builder) {
            super(builder);
            this.statusCode_ = builder.statusCode_;
            this.statusMessage_ = builder.statusMessage_;
            this.columns_ = new ArrayList<>(builder.columns_);
            this.rows_ = new ArrayList<>(builder.rows_);
        }

        public static SqlQueryResponse getDefaultInstance() { return new SqlQueryResponse(); }

        public int getStatusCode() { return statusCode_; }
        public String getStatusMessage() { return statusMessage_; }
        public List<String> getColumns() { return columns_; }
        public List<SqlRow> getRows() { return rows_; }
        public boolean isOk() { return statusCode_ == 0; }

        @Override
        public Parser<SqlQueryResponse> getParserForType() { return PARSER; }

        @Override
        public SqlQueryResponse getDefaultInstanceForType() { return getDefaultInstance(); }

        @Override
        protected FieldAccessorTable internalGetFieldAccessorTable() { return null; }

        @Override
        public com.google.protobuf.Descriptors.Descriptor getDescriptorForType() { return null; }

        @Override
        protected Message.Builder newBuilderForType(BuilderParent parent) { return newBuilder(); }

        @Override
        public Builder newBuilderForType() { return newBuilder(); }

        @Override
        public Builder toBuilder() { return newBuilder(); }

        public static Builder newBuilder() { return new Builder(); }

        @Override
        public void writeTo(CodedOutputStream output) throws java.io.IOException {
            // Not needed for client-side response parsing
        }

        @Override
        public int getSerializedSize() { return 0; }

        @Override
        public boolean equals(Object obj) { return this == obj; }

        @Override
        public int hashCode() { return System.identityHashCode(this); }

        private static final Parser<SqlQueryResponse> PARSER = new AbstractParser<SqlQueryResponse>() {
            @Override
            public SqlQueryResponse parsePartialFrom(CodedInputStream input,
                    ExtensionRegistryLite extensionRegistry) throws InvalidProtocolBufferException {
                Builder builder = newBuilder();
                try {
                    int tag;
                    while ((tag = input.readTag()) != 0) {
                        switch (tag) {
                            case 10: { // status (field 1, message)
                                int len = input.readRawVarint32();
                                int oldLimit = input.pushLimit(len);
                                int innerTag;
                                while ((innerTag = input.readTag()) != 0) {
                                    if (innerTag == 8) builder.statusCode_ = input.readEnum();
                                    else if (innerTag == 18) builder.statusMessage_ = input.readStringRequireUtf8();
                                    else input.skipField(innerTag);
                                }
                                input.popLimit(oldLimit);
                                break;
                            }
                            case 18: { // columns (field 2, repeated string)
                                builder.columns_.add(input.readStringRequireUtf8());
                                break;
                            }
                            case 26: { // rows (field 3, repeated message)
                                int len = input.readRawVarint32();
                                int oldLimit = input.pushLimit(len);
                                List<SqlValue> vals = new ArrayList<>();
                                int innerTag;
                                while ((innerTag = input.readTag()) != 0) {
                                    if (innerTag == 10) { // values (field 1, repeated message)
                                        int vlen = input.readRawVarint32();
                                        int vLimit = input.pushLimit(vlen);
                                        String content = "";
                                        int vTag;
                                        while ((vTag = input.readTag()) != 0) {
                                            if (vTag == 10) content = input.readStringRequireUtf8();
                                            else input.skipField(vTag);
                                        }
                                        input.popLimit(vLimit);
                                        vals.add(new SqlValue(content));
                                    } else {
                                        input.skipField(innerTag);
                                    }
                                }
                                input.popLimit(oldLimit);
                                builder.rows_.add(new SqlRow(vals));
                                break;
                            }
                            default:
                                input.skipField(tag);
                        }
                    }
                } catch (java.io.IOException e) {
                    throw new InvalidProtocolBufferException(e);
                }
                return builder.buildPartial();
            }
        };

        public static final class Builder extends GeneratedMessageV3.Builder<Builder> {
            int statusCode_ = 0;
            String statusMessage_ = "";
            List<String> columns_ = new ArrayList<>();
            List<SqlRow> rows_ = new ArrayList<>();

            @Override
            protected FieldAccessorTable internalGetFieldAccessorTable() { return null; }

            @Override
            public com.google.protobuf.Descriptors.Descriptor getDescriptorForType() { return null; }

            @Override
            public SqlQueryResponse getDefaultInstanceForType() { return SqlQueryResponse.getDefaultInstance(); }

            @Override
            public SqlQueryResponse build() { return new SqlQueryResponse(this); }

            @Override
            public SqlQueryResponse buildPartial() { return build(); }

            @Override
            public Builder clone() { return new Builder(); }

            @Override
            public Builder mergeFrom(Message other) { return this; }

            @Override
            public Builder mergeFrom(CodedInputStream input, ExtensionRegistryLite extensionRegistry)
                    throws java.io.IOException { return this; }
        }
    }
}
