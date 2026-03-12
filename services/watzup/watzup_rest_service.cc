#include "services/watzup/watzup_rest_service.h"
#include <httplib.h>
#include "absl/log/log.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_split.h"
#include <google/protobuf/util/json_util.h>
#include <nlohmann/json.hpp>
#include "services/watzup/watzup_service.h"

namespace watzdb {

namespace {
Value::ContentType ContentTypeFromMime(const std::string& mime) {
    if (mime == "application/json") return Value::JSON;
    if (mime == "text/html") return Value::HTML;
    if (mime == "application/xml") return Value::XML;
    if (mime == "text/css") return Value::CSS;
    if (mime == "image/jpeg") return Value::JPG;
    if (mime == "image/png") return Value::PNG;
    if (mime == "image/gif") return Value::GIF;
    if (mime == "application/pdf") return Value::PDF;
    if (mime.find("text/") == 0) return Value::TEXT;
    return Value::BINARY;
}

std::string MimeFromContentType(Value::ContentType ct) {
    switch (ct) {
        case Value::JSON: return "application/json";
        case Value::HTML: return "text/html";
        case Value::XML: return "application/xml";
        case Value::CSS: return "text/css";
        case Value::JPG: return "image/jpeg";
        case Value::PNG: return "image/png";
        case Value::GIF: return "image/gif";
        case Value::PDF: return "application/pdf";
        case Value::TEXT: return "text/plain";
        default: return "application/octet-stream";
    }
}

Value::Charset CharsetFromString(const std::string& charset) {
    if (charset == "UTF-8" || charset == "utf-8") return Value::UTF8;
    if (charset == "UTF-16" || charset == "utf-16") return Value::UTF16;
    if (charset == "ISO-8859-1" || charset == "iso-8859-1") return Value::ISO8859_1;
    return Value::UNKNOWN;
}

std::string StringFromCharset(Value::Charset cs) {
    switch (cs) {
        case Value::UTF8: return "UTF-8";
        case Value::UTF16: return "UTF-16";
        case Value::ISO8859_1: return "ISO-8859-1";
        default: return "";
    }
}
}

WatzupRestService::WatzupRestService(WatzupProxyImpl* service) : service_(service) {}

void WatzupRestService::RegisterRoutes(httplib::Server* server) {
    server->Options("/api/v1/:key", [](const httplib::Request& req, httplib::Response& res) {
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_header("Access-Control-Allow-Methods", "PUT, GET, DELETE, OPTIONS");
        res.set_header("Access-Control-Allow-Headers", "Content-Type, Accept");
        res.status = 204;
    });
    server->Options("/api/scan", [](const httplib::Request& req, httplib::Response& res) {
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_header("Access-Control-Allow-Methods", "GET, OPTIONS");
        res.set_header("Access-Control-Allow-Headers", "Content-Type, Accept");
        res.status = 204;
    });

    server->Put("/api/v1/:key", [this](const httplib::Request& req, httplib::Response& res) { 
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_header("Access-Control-Allow-Methods", "PUT, GET, DELETE, OPTIONS");
        res.set_header("Access-Control-Allow-Headers", "Content-Type, Accept");
        HandlePut(req, res);
    });
    server->Get("/api/v1/:key", [this](const httplib::Request& req, httplib::Response& res) { 
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_header("Access-Control-Allow-Methods", "PUT, GET, DELETE, OPTIONS");
        res.set_header("Access-Control-Allow-Headers", "Content-Type, Accept");
        HandleGet(req, res);
    });
    server->Delete("/api/v1/:key", [this](const httplib::Request& req, httplib::Response& res) { 
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_header("Access-Control-Allow-Methods", "PUT, GET, DELETE, OPTIONS");
        res.set_header("Access-Control-Allow-Headers", "Content-Type, Accept");
        HandleDelete(req, res);
    });
    server->Get("/api/scan", [this](const httplib::Request& req, httplib::Response& res) { 
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_header("Access-Control-Allow-Methods", "PUT, GET, DELETE, OPTIONS");
        res.set_header("Access-Control-Allow-Headers", "Content-Type, Accept");
        HandleScan(req, res);
    });
    server->Post("/api/import", [this](const httplib::Request& req, httplib::Response& res) { 
        res.set_header("Access-Control-Allow-Origin", "*");
        HandleImport(req, res); 
    });

    server->Get("/api/v1/sql", [this](const httplib::Request& req, httplib::Response& res) {
        res.set_header("Access-Control-Allow-Origin", "*");
        HandleSqlQuery(req, res);
    });
    server->Options("/api/v1/sql", [](const httplib::Request&, httplib::Response& res) {
        res.set_header("Access-Control-Allow-Origin", "*");
        res.set_header("Access-Control-Allow-Methods", "POST, OPTIONS");
        res.set_header("Access-Control-Allow-Headers", "Content-Type, Accept");
        res.status = 204;
    });
    server->Post("/api/v1/sql", [this](const httplib::Request& req, httplib::Response& res) {
        res.set_header("Access-Control-Allow-Origin", "*");
        HandleSqlQuery(req, res);
    });
}

void WatzupRestService::HandlePut(const httplib::Request& req, httplib::Response& res) {
    std::string key = req.path_params.at("key");
    PutRequest wreq;
    wreq.set_key(key);
    
    std::string content_type_header = req.get_header_value("Content-Type");
    std::vector<std::string> parts = absl::StrSplit(content_type_header, ';');
    if (!parts.empty()) {
        wreq.mutable_value()->set_content_type(ContentTypeFromMime(std::string(absl::StripAsciiWhitespace(parts[0]))));
        for (size_t i = 1; i < parts.size(); ++i) {
            std::string part = std::string(absl::StripAsciiWhitespace(parts[i]));
            if (part.find("charset=") == 0) {
                wreq.mutable_value()->set_charset(CharsetFromString(part.substr(8)));
            }
        }
    } else {
        wreq.mutable_value()->set_content_type(Value::TEXT);
        wreq.mutable_value()->set_charset(Value::UTF8);
    }
    wreq.mutable_value()->set_content(req.body);

    PutResponse wresp;
    service_->PutSync(&wreq, &wresp);
    
    if (wresp.status().code() == Status::OK) {
        res.status = 200;
        res.set_content("OK", "text/plain");
    } else {
        res.status = 500;
        res.set_content(wresp.status().message(), "text/plain");
    }
}

void WatzupRestService::HandleGet(const httplib::Request& req, httplib::Response& res) {
    std::string key = req.path_params.at("key");
    GetRequest wreq;
    wreq.set_key(key);
    GetResponse wresp;
    service_->GetSync(&wreq, &wresp);
    
    if (wresp.status().code() == Status::OK) {
        std::string mime = MimeFromContentType(wresp.value().content_type());
        std::string charset = StringFromCharset(wresp.value().charset());
        if (!charset.empty()) {
            mime += "; charset=" + charset;
        }
        res.set_content(wresp.value().content(), mime);
    } else if (wresp.status().code() == Status::NOT_FOUND) {
        res.status = 404;
    } else {
        res.status = 500;
        res.set_content(wresp.status().message(), "text/plain");
    }
}

void WatzupRestService::HandleDelete(const httplib::Request& req, httplib::Response& res) {
    std::string key = req.path_params.at("key");
    DeleteRequest wreq;
    wreq.set_key(key);
    DeleteResponse wresp;
    service_->DeleteSync(&wreq, &wresp);
    
    if (wresp.status().code() == Status::OK) {
        res.status = 204;
    } else {
        res.status = 500;
        res.set_content(wresp.status().message(), "text/plain");
    }
}

void WatzupRestService::HandleScan(const httplib::Request& req, httplib::Response& res) {
    std::string start = req.get_param_value("start");
    std::string end = req.get_param_value("end");
    int limit = 100;
    if (req.has_param("limit")) limit = std::stoi(req.get_param_value("limit"));

    std::string status_text;
    // Content negotiation: support multipart when requested via query or Accept header
    bool want_multipart = false;
    if (req.has_param("format") && req.get_param_value("format") == "multipart") want_multipart = true;
    auto accept = req.get_header_value("Accept");
    if (!want_multipart && accept.find("multipart/mixed") != std::string::npos) want_multipart = true;

    if (want_multipart) {
        std::vector<std::pair<std::string, Value>> kvs;
        if (service_->ScanCollect(start, end, limit, kvs, &status_text)) {
            // Build a nested multipart/mixed response.
            // Outer multipart: multipart/mixed; boundary=outer_boundary
            // Each part of outer: Content-Type: multipart/mixed; boundary=inner_boundary
            // Inner parts: 
            //   1. Content-Type: text/plain (the key)
            //   2. Content-Type: native_mime (the value)
            
            uint32_t ts = (uint32_t)time(nullptr);
            std::string outer_boundary = "watzdb_scan_outer_" + absl::StrFormat("%08x", ts);
            std::string body;
            
            for (size_t i = 0; i < kvs.size(); ++i) {
                const auto& kv = kvs[i];
                std::string inner_boundary = absl::StrFormat("watzdb_kv_%08x_%zu", ts, i);
                
                body += "--" + outer_boundary + "\r\n";
                body += "Content-Type: multipart/mixed; boundary=" + inner_boundary + "\r\n";
                body += "\r\n";
                
                // Inner part 1: Key
                body += "--" + inner_boundary + "\r\n";
                body += "Content-Type: text/plain\r\n";
                body += "X-Watz-Item: Key\r\n";
                body += "\r\n";
                body += kv.first + "\r\n";
                
                // Inner part 2: Value
                std::string mime = MimeFromContentType(kv.second.content_type());
                std::string charset = StringFromCharset(kv.second.charset());
                if (!charset.empty()) mime += "; charset=" + charset;

                body += "--" + inner_boundary + "\r\n";
                body += "Content-Type: " + mime + "\r\n";
                body += "X-Watz-Item: Value\r\n";
                body += "\r\n";
                body += kv.second.content();
                body += "\r\n";
                
                body += "--" + inner_boundary + "--\r\n";
            }
            body += "--" + outer_boundary + "--\r\n";
            res.set_content(body, "multipart/mixed; boundary=" + outer_boundary);
        } else {
            res.status = 500;
            res.set_content(status_text, "text/plain");
        }
    } else {
        std::vector<std::pair<std::string, std::string>> kvs;
        if (service_->DebugScanCollect(start, end, limit, kvs, &status_text)) {
            // Default JSON array output
            std::string json = "[\n";
            for (size_t i = 0; i < kvs.size(); ++i) {
                // Escape TextFormat value for JSON string
                const std::string& escaped_val = kvs[i].second;
                std::string json_val;
                for (char c : escaped_val) {
                    switch (c) {
                        case '\"': json_val += "\\\""; break;
                        case '\\': json_val += "\\\\"; break;
                        case '\b': json_val += "\\b"; break;
                        case '\f': json_val += "\\f"; break;
                        case '\n': json_val += "\\n"; break;
                        case '\r': json_val += "\\r"; break;
                        case '\t': json_val += "\\t"; break;
                        default:
                            if ('\x00' <= c && c <= '\x1f') {
                                json_val += absl::StrFormat("\\u%04x", c);
                            } else {
                                json_val += c;
                            }
                    }
                }
                json += absl::StrFormat("  {\"key\": \"%s\", \"value\": \"%s\"}%s\n", 
                                        kvs[i].first, json_val, (i == kvs.size() - 1 ? "" : ","));
            }
            json += "]";
            res.set_content(json, "application/json");
        } else {
            res.status = 500;
            res.set_content(status_text, "text/plain");
        }
    }
}

void WatzupRestService::HandleImport(const httplib::Request& req, httplib::Response& res) {
    // Bulk import logic: JSON array of objects with key, content, content_type, charset
    // For simplicity, let's support a simple JSON format.
    // [{"key": "k1", "content": "v1", "content_type": "text/plain", "charset": "UTF-8"}, ...]
    
    // Using a very basic parser for now as we don't have a full JSON library here (only protobuf one)
    // Actually, we could use protobuf to parse the import.
    // Let's assume the body is a WriteBatchRequest in JSON format.
    WriteBatchRequest wreq;
    auto status = google::protobuf::util::JsonStringToMessage(req.body, &wreq);
    if (!status.ok()) {
        res.status = 400;
        res.set_content("Invalid JSON for WriteBatchRequest: " + std::string(status.message()), "text/plain");
        return;
    }

    // Since WatzupProxyImpl::WriteBatch is a streaming RPC, we'd need to adapt.
    // For simplicity in the REST API, let's perform individual Puts or use a helper.
    // WatzupProxyImpl doesn't have a sync WriteBatch yet.
    
    int ok = 0;
    int fail = 0;
    for (const auto& put : wreq.puts()) {
        PutRequest preq;
        preq.set_key(put.key());
        *preq.mutable_value() = put.value();
        PutResponse presp;
        service_->PutSync(&preq, &presp);
        if (presp.status().code() == Status::OK) ok++;
        else fail++;
    }
    for (const auto& del : wreq.deletes()) {
        DeleteRequest dreq;
        dreq.set_key(del);
        DeleteResponse dresp;
        service_->DeleteSync(&dreq, &dresp);
        if (dresp.status().code() == Status::OK) ok++;
        else fail++;
    }

    res.set_content(absl::StrFormat("Imported %d items, %d failed", ok, fail), "text/plain");
}

void WatzupRestService::HandleSqlQuery(const httplib::Request& req, httplib::Response& res) {
    using json = nlohmann::json;
    // Extract SQL: GET uses ?sql= query param; POST uses JSON body or plain text
    std::string sql;
    if (req.method == "GET") {
        if (req.has_param("sql")) sql = req.get_param_value("sql");
    } else {
        auto ct = req.get_header_value("Content-Type");
        if (ct.find("application/json") != std::string::npos && !req.body.empty()) {
            try {
                auto j = json::parse(req.body);
                if (j.contains("sql")) sql = j["sql"].get<std::string>();
            } catch (...) {
                res.status = 400;
                res.set_content("{\"error\":\"Invalid JSON body\"}", "application/json");
                return;
            }
        } else {
            sql = req.body;
        }
    }
    if (sql.empty()) {
        res.status = 400;
        res.set_content("{\"error\":\"Missing or empty 'sql' field\"}", "application/json");
        return;
    }
    SqlQueryResponse resp = service_->SqlQuerySync(sql);
    // Build JSON response using nlohmann
    json j;
    j["status"] = resp.status().code();
    if (!resp.status().message().empty()) j["message"] = resp.status().message();
    j["query_latency_ms"] = resp.query_latency_ms();
    json cols = json::array();
    for (const auto& c : resp.columns()) cols.push_back(c);
    j["columns"] = cols;
    json rows = json::array();
    for (const auto& row : resp.rows()) {
        json jrow = json::array();
        for (const auto& val : row.values()) {
            if (val.content_type() == Value::INT32 && val.content().size() == 4) {
                int32_t iv; memcpy(&iv, val.content().data(), 4);
                jrow.push_back(iv);
            } else if (val.content_type() == Value::INT64 && val.content().size() == 8) {
                int64_t iv; memcpy(&iv, val.content().data(), 8);
                jrow.push_back(iv);
            } else if (val.content_type() == Value::BOOLEAN && val.content().size() == 1) {
                jrow.push_back(val.content()[0] != 0);
            } else {
                jrow.push_back(val.content());
            }
        }
        rows.push_back(jrow);
    }
    j["rows"] = rows;
    j["rows_returned"] = resp.rows_size();
    json tasks = json::array();
    for (const auto& t : resp.contributing_tasks()) tasks.push_back(t);
    j["contributing_tasks"] = tasks;
    res.set_content(j.dump(), "application/json");
}

} // namespace watzdb
