#pragma once

#ifdef __cplusplus

#include <string>
#include <vector>
#include <functional>
#include <memory>
#include <optional>
#include <map>
#include <mutex>

namespace lattice {

struct scheduler;

// Type aliases for Swift interop (Swift can't use templated types directly)
using HeadersMap = std::map<std::string, std::string>;
using ByteVector = std::vector<uint8_t>;

// ============================================================================
// HTTP Client Interface
// ============================================================================
//
// Abstract interface for HTTP operations. Platform-specific implementations:
// - Apple: URLSession
// - Android: OkHttp
// - Generic: libcurl, asio, etc.

struct http_response {
    int status_code = 0;
    std::map<std::string, std::string> headers;
    std::vector<uint8_t> body;

    bool is_success() const { return status_code >= 200 && status_code < 300; }
    std::string body_string() const {
        return std::string(body.begin(), body.end());
    }
};

struct http_request {
    std::string method = "GET";
    std::string url;
    std::map<std::string, std::string> headers;
    std::vector<uint8_t> body;

    void set_body(const std::string& s) {
        body = std::vector<uint8_t>(s.begin(), s.end());
    }

    void set_json_body(const std::string& json) {
        set_body(json);
        headers["Content-Type"] = "application/json";
    }
};

class http_client {
public:
    virtual ~http_client() = default;

    // Synchronous request (blocks until complete)
    virtual http_response send(const http_request& request) = 0;

    // Asynchronous request
    using completion_handler = std::function<void(http_response)>;
    virtual void send_async(const http_request& request, completion_handler handler) = 0;
};

// ============================================================================
// Sync Transport Interface
// ============================================================================
//
// Abstract interface for bidirectional sync connections.
// Implementations: WebSocket (Apple URLSession, NIO), Unix domain socket (IPC),
// or any transport providing connect/disconnect/send/receive semantics.

enum class transport_state {
    connecting,
    open,
    closing,
    closed
};

struct transport_message {
    enum class type { text, binary };
    type msg_type = type::binary;
    std::vector<uint8_t> data;

    std::string as_string() const {
        return std::string(data.begin(), data.end());
    }

    static transport_message from_string(const std::string& s) {
        transport_message msg;
        msg.msg_type = type::text;
        msg.data = std::vector<uint8_t>(s.begin(), s.end());
        return msg;
    }

    static transport_message from_binary(const std::vector<uint8_t>& d) {
        transport_message msg;
        msg.msg_type = type::binary;
        msg.data = d;
        return msg;
    }
};

class sync_transport {
public:
    virtual ~sync_transport() = default;

    // Connection lifecycle
    virtual void connect(const std::string& url,
                        const std::map<std::string, std::string>& headers = {}) = 0;
    virtual void disconnect() = 0;
    virtual transport_state state() const = 0;

    /// Whether this transport can re-establish its connection by calling
    /// connect() again after a loss. True for endpoint dialers (WSS clients,
    /// IPC socket dialers); false for server-accepted connections, which are
    /// replaced by a fresh transport on the next accept.
    virtual bool supports_reconnect() const { return true; }

    /// Empty preserves ordinary trust. Unsupported transports fail closed for pins.
    virtual bool configure_certificate_pin(const std::string& fingerprint) {
        return fingerprint.empty();
    }

    // Send message
    virtual void send(const transport_message& message) = 0;

    // Event callbacks
    using on_open_handler = std::function<void()>;
    using on_message_handler = std::function<void(const transport_message&)>;
    using on_error_handler = std::function<void(const std::string& error)>;
    using on_close_handler = std::function<void(int code, const std::string& reason)>;

    virtual void set_on_open(on_open_handler handler) = 0;
    virtual void set_on_message(on_message_handler handler) = 0;
    virtual void set_on_error(on_error_handler handler) = 0;
    virtual void set_on_close(on_close_handler handler) = 0;
};

// ============================================================================
// Generic Sync Transport - for external injection of implementations
// ============================================================================

class generic_sync_transport: public sync_transport {
public:
    // C function pointer types using void* for C++ types (portable, Swift-safe).
    // url_ptr/headers_ptr/message_ptr are opaque pointers to C++ objects;
    // implementations cast back via helper methods.
    using connect_fn_ptr = void (*)(void* user_data, const void* url_ptr, const void* headers_ptr);
    using disconnect_fn_ptr = void (*)(void* user_data);
    using state_fn_ptr = transport_state (*)(void* user_data);
    using send_fn_ptr = void (*)(void* user_data, const void* message_ptr);
    using certificate_pin_fn_ptr = bool (*)(void* user_data, const void* fingerprint_ptr);

    // Helpers: cast opaque pointers back to C++ types
    static const std::string& cast_url(const void* p) { return *static_cast<const std::string*>(p); }
    static const HeadersMap& cast_headers(const void* p) { return *static_cast<const HeadersMap*>(p); }
    static const transport_message& cast_message(const void* p) { return *static_cast<const transport_message*>(p); }

private:
    void* user_data_;
    connect_fn_ptr connect_;
    disconnect_fn_ptr disconnect_;
    state_fn_ptr state_;
    send_fn_ptr send_;
    disconnect_fn_ptr destroy_ = nullptr;
    certificate_pin_fn_ptr certificate_pin_ = nullptr;

    struct callback_state {
        mutable std::mutex mutex;
        on_open_handler on_open;
        on_message_handler on_message;
        on_error_handler on_error;
        on_close_handler on_close;
    };
    // Shared so generic_sync_transport remains copyable for Swift C++ interop
    // while guarding concurrent set_on_* (teardown) vs trigger_on_* (receive thread).
    std::shared_ptr<callback_state> callbacks_ = std::make_shared<callback_state>();

public:
    // C function pointer constructor (primary, works from Swift on all platforms)
    generic_sync_transport(void* user_data,
                             connect_fn_ptr connect,
                             disconnect_fn_ptr disconnect,
                             state_fn_ptr state,
                             send_fn_ptr send)
    : user_data_(user_data)
    , connect_(connect)
    , disconnect_(disconnect)
    , state_(state)
    , send_(send)
    {
    }

    // Set only after placing the transport in its final owned location (the
    // Swift bridge copies a temporary into that location). Disconnect is reusable;
    // this callback retires/releases the external context exactly at destruction.
    void set_destroy_callback(disconnect_fn_ptr callback) { destroy_ = callback; }
    ~generic_sync_transport() override { if (destroy_) destroy_(user_data_); }

    void set_certificate_pin_callback(certificate_pin_fn_ptr callback) { certificate_pin_ = callback; }
    bool configure_certificate_pin(const std::string& fingerprint) override {
        return certificate_pin_ ? certificate_pin_(user_data_, &fingerprint) : fingerprint.empty();
    }

    void connect(const std::string& url,
                 const std::map<std::string, std::string>& headers = {}) override {
        if (connect_) connect_(user_data_, &url, &headers);
    }

    void disconnect() override {
        if (disconnect_) disconnect_(user_data_);
    }

    transport_state state() const override {
        if (state_) return state_(user_data_);
        return transport_state::closed;
    }

    void send(const transport_message& message) override {
        if (send_) send_(user_data_, &message);
    }

    void set_on_open(on_open_handler handler) override {
        on_open_handler old;
        {
            std::lock_guard<std::mutex> lock(callbacks_->mutex);
            old = std::move(callbacks_->on_open);
            callbacks_->on_open = std::move(handler);
        }
    }
    void set_on_message(on_message_handler handler) override {
        on_message_handler old;
        {
            std::lock_guard<std::mutex> lock(callbacks_->mutex);
            old = std::move(callbacks_->on_message);
            callbacks_->on_message = std::move(handler);
        }
    }
    void set_on_error(on_error_handler handler) override {
        on_error_handler old;
        {
            std::lock_guard<std::mutex> lock(callbacks_->mutex);
            old = std::move(callbacks_->on_error);
            callbacks_->on_error = std::move(handler);
        }
    }
    void set_on_close(on_close_handler handler) override {
        on_close_handler old;
        {
            std::lock_guard<std::mutex> lock(callbacks_->mutex);
            old = std::move(callbacks_->on_close);
            callbacks_->on_close = std::move(handler);
        }
    }

    void trigger_on_open() {
        on_open_handler handler;
        {
            std::lock_guard<std::mutex> lock(callbacks_->mutex);
            handler = callbacks_->on_open;
        }
        if (handler) handler();
    }
    void trigger_on_message(const transport_message& msg) {
        on_message_handler handler;
        {
            std::lock_guard<std::mutex> lock(callbacks_->mutex);
            handler = callbacks_->on_message;
        }
        if (handler) handler(msg);
    }
    void trigger_on_error(const std::string& error) {
        on_error_handler handler;
        {
            std::lock_guard<std::mutex> lock(callbacks_->mutex);
            handler = callbacks_->on_error;
        }
        if (handler) handler(error);
    }
    void trigger_on_close(int code, const std::string& reason) {
        on_close_handler handler;
        {
            std::lock_guard<std::mutex> lock(callbacks_->mutex);
            handler = callbacks_->on_close;
        }
        if (handler) handler(code, reason);
    }
};

using UniqueSyncTransport = std::unique_ptr<sync_transport>;

// ============================================================================
// Factory for creating platform-specific clients
// ============================================================================

class network_factory {
public:
    virtual ~network_factory() = default;

    virtual std::unique_ptr<http_client> create_http_client() = 0;
    virtual std::unique_ptr<sync_transport> create_sync_transport() = 0;

    // Called with the synchronizer's actual scheduler, including lazy setup
    // and handoff to another owner. Platforms that bind transport callbacks
    // to an owner can override this; existing factories keep their behavior.
    virtual std::unique_ptr<sync_transport> create_sync_transport(
        std::shared_ptr<scheduler> /*owner_scheduler*/) {
        return create_sync_transport();
    }
};

// Global factory registration (set by platform layer)
void set_network_factory(std::shared_ptr<network_factory> factory);
std::shared_ptr<network_factory> get_network_factory();

// ============================================================================
// Generic network factory - for external injection
// ============================================================================

class generic_network_factory : public network_factory {
public:
    // C function pointer types (portable, Swift-safe on all platforms)
    using create_http_fn_ptr = http_client* (*)(void* user_data);
    using create_transport_fn_ptr = sync_transport* (*)(void* user_data);

private:
    void* user_data_;
    create_http_fn_ptr http_fn_;
    create_transport_fn_ptr ws_fn_;
    void (*destroy_fn_)(void*);

public:
    // C function pointer constructor (primary, works from Swift on all platforms)
    generic_network_factory(void* user_data,
                            create_http_fn_ptr http_fn,
                            create_transport_fn_ptr ws_fn,
                            void (*destroy_fn)(void*) = nullptr)
        : user_data_(user_data)
        , http_fn_(http_fn)
        , ws_fn_(ws_fn)
        , destroy_fn_(destroy_fn)
    {}

    ~generic_network_factory() override {
        if (destroy_fn_ && user_data_) {
            destroy_fn_(user_data_);
        }
    }

    std::unique_ptr<http_client> create_http_client() override {
        if (http_fn_) {
            return std::unique_ptr<http_client>(http_fn_(user_data_));
        }
        return nullptr;
    }

    std::unique_ptr<sync_transport> create_sync_transport() override {
        if (ws_fn_) {
            return std::unique_ptr<sync_transport>(ws_fn_(user_data_));
        }
        return nullptr;
    }
};

inline void register_generic_network_factory(void* user_data,
                                             generic_network_factory::create_http_fn_ptr http_fn,
                                             generic_network_factory::create_transport_fn_ptr ws_fn,
                                             void (*destroy_fn)(void*) = nullptr) {
    auto factory = std::make_shared<generic_network_factory>(user_data, http_fn, ws_fn, destroy_fn);
    set_network_factory(factory);
}

// ============================================================================
// Null/Mock implementations for testing
// ============================================================================

class null_http_client : public http_client {
public:
    http_response send(const http_request&) override {
        return http_response{503, {}, {}};  // Service Unavailable
    }

    void send_async(const http_request&, completion_handler handler) override {
        if (handler) handler(http_response{503, {}, {}});
    }
};

// Calls may arrive from a synchronizer's pacer and its caller at once.
// Snapshots own their bytes; callbacks run after unlocking so they may reenter.
// The caller must still keep the transport alive until all calls finish.
class mock_sync_transport : public sync_transport {
public:
    void connect(const std::string& url,
                const std::map<std::string, std::string>& headers = {}) override {
        on_open_handler callback;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            url_ = url;
            state_ = transport_state::open;
            callback = on_open_;
        }
        if (callback) callback();
    }

    void disconnect() override {
        on_close_handler callback;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            state_ = transport_state::closed;
            callback = on_close_;
        }
        if (callback) callback(1000, "Normal closure");
    }

    transport_state state() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return state_;
    }

    void send(const transport_message& message) override {
        std::lock_guard<std::mutex> lock(mutex_);
        sent_messages_.push_back(message);
    }

    void set_on_open(on_open_handler handler) override {
        std::lock_guard<std::mutex> lock(mutex_);
        on_open_.swap(handler);
    }
    void set_on_message(on_message_handler handler) override {
        std::lock_guard<std::mutex> lock(mutex_);
        on_message_.swap(handler);
    }
    void set_on_error(on_error_handler handler) override {
        std::lock_guard<std::mutex> lock(mutex_);
        on_error_.swap(handler);
    }
    void set_on_close(on_close_handler handler) override {
        std::lock_guard<std::mutex> lock(mutex_);
        on_close_.swap(handler);
    }

    // Test helpers. A concurrent replacement does not cancel an already-copied
    // callback; its captures must remain valid until that callback completes.
    void simulate_message(const transport_message& msg) {
        on_message_handler callback;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            callback = on_message_;
        }
        if (callback) callback(msg);
    }

    void simulate_error(const std::string& error) {
        on_error_handler callback;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            callback = on_error_;
        }
        if (callback) callback(error);
    }

    std::vector<transport_message> get_sent_messages() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return sent_messages_;
    }

    void clear_sent_messages() {
        std::lock_guard<std::mutex> lock(mutex_);
        sent_messages_.clear();
    }

private:
    mutable std::mutex mutex_;
    std::string url_;
    transport_state state_ = transport_state::closed;
    on_open_handler on_open_;
    on_message_handler on_message_;
    on_error_handler on_error_;
    on_close_handler on_close_;
    std::vector<transport_message> sent_messages_;
};

class mock_network_factory : public network_factory {
public:
    std::unique_ptr<http_client> create_http_client() override {
        return std::make_unique<null_http_client>();
    }

    std::unique_ptr<sync_transport> create_sync_transport() override {
        auto client = std::make_unique<mock_sync_transport>();
        last_websocket_ = client.get();
        return client;
    }

    // Access last created websocket for testing
    mock_sync_transport* last_websocket() { return last_websocket_; }

private:
    mock_sync_transport* last_websocket_ = nullptr;
};

} // namespace lattice

#endif // __cplusplus
