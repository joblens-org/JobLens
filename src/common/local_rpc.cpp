/* Copyright 2026 - 2026 wzycc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License. */
#define SPDLOG_ACTIVE_LEVEL SPDLOG_LOGGER_TRACE

#include "common/local_rpc.hpp"
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <poll.h>
#include <thread>
#include <atomic>
#include <optional>
#include <algorithm>
#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <iostream>
#include "common/utils.hpp"

// 公共工具函数
namespace {
    // 有界发送：客户端不读时返回 false，由调用方关闭连接。
    // 绝不把负的 send() 返回值累加进 size_t（旧实现会回绕并静默截断）。
    bool send_all(int fd, const std::string& data) {
        size_t sent = 0;
        while (sent < data.size()) {
            const ssize_t n = send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
            if (n < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK)
                    spdlog::debug("LocalRPC: client stopped reading, dropping the response");
                else
                    spdlog::debug("LocalRPC: send failed, errno: {}", errno);
                return false;
            }
            if (n == 0) {
                spdlog::debug("LocalRPC: send returned 0, dropping the response");
                return false;
            }
            sent += static_cast<size_t>(n);
        }
        spdlog::trace("LocalRPC: sent {} bytes to client", sent);
        return true;
    }

    // 250 ms 上限：健康的本地客户端足够，卡死的客户端不能长时间拖住 shutdown。
    void set_client_timeouts(int fd) {
        struct timeval tv{0, 250 * 1000};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }

    // Drops the connection when the peer stopped reading instead of blocking.
    void send_all_or_drop(int fd, const std::string& data) {
        if (send_all(fd, data)) return;
        spdlog::debug("LocalRPC: dropping the connection after a partial response");
        ::shutdown(fd, SHUT_RDWR);
    }

    std::string recv_all(int fd) {
        std::string data;
        char buffer[4096];

        // Bounded read: an idle client must not own this thread, because
        // stop() joins it. set_client_timeouts() installs both directions.
        set_client_timeouts(fd);

        // 单条请求上限，避免畸形/恶意客户端把服务端内存打满。
        constexpr size_t kMaxRequestBytes = 8 * 1024 * 1024;

        // 第一次阻塞读（受 SO_RCVTIMEO 约束），之后只排空已到达的数据，
        // 不额外等待。这样 >4KB 的合法请求不会再被静默截断。
        int flags = 0;
        bool first = true;
        while (true) {
            const ssize_t n = recv(fd, buffer, sizeof(buffer), flags);
            if (n > 0) {
                if (data.size() + static_cast<size_t>(n) > kMaxRequestBytes) {
                    spdlog::error("LocalRPC: request exceeds {} bytes, dropping", kMaxRequestBytes);
                    return "";
                }
                data.append(buffer, static_cast<size_t>(n));
                flags = MSG_DONTWAIT;
                first = false;
                continue;
            }
            if (n == 0) {
                if (first) spdlog::debug("LocalRPC: client closed connection");
                break;
            }
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                if (first) spdlog::debug("LocalRPC: receive timeout");
                break;
            }
            spdlog::error("LocalRPC: recv failed, errno: {}", errno);
            return "";
        }
        spdlog::trace("LocalRPC: received {} bytes from client", data.size());
        return data;
    }
}

// 服务器实现
class RPCServer::Impl {
public:
    Impl(const std::string& socket_path) 
        : socket_path_(socket_path), 
          running_(false) {
        
        spdlog::info("LocalRPC: initializing server with socket path: {}", socket_path);
        
        // 注册默认方法
        register_default_methods();
    }
    
    ~Impl() {
        spdlog::info("LocalRPC: shutting down server");
        stop();
    }
    
    void register_default_methods() {
        // health检查方法
        register_method("health", [this](const json&) {
            json response;
            response["status"] = "healthy";
            response["timestamp"] = time(nullptr);
            response["methods_count"] = get_registered_methods().size();
            response["running"] = running_.load();
            response["socket_path"] = socket_path_;
            return response;
        }, Access::Local);
        register_method("func_list", [this](const json&) -> json {
            return get_registered_methods();
        }, Access::Local);
    }
    
    void start() {
        int ret;

        if (running_) {
            spdlog::warn("LocalRPC: server is already running");
            return;
        }
        
        spdlog::info("LocalRPC: starting server on socket: {}", socket_path_);
        
        const int listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
        server_fd_.store(listen_fd);
        if (listen_fd < 0) {
            spdlog::error("LocalRPC: create socket failed, err: {}", Utils::error_message_from_errno(errno));
            throw RPCError("create socket failed");
        }
        
        // 删除可能存在的旧socket文件
        if (access(socket_path_.c_str(), F_OK) == 0) {
            unlink(socket_path_.c_str());
        }

        if (!Utils::ensure_directory_exists(socket_path_))
            spdlog::error("LocalRPC: failed to ensure directory exists for socket: {}", socket_path_);

        struct sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        strncpy(addr.sun_path, socket_path_.c_str(), sizeof(addr.sun_path) - 1);
        
        ret = bind(listen_fd, (struct sockaddr*)&addr, sizeof(addr));
        if (ret < 0) {
            spdlog::error("LocalRPC: bind failed for socket: {}, err: {}", socket_path_, Utils::error_message_from_errno(errno));
            close(listen_fd);
            server_fd_.store(-1);
            throw RPCError("bind failed");
        }
        
        ret = listen(listen_fd, 5);
        if (ret < 0) {
            spdlog::error("LocalRPC: listen failed, err: {}", Utils::error_message_from_errno(errno));
            close(listen_fd);
            server_fd_.store(-1);
            throw RPCError("listen failed");
        }

        running_ = true;
        loop_thread_ = std::thread(&Impl::handle_loop, this);
        spdlog::info("LocalRPC: server started successfully");
        
    }
    
    void stop() {
        if (!running_.exchange(false)) return;
        spdlog::info("LocalRPC: stopping server");
        // Hand the descriptor over exactly once: the accept loop may be reading
        // it concurrently (TSan-confirmed race on the plain int), and closing a
        // reused fd would be far worse than the shutdown hiccup.
        const int fd = server_fd_.exchange(-1);
        if (fd >= 0) {
            close(fd);
            spdlog::debug("LocalRPC: closed server socket");
        }
        unlink(socket_path_.c_str());
        spdlog::debug("LocalRPC: removed socket file: {}", socket_path_);
        // Unblock a client stuck in recv/send so the join below is bounded.
        shutdown_clients();
        // Join the accept loop before the object dies: the detached thread used
        // to outlive the Impl and read freed memory at process exit. A stop
        // issued from inside a handler (the loop's own thread) must not
        // self-join; that path keeps the detached behaviour and reports it.
        if (loop_thread_.joinable()) {
            if (std::this_thread::get_id() == loop_thread_.get_id()) {
                spdlog::warn("LocalRPC: server stopped from its own handler thread; "
                             "leaving the loop to finish the request");
                loop_thread_.detach();
            } else {
                loop_thread_.join();
            }
        }
    }
    
    // Active client descriptors, so stop() can unblock a read/write instead of
    // waiting for it (closing must not depend on a slow client).
    void track_client(int fd) {
        std::lock_guard<std::mutex> lock(client_mutex_);
        clients_.insert(fd);
    }
    void untrack_client(int fd) {
        std::lock_guard<std::mutex> lock(client_mutex_);
        clients_.erase(fd);
    }
    void shutdown_clients() {
        std::lock_guard<std::mutex> lock(client_mutex_);
        for (const int fd : clients_) ::shutdown(fd, SHUT_RDWR);
    }

    void handle_loop() {
        spdlog::info("LocalRPC: entering main server loop");
        
        while (running_) {
            const int listen_fd = server_fd_.load();
            if (listen_fd < 0) break;   // stop() closed it
            struct pollfd pfd{listen_fd, POLLIN, 0};
            int ret = poll(&pfd, 1, 100); // 100ms超时
            
            if (ret > 0 && (pfd.revents & POLLIN)) {
                int client_fd = accept(listen_fd, nullptr, nullptr);
                if (client_fd >= 0) {
                    spdlog::debug("LocalRPC: accepted new client connection");
                    handle_client(client_fd);
                } else {
                    spdlog::error("LocalRPC: accept failed");
                }
            } else if (ret < 0) {
                spdlog::error("LocalRPC: poll failed");
            }
        }
        
        spdlog::info("LocalRPC: server loop ended");
    }

    void register_method(const std::string& name, std::function<json(const json&)> func, Access access) {
        spdlog::info("LocalRPC: registering method: {}", name);
        std::lock_guard lock(methods_mutex_);
        methods_[name] = {std::move(func), access};
        spdlog::debug("LocalRPC: total registered methods: {}", methods_.size());
    }
    
    bool is_running() const {
        return running_;
    }
    
    std::string get_socket_path() const {
        return socket_path_;
    }
    
    std::vector<std::string> get_registered_methods() const {
        std::lock_guard lock(methods_mutex_);
        std::vector<std::string> method_names;
        for (const auto& pair : methods_) {
            method_names.push_back(pair.first);
        }
        std::sort(method_names.begin(), method_names.end());
        return method_names;
    }
    
private:
    void handle_client(int client_fd) {
        try {
            spdlog::debug("LocalRPC: handling client request");
            
            track_client(client_fd);
            std::string request_data = recv_all(client_fd);
            if (request_data.empty()) {
                spdlog::warn("LocalRPC: received empty request from client");
                untrack_client(client_fd);
                close(client_fd);
                return;
            }
            spdlog::debug("LocalRPC: received request data: {}", request_data);
            spdlog::debug("LocalRPC: received request data ({} bytes)", request_data.size());
            
            auto request = json::parse(request_data);
            std::string method = request["method"];
            json params = request["params"];
            
            spdlog::info("LocalRPC: processing method call: {}", method);
            
            json result;
            std::optional<Method> entry;
            {
                std::lock_guard lock(methods_mutex_);
                const auto it = methods_.find(method);
                if (it != methods_.end()) entry = it->second;
            }
            if (entry && entry->access == Access::SameUser && !same_user(client_fd)) {
                result = {{"status", "error"}, {"code", "stream_unavailable"},
                          {"msg", "subscription requires a private local peer"}};
            } else if (entry) {
                result = entry->call(params);
                spdlog::debug("LocalRPC: method {} executed successfully", method);
            } else {
                result = {"error", "method not found: " + method};
            }
            send_all_or_drop(client_fd, result.dump());
            spdlog::debug("LocalRPC: sent response ({} bytes)", result.dump().size());
            
        } catch (const std::exception& e) {
            spdlog::error("LocalRPC: error handling client request: {}", e.what());
            json error_response = {"error", e.what()};
            send_all_or_drop(client_fd, error_response.dump());
        }
        untrack_client(client_fd);
        close(client_fd);
        spdlog::debug("LocalRPC: closed client connection");
    }
    
    std::string socket_path_;
    std::atomic<bool> running_;
    std::atomic<int> server_fd_{-1};
    std::thread loop_thread_;
    mutable std::mutex client_mutex_;
    std::set<int> clients_;
    static bool same_user(int fd) {
        ucred peer{};
        socklen_t length = sizeof peer;
        return getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &length) == 0 &&
               length == sizeof peer && peer.uid == geteuid();
    }

    struct Method {
        std::function<json(const json&)> call;
        Access access = Access::Local;
    };
    mutable std::mutex methods_mutex_;
    std::unordered_map<std::string, Method> methods_;
};


// RPCServer 公共接口实现
RPCServer& RPCServer::instance(const std::string& socket_path) {
    static bool instance_inited = false;
    if(socket_path.empty() && !instance_inited){
        spdlog::error("RPCServer: socket_path must be provided on first call");
        throw std::runtime_error("RPCServer: socket_path must be provided on first call");
    }

    static RPCServer instance(socket_path);
    instance_inited = true;

    return instance;
}

RPCServer::RPCServer(const std::string& socket_path) 
    : impl_(std::make_unique<Impl>(socket_path)) {}

RPCServer::~RPCServer() = default;

void RPCServer::register_method(const std::string& name, std::function<nlohmann::json(const nlohmann::json&)> func,
                                Access access) {
    impl_->register_method(name, std::move(func), access);
}

void RPCServer::start() { impl_->start(); }
void RPCServer::stop() { impl_->stop(); }
bool RPCServer::is_running() const { return impl_->is_running(); }

std::string RPCServer::get_socket_path() const { 
    return impl_->get_socket_path(); 
}

std::vector<std::string> RPCServer::get_registered_methods() const { 
    return impl_->get_registered_methods(); 
}

