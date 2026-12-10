#include <fluxkv/server.hpp>

#include <fluxkv/protocol.hpp>
#include <fluxkv/store.hpp>

#include <asio/bind_executor.hpp>
#include <asio/dispatch.hpp>
#include <asio/post.hpp>
#include <asio/read_until.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/write.hpp>

#include <chrono>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>

namespace fluxkv {
namespace {

using asio::ip::tcp;
using Strand = asio::strand<asio::io_context::executor_type>;

class Session : public std::enable_shared_from_this<Session> {
public:
    using Finished = std::function<void(std::shared_ptr<Session>)>;

    Session(asio::io_context& io, tcp::socket socket, Store& store,
            std::filesystem::path snapshot_path, Finished finished)
        : strand_(asio::make_strand(io)), socket_(std::move(socket)), store_(store),
          snapshot_path_(std::move(snapshot_path)), finished_(std::move(finished))
    {
    }

    void start()
    {
        asio::dispatch(strand_, [self = shared_from_this()] { self->read(); });
    }

    void stop()
    {
        asio::dispatch(strand_, [self = shared_from_this()] { self->close(); });
    }

private:
    void read()
    {
        if (closed_) {
            return;
        }
        asio::async_read_until(socket_, asio::dynamic_buffer(input_, max_request_bytes + 2), '\n',
            asio::bind_executor(strand_,
                [self = shared_from_this()](const asio::error_code& error, std::size_t size) {
                    if (self->closed_) {
                        return;
                    }
                    if (error == asio::error::not_found) {
                        self->write("ERR request too long\n", true);
                        return;
                    }
                    if (error) {
                        self->close();
                        return;
                    }
                    self->handle_line(size);
                }));
    }

    void handle_line(std::size_t size)
    {
        auto line = std::string_view(input_).substr(0, size - 1);
        if (!line.empty() && line.back() == '\r') {
            line.remove_suffix(1);
        }
        if (line.size() > max_request_bytes) {
            write("ERR request too long\n", true);
            return;
        }

        auto reply = execute(store_, line, snapshot_path_);
        input_.erase(0, size);
        write(std::move(reply), false);
    }

    void write(std::string reply, bool close_after_write)
    {
        output_ = std::move(reply);
        asio::async_write(socket_, asio::buffer(output_), asio::bind_executor(strand_,
            [self = shared_from_this(), close_after_write](const asio::error_code& error,
                                                          std::size_t) {
                if (error || close_after_write) {
                    self->close();
                } else {
                    self->read();
                }
            }));
    }

    void close()
    {
        if (closed_) {
            return;
        }
        closed_ = true;
        asio::error_code ignored;
        socket_.close(ignored);
        finished_(shared_from_this());
    }

    Strand strand_;
    tcp::socket socket_;
    Store& store_;
    const std::filesystem::path snapshot_path_;
    Finished finished_;
    std::string input_;
    std::string output_;
    bool closed_ = false;
};

} // namespace

struct Server::State : std::enable_shared_from_this<Server::State> {
    State(asio::io_context& io, const tcp::endpoint& endpoint, Store& store,
          std::filesystem::path snapshot_path, std::size_t max_connections)
        : io(io), strand(asio::make_strand(io)), acceptor(strand), expiry_timer(strand),
          store(store), snapshot_path(std::move(snapshot_path)), max_connections(max_connections)
    {
        if (max_connections == 0) {
            throw std::invalid_argument("max_connections must be positive");
        }
        acceptor.open(endpoint.protocol());
#ifndef _WIN32
        acceptor.set_option(tcp::acceptor::reuse_address(true));
#endif
        acceptor.bind(endpoint);
        acceptor.listen();
        bound_port = acceptor.local_endpoint().port();
    }

    void start()
    {
        if (started || stopped) {
            return;
        }
        started = true;
        accept();
        schedule_expiry();
    }

    void stop()
    {
        if (stopped) {
            return;
        }
        stopped = true;
        asio::error_code ignored;
        acceptor.close(ignored);
        expiry_timer.cancel(ignored);
        for (const auto& session : sessions) {
            session->stop();
        }
        sessions.clear();
    }

    void accept()
    {
        acceptor.async_accept(io, [self = shared_from_this()](const asio::error_code& error,
                                                            tcp::socket socket) {
            if (self->stopped) {
                return;
            }
            if (!error && self->sessions.size() < self->max_connections) {
                asio::error_code ignored;
                socket.set_option(tcp::no_delay(true), ignored);
                std::weak_ptr<State> owner = self;
                auto session = std::make_shared<Session>(self->io, std::move(socket), self->store,
                    self->snapshot_path, [owner](std::shared_ptr<Session> closed) {
                        if (auto server = owner.lock()) {
                            asio::post(server->strand,
                                [server, closed = std::move(closed)] {
                                    server->sessions.erase(closed);
                                });
                        }
                    });
                self->sessions.insert(session);
                session->start();
            }
            self->accept();
        });
    }

    void schedule_expiry()
    {
        expiry_timer.expires_after(std::chrono::seconds(1));
        expiry_timer.async_wait([self = shared_from_this()](const asio::error_code& error) {
            if (!error && !self->stopped) {
                self->store.purge_expired();
                self->schedule_expiry();
            }
        });
    }

    asio::io_context& io;
    Strand strand;
    tcp::acceptor acceptor;
    asio::steady_timer expiry_timer;
    Store& store;
    const std::filesystem::path snapshot_path;
    const std::size_t max_connections;
    std::unordered_set<std::shared_ptr<Session>> sessions;
    unsigned short bound_port = 0;
    bool started = false;
    bool stopped = false;
};

Server::Server(asio::io_context& io, const tcp::endpoint& endpoint, Store& store,
               std::filesystem::path snapshot_path, std::size_t max_connections)
    : state_(std::make_shared<State>(io, endpoint, store, std::move(snapshot_path), max_connections))
{
}

Server::~Server()
{
    stop();
}

unsigned short Server::port() const
{
    return state_->bound_port;
}

void Server::start()
{
    asio::dispatch(state_->strand, [state = state_] { state->start(); });
}

void Server::stop()
{
    asio::dispatch(state_->strand, [state = state_] { state->stop(); });
}

} // namespace fluxkv
