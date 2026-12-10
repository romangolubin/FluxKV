#include "wire_client.hpp"

#include <iostream>

int main(int argc, char** argv)
{
    try {
        int next = 1;
        unsigned short port = 7379;
        if (next < argc && std::string_view(argv[next]) == "--port") {
            if (++next == argc) {
                throw std::invalid_argument("Missing port");
            }
            port = static_cast<unsigned short>(fluxkv::number(argv[next++], 1, 65535, "Invalid port"));
        }
        if (next < argc && std::string_view(argv[next]) == "--help") {
            std::cout << "Usage: fluxkv_cli [--port PORT] [COMMAND [ARG ...]]\n"
                         "Omit the command to read one command per line from stdin.\n";
            return 0;
        }
        fluxkv::WireClient client(port);
        std::string command;
        if (next < argc) {
            command = argv[next++];
            while (next < argc) {
                command += ' ';
                command += argv[next++];
            }
            const auto response = client.exchange(command);
            std::cout << response << '\n';
            return response.compare(0, 4, "ERR ") == 0 ? 1 : 0;
        }
        while (std::getline(std::cin, command)) {
            if (!command.empty() && command.back() == '\r') {
                command.pop_back();
            }
            std::cout << client.exchange(command) << std::endl;
        }
    } catch (const std::exception& error) {
        std::cerr << "fluxkv_cli: " << error.what() << '\n';
        return 1;
    }
}
