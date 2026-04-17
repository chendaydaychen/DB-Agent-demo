//
// Created by cht on 4/3/26.
//

#include "session.h"
#include "server.h"
#include "kv_api.h"

#include <unistd.h>
#include <algorithm>
#include <sstream>
#include <vector>

namespace
{

    static std::vector<std::string> split_ws(const std::string &s) {
        std::istringstream iss(s);
        std::vector<std::string> v;
        std::string t;
        while (iss >> t) v.push_back(t);
        return v;
    }

    static std::string upper(std::string s) {
        std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c){ return (char)std::toupper(c); });
        return s;
    }

}

namespace server
{
    void handle_client(int client_fd) {
        TxnHandle tx{};
        bool in_txn = false;
        RootTxnHandle root{};
        bool in_root_txn = false;

        send_all(client_fd, "WELCOME DataAgentDB\n");

        while (true) {
            bool ok = false;
            std::string line = read_line(client_fd, ok);
            if (!ok) {
                if (in_txn) {
                    abort_txn(tx);
                    in_txn = false;
                }
                if (in_root_txn) {
                    abort_root_txn(root);
                    in_root_txn = false;
                }
                break;
            }

            auto parts = split_ws(line);
            if (parts.empty()) {
                send_all(client_fd, "ERR EMPTY_CMD\n");
                continue;
            }

            std::string cmd = upper(parts[0]);

            if (cmd == "START") {
                if (in_root_txn) {
                    send_all(client_fd, "ERR ROOT_TXN_ACTIVE\n");
                    continue;
                }
                if (in_txn) {
                    send_all(client_fd, "ERR TXN_ALREADY_STARTED\n");
                    continue;
                }
                auto rc = begin_txn(tx);
                if (rc == Rc::OK) {
                    in_txn = true;
                    send_all(client_fd, "OK TXN " + std::to_string(tx.id) + "\n");
                } else {
                    send_all(client_fd, "ERR START_FAIL\n");
                }
            } else if (cmd == "ROOT_START") {
                if (in_txn || in_root_txn) {
                    send_all(client_fd, "ERR SESSION_BUSY\n");
                    continue;
                }
                auto rc = begin_root_txn(root);
                if (rc == Rc::OK) {
                    in_root_txn = true;
                    send_all(client_fd, "OK ROOT " + std::to_string(root.id) + "\n");
                } else {
                    send_all(client_fd, "ERR ROOT_START_FAIL\n");
                }
            } else if (cmd == "BFORK") {
                if (!in_root_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_ROOT_TXN\n");
                    continue;
                }
                if (parts.size() < 2 || parts.size() > 3) {
                    send_all(client_fd, "ERR USAGE BFORK <count> [parent_branch_id]\n");
                    continue;
                }
                try {
                    size_t count = static_cast<size_t>(std::stoull(parts[1]));
                    uint64_t parent_branch_id = (parts.size() == 3) ? std::stoull(parts[2]) : 0;
                    std::vector<uint64_t> branch_ids;
                    auto rc = create_child_branches(root, parent_branch_id, count, branch_ids);
                    if (rc != Rc::OK) {
                        send_all(client_fd, "ERR BFORK_FAIL\n");
                        continue;
                    }
                    std::string resp = "OK BRANCHES";
                    for (uint64_t branch_id : branch_ids) {
                        resp += " " + std::to_string(branch_id);
                    }
                    resp += "\n";
                    send_all(client_fd, resp);
                } catch (...) {
                    send_all(client_fd, "ERR BAD_BRANCH_ARGS\n");
                }
            } else if (cmd == "BGET") {
                if (!in_root_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_ROOT_TXN\n");
                    continue;
                }
                if (parts.size() != 3) {
                    send_all(client_fd, "ERR USAGE BGET <branch_id> <key>\n");
                    continue;
                }
                try {
                    uint64_t branch_id = std::stoull(parts[1]);
                    std::string val;
                    auto rc = branch_get(root, branch_id, parts[2], val);
                    if (rc == Rc::OK) send_all(client_fd, "OK VALUE " + val + "\n");
                    else if (rc == Rc::NOT_FOUND) send_all(client_fd, "ERR NOT_FOUND\n");
                    else send_all(client_fd, "ERR BGET_FAIL\n");
                } catch (...) {
                    send_all(client_fd, "ERR BAD_BRANCH_ID\n");
                }
            } else if (cmd == "BPUT") {
                if (!in_root_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_ROOT_TXN\n");
                    continue;
                }
                if (parts.size() < 4) {
                    send_all(client_fd, "ERR USAGE BPUT <branch_id> <key> <value>\n");
                    continue;
                }
                try {
                    uint64_t branch_id = std::stoull(parts[1]);
                    auto pos1 = line.find(' ');
                    auto pos2 = (pos1 == std::string::npos) ? std::string::npos : line.find(' ', pos1 + 1);
                    auto pos3 = (pos2 == std::string::npos) ? std::string::npos : line.find(' ', pos2 + 1);
                    std::string key = parts[2];
                    std::string value = (pos3 == std::string::npos) ? "" : line.substr(pos3 + 1);

                    auto rc = branch_put(root, branch_id, key, value);
                    if (rc == Rc::OK) send_all(client_fd, "OK\n");
                    else send_all(client_fd, "ERR BPUT_FAIL\n");
                } catch (...) {
                    send_all(client_fd, "ERR BAD_BRANCH_ID\n");
                }
            } else if (cmd == "BWINNER") {
                if (!in_root_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_ROOT_TXN\n");
                    continue;
                }
                if (parts.size() != 2) {
                    send_all(client_fd, "ERR USAGE BWINNER <branch_id>\n");
                    continue;
                }
                try {
                    uint64_t branch_id = std::stoull(parts[1]);
                    auto rc = select_winner_branch(root, branch_id);
                    if (rc == Rc::OK) send_all(client_fd, "OK WINNER " + std::to_string(branch_id) + "\n");
                    else send_all(client_fd, "ERR WINNER_FAIL\n");
                } catch (...) {
                    send_all(client_fd, "ERR BAD_BRANCH_ID\n");
                }
            } else if (cmd == "ROOT_COMMIT") {
                if (!in_root_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_ROOT_TXN\n");
                    continue;
                }
                auto rc = commit_root_txn(root);
                in_root_txn = false;
                if (rc == Rc::OK) send_all(client_fd, "OK ROOT_COMMIT\n");
                else if (rc == Rc::ABORT) send_all(client_fd, "ERR ABORT\n");
                else send_all(client_fd, "ERR ROOT_COMMIT_FAIL\n");
            } else if (cmd == "ROOT_ABORT") {
                if (!in_root_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_ROOT_TXN\n");
                    continue;
                }
                (void)abort_root_txn(root);
                in_root_txn = false;
                send_all(client_fd, "OK ROOT_ABORT\n");
            } else if (cmd == "GET") {
                if (!in_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_TXN\n");
                    continue;
                }
                if (parts.size() != 2) {
                    send_all(client_fd, "ERR USAGE GET <key>\n");
                    continue;
                }
                std::string val;
                auto rc = get(tx, parts[1], val);
                if (rc == Rc::OK) send_all(client_fd, "OK VALUE " + val + "\n");
                else if (rc == Rc::NOT_FOUND) send_all(client_fd, "ERR NOT_FOUND\n");
                else if (rc == Rc::ABORT) { in_txn = false; send_all(client_fd, "ERR ABORT\n"); }
                else send_all(client_fd, "ERR GET_FAIL\n");
            } else if (cmd == "PUT") {
                if (!in_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_TXN\n");
                    continue;
                }
                if (parts.size() < 3) {
                    send_all(client_fd, "ERR USAGE PUT <key> <value>\n");
                    continue;
                }
                auto pos1 = line.find(' ');
                auto pos2 = (pos1 == std::string::npos) ? std::string::npos : line.find(' ', pos1 + 1);
                std::string key = parts[1];
                std::string value = (pos2 == std::string::npos) ? "" : line.substr(pos2 + 1);

                auto rc = put(tx, key, value);
                if (rc == Rc::OK) send_all(client_fd, "OK\n");
                else if (rc == Rc::ABORT) { in_txn = false; send_all(client_fd, "ERR ABORT\n"); }
                else send_all(client_fd, "ERR PUT_FAIL\n");
            } else if (cmd == "COMMIT") {
                if (!in_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_TXN\n");
                    continue;
                }
                auto rc = commit(tx);
                in_txn = false;
                if (rc == Rc::OK) send_all(client_fd, "OK COMMIT\n");
                else if (rc == Rc::ABORT) send_all(client_fd, "ERR ABORT\n");
                else send_all(client_fd, "ERR COMMIT_FAIL\n");
            } else if (cmd == "ABORT") {
                if (!in_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_TXN\n");
                    continue;
                }
                (void)abort_txn(tx);
                in_txn = false;
                send_all(client_fd, "OK ABORT\n");
            } else if (cmd == "END" || cmd == "QUIT" || cmd == "EXIT") {
                if (in_txn) {
                    abort_txn(tx);
                    in_txn = false;
                }
                if (in_root_txn) {
                    abort_root_txn(root);
                    in_root_txn = false;
                }
                send_all(client_fd, "BYE\n");
                break;
            } else {
                send_all(client_fd, "ERR BAD_CMD\n");
            }
        }
    }
}
