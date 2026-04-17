//
// Created by cht on 4/2/26.
//

#ifndef KV_API_H
#define KV_API_H

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace server
{
    enum class Rc {
        OK = 0,
        NOT_FOUND,
        ABORT,
        ERROR
    };

    struct TxnHandle {
        void *impl {nullptr};
        uint64_t id {0};
    };

    enum class RootTxnState {
        RT_INIT = 0,
        RT_EXPLORING,
        RT_WINNER_SELECTED,
        RT_CERTIFYING,
        RT_COMMITTING,
        RT_COMMITTED,
        RT_ABORTED
    };

    enum class BranchState {
        BR_INIT = 0,
        BR_ACTIVE,
        BR_WINNER,
        BR_LOSER,
        BR_RECLAIMED,
        BR_ABORTED
    };

    struct RootTxnHandle {
        void *impl {nullptr};
        uint64_t id {0};
    };

    bool init_engine();
    Rc begin_txn(TxnHandle &h);
    Rc get(TxnHandle &h, const std::string &key, std::string &value_out);
    Rc put(TxnHandle &h, const std::string &key, const std::string &value);
    Rc commit(TxnHandle &h);
    Rc abort_txn(TxnHandle &h);

    Rc begin_root_txn(RootTxnHandle &h);
    Rc create_child_branches(
        RootTxnHandle &h,
        uint64_t parent_branch_id,
        size_t branch_count,
        std::vector<uint64_t> &branch_ids_out);
    Rc branch_get(RootTxnHandle &h, uint64_t branch_id, const std::string &key, std::string &value_out);
    Rc branch_put(RootTxnHandle &h, uint64_t branch_id, const std::string &key, const std::string &value);
    Rc select_winner_branch(RootTxnHandle &h, uint64_t branch_id);
    Rc commit_root_txn(RootTxnHandle &h);
    Rc abort_root_txn(RootTxnHandle &h);
}

#endif //KV_API_H
