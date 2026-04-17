//
// Created by cht on 4/2/26.
//

#include "kv_api.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "manager.h"
#include "occ.h"
#include "System/thread.h"
#include "System/global.h"
#include "System/mem_alloc.h"
#include "DataFormat/table.h"
#include "DataFormat/row.h"
#include "DataFormat/index_hash.h"
#include "test/wl.h"
#include "test/test.h"

namespace server {
using namespace std;

static std::atomic<uint64_t> g_txn_id{1};
static std::atomic<uint64_t> g_root_txn_id{1};
static std::atomic<uint64_t> g_branch_id{1};
storage::workload* g_wl = nullptr;
const std::string DATA_FILE = "../Storage/test/data.txt";

uint64_t hash_key(const std::string& key) {
    std::hash<std::string> hasher;
    return hasher(key);
}

struct TxnContext {
    storage::txn_man* txn;
    storage::thread_t* thd;
};

struct BranchCtx {
    uint64_t branch_id {0};
    uint64_t parent_branch_id {0};
    BranchState state {BranchState::BR_INIT};
    double score {0.0};
    std::unordered_map<std::string, std::string> private_write_set;
    std::unordered_map<std::string, size_t> local_read_ref_count;
    std::unordered_map<std::string, std::string> committed_read_values;
    std::vector<uint64_t> child_branch_ids;
};

struct RootTxnContext {
    uint64_t root_txn_id {0};
    RootTxnState state {RootTxnState::RT_INIT};
    uint64_t winner_branch_id {0};
    std::unordered_map<uint64_t, BranchCtx> branches;
    std::unordered_map<std::string, size_t> global_read_multiset;
    std::unordered_map<std::string, std::string> candidate_write_set;
    std::unordered_map<std::string, std::string> final_read_set;
};

static RootTxnContext *require_root_ctx(RootTxnHandle &h) {
    return static_cast<RootTxnContext *>(h.impl);
}

static BranchCtx *find_branch(RootTxnContext *ctx, uint64_t branch_id) {
    if (!ctx) return nullptr;
    auto it = ctx->branches.find(branch_id);
    if (it == ctx->branches.end()) return nullptr;
    return &it->second;
}

static bool branch_is_live(const BranchCtx &branch) {
    return branch.state == BranchState::BR_ACTIVE || branch.state == BranchState::BR_WINNER;
}

static void release_branch_reads(RootTxnContext &ctx, BranchCtx &branch) {
    for (const auto &entry : branch.local_read_ref_count) {
        auto it = ctx.global_read_multiset.find(entry.first);
        if (it == ctx.global_read_multiset.end()) continue;
        if (it->second <= entry.second) {
            ctx.global_read_multiset.erase(it);
        } else {
            it->second -= entry.second;
        }
    }
    branch.local_read_ref_count.clear();
    branch.committed_read_values.clear();
}

static std::vector<uint64_t> build_branch_path(const RootTxnContext &ctx, uint64_t branch_id) {
    std::vector<uint64_t> path;
    auto it = ctx.branches.find(branch_id);
    while (it != ctx.branches.end()) {
        path.push_back(it->second.branch_id);
        if (it->second.parent_branch_id == 0) break;
        it = ctx.branches.find(it->second.parent_branch_id);
    }
    std::reverse(path.begin(), path.end());
    return path;
}

static Rc read_committed_value(const std::string &key, std::string &value_out) {
    TxnHandle tx{};
    Rc rc = begin_txn(tx);
    if (rc != Rc::OK) return rc;

    rc = get(tx, key, value_out);
    (void)abort_txn(tx);
    return rc;
}

static Rc certify_and_commit_root(RootTxnContext &ctx) {
    TxnHandle tx{};
    Rc rc = begin_txn(tx);
    if (rc != Rc::OK) return rc;

    for (const auto &entry : ctx.final_read_set) {
        std::string current_value;
        rc = get(tx, entry.first, current_value);
        if (rc != Rc::OK) {
            (void)abort_txn(tx);
            return Rc::ABORT;
        }
        if (current_value != entry.second) {
            (void)abort_txn(tx);
            return Rc::ABORT;
        }
    }

    for (const auto &entry : ctx.candidate_write_set) {
        rc = put(tx, entry.first, entry.second);
        if (rc != Rc::OK) {
            (void)abort_txn(tx);
            return rc;
        }
    }

    return commit(tx);
}

static Rc commit_candidate_write_set(
    const std::unordered_map<std::string, std::string> &writes) {
    TxnHandle tx{};
    Rc rc = begin_txn(tx);
    if (rc != Rc::OK) return rc;

    for (const auto &entry : writes) {
        rc = put(tx, entry.first, entry.second);
        if (rc != Rc::OK) {
            (void)abort_txn(tx);
            return rc;
        }
    }
    return commit(tx);
}

static void destroy_root_context(RootTxnHandle &h) {
    auto *ctx = require_root_ctx(h);
    if (!ctx) return;
    delete ctx;
    h.impl = nullptr;
    h.id = 0;
}

bool init_engine() {
    std::cout << "[Engine] Initializing KV Engine..." << std::endl;
    g_wl = new storage::TestWorkload();
    g_wl->init();
    storage::glob_manager = (storage::Manager *) _mm_malloc(sizeof(storage::Manager), 64);
    storage::glob_manager->init();
    storage::mem_allocator.init(storage::g_part_cnt, MEM_SIZE / storage::g_part_cnt);
    storage::occ_man.init();

    storage::table_t* the_table = g_wl->tables["Data_TABLE"];
    storage::INDEX* the_index = g_wl->indexes["Data_INDEX"];

    if (!the_table || !the_index) {
        std::cerr << "[Engine] Table or Index not found in schema!" << std::endl;
        return false;
    }

    std::ifstream infile(DATA_FILE);
    if (!infile.is_open()) {
        std::cout << "[Engine] No existing data file found. Starting fresh." << std::endl;
        return true;
    }

    std::string key_str, value_str;
    int loaded_count = 0;

    storage::thread_t* h_thd = new storage::thread_t();
    h_thd->init(0, g_wl);

    while (infile >> key_str >> value_str) {
        uint64_t primary_key = hash_key(key_str);

        storage::txn_man* txn = nullptr;
        g_wl->get_txn_man(txn, h_thd);

        storage::RC rc = storage::RCOK;
        storage::row_t* new_row = nullptr;
        uint64_t row_id;
        int part_id = 0;

        rc = the_table->get_new_row(new_row, part_id, row_id);
        if (rc != storage::RCOK) {
            txn->finish(storage::Abort);
            continue;
        }

        char key_buf[128] = {0};
        char val_buf[1024] = {0};
        strncpy(key_buf, key_str.c_str(), 127);
        strncpy(val_buf, value_str.c_str(), 1023);

        new_row->set_primary_key(primary_key);
        new_row->set_value(0, key_buf);
        new_row->set_value(1, val_buf);

        storage::itemid_t* m_item = (storage::itemid_t*) storage::mem_allocator.alloc(sizeof(storage::itemid_t), part_id);
        m_item->type = storage::DT_row;
        m_item->location = new_row;
        m_item->next = NULL;
        m_item->valid = true;

        rc = the_index->index_insert(primary_key, m_item, part_id);

        if (rc == storage::RCOK) {
            rc = txn->finish(rc);
            if (rc == storage::RCOK || rc == storage::Commit) {
                loaded_count++;
            }
        } else {
            txn->finish(storage::Abort);
        }
    }

    infile.close();
    std::cout << "[Engine] Successfully loaded " << loaded_count << " records." << std::endl;
    return true;
}

Rc begin_txn(TxnHandle &h) {
    TxnContext* ctx = new TxnContext();
    ctx->thd = new storage::thread_t();
    ctx->thd->init(0, g_wl);

    g_wl->get_txn_man(ctx->txn, ctx->thd);
    ctx->txn->start_ts = storage::glob_manager->get_ts(ctx->txn->get_thd_id());

    h.id = g_txn_id.fetch_add(1);
    h.impl = ctx;
    return Rc::OK;
}

Rc get(TxnHandle &h, const std::string &key, std::string &value_out) {
    if (!h.impl) return Rc::ERROR;
    TxnContext* ctx = static_cast<TxnContext*>(h.impl);
    storage::RC rc = ctx->txn->Read(key, value_out);
    if (rc == storage::RCOK)
        return Rc::OK;
    if (rc == storage::Abort)
        return Rc::ABORT;
    return Rc::ERROR;
}

Rc put(TxnHandle &h, const std::string &key, const std::string &value) {
    if (!h.impl) return Rc::ERROR;
    TxnContext* ctx = static_cast<TxnContext*>(h.impl);
    storage::RC rc = ctx->txn->Write(key, value);
    if (rc == storage::RCOK)
        return Rc::OK;
    if (rc == storage::Abort)
        return Rc::ABORT;
    return Rc::ERROR;
}

Rc commit(TxnHandle &h) {
    if (!h.impl) return Rc::ERROR;
    TxnContext* ctx = static_cast<TxnContext*>(h.impl);

    storage::RC rc = ctx->txn->finish(storage::RCOK);

    delete ctx->thd;
    delete ctx;
    h.impl = nullptr;

    if (rc == storage::RCOK || rc == storage::Commit) {
        return Rc::OK;
    }
    return Rc::ABORT;
}

Rc abort_txn(TxnHandle &h) {
    if (!h.impl) return Rc::ERROR;
    TxnContext* ctx = static_cast<TxnContext*>(h.impl);

    ctx->txn->finish(storage::Abort);

    delete ctx->thd;
    delete ctx;
    h.impl = nullptr;

    return Rc::OK;
}

Rc begin_root_txn(RootTxnHandle &h) {
    if (h.impl) return Rc::ERROR;

    auto *ctx = new RootTxnContext();
    ctx->root_txn_id = g_root_txn_id.fetch_add(1);
    ctx->state = RootTxnState::RT_EXPLORING;

    h.id = ctx->root_txn_id;
    h.impl = ctx;
    return Rc::OK;
}

Rc create_child_branches(
    RootTxnHandle &h,
    uint64_t parent_branch_id,
    size_t branch_count,
    std::vector<uint64_t> &branch_ids_out) {
    RootTxnContext *ctx = require_root_ctx(h);
    if (!ctx || branch_count == 0) return Rc::ERROR;
    if (ctx->state != RootTxnState::RT_EXPLORING) return Rc::ERROR;

    BranchCtx *parent = nullptr;
    if (parent_branch_id != 0) {
        parent = find_branch(ctx, parent_branch_id);
        if (!parent || !branch_is_live(*parent)) return Rc::ERROR;
    }

    branch_ids_out.clear();
    branch_ids_out.reserve(branch_count);
    for (size_t i = 0; i < branch_count; ++i) {
        BranchCtx branch{};
        branch.branch_id = g_branch_id.fetch_add(1);
        branch.parent_branch_id = parent_branch_id;
        branch.state = BranchState::BR_ACTIVE;
        uint64_t new_branch_id = branch.branch_id;
        ctx->branches.emplace(new_branch_id, std::move(branch));
        branch_ids_out.push_back(new_branch_id);
        if (parent) {
            parent->child_branch_ids.push_back(new_branch_id);
        }
    }

    return Rc::OK;
}

Rc branch_get(RootTxnHandle &h, uint64_t branch_id, const std::string &key, std::string &value_out) {
    RootTxnContext *ctx = require_root_ctx(h);
    BranchCtx *branch = find_branch(ctx, branch_id);
    if (!ctx || !branch || !branch_is_live(*branch)) return Rc::ERROR;

    for (BranchCtx *cursor = branch; cursor != nullptr;) {
        auto write_it = cursor->private_write_set.find(key);
        if (write_it != cursor->private_write_set.end()) {
            value_out = write_it->second;
            return Rc::OK;
        }
        if (cursor->parent_branch_id == 0) break;
        cursor = find_branch(ctx, cursor->parent_branch_id);
    }

    Rc rc = read_committed_value(key, value_out);
    if (rc == Rc::OK) {
        branch->local_read_ref_count[key]++;
        branch->committed_read_values[key] = value_out;
        ctx->global_read_multiset[key]++;
    }
    return rc;
}

Rc branch_put(RootTxnHandle &h, uint64_t branch_id, const std::string &key, const std::string &value) {
    RootTxnContext *ctx = require_root_ctx(h);
    BranchCtx *branch = find_branch(ctx, branch_id);
    if (!ctx || !branch || !branch_is_live(*branch)) return Rc::ERROR;

    branch->private_write_set[key] = value;
    return Rc::OK;
}

Rc select_winner_branch(RootTxnHandle &h, uint64_t branch_id) {
    RootTxnContext *ctx = require_root_ctx(h);
    BranchCtx *winner = find_branch(ctx, branch_id);
    if (!ctx || !winner || !branch_is_live(*winner)) return Rc::ERROR;
    if (ctx->state != RootTxnState::RT_EXPLORING) return Rc::ERROR;

    std::vector<uint64_t> winner_path = build_branch_path(*ctx, branch_id);
    std::unordered_set<uint64_t> winner_set(winner_path.begin(), winner_path.end());

    for (auto &entry : ctx->branches) {
        BranchCtx &branch = entry.second;
        if (winner_set.count(branch.branch_id)) {
            if (branch.branch_id == branch_id) {
                branch.state = BranchState::BR_WINNER;
            }
            continue;
        }

        if (branch.state == BranchState::BR_ACTIVE) {
            branch.state = BranchState::BR_LOSER;
            release_branch_reads(*ctx, branch);
            branch.private_write_set.clear();
            branch.state = BranchState::BR_RECLAIMED;
        }
    }

    ctx->winner_branch_id = branch_id;
    ctx->state = RootTxnState::RT_WINNER_SELECTED;
    return Rc::OK;
}

Rc commit_root_txn(RootTxnHandle &h) {
    RootTxnContext *ctx = require_root_ctx(h);
    if (!ctx || ctx->state != RootTxnState::RT_WINNER_SELECTED || ctx->winner_branch_id == 0) {
        return Rc::ERROR;
    }

    std::vector<uint64_t> path = build_branch_path(*ctx, ctx->winner_branch_id);
    ctx->candidate_write_set.clear();
    ctx->final_read_set.clear();
    for (uint64_t branch_id : path) {
        BranchCtx *branch = find_branch(ctx, branch_id);
        if (!branch) continue;
        for (const auto &entry : branch->committed_read_values) {
            ctx->final_read_set[entry.first] = entry.second;
        }
        for (const auto &entry : branch->private_write_set) {
            ctx->candidate_write_set[entry.first] = entry.second;
        }
    }

    ctx->state = RootTxnState::RT_CERTIFYING;
    Rc rc = certify_and_commit_root(*ctx);
    if (rc != Rc::OK) {
        ctx->state = RootTxnState::RT_ABORTED;
        destroy_root_context(h);
        return rc == Rc::ABORT ? Rc::ABORT : Rc::ERROR;
    }

    ctx->state = RootTxnState::RT_COMMITTED;
    destroy_root_context(h);
    return Rc::OK;
}

Rc abort_root_txn(RootTxnHandle &h) {
    RootTxnContext *ctx = require_root_ctx(h);
    if (!ctx) return Rc::ERROR;

    for (auto &entry : ctx->branches) {
        BranchCtx &branch = entry.second;
        release_branch_reads(*ctx, branch);
        branch.private_write_set.clear();
        branch.state = BranchState::BR_ABORTED;
    }
    ctx->state = RootTxnState::RT_ABORTED;
    destroy_root_context(h);
    return Rc::OK;
}

} // namespace server
