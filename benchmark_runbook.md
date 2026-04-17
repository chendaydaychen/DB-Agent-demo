# 数据库编译、启动与实验命令清单

本文档给出从编译数据库、启动服务到运行 `compare_branch_modes.py` 实验的完整命令。

## 1. 编译数据库

建议在项目根目录下执行，默认使用 WSL 构建目录 `cmake-build-wsl`。

```powershell
wsl bash -lc "cd '/mnt/c/Users/26648/Desktop/NEU/Agent/DB-Agent-demo' && cmake -S . -B cmake-build-wsl && cmake --build cmake-build-wsl -j"
```

如果已经生成过 `cmake-build-wsl`，只需要重新编译：

```powershell
wsl bash -lc "cd '/mnt/c/Users/26648/Desktop/NEU/Agent/DB-Agent-demo' && cmake --build cmake-build-wsl -j"
```

## 2. 启动数据库服务

从构建目录启动，确保服务监听 `19090`。

前台启动：

```powershell
wsl bash -lc "cd '/mnt/c/Users/26648/Desktop/NEU/Agent/DB-Agent-demo/cmake-build-wsl' && ./rundb"
```

后台启动：

```powershell
wsl bash -lc "cd '/mnt/c/Users/26648/Desktop/NEU/Agent/DB-Agent-demo/cmake-build-wsl' && nohup ./rundb >/tmp/rundb.log 2>&1 &"
```

检查端口是否正常监听：

```powershell
wsl bash -lc "ss -ltnp | grep 19090 || true"
```

查看后台日志：

```powershell
wsl bash -lc "cat /tmp/rundb.log"
```

## 3. 运行快速 smoke test

用于先确认协议链路和脚本都正常：

```powershell
python compare_branch_modes.py --threads 2 --rounds-per-thread 20 --branch-count 3 --hot-keys 4 --mode both --key-scope shared --key-prefix smoke_
```

## 4. 运行低冲突实验

低冲突实验使用 `isolated`，即每个线程独占一组 key。

同时对比 `flat` 与 `tree`：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 200 --branch-count 3 --hot-keys 8 --mode both --key-scope isolated --key-prefix iso_
```

只跑 `flat`：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 200 --branch-count 3 --hot-keys 8 --mode flat --key-scope isolated --key-prefix iso_flat_
```

只跑 `tree`：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 200 --branch-count 3 --hot-keys 8 --mode tree --key-scope isolated --key-prefix iso_tree_
```

## 5. 运行高冲突实验

高冲突实验使用 `shared`，即所有线程共享同一组热点 key。

同时对比 `flat` 与 `tree`：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 500 --branch-count 3 --hot-keys 4 --mode both --key-scope shared --key-prefix shared_
```

只跑 `flat`：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 500 --branch-count 3 --hot-keys 4 --mode flat --key-scope shared --key-prefix shared_flat_
```

只跑 `tree`：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 500 --branch-count 3 --hot-keys 4 --mode tree --key-scope shared --key-prefix shared_tree_
```

## 6. 更强冲突版本

增加每轮候选分支数：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 300 --branch-count 5 --hot-keys 4 --mode both --key-scope shared --key-prefix shared5_
```

## 7. 当前论文/汇报可复用的一组正式命令

低冲突：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 200 --branch-count 3 --hot-keys 8 --mode both --key-scope isolated --key-prefix paper_iso_
```

高冲突：

```powershell
python compare_branch_modes.py --threads 4 --rounds-per-thread 500 --branch-count 3 --hot-keys 4 --mode both --key-scope shared --key-prefix paper_shared_
```

## 8. 使用建议

- 每次实验都使用新的 `--key-prefix`，避免旧实验 key 干扰新结果。
- `mode both` 会先跑 `flat`，校验通过后再 reset key 并跑 `tree`。
- 如果要重复实验，建议记录标准输出里的：
  - `rounds_per_sec`
  - `round_success/fail`
  - `abort_responses`
  - `retry_attempts`
  - `tree_vs_flat_speedup`
