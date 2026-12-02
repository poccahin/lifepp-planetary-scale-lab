# Life++ 实测、取舍与验收

S0–S5 使用既有模拟器、证据格式和固定 PoCC、AHIN、CAI、ChainRank 输入。S5 报告保留历史构建执行平台记录。当前提交的 GitHub Ubuntu x64 与 macOS ARM64 对比绑定同一提交、运行与尝试，两种 OS/架构属于一个 GitHub 执行平台。当前提交的独立构建结论需要另一执行平台对相同提交、相同制品的新增证据。

## 计算与数据边界

Device 的合成主体由 namespace、ID 定位到固定 4096 个虚拟分片。计算区域的版本化哈希环将分片路由到 Cell。Cell 的权重变化通过新路由版本增加或移除环上的虚拟点，域名或生产路由与此无关。稀疏索引只保存登记记录，支持按命名空间查找，拒绝冲突登记与超过预算的新增。版本只向前前进。跨区迁移还需要独立的复制、提交确认和写主隔离。

Field、Region 和 Planet 分层汇总 Cell 承诺，并绑定观测 epoch、路由版本和覆盖数量。部分覆盖仍可作为有明确范围的诊断结果。H3 R0–R15 与十级 CAI 在索引中是独立元数据。每层有各自的版本、ID 与查询用途，聚合根不表达地理或组织层级的权威。

`scripts/verify-test-contracts.mjs` 可在本地读取固定上游字节。AHIN 读取 Planetary Console 的公开 Planetary Source 1.0.0，校验精确提交内容摘要、四个独立协议 Head 和静态边界。Symbiosis 使用固定 Kernel v1 的 DataProjection 模式，验证字段、最小披露约束和投影哈希。只接收结构化模拟投影。固定上游位置见 `src/federation/test-contracts.mjs`，使用只读 Git 操作下载精确版本。两者都没有生产 API 会话或授权状态。

## 工程取舍

| 参考 | 在本仓库验证的对应行为 | 候选与下一次验收 |
| --- | --- | --- |
| Borg | 进程数、队列和执行预算都有上下限，超预算用例验证拒绝行为 | 在专用 Kubernetes 集群验证资源调度、配额、内存压力及驱逐 |
| Omega | 路由发布采用严格递增版本，稳定哈希环和可检查的迁移映射 | 有持久控制面时使用 CAS 发布和租约 fencing，测量跨区域迁移后的写入归属 |
| Kubernetes | 独立区域清单与压测命名空间离线验证 | 验证 CNI、真实探针和扩容时间，再判断是否需要额外调度层 |
| Temporal | WAL 日志与失效租约可恢复短任务，独立过程重算检查历史 | 有跨服务长事务和可观测重放需求后再做 Temporal 对照 |
| Ray | 多进程 CPU 任务的完成量与资源消耗由实际运行采集 | 需要多 GPU 或对象分发时用真实模型负载对照 Ray |
| Durable Objects | 单个区域的入口配额和版本路由已有本地确定性验证 | 专用 Cloudflare 测试环境测并发租户协调和跨节点延迟，再决定是否引入 |
| PostgreSQL | SQLite WAL 实现同一事务内记录任务、事件和 Outbox，验证锁冲突、恢复和重复收据 | 在区域 PostgreSQL 实现相同约束，对照事务竞争、复制、故障转移和备份恢复 |

SQLite 实验层校验可持久任务、幂等 Outbox、租约 fencing、队列与载荷预算。恢复从外部信任锚固定的 checkpoint 验证日志后缀，并与观察到的完整日志、独立副本复算比较。需在实验库卷之外保留 checkpoint 锚和撤销状态。可用 Ed25519 验证独立配置的公钥、用途和代际签署的 checkpoint 信封。已验证公开测试向量和伪造拒绝，真实外部签署、写主切换和跨站信任锚仍需验收。撤销服务不可用或旧授权代际输入均拒绝高风险路径。

## 可复算的运行证据

从干净且锁定提交的检出执行，将原始产物写到仓库之外。各层先通过校验再扩容。任务为固定 CPU 工作，身份为合成索引记录，会话是任务调度上下文。全量用户、GPU、物理网络和生产状态需要分别测量。

```bash
set -euo pipefail
run_dir=$(mktemp -d)
node scripts/build-runtime-bundle.mjs "$run_dir/bundle"
run_options=()
for tier in 100 1000 10000 100000; do
  node scripts/benchmark.mjs --identities "$tier" --tasks "$tier" \
    --workers 4 --sessions 16 --queue-capacity 256 --task-iterations 20 \
    --output "$run_dir/tier-$tier.json"
  run_options+=(--run "$run_dir/tier-$tier.json")
done
node scripts/run-runtime-faults.mjs --output "$run_dir/faults.json"
node scripts/benchmark-routing.mjs 100000 "$run_dir/routing.json"
node scripts/network-probe.mjs loopback "$run_dir/network.json"
node scripts/verify-runtime-evidence.mjs --bundle "$run_dir/bundle" \
  "${run_options[@]}" --faults "$run_dir/faults.json" --output "$run_dir/acceptance.json"
node scripts/model-runtime-capacity.mjs 1000000 "$run_dir/tier-10000.json" "$run_dir/tier-100000.json"
```

结果绑定 Git 提交、树和文件摘要、Node 工具链及可执行文件摘要、工作负载、采样时间和域分离根。SBOM 列出 JavaScript 项目及实际 Node 版本和内嵌组件清单。进程传输以 IPC 字节计量，地域带宽、磁盘字节、GPU 和计费额当前缺少观测。利用 `--hot-fraction 0.8 --offered-rate 200 --traffic tidal` 生成局部热点与潮汐波形，对照吞吐、完成率、排队和尾延迟。模型输出使用 [A] 假设，保留可追溯的实测输入、观测范围和费用/跨区时延敏感性。

R0 校验版本、供应链清单和原始证据完整性。R1 校验首层合成主体与任务。R2 校验至少到十万主体的逐级试验。R3 校验有界本机故障实验。R4、R5、R6 分别保留给获授权的多节点多区域实测、当前源码的独立执行平台核验和生产验收。故障输出明确记录本机 TCP 断连、进程崩溃、SQLite 配额与真实区域失联、物理磁盘耗尽之间的范围差异。原始测试计划、实际结果与未完成项同时保留。

代码和产物全程保持协议最终性、资金、资产执行与事务提交关闭。

### 专用节点网络探针

`network-probe.mjs loopback` 启动两个本机子进程，通过新的 TCP 连接逐次验证有界回显。P50/P95 和应用有效速率包含连接建立，只覆盖记录的端点与时间窗。专用测试节点可用 `serve CONFIG` 与 `run CONFIG OUTPUT`。外部节点必须是已经批准的私网 IPv4 地址，配置 `approvedTestNodes: true`、精确 `allowedAddresses` 以及平台提供的测试 CA、证书和密钥文件路径 `tlsFiles`。服务器配置 `host`、`port` 和对端地址。运行端配置 `targets`，每项包含 `address`、`port`、对应证书 `serverName` 和可选 `expectedBuildRoot`。节点独立性、认证归属和资源在线状态另用测试账户的控制面证据核验。
