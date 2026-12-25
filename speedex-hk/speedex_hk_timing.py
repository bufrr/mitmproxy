"""
speedex HK timing addon（docs/hk-proxy-timing.md）——mitmproxy addon + 控制面。

职责：替 EU dashboard 在 HK 侧打时间戳并关联「下单请求（出站锚）↔ 平台成功信号
（入站锚）」，并从 HK 直接轮询链 RPC 拿 receipt（HK-L3'）。单钟域（HK 本机
time.monotonic）——EU 侧时间戳（mark 里的 tClickEuMs）只作跨域诊断参照，不进
HK 口径算术。

控制面（127.0.0.1:8072，仅 loopback——EU 经 SSH 隧道访问；
SPEEDEX_HK_CTRL_PORT 可覆盖监听端口，缺省/非法一律 8072——隔离实验 unit
speedex-mitm-exp.service 设 18072 与生产同机并存）：
  POST /mark        {"runId":"…","note":…,"manifest":?}  打开采集窗口；manifest
                    （可选）={"rounds": n} 或 {"version","runId","rounds",
                    "legs":[{platform,chain,rounds}…]}——授权轮次登记；legs 明细带
                    per-leg rounds（缺失/非法按 1 计）时 requested=Σ legs[i].rounds，
                    timeline 输出 requested/attempted/observed/unbound + 缺失腿占位
                    （incomplete=no-order-observed）；无 manifest 行为同今。
                    拒绝多窗并存——新窗显式关闭旧窗（旧腿冻结保留既有状态）；
                    建腿原子化——rid 选取+开窗复验+事件/腿写入同一 STORE.lock
                    临界区，关窗后到达的下单请求一律拒绝（计诊断 diag.orderReqNoWindow）。
                    明细 manifest 下 order 腿建腿即绑定授权槽；无槽可绑
                    （链未知/超额）→ unbound 诊断腿（计 diag.orderReqUnbound，不计
                    attempted/占位）；关窗逐腿补缺失状态（no-success-observed/
                    no-receipt-observed/no-execution-proof）。建腿/响应/晋升先按
                    订单身份去重（orderId/clientOrderId 正向匹配已绑槽腿）——同单
                    重复请求归入同一授权槽（dup 诊断，计 diag.orderReqDuplicate，
                    不新增 attempted、不占新槽；身份缺失/冲突不猜，走容量/unbound
                    律）；晋升时链未实证 → pendingBind 等 receipt 实证链回填
                    leg.chain 并补绑（DONE·receipt 两种事件顺序同计数同腿身份；
                    关窗仍未实证 → freeze 时 unbound 落定）；observed ⊆
                    attempted——只计绑槽 order 腿，sign/preview 腿的 receipt 不单独
                    计入。槽绑定只证明槽容量占用，不证明授权轮号——manifest 只带
                    platform×chain×rounds 数量、请求不带轮号（按到达序编号会在
                    首轮未观测时整体前移）。腿 round 恒 null（未知）；到达序另记
                    observationIndex（platform×chain 内从 1 起的纯观察事实）；
                    授权轮由 EU 侧唯一关联（精确 tx / 订单身份）回填
                    authorizedRound，不唯一/缺失保持 null。
  POST /mark/close  {"runId":"…"}                 关闭窗口（此后流量不再归集；腿冻结，
                    迟到帧/迟到 receipt 回写一律丢弃）
  GET  /timeline/<runId>                          拉取该批关联结果（legs[]，hkL1aMs/hkL3Ms 单位=毫秒；
                    counts={requested,attempted,observed,unbound}——attempted 只计
                    绑定了授权槽的 anchorRole=order 腿（另排除 dup 同单重复腿与
                    pendingBind 待实证链腿）；observed ⊆ attempted（绑槽 order 腿中有
                    成功推送或 receipt 观察）；已回收 run 返回 gone:true；
                    热重载丢弃的 run 返回 gone+droppedInReload（跨实例交接）；
                    输出自带方法/采集环境身份 method=hook-observed@v2 + vantage/
                    instanceId/addonVersion/mitmproxyVersion/pythonVersion）
  GET  /health                                    {ok, marks, legs, addonVersion, instanceId,
                    pythonVersion, mitmproxyVersion, captureIdentity…}；热重载分裂/bind 失败 → 503 如实报错
                    （v10.44 captureIdentity 带全量 allow_hosts 的 sha256/条数/字符数，见 _capture_identity）

时间戳语义：tOrderOut*/tFirstResp*/tSuccessPush* 均为 hook 入口冻结的
request-observed 时刻（HK 本机 monotonic ms）——不宣称物理离站；解析/判定耗时
不计入。

信号规则按仓库侦察定稿（docs/okx.md / gmgn.md / padre.md / binance.md /
fomo.md + tests/classify-ws.test.mjs 等夹具——改规则同步改本注释与文档表）：
  OKX     下单 POST web3.okx.com /priapi/v6/dx/trade/multi/(batch)?Broadcast；
          成功帧 wsdexpri dex-(across|swap)-order-info 且 data.dexData.status==="1"
          （status "0"/abnormalStatus "-1" = 创建帧，不算）；hash=dexData.transactionHash。
          data 为 list 时逐 entry 判定（同一 entry 的身份/状态/链才可组合——
          不 data[0]-only、不跨 entry 拼接）。dexData 无 schema-known 买卖方向字段 →
          successEvidence.side 恒 null。
  GMGN    下单 POST gmgn.ai /(tapi|td/api|mrtapi)/…/swap_batch_order 或
          /txproxy/v2/send_transaction；成功帧 ws.gmgn.ai 频道 tg_order_info /
          tg_processed_order_info，条目 st==="successful" 且 si∈{"buy","sell"}，按 h/oi
          关联；successEvidence.side = 同 entry 的 si（其它 si 不算成功）。买卖同一锚纪律：
          卖单成功只落在锚（oi/h）正向匹配的腿上。
          data 列表逐 entry 判定（同一 entry 的 h/oi/st/si/ch 才可组合）。
  Padre   下单走 WS msgpack（方法串未钉死）——出站时刻用次优 HTTP：
          POST api.turnkey.com/public/v1/submit/sign_raw_payload；签名调用未证明与
          order 一一对应 → 腿先标 anchorRole:'sign'（不计 attempted、
          不消费 manifest 槽位）；成功帧 = padre 后端（backend3/backend/backend2/
          txn-service.padre.gg）_multiplex msgpack，payload
          节点 txnStatus==="DONE"（严格），hash=同节点 txnHash（键集合见
          runner-core.mjs）——DONE 正向匹配 = 执行证据，命中即原子晋升 'order'。
          **Turnkey ActivityResponse 不含订单/交易身份 → sign 腿无独立锚
          → DONE 永无正向匹配 → Padre HK-L1a′ 暂不可观测（无独立锚）；sign 腿关窗如实
          no-execution-proof，授权槽占位 no-order-observed。DONE/新鲜度门保留给未来
          由 Padre 自有下单通道（client→_multiplex 请求帧，须真实脱敏帧验证）提供的锚。**
  Binance 下单 POST 路径含 /bapi/defi/v2/private/wallet-direct/web-dex/place-order
          （按 path 匹配、不限 host）；响应无 hash（Sol 例外 data.signature）；
          成功帧：bizKey∈WEB3_DEX_*_ORDER_CHANGE|DEX_ALL_ORDER|marketOrderInfo 且
          content.status==="FINISHED"，按 orderId/clientOrderId 强关联；PENDING 帧的
          orderTxId 是 hash 首见（PENDING≠成功，只取 hash 不当成功）。
          nbstream 为二进制信封 → utf8 后取第一个平衡 JSON。
  FOMO    POST prod-api.fomo.family/swaps/v3 只是 preview（solana=v1Swap /
          relay=v2Swap.relaySwapId / mobula=mobulaSwap.intentId），永不作 order anchor；
          执行锚 = 当前产品 Solana submission transport 的首个 POST。Relay candidate
          只在最新 v3 relay preview 与 post-execution subscribe filters.id 相等时冻结；
          success 还须新鲜、destinationChainId=4663 且带 RH fill hash。Mobula intentId
          绝不作 Relay requestId。F-SOL 成功 = 页面 GET swaps 响应中同 user/mint
          基线之外恰一条新同链记录，record.signature 给 exact tx + Sol receipt；
          缺执行前基线、错 mint、陈旧 createdAt、多记录/多执行候选均不采纳。
          Mobula（v10.27）成功 = 页面 GET /swaps/v3/status?provider=mobula&intentId=&wait=true
          的首个 200 + success===true + responseObject.status=="SUCCESS" 响应（响应 hook 入口）；
          intentId 须等于执行腿 transport 前最新 Mobula preview 的 mobulaSwap.intentId，
          且为 transport 后首个同 id GET 绑定；FAILED 只记失败；无 fill hash → 无 HK receipt。
  Axiom   (v10.33) order anchor = first proven send of a tx (Origin https://axiom.trade): POST
          api.axiom.trade /wo/batched-send-tx-v4 or <region>.lunar-lander.hellomoon.io /sendBatch-cors;
          signature derived in memory from the single-signer Solana v1 tx (trailing 64 bytes). Success =
          cluster*.axiom.trade WS room sol-v2|user-tx:<id>, content[0] == the leg's signature
          (v10.34: opaque api body prefix; JSON-array/NDJSON user-tx batches; reason-coded rejects;
          v10.35: every batch entry tried by exact signature, same sig with both sides not adopted).
          (v10.36) EVM BSC/Robinhood: order-out legs only (orderRequestSource axiom-evm-send) from
          api.axiom.trade /wo/batched-(bnb|rh)-send-tx and the RH sequencer eth_sendRawTransaction; tx
          identity (chainId, keccak256(raw)) decoded in memory; no EVM success channel → no HK-L1a′.
          (v10.37) every leg of a multi-tx POST gets that flow's tFirstRespMs.
          (v10.38) EVM success = cluster*.axiom.trade room bnb-v2|user-tx:<id> / rh-v2|user-tx:<id>,
          content[0] == the order leg's exact (chainId, hash) (token/wallet shape only); order legs
          poll the exact-hash receipt from the send (HK-L3′).
          (v10.41) BSC sell whose page-signed tx X was replaced on chain by Y (same sender/nonce/to):
          the Y frame binds X's order leg after an eth_getTransactionByHash(Y) proof + recovered-sender
          match (evidence.axiomEvmReplacement; hkL3Ms null).
          (v10.43) the page's own eth_getTransactionReceipt reply from <label>.bsc.quiknode.pro /
          <label>.robinhood-mainnet.quiknode.pro (status 0x1, exact hash) = channelArrivals "rpc-receipt"
          on the order leg (chain-domain arrival: never success / HK-L1a′).

成功判定统一锚纪律：成功状态/hash/id 必须与「请求/响应建立的
独立锚」（leg._anchor：响应抽取 id、binance 请求体 clientOrderId、fomo 页面出站
subscribe 绑定）正向匹配；帧自带 id 先写入腿再自证关联不算 HK-L1a'。
响应锚只从 schema-known 字段结构化抽取
（binance data.orderId 与 data.clientOrderId **分键**、data.signature 等同节点 hash；
okx/gmgn 键白名单有界遍历；fomo 只认 post-execution subscribe filters.id；padre 恒无锚）——
整-body 正则不写锚，与结构化抽取的分歧只作诊断 legacyRegexDiverged；入站 WS 帧
按锚身份路由（Store.route_ws_frame）到**所有开窗腿**中正向匹配的腿——不只平台
最新腿；dup 腿命中归到其 formal（已绑槽）腿，dup 腿的独立锚并入 formal 锚，
成功永不留在 dup 腿；无身份/零命中/冲突 → 不归属并计 diag（timeline.diag +
/health diag）。
身份冲突 = 否决条件——腿锚一经响应/subscribe
确证，冲突身份到达即降级 diagnostic（_anchorVeto + incomplete=anchor-conflict）：
路由候选排除、晋升/成功/receipt 轮询关闭、observed 不增加；
同单去重带 platform 维度（同 orderId 跨平台不合并）；请求无身份、身份由响应
揭示时 formal 资格归最早请求（成功起点按最早请求，已落地成功/receipt 证据随槽位
移交）；dup 腿收到冲突身份（或 formal 被否决）→ 同单证明被推翻，重开为独立
候选（计 diag.orderDupReopened——multi-order-suspect 如实可见，
orderReqDuplicate/unbound 计数同步改记）。
late veto 收口——否决前已落地的成功/receipt 保留在腿内部（证据不删），
timeline 序列化统一撤销合格指标：hkL1aMs/hkL3Ms → null、撤销值入
hkL1aMsVetoed/hkL3MsVetoed、腿带 anchorVeto:true（不以 bound/eligible 呈现）；
GMGN/OKX 响应与 WS 帧逐 entry 解析——同一 entry 的身份/状态/链才可组合（跨
entry 不拼接）；早到 WS 帧缓冲——先于 HTTP 响应到达的成功/身份帧保留单调源
时间/窗口/方向暂存，锚建立后按实时帧同一管线重审；关窗/重放/冲突不采纳。
Padre 同样要求独立锚：DONE 节点须带合法且一致的交易 hash/签名，并与请求/响应
锚正向匹配；时间新鲜性不能代替关联。无可用锚时缺失 HK 成功/hash 证据。
时间戳只在同一 DONE 节点子树内校验；缺源时间或陈旧帧一概不采纳。
同一 entry 纪律：成功/hash/id/时间必须落在同一
schema-known entry——padre 的 ws_ids 与 ws_success 共用同一 DONE 节点定位
（兄弟节点的 hash 不得拼接给 DONE 节点；无 DONE 节点的帧不提供任何 id/hash）；
binance 同一 content entry 的全部 schema hash 字段（orderTxId/txHash/signature/
txId）归一（0x 前缀大小写归一）不一致 → **整帧拒收**（ids/成功一概不认；与
scripts/lib/binance-ws.mjs anchorMatchVerdict/extractOrderHistoryHash 的同节点
归一 fail-closed 同律——python 侧重写，非 import）。

隐私/安全纪律（AGENTS 同律）：只记录元数据 + 尺寸 + 内容 hash；**绝不落盘**
cookie/authorization 头、签名 body、私钥材料。事件默认内存态（拉取后可清）。
"""

import base64
import datetime
import hashlib
import http.client
import importlib.metadata
import json
import math
import os
import platform
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid
import zlib
from collections import defaultdict
from collections import deque
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer

try:
    import msgpack  # mitmproxy 依赖自带
except Exception:  # pragma: no cover
    msgpack = None

try:
    from websockets.sync.client import (
        connect as ws_connect,  # pip: websockets（install.sh 装）
    )
except Exception:  # pragma: no cover
    ws_connect = None

# ── 链 RPC（HK 侧 receipt 轮询用；与 speedex configs/chains 对齐）──
CHAINS = {
    "bsc": {
        "family": "evm",
        "rpc": "https://bsc-dataseed1.binance.org",
        "rpcFallbacks": ["https://bsc-rpc.publicnode.com", "https://rpc-bsc.48.club", "https://bsc-dataseed.bnbchain.org"],
        "chainIds": {56, "56", "0x38"},
    },
    "robinhood": {
        "family": "evm",
        "rpc": "https://rpc.mainnet.chain.robinhood.com",
        "rpcFallbacks": ["https://robinhood-rpc.publicnode.com", "https://robinhood.api.pocket.network", "https://robinhood.rpc.blxrbdn.com"],
        "chainIds": {4663, "4663", "0x1237"},
    },
    "solana": {
        "family": "solana",
        "rpc": "https://api.mainnet-beta.solana.com",
        "rpcFallbacks": ["https://solana.publicnode.com", "https://solana-rpc.publicnode.com"],
        "chainIds": set(),
    },
    "arc": {
        "family": "evm",
        "rpc": "https://rpc.mainnet.arc.io",
        "rpcFallbacks": ["https://rpc.arc-scan.org", "https://rpc.blockdaemon.mainnet.arc.io"],
        "chainIds": {5042, "5042", "0x13b2"},
    },
}
CHAIN_ID_TO_NAME = {}
for _name, _c in CHAINS.items():
    for _cid in _c["chainIds"]:
        CHAIN_ID_TO_NAME[_cid] = _name
CHAIN_NAME_STR = {
    "arc": "arc",
    "bsc": "bsc",
    "solana": "solana",
    "sol": "solana",
    "robinhood": "robinhood",
    "rh": "robinhood",
    "bscchain": "bsc",
}

RECEIPT_POLL_INTERVAL_S = 0.8
RECEIPT_POLL_TIMEOUT_S = 90.0
# 2026-10-06：公共 RPC 偶发拿不到（2026-10 Solana ~5% 腿 no-receipt-observed，speedex 439oj r4/r5
# 47s 无回执；异常曾被静默吞掉）。出错即换下一个端点（rpc + rpcFallbacks 轮转，与 speedex
# configs/chains 对齐）并指数退避（≤ RECEIPT_POLL_BACKOFF_MAX_S）；同一端点连续
# RECEIPT_ROTATE_AFTER_MISSES 次「未见」也换端点（节点滞后）。超时原因文案不变，错误计数进 stderr。
RECEIPT_POLL_BACKOFF_MAX_S = 3.2
RECEIPT_ROTATE_AFTER_MISSES = 6


def _receipt_rpcs(spec):
    return [spec["rpc"]] + [u for u in spec.get("rpcFallbacks", []) if u != spec["rpc"]]
MARK_TTL_S = 1800.0  # 窗口兜底寿命（EU 崩了没 close 时防环境流量误入 + 内存有界）

# build manifest（/health 透出；install.sh 锁 mitmproxy 版本；观测语义变化即升版本）。
# 当前协议要点：授权槽绑定（order 腿建腿绑 platform×chain×round 槽；无槽/链未知 →
# unbound 诊断不计 attempted）、padre sign 角色、订单身份去重（dup 归同槽）、
# pendingBind 待 receipt 实证链、observed ⊆ attempted、腿 round 恒 null（授权轮由
# EU 侧唯一关联回填 authorizedRound）+ observationIndex 到达序、schema-known 结构化
# 响应锚（整-body 正则仅诊断 legacyRegexDiverged）、WS 帧按锚身份路由（dup 归
# formal）、身份冲突否决（anchorVeto + timeline 序列化撤销合格指标）、GMGN/OKX 逐
# entry 解析、早到 WS 帧缓冲、SPEEDEX_HK_CTRL_PORT 覆盖监听端口、captureIdentity
# 当批采集/解密身份持久化（_collection_identity 与 /health 同源：allowHosts 实际
# 生效的宿主模式集——mitmproxy ctx.options 真实生效值优先、SPEEDEX_HK_ALLOW_HOSTS
# env unit 声明兜底、unavailable 不猜——+ allowHostsSource + ctrlPort；切换解密
# 模式后历史批不得拿当前配置解释）、Solana 链头 parent 连续性（slotSubscribe 父
# 槽位同高异父=分叉即清空重锚，与 EVM hash/parentHash 冲突清空同律；v10.14 起更高 slot
# 的父槽跳号视为跳过不清；样本保留 parent 字段）。修订经过见 git 历史；行为由
# deploy/hk-proxy/test_speedex_hk_timing.py 与 tests/hk-timing*.test.mjs 钉住。
# v10.5（2026-10-07）：链头轮询按链节拍（RH/Arc 200ms、BSC/Sol 500ms，快照 intervalMs 按链
# 如实）、429/错误退避、WS newHeads 主端点失败后试已知 WSS fallback、/health.diag.headWs 可见。
# v10.13（2026-10-19）：OKX approve+swap 走 /priapi/v6/dx/trade/multi/batchBroadcast 时，请求体
# transactions[].signedTx 推导 tx 身份——keccak256(signed) 须等于行内 transactionHash，按签名交易
# 自身的 calldata 选择器区分 approve(0x095ea7b3)/swap，恰一笔非 approve 才入锚（txHash+orderId），
# 否则不入锚（fail-closed）。此前该形状无身份 → 腿 tx=None，EU 精确身份回配不到授权轮（Arc 授权轮推送缺失）。
# （v10.12 号留给 2026-10-08 未合并的 WS 连接诊断 WIP。）
# v10.14（2026-10-22，speedex AG-3）：① Solana 链头连续性与 EU 侧 AG-2 同口径——更高 slot 的父槽
# 跳号（漏通知 / Alpenglow 候选 slot 被跳过）视为跳过不清缓冲，同高异父与高度回退仍清；Alpenglow 后
# 旧规则使约 4% 样本 stream-interrupted。② OKX Solana BlockRazor sendTransaction 体为 v1 交易
# （首字节 129，签名在消息之后）时按 v1 布局取首签名（此前误当 compact-u16 签名数，身份必错 → 腿缺证据）。
# v10.15（2026-10-22，speedex AG-3 选项 B）：Solana 链头对每个已登记 WSS 源（主 + publicnode 后备）各开一条
# slotSubscribe，取最高 slot；落后源的较低 slot 与他源重复 slot 丢弃计数（diag.headPoll.wsBehind/wsLead），不再按
# 回退清缓冲；样本记 wsOrigin。根因：公共 api.mainnet-beta 流间歇落后 20–39 slot 且不断线（HK 8 分钟实测 p90 20、
# publicnode ≤2、CPU 闲）。EVM 不变（单源 + 失败轮换）。
# v10.16（2026-10-23，speedex 批 n33yw）：Robinhood 链头 ws 源 publicnode 优先——主端点
# rpc.mainnet.chain.robinhood.com 拒绝 WSS 升级（非 101 / HTTP 400），旧顺序每次启动/断线重连都先撞主端点
# 再换源，首轮点击前只有 rpc-poll 头（RH 未核验 → round-reference-unverified、t+N 缺失）。主端点留作最后一档。
# v10.17（2026-10-28，speedex 批 c0u66）：EVM 链头按块时间判陈旧——HK BSC publicnode newHeads 流间歇落后 ~70 块
# （~30s）而样本到达仍新（sampleAgeMs 9–1300ms），旧逻辑 ① ws 回退按分叉清缓冲、采用旧头（盖掉正确的轮询头），
# ② 流一直「新」→ 轮询被跳过，EU 观测 t+71…89。改为：① EVM 头（ws/轮询）块时间（BSC 含 BEP-520 毫秒）早于墙钟超过
# HEAD_MAX_BLOCK_AGE_MS → 丢弃计数（diag.headPoll.headStale），不入缓冲；同一会话连续 HEAD_WS_STALE_RECONNECT 帧陈旧 →
# 断开重连（headWs reason stale-stream）；② EVM ws 头低于已缓冲最新高度 = 该流落后，丢弃计数 wsBehind（同 v10.11 轮询、
# v10.15 Solana），不再清缓冲。陈旧帧不刷新缓冲 → 轮询不再被跳过。门限依据 HK 实测到达块龄：BSC p99 317ms、
# RH/Arc（整秒时间戳）max ~1.2s；节点 NTP 已同步（偏差 <0.1ms）。无 timestamp 的头不判（无证据不丢）。
# v10.18（2026-11-07）：FOMO 当前路径 = /swaps/v3 preview + 页内 Privy 签名 + Solana 执行 transport。
# preview 永不作执行锚；Jito/Helius/Circular/Lamport/FOMO provider 的首个执行请求才是 order anchor。
# Relay 仅认与最新 v3 Relay candidate 相等的 post-execution subscribe + 新鲜、带 RH fill hash 的 success；
# Mobula intentId 永不进入 Relay 锚。F-SOL 成功 = 同 user/mint 的执行前 swaps 基线之外、恰一条合格
# 同链新记录；缺基线、多记录或多执行候选均 fail-closed。签名 body/query/header 不持久化。
# v10.20（2026-11-07，owner 实测）：页面 swaps 轮询恒带 tokenAddress + If-None-Match，
# 原始响应为 bodiless 304，Chrome 却把缓存 body 给页面，故 EU 有基线而 HK 没有。仅在精确的
# 只读 swaps GET 删除 If-None-Match/If-Modified-Since，取得真实 200；304/空响应不建/不覆盖快照。
# 其它请求、header、host/path/method、订单/执行流量和其它平台均不修改；响应状态只计数不记值。
# v10.21（2026-11-07，owner 决定）：各平台 t+N 起点 = 首个把交易提交给产品的点击后请求。FOMO 的该请求是
# 页内 Privy 签名开始的 `POST privy.fomo.family/api/v1/embedded_wallets/<id>/share`：只按 host/path/method
# 分类，不读 body/header/id。执行腿建立时，上一执行观察之后、本 transport 之前恰一条 share 请求才成为
# 序列化的 order 锚（tOrderOutMs/chainHead/atWall，orderRequestSource=fomo-privy-sign）；缺失或多条则
# orderAnchorMissing 给原因，合格时长与链头置空，绝不回退 transport。transport 另出 tExecutionTransportMs。
# 内部执行腿身份、fanout 折叠与 swaps/Relay 成功关联（仍以 transport 时刻为执行时刻）不变。
# v10.22（2026-11-08，owner 批准）：OKX Solana 可经 Temporal Nozomi `/api/sendTransaction2` 发送。
# 只接受官方精确 host + text/plain 裸 base64；query 的 API key 与 headers 永不保存。Nozomi 非 OKX 专属，
# 其 send 必须经同 signature 的 OKX /multi/broadcast 正向归并才绑槽；孤立 2xx/receipt 不得晋升。
# v10.23（2026-11-12，owner 批准的诊断）：Relay WS（ws.relay.link）帧诊断计数 relayWsFrames（/health diag、
# timeline diag 与 FOMO 腿 evidence.relayWs），使「没有任何 request.status.updated 帧」可证；成功门首个失败原因
# 只计数。F-SOL swaps 关联不再把已由 Relay subscribe 冻结的 RH 执行腿当作候选（此前被误标 swaps-baseline-missing）。
# 成功判定、锚与采集范围均不变；帧内容、身份值不入计数。
# v10.24（2026-11-12，owner 批准「use fomo status as signal」）：Relay WS 不再下发 request.status.updated
# （v10.23 relayWsFrames.statusUpdated=0），F-RH 成功改认 FOMO 自有 `GET prod-api.fomo.family/swaps/v2/status
# ?relaySwapId=<0x+64hex>`（批 1794454758474-4hemv probe 证实 schema：query 只此一键；body 仅
# {success,message,responseObject:{status},statusCode}，无 id/链/hash）。关联按请求：同一 flow 的 query
# relaySwapId 必须等于腿已由 subscribe 冻结的 Relay 锚（orderId）；只认 HTTP 200 + JSON success=true +
# responseObject.status=="SUCCESS" 的首个响应，且请求与响应均不早于腿的 order 锚、开窗中；时间 = 响应 hook 入口。
# 链：冻结的 v3 候选是 Relay preview（既有规则 → robinhood），若带 v2Swap.destinationChainId 则必须 4663。
# body 无 hash：本通道不写 txHash、不起 receipt 轮询；exact tx 由 EU 侧以同一 Relay id 绑定的 run.tx 核验。
# 通道 successEvidence.channel="fomo-status-http"（HTTP 轮询响应，非 WS 推送）。Relay WS 路径不变；两者以首个
# 被采纳的观察为准（first-observation freeze），后到者只计 diag。204/OPTIONS/非 200/非 JSON/其它状态只计数。
# v10.25（2026-11-13，owner 批准 BSC 适配）：Mobula preview 的链身份只由 destinationNetworkId
# 证明：4663→robinhood、56→bsc；缺失/未知/畸形保持 None。Solana 原链不作目的地推断，Mobula 仍无 push。
# v10.26（2026-11-14，review fix）：只有 Relay WS 成功是推送信号，fomo-status-http 只是诊断，不得挡住推送。
# 腿当前成功来自 status 轮询时，后到的 Relay WS 成功帧若通过 WS 路径全部既有门（锚路由/新鲜度/Relay 成功门/
# 腿冲突/跨腿去重/开窗/未否决）且其 fill hash 已落为腿的 txHash，即以首个 WS 成功的同一写法替换
# tSuccessPushMs/wsSha/successEvidence/successAnchorKeys（receipt 轮询、事件、successAdopted 各一次）；
# 计 fomoStatusReplacedByWs，fomoStatusAdopted 保留。其余已采纳成功（Relay WS、fomo-swaps-rest、其它平台）
# 仍首个冻结；status 后到仍只计 fomoStatusAfterSuccess。无 status 采纳的腿门限不变。
# v10.27（2026-11-14，owner 决定：FOMO 与 OKX/GMGN 同口径 = HK order 请求 → 平台成功信号）：Mobula 路由
# （BSC/RH）页面成功信号 = `GET prod-api.fomo.family/swaps/v3/status?provider=mobula&intentId=<id>&wait=true`
# 的首个 HTTP 200 + success===true + responseObject.status=="SUCCESS" 响应（FAILED 也终止页面轮询）。
# query 键集合恰为 {provider=mobula,intentId,wait}、intentId 为当前 7-7-3 小写 hex 形状，否则只计数
# （fomoMobulaStatusRequestInvalid；OPTIONS 计 fomoMobulaStatusPreflight）。Mobula preview 的 mobulaSwap.intentId
# 是 Mobula 候选（只由带合法 intentId 的 Mobula preview 更新，Relay 候选不变）；执行腿建立时取该 transport
# 及之前最新的候选。请求 hook：transport 之后首个 intentId 与腿候选相等的 GET 绑定该腿（之后同 id 轮询归该腿计数）；
# 尚无合格执行腿（NoExecutionLeg）/无候选/不等/多腿同候选/id 已被他腿绑定 → 不绑定并计原因。响应 hook 入口冻结时刻：绑定腿的首个
# SUCCESS 冻结为腿成功，channel="fomo-mobula-status-http"、correlation="status-query-intentId+preview-candidate"、
# matchedKeys=["intentId"]、txHash/txDigest null；链 = 候选 preview 的 destinationNetworkId（robinhood/bsc，
# 否则 fomoMobulaStatusChainUnproven 不采纳）。FAILED 记失败证据（incomplete=mobula-status-failed），之后 SUCCESS
# 不采纳。腿 evidence.fomoMobulaStatus 记请求数、首请求、首 SUCCESS 响应、该请求的服务端持有时长（同 flow 响应−请求）
# 与 maxHeldMs，HK monotonic ms。hkL1aMs = Privy share order 锚 → 该成功（既有锚规则，缺锚即 null）。body 无 fill
# hash → 不起 receipt，L3′ 缺失 l3MissingReason="mobula-status-no-fill-hash"。intentId 不入事件/日志/默认 timeline；
# 仅 full=1 timeline 的已绑定腿带 mobulaIntentId（与 orderId 同暴露级，EU 授权轮回配键）。
# 绑定 Mobula 的腿不再是 F-SOL swaps 候选。OKX/GMGN/Relay/v2 status/Solana 其余行为与 allow_hosts 不变。
# v10.29（2026-11-15）：GMGN 卖单出推送——tg_(processed_)order_info 条目 st=="successful" 且 si∈{buy,sell}
# 为成功（其它 si 不算）；OKX/GMGN successEvidence 新增 side（GMGN = 同 entry si；OKX dexData 无方向字段 → null）。
# 路由/锚/新鲜度/冻结门不变：卖单成功只落在锚正向匹配的腿；买单成功与 v10.28 相同（另带 side:"buy"）。
# v10.30（2026-11-17，owner 决定）：OKX Solana 页面的 Helius Atlas WS（精确 host atlas-mainnet.helius-rpc.com，
# 生产 allow_hosts 新增）——transactionSubscribe(failed:false) reqId→sig→subId 连接级映射，映射命中且
# result.signature 等于映射签名的 transactionNotification 记 OKX 腿 channelArrivals {channel:"helius",
# api:"transactionNotification"}（与 fullnode 同钟同形、首到冻结）。链域到达，不是平台成功。api-key query 不读不存。
# v10.31 (2026-11-18): an OKX formal leg that binds its slot late (Solana /multi/broadcast pendingBind ->
# receipt backfill) merges later same-txHash send legs as dup (_merge_late_sends_locked); before, they
# stayed unresolved sends and poisoned every later OKX order on the chain (broadcast-anchor-unconfirmed).
# v10.32 (2026-11-19): GMGN ws.gmgn.ai `wallet_trade_data` t=="hash" entries (per frame and hash, the first
# entry with a string d.h decides; success iff its d.s is truthy, as GMGN's page find()) record a chain-domain
# arrival on the GMGN leg whose anchor txHash equals d.h (channel "gmgn_trade_hash", api "wallet_trade_data",
# same HK clock/anchor as fullnode/helius, first arrival frozen). Arrival record only:
# never success/eligibility/anchor/hkL1aMs. Diag: gmgnTradeHashEntries / gmgnTradeHashArrivals.
# v10.33 (2026-11-22): Axiom (axiom.trade, Solana). Order anchor (platform "axiom", orderRequestSource
# "axiom-solana-send", anchorRole order, chain solana) = request hook of the first proven send of a tx: POST
# api.axiom.trade/wo/batched-send-tx-v4 ("<n>|<n>|<prefix>:<b64 tx>", v10.45) or <region>.lunar-lander.hellomoon.io
# /sendBatch-cors (u16 BE length + tx), Origin https://axiom.trade, Solana v1 tx with one signer (trailing 64
# bytes). Same-signature sends fold into that leg; a different signature within 1 s of its first send vetoes
# it. Success = cluster*.axiom.trade room sol-v2|user-tx:<uuid> with content[0] == the leg's signature;
# Helius "<name>-fast-mainnet" signatureNotification (err null) = channelArrivals helius. Receipt poll from
# the send. Bodies/headers/query/user ids never kept. Other platforms unchanged.
# v10.34 (2026-11-22, LA funded batch through v10.33: every api send body-shape, both user-tx frames invalid):
# the api.axiom.trade body prefix is an opaque bounded token ([^|:]{1,32}, not decoded/kept; tx still strict
# base64 + single-signer v1). user-tx frames: also a JSON array or NDJSON batch (≤32; first valid user-tx item;
# two different valid signatures → axiomUserTxAmbiguousBatch, none adopted), content ≥ 4 (first four checked),
# room id 8-64 [0-9a-fA-F-]; rejects count axiomUserTxInvalid.<reason> (fixed set, no values; BINARY opcode
# frames that are not UTF-8 JSON → .binary). Sig/side/user-tx room class strictness unchanged.
# v10.35 (2026-11-23, review finding): a user-tx batch yields every valid (sig, side) entry, one per signature,
# each matched against the send legs by exact signature (all observe_axiom_user_tx gates per entry), so a frame
# carrying the previous round's sell and this round's buy no longer loses the buy; axiomUserTxAmbiguousBatch is
# gone. One signature with both sides in a frame → not adopted, axiomUserTxAmbiguousSide. Timing unchanged.
# v10.36 (2026-11-23): Axiom EVM (BSC + Robinhood) order-out legs, orderRequestSource "axiom-evm-send". Sends =
# api.axiom.trade /wo/batched-bnb-send-tx | /wo/batched-rh-send-tx (JSON txs[]) and the Robinhood sequencer
# eth_sendRawTransaction (sequencer.mainnet.chain.robinhood.com, added to allow_hosts). Each raw type-2 tx is
# decoded in memory (hash = keccak256(raw), chainId 56/4663 from the signed tx, nonce); legs keyed by
# (chainId, hash), first observation wins, same-hash fanout folds (fanout count), approve txs are their own
# "approve" legs (no slot), chains the manifest did not authorize are counted, not adopted. No EVM success
# push exists → no success adoption, no HK-L1a′, no receipt poll. Solana Axiom unchanged. (Superseded by v10.38:
# bnb-v2/rh-v2 user-tx success push + receipt poll for order legs.)
# v10.37 (2026-11-23, review finding): an Axiom EVM POST carrying several txs (swap + approve) keeps every
# distinct leg it opened or folded into (flow.metadata "speedex_axiom_evm_legs"); the response hook sets
# tFirstRespMs on each from the same hook timestamp (first observation, open window only). Body still unread.
# Every other path (incl. Axiom Solana) keeps the single speedex_leg reference, unchanged.
# v10.38 (2026-11-24, owner-approved): Axiom EVM success push. The same cluster*.axiom.trade client socket carries
# rooms bnb-v2|user-tx:<id> (chainId 56) and rh-v2|user-tx:<id> (4663), content [0x tx hash, iso time, side,
# pair, token, wallet, …]. An entry is adopted only on the Axiom EVM order leg (anchorRole order, never approve)
# of the same (chainId, lowercase hash), at/after its send, open window, first adoption frozen — the exact hash
# pins the signed tx and so its signer; token/wallet are shape-checked only, never compared or kept. Success
# evidence has the Solana Axiom shape (txHash lowercase). Order legs
# now start the existing exact-hash EVM receipt poll at the send (HK-L3′), as Axiom Solana and OKX do. Solana
# Axiom unchanged; allow_hosts unchanged.
# v10.39 (2026-11-27, owner "fix the repo first … apply to all proxy server"): Axiom's client socket may also be
# socket<N>.axiom.trade (socket8 through a Singapore egress: the page received its user-tx frames, the addon tunnelled
# it undecrypted → no Axiom success on every chain). Host match + allow_hosts widened to the socket form; frame
# parsing, rooms, correlation and adoption unchanged.
# v10.40 (2026-12-01): the egress refresh ran every _EGRESS_TTL_S (= the cache TTL), so the cache sat expired for the
# fetch time + scheduling slack each cycle, and a failed ip-api lookup left it expired for a whole period; a timeline
# pulled then read vantage 'unknown-proxy' and EU dropped the batch's push timing (hk-clock-unverified, 3 of ~230
# November batches). The background refresh now forces a lookup every TTL/2 and retries every 30 s after a failure.
# The read path is unchanged: only a cache younger than the TTL yields a vantage; empty/expired → 'unknown-proxy'.
# v10.41 (2026-12-03): Axiom BSC sells — Axiom's backend lands a different tx Y (same sender, nonce N and router `to`)
# instead of the page-signed X, so X's order leg timed out and the bnb-v2 user-tx frame for Y counted
# axiomUserTxNoLeg. A sell frame for Y with no hash match on chainId 56 now starts one off-hook resolver:
# eth_getTransactionByHash(Y) on the BSC receipt RPCs must return hash Y, type 2, chainId 56, a block, from and
# nonce; the frame wallet must equal Y.from; exactly one open axiom-evm-send order leg must have that chainId and
# nonce, the same signed `to` and the same sender (secp256k1-recovered from X lazily, only in that resolver after
# its lookup — never at the send/click; X's recovery material is a private in-memory leg field until bind or window
# freeze), with no success/receipt yet and the frame at/after its send inside its window. The bound leg
# reports txHash Y, success from the first Y frame (correlation user-tx-room+same-nonce-replacement), the receipt
# of Y (the poller switches, deadline ≥ now + 30 s), evidence.axiomEvmReplacement {signedTxHash X, txHash Y,
# chainId, nonce} and hkL3Ms null (Y's poll starts after our lookup). Exact-hash adoption, buys, Robinhood,
# Solana and every other leg are unchanged; schemaVersion unchanged. No wallet, r/s, raw tx or calldata kept.
# v10.42 (2026-12-08): data-plane RTT echo for EU's per-round proxy RTT probe R (speedex plugin.md §16, press-to-toast
# E2E_adj). A plain-HTTP absolute-form `GET http://rtt-ping.speedex.invalid/rtt-ping` sent through this proxy (after
# proxyauth, which still answers 407 first) is answered in `requestheaders` with an empty 200 + `x-speedex-rtt: v1`:
# no upstream connection or DNS, no capture window, no Store/run/leg/event write, no timing record; only the global
# diag counter rttPingServed counts it and /health advertises rttPing. Any other method/scheme/host/path, a request
# body, CONNECT or an HTTPS flow is untouched. Collection, parsing, correlation and adoption are unchanged;
# schemaVersion unchanged.
# v10.43 (2026-12-09, owner: "find the real axiom bsc toast traffic"): Axiom EVM toast source. The Axiom page polls its
# own RPC provider (<label>.bsc.quiknode.pro → 56, <label>.robinhood-mainnet.quiknode.pro → 4663; exact dot-delimited
# host form, decrypted only when allow_hosts carries it) with JSON-RPC eth_getTransactionReceipt(<tx hash>); its success
# banner follows the first reply that carries the receipt, usually before the bnb-v2|user-tx frame. For each such POST
# (Origin https://axiom.trade, ≤ 16 KiB, one object or a batch of ≤ 16, typed id pairing) the reply entry whose result
# is a receipt with transactionHash == the polled hash, a hex blockNumber and status 0x1 records channelArrivals
# {channel "rpc-receipt", api "eth_getTransactionReceipt"} at the response hook on the Axiom EVM order leg with that exact
# (chainId, hash) in the run whose window was open at the request (a v10.41 replacement leg answers only to Y once
# bound); first arrival frozen; status 0x0 / null / mismatch only counted (axiomEvmRpc.rpc-receipt.<label>). Never
# success, hkL1aMs, eligibility or anchor; independent of our own receipt poll. URL path (provider token), query,
# headers and bodies are never kept. Other legs, channels and schemaVersion unchanged.
# v10.44 (2026-12-09): capture scope identity. captureIdentity.allowHosts is a bounded preview (≤ 16 patterns, each
# ≤ 512 chars) and the production allow_hosts is one alternation regex of ~1000 chars, so the v10.43 widening (after
# char 512) left the preview — and any digest of it — unchanged: a batch could not show which decrypt scope it ran
# under. captureIdentity now also carries allowHostsSha256 (sha256 of the canonical JSON array of the full,
# untruncated effective patterns), allowHostsCount and allowHostsChars (full pattern count and total characters), from
# the same source as the preview (mitmproxy options > env declaration > unavailable → all three null). The preview
# keeps its bound. Collection, parsing, correlation and schemaVersion unchanged.
# v10.45 (2026-12-09, owner: "fix the addon 0|0 too"): the api.axiom.trade send body leads with two numbers, "0|0" with
# Axiom's MEV setting Off and another pair with MEV Reduced (live since 2026-12-08), so under Reduced every api send was
# body-shape and the order leg anchored on the Hellomoon fanout only (a round with only the api send had no leg). The
# body is now "<n>|<n>|<opaque prefix>:<b64 tx>", each number 1-4 ASCII digits, not interpreted. Prefix, single ':',
# strict base64, size, Origin, single-signer v1, trailing-64-byte signature, fold and 1 s veto unchanged. New diag
# axiomSendApiFlags.<a>|<b> (global + per run) counts decoded api sends by their pair (integers 0-9999), at most 4
# pairs per counter, further pairs in axiomSendApiFlags.other. Units, collection, correlation, schemaVersion unchanged.
# v10.46 (2026-12-09): fix Keccak-256 pad10*1 boundary bug in _keccak256 when len(data) % 136 == 135 (rate - 1).
# Previously `padded.append(0x01)` made `len(padded) % 136 == 0`, causing the loop to append 135 extra zero bytes plus
# `0x80` (a spurious extra 136-byte block) instead of setting bit `0x80` in the same byte (`0x01 | 0x80 = 0x81`). That
# corrupted the tx hash of every EVM tx of length 136*k + 135 (e.g. 951-byte Axiom BSC sell EIP-1559 txs once wallet
# nonce >= 256) and the sighash of any unsigned EIP-1559 payload of length 136*k + 135 in sender recovery. Fixed via
# `while len(padded) % rate != 0: padded.append(0); padded[-1] |= 0x80`. Units, allow_hosts, axiomEvmReplacement,
# collection, correlation and schemaVersion unchanged.
# v10.47 (2026-12-10): Axiom EVM QuickNode WSS eth_subscription receipt push. On BSC / Robinhood, Axiom races
# wss://<label>.(bsc|robinhood-mainnet).quiknode.pro eth_subscription transactionReceipts (single receipt dict or list
# of 1..64 receipts) against HTTP POST eth_getTransactionReceipt on the same already-decrypted host. When WSS wins (e.g.
# low-RTT EU-MITM), Chrome shows the banner and cancels HTTP polling, previously missing rpc-receipt. Inbound text WS
# frames on AXIOM_EVM_RPC_HOST_RE carrying eth_subscription during an open capture window (Origin https://axiom.trade,
# ≤ 256 KiB, jsonrpc 2.0, non-empty subscription, receipt with hex blockNumber, 0x+64-hex transactionHash, status 0x1)
# now record channelArrivals {channel "rpc-receipt", api "eth_subscription"} via the same first-arrival-frozen
# observe_axiom_evm_rpc_arrival gate as HTTP (whichever of WS or HTTP arrives first wins; later arrival is repeat).
# Non-receipt frames (newHeads, newPendingTransactions, eth_subscribe acks) are ignored; rejects count under
# axiomEvmRpc.rpc-receipt.ws.<label>. URL path (provider token), headers and bodies are never kept. Units,
# allow_hosts, schemaVersion and other platforms unchanged.
# v10.48 (2026-12-14): market-tap arrival wall-clock `twMs`, OKX `sendTimestamp` extraction, and GMGN `trs_delta` sniff.
# Single-call `_wall_ms_and_iso` fixes cross-second 1000ms split reads in `_wall_iso`. `_MarketTap.note` freezes arrival
# `twMs`/`tw` before decode/parse and records `twMs` on every `addrFirst` entry; ONLY on `wsdexpri.okx.com` (exact or
# dot-subdomain) channel `dex-market-memepump-new-token` (≤ 64 KiB, first 64 `data` items), parses JSON for per-entry
# `ca` + `sendTimestamp` (no fallback to `createTime`) and attaches `sendTs` + signed `sendToProxyMs` (never clamped).
# Full `GET /market-tap` adds nearest-rank summary `okxSendToProxy`; `GET /market-tap?light=1` omits both `addrFirst`
# and `okxSendToProxy` (O(1) poll). `_WS_SNIFF_NEEDLES` and `_MARKET_B58_CHANNELS` add GMGN `trs_delta`. Zero extra
# work when market-tap is OFF; allow_hosts, trade hooks, and schemaVersion unchanged.
# v10.49 (2026-12-21): freeze the two GMGN swap_batch_order MEV fields on the request's own
# timeline leg. Diagnostic only, with no change to interception, anchors, timing or success.
# v10.50 (2026-12-21): channel-strict market-tap address extraction. `_MarketTap.note` restricts
# EVM `0x` extraction to `_MARKET_EVM_CHANNELS = frozenset(("trs_delta", "dex-market-memepump-new-token"))`
# and Solana base58 extraction to `_MARKET_B58_CHANNELS = frozenset(("trenches_delta", "dex-market-memepump-new-token"))`,
# removing EVM extraction on Solana-only `trenches_delta` and non-discovery channels and base58
# extraction on EVM-only `trs_delta` (`bscv2_nc_*` / `rb_nc_*`). Non-discovery frames still count
# `frames`, `bytes`, and `channels`.
# v10.51 (2026-12-21): stamp OKX `dex-market-new-token-logo-update` WS frames at proxy entry (`_WsSniff` +
# `_MarketTap`). `_WS_SNIFF_NEEDLES` adds `b"dex-market-new-token-logo-update"`; `_MARKET_EVM_CHANNELS` and
# `_MARKET_B58_CHANNELS` stay unchanged (never regex-scanning raw logo frames, whose `logoBase64` contains base58
# substrings). On `wsdexpri.okx.com` (exact or dot-subdomain) channel `dex-market-new-token-logo-update` (≤ 512 KiB,
# `event is None`, first 64 `data` items), `_MarketTap.note` requires non-empty `logoBase64` (never stored), extracts
# `contractAddress` + `sendTimeMillis` (`sendTs` / signed `sendToProxyMs`), and records channel-scoped `addrFirst`
# entries. `_MarketTap.snapshot` scopes `okxSendToProxy` strictly to `dex-market-memepump-new-token` and adds separate
# `okxLogoSendToProxy` for `dex-market-new-token-logo-update`.
# v10.52 (2026-12-25): MAX_LEGS_PER_RUN 200 → 400. OKX sends one order over several transports and every copy is
# a leg, so a three-platform batch (108 orders, 200+ legs) reached the cap. Anchors, timing and success unchanged.
# v10.53 (2026-12-25): an OKX sell that signs approve + swap together is sent to the nodes (OKX_RPC_HOSTS) as one JSON-RPC
# batch [approve, swap]. `_okx_rpc_request` took a single object only, so every such copy was dropped and the clock started at
# OKX's later batchBroadcast. The batch now binds the swap (by signed calldata) and its reply entry is read by the swap's id.
# A refused copy never starts the clock (_rpcRejected); a takeover folds the later copies and keeps the first receipt.
ADDON_VERSION = "2026.12.25-okx-rpc-batch-v10.53"
RTT_PING_HOST = "rtt-ping.speedex.invalid"
RTT_PING_PATH = "/rtt-ping"
RTT_PING_MARKER = "v1"
_RTT_PING_FLAG = "speedex_rtt_ping"


def _is_rtt_ping(flow):
    """Exact match only: GET, http scheme, authority and Host both the reserved .invalid name, the path, no body."""
    req = getattr(flow, "request", None)
    if req is None or getattr(flow, "websocket", None) is not None:
        return False
    if str(getattr(req, "method", "") or "") != "GET" or getattr(req, "scheme", None) != "http":
        return False
    host = str(getattr(req, "host", "") or "").lower()
    if host != RTT_PING_HOST or str(getattr(req, "pretty_host", "") or "").lower() != RTT_PING_HOST:
        return False
    if str(getattr(req, "path", "") or "") != RTT_PING_PATH:
        return False
    headers = getattr(req, "headers", None)
    try:
        if headers is not None and (headers.get("transfer-encoding") or (headers.get("content-length") or "0") != "0"):
            return False
    except Exception:
        return False
    return True


def _rtt_ping_response():
    from mitmproxy import http as _mhttp  # mitmproxy 运行期提供；离线单测替换本函数

    return _mhttp.Response.make(
        200, b"", {"x-speedex-rtt": RTT_PING_MARKER, "cache-control": "no-store", "connection": "keep-alive"}
    )
# 实例身份——启动时间+pid+短随机；热重载后新旧模块实例 id 不同
INSTANCE_ID = f"{int(time.time())}-{os.getpid()}-{uuid.uuid4().hex[:8]}"

# Store 有界 retention——每 run 完成后只保留最近 N 个 run 的 marks/legs/events；
# 已回收 run 的 timeline 返回明确 gone 标记；活动 poller 腿 pin 住不回收
RETENTION_RUNS = 50
GONE_IDS_MAX = 200

# 单窗采集预算——腿/事件超限截断并计 overflow（timeline 如实标注）。防预览
# 风暴（fomo 页面键入/报价刷新自发多次 POST）与异常流量打爆小内存 VM；超限即丢，
# 宁缺毋滥。
MAX_LEGS_PER_RUN = 400
MAX_EVENTS_PER_RUN = 2000

# 早到 WS 帧缓冲预算——成功/身份帧先于其 HTTP 响应到达时暂存
# （保留单调源时间/窗口/方向），响应建立锚后重审；超限丢弃计 wsBufferOverflow
MAX_WS_BUFFER_PER_RUN = 64

# 整-body 正则**只作诊断**（_legacy_regex_ids_diag → 腿 _anchorDiag.legacyRegexDiverged），
# 不是任何平台的锚来源——首个 `orderId|order_id|clientOrderId|id` 命中不分键名写 orderId、
# 数字 orderId（无引号）漏配、任意嵌套 `"id"` 冒充订单号，均会让 FINISHED 帧「冲突」而整帧
# 静默丢弃（hkL1aMs=None）。锚只从 schema-known 字段结构化抽取（_binance_resp_ids 等）。
_EVM_HASH_RE = re.compile(
    r'"(?:transactionHash|txHash|hash|tx_hash|txid|signature)"\s*:\s*"(0x[0-9a-fA-F]{64}|[1-9A-HJ-NP-Za-km-z]{80,90})"'
)
_ORDER_ID_RE = re.compile(
    r'"(?:orderId|order_id|clientOrderId|id)"\s*:\s*"([0-9A-Za-z\-]{6,64})"'
)

# 腿锚身份键（独立锚 + 路由身份）：成功/hash 采纳与 WS 帧→腿路由只看这三键
_IDENTITY_KEYS = ("orderId", "clientOrderId", "txHash")
_ID_VALUE_MAX = 64


# ── 广播请求体身份推导（不持久化签名正文，只在内存中算身份）────────────────
# keccak-256 纯 Python 实现（keccak-f[1600]）：EVM txHash = keccak256(rawSignedTx)。
# 注意 keccak padding 0x01 与 SHA3-256 的 0x06 不同——不能用 hashlib.sha3_256 替代。
# 正确性由公开向量与真实链上重构（BSC legacy / Arc EIP-1559 回重建 raw 比对）钉死，
# 见 test_speedex_hk_timing.py。
_MASK64 = (1 << 64) - 1
_KECCAK_RC = (
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x800000000000008B, 0x8000000000008089, 0x8000000000008003,
    0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
    0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
)
_KECCAK_ROT = (
     0,  1, 62, 28, 27,
    36, 44,  6, 55, 20,
     3, 10, 43, 25, 39,
    41, 45, 15, 21,  8,
    18,  2, 61, 56, 14,
)


def _rotl64(v, n):
    return v if n == 0 else (((v << n) | (v >> (64 - n))) & _MASK64)


def _keccak_f1600(s):
    for rc in _KECCAK_RC:
        c = [s[x] ^ s[x + 5] ^ s[x + 10] ^ s[x + 15] ^ s[x + 20] for x in range(5)]
        d = [c[(x + 4) % 5] ^ _rotl64(c[(x + 1) % 5], 1) for x in range(5)]
        for x in range(5):
            for y in range(5):
                s[x + 5 * y] ^= d[x]
        b = [0] * 25
        for x in range(5):
            for y in range(5):
                b[y + 5 * ((2 * x + 3 * y) % 5)] = _rotl64(s[x + 5 * y], _KECCAK_ROT[x + 5 * y])
        for x in range(5):
            for y in range(5):
                s[x + 5 * y] = b[x + 5 * y] ^ ((~b[(x + 1) % 5 + 5 * y] & _MASK64) & b[(x + 2) % 5 + 5 * y])
        s[0] ^= rc


def _keccak256(data):
    """bytes → 32B keccak-256 digest（rate 136B，pad10*1 域 0x01）。"""
    rate = 136
    s = [0] * 25
    padded = bytearray(data)
    padded.append(0x01)
    while len(padded) % rate != 0:
        padded.append(0)
    padded[-1] |= 0x80
    for off in range(0, len(padded), rate):
        blk = padded[off : off + rate]
        for i in range(rate // 8):
            s[i] ^= int.from_bytes(blk[8 * i : 8 * i + 8], "little")
        _keccak_f1600(s)
    return b"".join(x.to_bytes(8, "little") for x in s)[:32]


def _evm_raw_tx_hash(raw_hex):
    """eth_sendRawTransaction 的 0x-hex 已签名原文 → txHash（keccak256(rawBytes)）。"""
    if not isinstance(raw_hex, str) or not raw_hex.startswith("0x"):
        return None
    try:
        raw = bytes.fromhex(raw_hex[2:])
    except ValueError:
        return None
    if len(raw) < 16:
        return None
    return "0x" + _keccak256(raw).hex()


# ── v10.41 secp256k1 public-key recovery (pure Python, in memory only) ─────────
# Recovers the sender of a signed type-2 tx so a same-nonce replacement can be bound to its order leg. Runs only in
# a replacement resolver after its chain lookup (never at the send); the recovered address is compared, never kept.
# Multiplication is in Jacobian coordinates (one inverse per scalar multiplication). The test suite signs its
# synthetic txs with these same helpers (throwaway keys) and checks both y parities.
_SECP_P = 2**256 - 2**32 - 977
_SECP_N = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141
_SECP_G = (0x79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798,
           0x483ADA7726A3C4655DA4FBFC0E1108A8FD17B448A68554199C47D08FFB10D4B8)


def _secp_add(a, b):
    """Affine point addition on secp256k1 (None = point at infinity)."""
    if a is None:
        return b
    if b is None:
        return a
    if a[0] == b[0] and (a[1] + b[1]) % _SECP_P == 0:
        return None
    if a == b:
        lam = 3 * a[0] * a[0] * pow(2 * a[1], -1, _SECP_P) % _SECP_P
    else:
        lam = (b[1] - a[1]) * pow(b[0] - a[0], -1, _SECP_P) % _SECP_P
    x = (lam * lam - a[0] - b[0]) % _SECP_P
    return x, (lam * (a[0] - x) - a[1]) % _SECP_P


def _secp_jac_double(pt):
    """Jacobian doubling (a = 0); Z = 0 is infinity."""
    x, y, z = pt
    if z == 0 or y == 0:
        return (0, 1, 0)
    yy = y * y % _SECP_P
    s = 4 * x * yy % _SECP_P
    m = 3 * x * x % _SECP_P
    x3 = (m * m - 2 * s) % _SECP_P
    return x3, (m * (s - x3) - 8 * yy * yy) % _SECP_P, 2 * y * z % _SECP_P


def _secp_jac_add(a, b):
    """Jacobian addition; Z = 0 is infinity."""
    if a[2] == 0:
        return b
    if b[2] == 0:
        return a
    z1z1, z2z2 = a[2] * a[2] % _SECP_P, b[2] * b[2] % _SECP_P
    u1, u2 = a[0] * z2z2 % _SECP_P, b[0] * z1z1 % _SECP_P
    s1, s2 = a[1] * b[2] * z2z2 % _SECP_P, b[1] * a[2] * z1z1 % _SECP_P
    if u1 == u2:
        return _secp_jac_double(a) if s1 == s2 else (0, 1, 0)
    h, r = (u2 - u1) % _SECP_P, (s2 - s1) % _SECP_P
    hh = h * h % _SECP_P
    hhh = h * hh % _SECP_P
    v = u1 * hh % _SECP_P
    x3 = (r * r - hhh - 2 * v) % _SECP_P
    return x3, (r * (v - x3) - s1 * hhh) % _SECP_P, h * a[2] * b[2] % _SECP_P


def _secp_mul(k, pt=_SECP_G):
    """Scalar multiplication k·pt (affine in/out, None = infinity); double-and-add in Jacobian coordinates, so
    only one modular inverse at the end."""
    if pt is None or k <= 0:
        return None
    acc, add = (0, 1, 0), (pt[0], pt[1], 1)
    while k:
        if k & 1:
            acc = _secp_jac_add(acc, add)
        add = _secp_jac_double(add)
        k >>= 1
    if acc[2] == 0:
        return None
    zi = pow(acc[2], -1, _SECP_P)
    zi2 = zi * zi % _SECP_P
    return acc[0] * zi2 % _SECP_P, acc[1] * zi2 * zi % _SECP_P


def _rlp_encode(item):
    """Minimal RLP encoder: int (canonical big-endian, 0 → empty string), bytes, or list of those."""
    if isinstance(item, int):
        item = item.to_bytes((item.bit_length() + 7) // 8, "big") if item else b""
    if isinstance(item, (bytes, bytearray)):
        item = bytes(item)
        if len(item) == 1 and item[0] < 0x80:
            return item
        head, payload = 0x80, item
    else:
        head, payload = 0xC0, b"".join(_rlp_encode(x) for x in item)
    if len(payload) < 56:
        return bytes([head + len(payload)]) + payload
    ln = len(payload).to_bytes((len(payload).bit_length() + 7) // 8, "big")
    return bytes([head + 55 + len(ln)]) + ln + payload


def _evm_recover_sender(sighash, y_parity, r, s):
    """ECDSA public-key recovery → lowercase 0x sender address, or None.

    sighash: 32-byte digest that was signed; y_parity 0/1; r, s ints with 1 ≤ r, s < n. R = (r, y) must be a
    curve point (type-2 txs carry only yParity 0/1, so x = r; the r + n form is not used). In memory only."""
    if not isinstance(sighash, (bytes, bytearray)) or len(sighash) != 32 or y_parity not in (0, 1):
        return None
    if type(r) is not int or type(s) is not int or not (1 <= r < _SECP_N and 1 <= s < _SECP_N):
        return None
    y2 = (pow(r, 3, _SECP_P) + 7) % _SECP_P
    y = pow(y2, (_SECP_P + 1) // 4, _SECP_P)
    if y * y % _SECP_P != y2:
        return None
    if y & 1 != y_parity:
        y = _SECP_P - y
    z = int.from_bytes(sighash, "big")
    r_inv = pow(r, -1, _SECP_N)
    q = _secp_add(_secp_mul((-z * r_inv) % _SECP_N), _secp_mul((s * r_inv) % _SECP_N, (r, y)))
    if q is None:
        return None
    return "0x" + _keccak256(q[0].to_bytes(32, "big") + q[1].to_bytes(32, "big"))[-20:].hex()


_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def _b58encode(b):
    n = int.from_bytes(b, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = _B58_ALPHABET[r] + out
    pad = 0
    for byte in b:
        if byte == 0:
            pad += 1
        else:
            break
    return "1" * pad + out


_SOL_TX_V1_VERSION_BYTE = 129
_SOL_TX_V1_MAX_BYTES = 4096


def _sol_v1_first_sig(raw):
    """Solana v1 交易（SIMD-0385，首字节 129）→ 首个签名（base58）；v1 的签名在消息**之后**。
    布局与净化规则逐项移植 speedex `scripts/lib/sol-tx-v1.mjs decodeSolTxV1`：VersionByte · 3B 头 ·
    u32 config mask · 32B lifetime · u8 指令数 · u8 地址数 · 地址 · popcount(mask)×4B config 值 ·
    指令头 (u8 program, u8 nAccounts, u16 nData) · 指令载荷 · 签名×numRequiredSignatures。
    任一净化失败 / 裸消息 / 全零占位签名 → None（fail-closed，不猜）。"""
    n = len(raw)
    if n == 0 or raw[0] != _SOL_TX_V1_VERSION_BYTE or n > _SOL_TX_V1_MAX_BYTES or n < 1 + 3 + 4 + 32 + 2:
        return None
    req, ro_signed, ro_unsigned = raw[1], raw[2], raw[3]
    if req < 1 or req > 12 or ro_signed >= req:
        return None
    mask = int.from_bytes(raw[4:8], "little")
    if bool(mask & 1) != bool(mask & 2):  # priority fee needs bits 0 and 1 together
        return None
    off = 8 + 32
    n_ix, n_addr = raw[off], raw[off + 1]
    off += 2
    if n_ix > 64 or n_addr > 64 or n_addr < req + ro_unsigned or off + n_addr * 32 > n:
        return None
    addrs = [raw[off + i * 32 : off + (i + 1) * 32] for i in range(n_addr)]
    if len(set(addrs)) != n_addr:
        return None
    off += n_addr * 32
    slots = bin(mask).count("1")
    if off + slots * 4 > n:
        return None
    if mask & (1 << 4):  # heap size: 1 KiB multiple within [32 KiB, 256 KiB]
        at = off + bin(mask & 0b1111).count("1") * 4
        heap = int.from_bytes(raw[at : at + 4], "little")
        if heap % 1024 or heap < 32 * 1024 or heap > 256 * 1024:
            return None
    off += slots * 4
    if off + n_ix * 4 > n:
        return None
    heads = []
    for _ in range(n_ix):
        heads.append((raw[off], raw[off + 1], int.from_bytes(raw[off + 2 : off + 4], "little")))
        off += 4
    for prog, n_acc, n_data in heads:
        if prog >= n_addr or off + n_acc + n_data > n:
            return None
        if any(ix >= n_addr for ix in raw[off : off + n_acc]):
            return None
        off += n_acc + n_data
    if n - off != req * 64:  # bare message (0) or trailing data → no signed tx
        return None
    sig = raw[off : off + 64]
    if not any(sig):
        return None
    return _b58encode(sig)


def _sol_wire_first_sig(b64_body):
    """solana wire 交易（base64）→ 首个签名（base58）。legacy/v0：wire 头 = compact-u16
    签名数后紧跟 64B 签名表；v1（首字节 129，2026-10 起约占主网 45%）：签名在消息之后，
    走 _sol_v1_first_sig（此前把 129 当 compact-u16 双字节签名数，取出的是头部字节，
    身份必不匹配 → 腿缺证据）。与链上 getTransaction 回读签名逐字节一致（实证向量见测试）。"""
    try:
        raw = base64.b64decode(b64_body, validate=True)
    except Exception:
        return None
    return _sol_raw_first_sig(raw)


def _b58decode(s):
    """base58 → bytes（前导 '1' = 0x00）；非字母表字符 → None。"""
    if not isinstance(s, str) or not s:
        return None
    n = 0
    for ch in s:
        i = _B58_ALPHABET.find(ch)
        if i < 0:
            return None
        n = n * 58 + i
    body = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    pad = len(s) - len(s.lstrip("1"))
    return b"\x00" * pad + body


def _sol_encoded_first_sig(value, encoding):
    """v10.28: wire tx string with an explicit encoding ("base64" | "base58") → first signature."""
    if not isinstance(value, str) or not value:
        return None
    if encoding == "base64":
        return _sol_wire_first_sig(value)
    if encoding == "base58":
        raw = _b58decode(value)
        return _sol_raw_first_sig(raw) if raw else None
    return None


def _sol_raw_first_sig(raw):
    """wire bytes → first signature (base58); legacy/v0 and v1 layouts. Shared by base64/base58."""
    if not raw:
        return None
    if raw[0] == _SOL_TX_V1_VERSION_BYTE:
        return _sol_v1_first_sig(raw)
    count = raw[0]
    off = 1
    if count & 0x80:  # compact-u16 双字节形
        if len(raw) < 2:
            return None
        count = (count & 0x7F) | (raw[1] << 7)
        off = 2
    if count < 1 or len(raw) < off + 64:
        return None
    return _b58encode(raw[off : off + 64])


# ── v10 链域通道（www.okx.com /fullnode|/nodeone WS）窄提取 ────────────────
# 只取 schema-known 字段的精确 tx 身份；与平台成功判定管线完全分离（这些帧是链上
# 通知，不是平台订单成功——永不进 success/ws_buffer/资格门）。帧体不持久化。
_OKX_CHAIN_WS_PATH = re.compile(r"^/(fullnode|nodeone)/([a-z0-9-]+)/", re.I)
# 2026-09-22：OKX 链域通道 host 扩展——robinhood 链通知实证迁至 www.okx.ac
# （/fullnode/robinhood/discover/ws；路径正则同形命中）。okx.ac 为 OKX 同运营域。
_OKX_CHAIN_WS_HOSTS = frozenset(("www.okx.com", "www.okx.ac"))
_TG_DEBUG = os.environ.get("SPEEDEX_TG_DEBUG") == "1"
_OKX_EVM_TX_KEYS = ("txHash", "transactionHash", "hash")
_OKX_SUCCESS_STATUS = ("0x1", "0x01", "1", 1)


def _okx_chain_frame_identity(payload, channel, chain):
    """返回帧内精确 tx 身份（schema-known 窄提取，成功形态才认）：
    - EVM nodeone/fullnode：eth_subscription 的 params.result 内 txHash/transactionHash/
      hash 精确 hex64 + 同 result 的 status ∈ {0x1,0x01,1,1}（同子树成功律，与 EU
      classify-ws 同口径）。
    solana fullnode 不走本函数——真实 signatureNotification 帧不含签名（value 只有
    err），身份靠 _sol_fullnode_* 的连接级订阅映射还原。
    不满足 → None（不猜、不部分采纳）。
    """
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return None
    params = obj.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    # EVM：eth_subscription
    if not re.search(r"eth_subscription", str(obj.get("method") or "")):
        return None
    if not isinstance(result, dict):
        return None
    status = result.get("status")
    if status not in _OKX_SUCCESS_STATUS and str(status).lower() not in _OKX_SUCCESS_STATUS:
        return None
    for k in _OKX_EVM_TX_KEYS:
        v = result.get(k)
        if isinstance(v, str) and re.fullmatch(r"0x[0-9a-fA-F]{64}", v):
            return v
    return None


# ── v10.2 solana fullnode 订阅映射 ─────────────────────────────────────────
# 实证（1a9cs solana r4）：真实 signatureNotification 帧 value 只有 {"err": null}，
# 不含签名；签名身份 = 同连接先前 signatureSubscribe 请求（params[0]=sig，reqId）
# 经响应（{"id":reqId,"result":subId}）绑定 subId→sig 还原。逐连接存 flow.metadata，
# 连接随 flow 销毁；跨 run 安全性由 note_channel_arrival 的腿锚精确等值门承担。
_SOL_SIG_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{43,96}$")
_SOL_SUBS_KEY = "speedex_sol_subs"


def _sol_subs(flow):
    return flow.metadata.setdefault(_SOL_SUBS_KEY, {"req": {}, "subs": {}})


def _sol_fullnode_client_frame(flow, payload):
    """solana fullnode 出站帧：signatureSubscribe 登记 reqId→sig；signatureUnsubscribe
    清理 subId 映射（复用旧 subId 的通知不得落到新 sig）。"""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return
    method = obj.get("method")
    ident = obj.get("id")
    params = obj.get("params")
    subs = _sol_subs(flow)
    if method == "signatureSubscribe":
        sig = params[0] if isinstance(params, list) and params else None
        if ident is not None and isinstance(sig, str) and _SOL_SIG_RE.fullmatch(sig):
            subs["req"][str(ident)] = sig
    elif method == "signatureUnsubscribe":
        sid = params[0] if isinstance(params, list) and params else None
        if sid is not None:
            subs["subs"].pop(str(sid), None)


def _sol_sub_response(subs, obj):
    """subscribe 响应 {"id":reqId,"result":subId} → 绑定 subId→sig（同连接先前登记的 reqId）。"""
    ident, result = obj.get("id"), obj.get("result")
    sig = subs["req"].pop(str(ident), None) if ident is not None else None
    if sig is not None and isinstance(result, (int, str)):
        subs["subs"][str(result)] = sig


def _sol_sub_mapped(subs, params):
    sub = params.get("subscription") if isinstance(params, dict) else None
    return subs["subs"].get(str(sub)) if sub is not None else None


# v10.28 FOMO provider WS: wss://solana-provider-primary.prod-edge.fomo.family/?token=<…> (the page's
# @solana/kit rpc-subscriptions; token query never read). Exact host only — not the HTTP send hosts.
FOMO_PROVIDER_WS_HOST = "solana-provider-primary.prod-edge.fomo.family"
FOMO_PROVIDER_WS_CHANNEL = "fomo-provider-signature-ws"


def _fomo_provider_server_frame(flow, payload):
    """v10.28 FOMO provider inbound frame → ("subscribed"|"success"|"failed"|None, sig).

    Same connection-level mapping as the OKX fullnode path (_sol_subs): a subscribe response binds
    subId→sig; a signatureNotification resolves its signature ONLY through that mapping (identity =
    the page's own signatureSubscribe params[0]). value.err key present: null → success, non-null →
    failed. Any other shape → (None, None). The frame is never retained.
    """
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return None, None
    subs = _sol_subs(flow)
    method = obj.get("method")
    if method is None:
        _sol_sub_response(subs, obj)
        return "subscribed", None
    if method != "signatureNotification":
        return None, None
    params = obj.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    if not isinstance(value, dict) or "err" not in value:
        return None, None
    sig = _sol_sub_mapped(subs, params)
    if not sig:
        return "unmapped", None
    return ("success" if value.get("err") is None else "failed"), sig


def _sol_fullnode_server_identity(flow, payload):
    """solana fullnode 入站帧 → 精确 tx 签名（schema-known，成功形态才认）：
    - subscribe 响应（{"id":reqId,"result":subId}，无 method）→ 绑定 subId→sig
      （副作用），返回 None；
    - signatureNotification：params.result.value 内 err 键在场且为 null；签名取
      value.signature（在场且形状合法时），否则订阅映射 params.subscription→sig；
    - transactionNotification：params.result.meta 内 err 键在场且为 null，签名取
      result.transaction.signatures[0]。
    不满足 → None（不猜、不部分采纳）。命中返回 (sig, api)——api = 实际通知方法名。"""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return None
    subs = _sol_subs(flow)
    method = obj.get("method")
    if method is None:
        _sol_sub_response(subs, obj)
        return None
    params = obj.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    if not isinstance(result, dict):
        return None
    if method == "signatureNotification":
        value = result.get("value")
        if not isinstance(value, dict) or "err" not in value or value.get("err") is not None:
            return None
        sig = value.get("signature")
        if isinstance(sig, str) and _SOL_SIG_RE.fullmatch(sig):
            return (sig, method)
        mapped = _sol_sub_mapped(subs, params)
        return (mapped, method) if mapped else None
    if method == "transactionNotification":
        meta = result.get("meta")
        if not isinstance(meta, dict) or "err" not in meta or meta.get("err") is not None:
            return None
        tx = result.get("transaction")
        sigs = tx.get("signatures") if isinstance(tx, dict) else None
        sig = sigs[0] if isinstance(sigs, list) and sigs else None
        return (sig, method) if isinstance(sig, str) and _SOL_SIG_RE.fullmatch(sig) else None
    return None


# ── v10.30 Helius Atlas WS（OKX Solana 页面的链确认订阅）─────────────────────
# 页面开 wss://atlas-mainnet.helius-rpc.com/?api-key=<KEY>；query（api-key）永不读取/记录/持久化，
# 分派只用 pretty_host（精确等值）。出站 transactionSubscribe(params[0]={signature,…,failed:false})
# 以 reqId 登记签名；入站回应 {"id":reqId,"result":subId} 绑定 subId→sig（与 _sol_subs 同一回应/映射
# 函数、独立连接级存储）；transactionNotification（result 只有 slot/signature/transactionIndex，无
# meta/err）只经映射还原，且 result.signature 必须等于映射签名。failed:false 订阅只推送成功交易，
# 故这是链域到达（channel=helius），不是平台/订单成功——永不进成功/资格/锚管线。帧体不持久化。
HELIUS_ATLAS_WS_HOST = "atlas-mainnet.helius-rpc.com"
HELIUS_CHANNEL = "helius"
_HELIUS_SUBS_KEY = "speedex_helius_subs"


def _helius_subs(flow):
    return flow.metadata.setdefault(_HELIUS_SUBS_KEY, {"req": {}, "subs": {}})


def _helius_client_frame(flow, payload):
    """Helius 出站帧 → 诊断键或 None。transactionSubscribe 仅当 params[0] 为 dict、signature 形状合法、
    failed 恰为 False 时登记 reqId→sig（否则清掉同 reqId 的待回应登记）；transactionUnsubscribe 清 subId。"""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return None
    method = obj.get("method")
    ident = obj.get("id")
    params = obj.get("params")
    subs = _helius_subs(flow)
    if method == "transactionSubscribe":
        flt = params[0] if isinstance(params, list) and params else None
        sig = flt.get("signature") if isinstance(flt, dict) else None
        ok = (ident is not None and isinstance(sig, str) and _SOL_SIG_RE.fullmatch(sig) is not None
              and flt.get("failed") is False)
        if ok:
            subs["req"][str(ident)] = sig
            return "heliusSubscribe"
        if ident is not None:
            subs["req"].pop(str(ident), None)
        return "heliusSubscribeIneligible"
    if method == "transactionUnsubscribe":
        sid = params[0] if isinstance(params, list) and params else None
        if sid is not None:
            subs["subs"].pop(str(sid), None)
        return "heliusUnsubscribe"
    return None


def _helius_server_frame(flow, payload):
    """Helius 入站帧 → (诊断键|None, sig|None)。sig 只在映射命中且 result.signature 等于映射签名时返回。"""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return None, None
    subs = _helius_subs(flow)
    method = obj.get("method")
    if method is None:
        if obj.get("id") is not None and str(obj.get("id")) in subs["req"]:
            _sol_sub_response(subs, obj)
            return "heliusSubscribeReply", None
        return None, None
    if method != "transactionNotification":
        return None, None
    params = obj.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    if not isinstance(result, dict):
        return "heliusNotifyInvalid", None
    mapped = _sol_sub_mapped(subs, params)
    if not mapped:
        return "heliusNotifyUnmapped", None
    sig = result.get("signature")
    if not isinstance(sig, str) or sig != mapped:
        return "heliusNotifySigMismatch", None
    return "heliusNotify", sig


# ── v10.33 Axiom (axiom.trade, Solana) ───────────────────────────────────────
# Product facts (2026-11-22, 5 funded round trips): on the buy/sell click the page (Origin https://axiom.trade)
# POSTs the same signed v1 transaction to
#   - api.axiom.trade /wo/batched-send-tx-v4, text body "<n>|<n>|<opaque prefix>:<base64 signed tx>" (v10.45: two
#     leading numbers of 1-4 ASCII digits, "0|0" with MEV Off and another pair with MEV Reduced, not interpreted;
#     v10.34: the prefix is a 9-char token of unknown alphabet live; matched as [^|:]{1,32}, never decoded/kept), and
#   - 14 Hellomoon regions <r>.lunar-lander.hellomoon.io /sendBatch-cors, binary body = u16 big-endian length
#     + the same raw tx bytes.
# The tx is Solana v1 (first byte 0x81) with ONE required signature, serialized after the message, i.e. the
# last 64 bytes. Only that shape is derived (full v1 layout check + nSig == 1 + trailing 64 bytes); anything
# else is no anchor. The body is read in memory only: signed bytes, prefixes, headers and query are never
# kept — only the public base58 signature leaves the parser (same rule as the OKX Solana / FOMO sends).
# Success = a cluster*.axiom.trade WS text frame of room "sol-v2|user-tx:<user id>" whose content[0] is the
# leg's signature (v10.34: also inside a JSON array / NDJSON batch, content ≥ 4 items, id 8-64 [0-9a-fA-F-]);
# the user id, iso time and pair address are never kept. Public rooms (sol-v2|t:<mint>,
# prices, slots, …) never count. Helius (wss://<name>-fast-mainnet.helius-rpc.com/) signatureSubscribe →
# mapped signatureNotification with value.err null = chain-domain arrival (channel "helius"), never success.
AXIOM_PLATFORM = "axiom"
AXIOM_ORIGIN = "https://axiom.trade"
AXIOM_SEND_SOURCE = "axiom-solana-send"
AXIOM_API_HOST = "api.axiom.trade"
AXIOM_API_SEND_PATH = "/wo/batched-send-tx-v4"
AXIOM_HELLOMOON_REGIONS = (
    "lax", "nyc", "fra", "ams", "ash", "sgp", "tyo", "lon", "syd", "uae", "chi", "dal", "sea", "lit",
)
AXIOM_HELLOMOON_HOSTS = frozenset(f"{r}.lunar-lander.hellomoon.io" for r in AXIOM_HELLOMOON_REGIONS)
AXIOM_HELLOMOON_SEND_PATH = "/sendBatch-cors"
# First-party Axiom client-socket WS hosts: cluster form (observed cluster9 / cluster-atl1 / cluster-euc2) and, since
# v10.39, socket form (socket8, served on a Singapore egress 2026-11-27, same rooms/frames). Addon dispatch only; the
# decrypt scope (allow_hosts) carries the same exact-form pattern.
AXIOM_CLIENT_WS_HOST_RE = re.compile(r"(?:cluster[a-z0-9-]*|socket[0-9]+)\.axiom\.trade")
# Helius "<name>-fast-mainnet" WS form. Addon dispatch only: decryption still needs the exact host in
# allow_hosts, and an arrival is recorded only for an Axiom leg whose anchor signature equals the mapped one.
# Never matches atlas-mainnet (OKX, dispatched earlier) or sender.helius-rpc.com (FOMO HTTP transport).
AXIOM_HELIUS_WS_HOST_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*-fast-mainnet\.helius-rpc\.com")
# Sends with a different signature within this time of a leg's first send = conflicting fanout → veto.
AXIOM_SEND_FANOUT_MS = 1000.0
AXIOM_SUCCESS_CHANNEL = "axiom-user-tx-ws"
AXIOM_USER_TX_ROOM_PREFIX = "sol-v2|user-tx:"
# v10.38: EVM user-tx rooms on the same client socket → chainId of the order leg the entry may bind to.
AXIOM_EVM_USER_TX_ROOMS = {"bnb-v2|user-tx:": 56, "rh-v2|user-tx:": 4663}
_AXIOM_EVM_HASH_RE = re.compile(r"0x[0-9a-fA-F]{64}")
_AXIOM_EVM_ADDR_RE = re.compile(r"0x[0-9a-fA-F]{40}")
AXIOM_SEND_BODY_MAX = 2 + _SOL_TX_V1_MAX_BYTES
# v10.34: live bodies carry a 9-char prefix of unknown alphabet (not base64 of 6 bytes) → the prefix is an
# opaque bounded token (no '|' / ':'), matched only, never decoded or kept; exactly one ':' then one strict
# base64 tx. v10.45: the two leading numbers are 1-4 ASCII digits each ([0-9], not \d: no Unicode digits), "0|0"
# with MEV Off; they are not interpreted. Groups: the two numbers (diag only) and the tx.
_AXIOM_API_BODY_RE = re.compile(r"([0-9]{1,4})\|([0-9]{1,4})\|[^|:]{1,32}:([A-Za-z0-9+/]+={0,2})")
# v10.45 diag: decoded api sends counted by their leading-number pair "<a>|<b>" (integers 0-9999), at most
# AXIOM_API_FLAGS_KEYS_MAX pairs per counter (global diag, each run's diag); further pairs share ".other".
AXIOM_API_FLAGS_DIAG = "axiomSendApiFlags."
AXIOM_API_FLAGS_OTHER = AXIOM_API_FLAGS_DIAG + "other"
AXIOM_API_FLAGS_KEYS_MAX = 4
# Room id tolerance = the EU consumer's /^sol-v2\|(user-tx|balance-updates-user):[0-9a-fA-F-]{8,64}$/.
_AXIOM_ROOM_ID_RE = re.compile(r"[0-9a-fA-F-]{8,64}")
AXIOM_USER_TX_BATCH_MAX = 32
AXIOM_USER_TX_INVALID_REASONS = (
    "binary", "not-json", "batch-size", "top-type-str", "top-type-num", "top-type-bool", "top-type-null",
    "room", "content-type", "content-len-0", "content-len-1", "content-len-2", "content-len-3",
    "sig", "at", "side", "pair",
    # v10.38 EVM rooms only: content[0] not a 0x+64-hex hash, fewer than 6 items, token/wallet not a 0x+40-hex address
    "hash", "content-len-4", "content-len-5", "token", "wallet",
)
_AXIOM_HELIUS_SUBS_KEY = "speedex_axiom_helius_subs"
AXIOM_SEND_UNPROVEN_REASONS = ("origin", "size", "body-shape", "not-v1", "not-single-signer", "v1-layout")


def _axiom_send_route(host, path, method):
    """Exact host + POST + path → transport label ("axiom-api" | "hellomoon") or None."""
    if method != "POST":
        return None
    if host == AXIOM_API_HOST and path == AXIOM_API_SEND_PATH:
        return "axiom-api"
    if host in AXIOM_HELLOMOON_HOSTS and path == AXIOM_HELLOMOON_SEND_PATH:
        return "hellomoon"
    return None


def _axiom_v1_single_sig(raw):
    """Signed Solana v1 tx with exactly one required signature → (base58 sig, None) or (None, reason).

    Full v1 layout check (_sol_v1_first_sig) plus nSig == 1; the signature is then the trailing 64 bytes
    (proven live on both send bodies). Multi-signer, legacy/v0, bare or trailing-data shapes → no anchor."""
    if not raw or raw[0] != _SOL_TX_V1_VERSION_BYTE:
        return None, "not-v1"
    if len(raw) < 2 or raw[1] != 1:
        return None, "not-single-signer"
    sig = _sol_v1_first_sig(raw)
    if sig is None or sig != _b58encode(raw[-64:]):
        return None, "v1-layout"
    return sig, None


def _axiom_send_sig(transport, headers, body):
    """In-memory parse of one Axiom send request body (bytes) → (sig | None, reason | None, flags | None).

    Origin must be exactly https://axiom.trade. axiom-api: ASCII "<n>|<n>|<opaque token>:<b64 tx>" (one tx, each
    number 1-4 ASCII digits, not interpreted); hellomoon: u16 big-endian length that covers exactly the rest of the
    body (one tx). flags = the api body's two leading numbers as ints, only when its signature was derived (diag
    only); None for hellomoon and every rejection. Fail closed."""
    try:
        origin = headers.get("origin")
    except Exception:
        origin = None
    if origin != AXIOM_ORIGIN:
        return None, "origin", None
    if not isinstance(body, (bytes, bytearray)) or not 3 <= len(body) <= 4 * AXIOM_SEND_BODY_MAX:
        return None, "size", None
    flags = None
    if transport == "axiom-api":
        try:
            m = _AXIOM_API_BODY_RE.fullmatch(bytes(body).decode("ascii"))
        except UnicodeDecodeError:
            m = None
        if not m:
            return None, "body-shape", None
        try:
            # The prefix is an opaque token: matched by shape only, never decoded or retained.
            raw = base64.b64decode(m.group(3), validate=True)
        except Exception:
            return None, "body-shape", None
        flags = (int(m.group(1)), int(m.group(2)))
    elif transport == "hellomoon":
        if len(body) > AXIOM_SEND_BODY_MAX:
            return None, "size", None
        if int.from_bytes(body[:2], "big") != len(body) - 2:
            return None, "body-shape", None
        raw = bytes(body[2:])
    else:
        return None, "body-shape", None
    if len(raw) > _SOL_TX_V1_MAX_BYTES:
        return None, "size", None
    sig, reason = _axiom_v1_single_sig(raw)
    return sig, reason, (flags if sig else None)


def _axiom_api_flags_key(counter, flags):
    """v10.45 diag key for one decoded api send's (a, b) in `counter`: "axiomSendApiFlags.<a>|<b>" while the counter
    holds this pair or fewer than AXIOM_API_FLAGS_KEYS_MAX pairs, else "axiomSendApiFlags.other"."""
    key = f"{AXIOM_API_FLAGS_DIAG}{flags[0]}|{flags[1]}"
    if key in counter:
        return key
    held = sum(1 for k in counter if k.startswith(AXIOM_API_FLAGS_DIAG) and k != AXIOM_API_FLAGS_OTHER)
    return key if held < AXIOM_API_FLAGS_KEYS_MAX else AXIOM_API_FLAGS_OTHER


def _request_bytes(req):
    """Request body as bytes (binary Hellomoon body); in memory only, never retained."""
    try:
        b = getattr(req, "content", None)
    except Exception:
        b = None
    if isinstance(b, (bytes, bytearray)):
        return bytes(b)
    try:
        return (req.get_text() or "").encode("utf-8")
    except Exception:
        return b""


def _axiom_user_tx_room(room):
    """user-tx room → chainId (None = Solana sol-v2) or False when it is not a user-tx room of a known chain
    with an id of 8-64 [0-9a-fA-F-]."""
    if not isinstance(room, str):
        return False
    for prefix, chain_id in ((AXIOM_USER_TX_ROOM_PREFIX, None), *AXIOM_EVM_USER_TX_ROOMS.items()):
        if room.startswith(prefix):
            return chain_id if _AXIOM_ROOM_ID_RE.fullmatch(room[len(prefix):]) else False
    return False


def _axiom_user_tx_item(obj):
    """One decoded message → (None, key, side, wallet) or (reason, None, None, None); reason ∈
    AXIOM_USER_TX_INVALID_REASONS.

    Solana {"room":"sol-v2|user-tx:<id 8-64 [0-9a-fA-F-]>","content":[sig, iso time, "buy"|"sell", pair, …]}:
    key = the base58 signature; the first four content items are checked, trailing items ignored.
    v10.38 EVM {"room":"bnb-v2|user-tx:<id>" | "rh-v2|user-tx:<id>","content":[0x hash, iso time, side, pair,
    token, wallet, …]}: key = (chainId, lowercase hash); the first six items are checked (token and wallet
    must be 0x+40-hex addresses).
    The id, time, pair and token are shapes only and never leave this function. v10.41: wallet = the EVM
    content[5] lowercased (None for Solana), compared in memory by the same-nonce replacement bind only and
    never stored; exact-hash adoption ignores it."""
    if not isinstance(obj, dict):
        if isinstance(obj, bool):
            return "top-type-bool", None, None, None
        if isinstance(obj, (int, float)):
            return "top-type-num", None, None, None
        if isinstance(obj, str):
            return "top-type-str", None, None, None
        return "top-type-null", None, None, None
    chain_id = _axiom_user_tx_room(obj.get("room"))
    if chain_id is False:
        return "room", None, None, None
    content = obj.get("content")
    if not isinstance(content, list):
        return "content-type", None, None, None
    if len(content) < 4:
        return f"content-len-{len(content)}", None, None, None
    sig, at, side, pair = content[:4]
    if chain_id is None:
        if not isinstance(sig, str) or _SOL_SIG_RE.fullmatch(sig) is None:
            return "sig", None, None, None
    elif not isinstance(sig, str) or _AXIOM_EVM_HASH_RE.fullmatch(sig) is None:
        return "hash", None, None, None
    if not isinstance(at, str):
        return "at", None, None, None
    if side not in ("buy", "sell"):
        return "side", None, None, None
    if not isinstance(pair, str):
        return "pair", None, None, None
    if chain_id is None:
        return None, sig, side, None
    if len(content) < 6:
        return f"content-len-{len(content)}", None, None, None
    token, wallet = content[4:6]
    if not isinstance(token, str) or _AXIOM_EVM_ADDR_RE.fullmatch(token) is None:
        return "token", None, None, None
    if not isinstance(wallet, str) or _AXIOM_EVM_ADDR_RE.fullmatch(wallet) is None:
        return "wallet", None, None, None
    return None, (chain_id, sig.lower()), side, wallet.lower()


def _axiom_user_tx_frame(payload, is_text=True):
    """cluster*.axiom.trade server frame → (diag keys, [(key, side, wallet), …]); key = Solana signature (str) or,
    v10.38, EVM (chainId, lowercase hash) tuple (see _axiom_user_tx_item). v10.41: wallet = the entry's lowercase
    EVM wallet (None for Solana, and None when one (chainId, hash) carries two different wallets in the frame);
    in memory only, used by the BSC same-nonce replacement bind, never by exact-hash adoption.

    Frames without "user-tx:" (public trades sol-v2|t:<mint>, prices, slots, blockhash, gas-prices,
    balance-updates-user) are skipped before any decode. The rest is decoded in memory as one JSON message, a
    JSON array of messages or newline-delimited JSON (≤ AXIOM_USER_TX_BATCH_MAX each); in a batch only items
    whose room is a user-tx room are considered. v10.35: every valid entry is returned (one per signature, in
    frame order) — each must still match its own send leg exactly downstream. A signature that appears with
    both sides in one frame is ambiguous: not returned, counted axiomUserTxAmbiguousSide once per signature
    (v10.38: an EVM (chainId, hash) seen with both sides in one frame is ambiguous the same way).
    "axiomUserTx" is counted once per frame that yields ≥ 1 entry. With no valid entry and no ambiguous
    signature the frame counts axiomUserTxInvalid.<reason> (fixed reason set, never a value; first user-tx
    item's reason, "room" if none). mitmproxy hands decompressed bytes (permessage-deflate is undone by
    wsproto); a BINARY opcode frame that is not UTF-8 JSON is axiomUserTxInvalid.binary."""
    needle = b"user-tx:" if isinstance(payload, (bytes, bytearray)) else "user-tx:"
    try:
        if needle not in payload:
            return [], []
    except TypeError:
        return [], []

    def invalid(reason):
        return ["axiomUserTxInvalid." + reason], []

    if isinstance(payload, (bytes, bytearray)):
        try:
            text = bytes(payload).decode("utf-8")
        except UnicodeDecodeError:
            return invalid("not-json" if is_text else "binary")
    else:
        text = payload
    batch = None
    try:
        obj = json.loads(text)
    except Exception:
        lines = [ln for ln in text.splitlines() if ln.strip()]
        if len(lines) < 2:
            return invalid("not-json" if is_text else "binary")
        if len(lines) > AXIOM_USER_TX_BATCH_MAX:
            return invalid("batch-size")
        batch = []
        for ln in lines:
            try:
                batch.append(json.loads(ln))
            except Exception:
                return invalid("not-json" if is_text else "binary")
    if batch is None:
        if not isinstance(obj, list):
            reason, sig, side, wallet = _axiom_user_tx_item(obj)
            return invalid(reason) if reason else (["axiomUserTx"], [(sig, side, wallet)])
        if len(obj) > AXIOM_USER_TX_BATCH_MAX:
            return invalid("batch-size")
        batch = obj
    first_reason = None
    sides = {}  # tx identity (Solana sig | EVM (chainId, hash)) → set of sides seen in this frame (frame order kept)
    wallets = {}  # v10.41: tx identity → set of wallets seen with it in this frame (EVM; {None} for Solana)
    for item in batch:
        room = item.get("room") if isinstance(item, dict) else None
        if not isinstance(room, str) or "user-tx:" not in room:
            continue  # other rooms / non-message items in a batch are not user-tx evidence
        reason, key, side, wallet = _axiom_user_tx_item(item)
        if reason:
            first_reason = first_reason or reason
            continue
        sides.setdefault(key, set()).add(side)
        wallets.setdefault(key, set()).add(wallet)
    entries = [
        (key, next(iter(s)), next(iter(wallets[key])) if len(wallets[key]) == 1 else None)
        for key, s in sides.items() if len(s) == 1
    ]
    keys = ["axiomUserTxAmbiguousSide"] * (len(sides) - len(entries))
    if entries:
        keys.append("axiomUserTx")
    if keys:
        return keys, entries
    return invalid(first_reason or "room")


def _axiom_helius_subs(flow):
    return flow.metadata.setdefault(_AXIOM_HELIUS_SUBS_KEY, {"req": {}, "subs": {}})


def _axiom_helius_client_frame(flow, payload):
    """Axiom Helius outbound frame → diag key or None. signatureSubscribe registers reqId→sig only for
    params == [<sig>, {"commitment": "processed", …}] (the page's form); anything else clears that reqId."""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return None
    method = obj.get("method")
    ident = obj.get("id")
    params = obj.get("params")
    subs = _axiom_helius_subs(flow)
    if method == "signatureSubscribe":
        sig = params[0] if isinstance(params, list) and len(params) == 2 else None
        cfg = params[1] if isinstance(params, list) and len(params) == 2 else None
        ok = (
            ident is not None and not isinstance(ident, bool)
            and isinstance(sig, str) and _SOL_SIG_RE.fullmatch(sig) is not None
            and isinstance(cfg, dict) and cfg.get("commitment") == "processed"
        )
        if ok:
            subs["req"][str(ident)] = sig
            return "axiomHeliusSubscribe"
        if ident is not None:
            subs["req"].pop(str(ident), None)
        return "axiomHeliusSubscribeIneligible"
    if method == "signatureUnsubscribe":
        sid = params[0] if isinstance(params, list) and params else None
        if sid is not None:
            subs["subs"].pop(str(sid), None)
        return "axiomHeliusUnsubscribe"
    return None


def _axiom_helius_server_frame(flow, payload):
    """Axiom Helius inbound frame → (diag key | None, sig | None). sig only for a signatureNotification whose
    subscription maps (same connection) and whose value.err key is present and null. A signature
    subscription ends with its notification, so the mapping is dropped then."""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return None, None
    subs = _axiom_helius_subs(flow)
    method = obj.get("method")
    if method is None:
        if obj.get("id") is not None and str(obj.get("id")) in subs["req"]:
            _sol_sub_response(subs, obj)
            return "axiomHeliusSubscribeReply", None
        return None, None
    if method != "signatureNotification":
        return None, None
    params = obj.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    if not isinstance(value, dict) or "err" not in value:
        return "axiomHeliusNotifyInvalid", None
    sig = _sol_sub_mapped(subs, params)
    if not sig:
        return "axiomHeliusNotifyUnmapped", None
    subs["subs"].pop(str(params.get("subscription")), None)
    if value.get("err") is not None:
        return "axiomHeliusNotifyErr", None
    return "axiomHeliusNotify", sig


# ── v10.36 Axiom EVM (BSC + Robinhood) order-out sends ───────────────────────
# Product facts (live captures 2026-11-23): the page (Origin https://axiom.trade) POSTs
#   - api.axiom.trade /wo/batched-bnb-send-tx  JSON {txs:[<0x raw signed type-2 tx>], antiMevRpc, sherwood, allAnswers, v}
#   - api.axiom.trade /wo/batched-rh-send-tx   JSON {txs:[…], sherwood, v}
# and, on Robinhood, the SAME raw tx ~2 ms later as JSON-RPC eth_sendRawTransaction to
# sequencer.mainnet.chain.robinhood.com (fanout of one tx). A buy on a new token sends the swap, then an
# approve (selector 0x095ea7b3), each in its own POST ~8 ms apart: separate txs (nonce/hash) = separate legs,
# only the same hash folds. txHash = keccak256(raw); chainId (56 bsc / 4663 robinhood) comes only from the
# decoded signed tx (the route is a cross-check, never the source). v10.38: success = the client-socket room
# <bnb-v2|rh-v2>|user-tx:<uuid> (content[0] = tx hash) on the order leg of that exact (chainId, hash); order legs
# poll the exact-hash receipt from the send. Raw bytes, bodies, headers, r/s are never kept: only hash, chainId,
# nonce and the approve/other class of the signed calldata leave the parser.
AXIOM_EVM_SEND_SOURCE = "axiom-evm-send"
AXIOM_EVM_API_ROUTES = {"/wo/batched-bnb-send-tx": "axiom-bnb-api", "/wo/batched-rh-send-tx": "axiom-rh-api"}
AXIOM_RH_SEQUENCER_HOST = "sequencer.mainnet.chain.robinhood.com"
AXIOM_EVM_TRANSPORT_CHAIN_ID = {"axiom-bnb-api": 56, "axiom-rh-api": 4663, "rh-sequencer": 4663}
AXIOM_EVM_CHAIN_IDS = {56: "bsc", 4663: "robinhood"}
AXIOM_EVM_BODY_MAX = 262144
AXIOM_EVM_TXS_MAX = 4
_AXIOM_EVM_RAW_RE = re.compile(r"0x(?:[0-9a-fA-F]{2}){16,131000}")
AXIOM_EVM_UNPROVEN_REASONS = (
    "origin", "size", "body-shape", "tx-hex", "tx-type", "tx-rlp", "tx-sig", "chain-id", "route-chain",
)
# v10.41: Axiom's backend may land a different tx Y (same sender, nonce and router) instead of the page-signed X
# (BSC sells since 2026-12-02). A sell user-tx frame for Y with no hash match is bound to X's order leg only after
# eth_getTransactionByHash(Y) proves chain/type/block and the recovered sender, nonce and `to` of X match.
AXIOM_EVM_REPLACEMENT_CHAIN_IDS = frozenset({56})
AXIOM_EVM_REPLACEMENT_LOOKUP_TRIES = 5
AXIOM_EVM_REPLACEMENT_LOOKUP_GAP_S = 0.8  # between tries (≈ 4 s in total), endpoints rotate
AXIOM_EVM_REPLACEMENT_LOOKUP_TIMEOUT_S = 2.0
AXIOM_EVM_REPLACEMENT_RESOLVERS_PER_RUN = 8
AXIOM_EVM_REPLACEMENT_RECOVER_MAX = 4  # candidates whose sender one resolver may recover; more → Ambiguous
AXIOM_EVM_REPLACEMENT_RECEIPT_EXTEND_S = 30.0
AXIOM_EVM_REPLACEMENT_LOOKUP_REASONS = ("rpc-error", "not-found", "hash-mismatch", "shape")
AXIOM_EVM_REPLACEMENT_CORRELATION = "same-chain+same-sender+same-nonce+same-to"
AXIOM_EVM_REPLACEMENT_SUCCESS_CORRELATION = "user-tx-room+same-nonce-replacement"
_HEX_QTY_RE = re.compile(r"0x[0-9a-fA-F]{1,64}")
# v10.43: the Axiom page's own EVM RPC provider (QuickNode). After the send it polls JSON-RPC
# eth_getTransactionReceipt(<tx hash>) about every 100 ms and shows its success banner right after the first response
# that carries the receipt (page-side capture of three funded batches, 2026-12-08/09). Host "<label>.bsc.quiknode.pro"
# (chainId 56) / "<label>.robinhood-mainnet.quiknode.pro" (4663); the URL path is the provider's token and is never
# read, kept or logged. Addon dispatch by this exact dot-delimited host form only; decryption still needs the same form
# in allow_hosts (without it the flow is tunnelled and the arrival is simply absent).
AXIOM_EVM_RPC_HOST_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*\.(bsc|robinhood-mainnet)\.quiknode\.pro")
AXIOM_EVM_RPC_HOST_CHAIN_IDS = {"bsc": 56, "robinhood-mainnet": 4663}
AXIOM_EVM_RPC_RECEIPT_CHANNEL = "rpc-receipt"
AXIOM_EVM_RPC_RECEIPT_METHOD = "eth_getTransactionReceipt"
AXIOM_EVM_RPC_WS_METHOD = "eth_subscription"
AXIOM_EVM_RPC_REQ_MAX = 16384
AXIOM_EVM_RPC_RESP_MAX = 262144  # = stream_large_bodies: a bigger (streamed) reply has no body here
AXIOM_EVM_RPC_BATCH_MAX = 16
AXIOM_EVM_RPC_WS_BATCH_MAX = 64
# Fixed diag labels (axiomEvmRpc.<channel>.<label>, counts only, no values): request rejects, response/WS outcomes that
# are not a success, and the Store verdicts of a successful receipt.
AXIOM_EVM_RPC_REQ_REJECTS = ("origin", "size", "body-shape", "batch-size", "batch-id", "params")
AXIOM_EVM_RPC_RESP_REJECTS = (
    "http-status", "size", "body-shape", "id", "error", "pending", "result-shape", "hash-mismatch", "failed",
    "status-shape",
)
AXIOM_EVM_RPC_WS_REJECTS = ("origin", "size", "body-shape", "result-shape", "hash-shape", "failed", "status-shape")
AXIOM_EVM_RPC_VERDICTS = ("adopted", "repeat", "no-window", "no-leg", "ambiguous", "ineligible", "replaced",
                          "before-send")
_AXIOM_EVM_RPC_META = "speedex_axiom_evm_rpc"


def _axiom_evm_spawn(fn, *args):
    """v10.41: run fn(*args) off the mitmproxy hook in a short daemon thread (tests swap in a synchronous runner)."""
    threading.Thread(target=fn, args=args, daemon=True).start()


def _axiom_evm_send_route(host, path, method):
    """Exact host + POST + path → transport ("axiom-bnb-api" | "axiom-rh-api" | "rh-sequencer") or None."""
    if method != "POST":
        return None
    if host == AXIOM_API_HOST:
        return AXIOM_EVM_API_ROUTES.get(path)
    if host == AXIOM_RH_SEQUENCER_HOST and path == "/":
        return "rh-sequencer"
    return None


def _rlp_uint(b):
    """Canonical RLP scalar (bytes, no leading zero) → int; None if not canonical."""
    if not isinstance(b, bytes) or len(b) > 32 or (b and b[0] == 0):
        return None
    return int.from_bytes(b, "big")


def _axiom_evm_tx_facts(raw_hex):
    """0x-hex signed EIP-1559 (type-2) tx → ({hash, chainId, chain, nonce, call, to, _recover}, None) or
    (None, reason).

    In memory only. Fields [chainId, nonce, maxPriorityFee, maxFee, gas, to, value, data, accessList, yParity,
    r, s] must decode exactly (no trailing bytes, canonical scalars, to 0/20 bytes, yParity 0/1, r/s 1-32
    bytes and non-zero). chainId must be 56 or 4663. call = "approve" iff the signed calldata selector is
    0x095ea7b3, else "other". The hash is keccak256(raw). v10.41: to = lowercase 0x address (None = contract
    creation); _recover = (unsigned fields [0..8], yParity, r, s) for sender recovery
    (_axiom_evm_recover_facts) — in memory only: kept as the private field _axiomEvmRecover of a new BSC order
    leg until bind / window freeze / prune, never serialized, never in an event or log."""
    if not isinstance(raw_hex, str) or not _AXIOM_EVM_RAW_RE.fullmatch(raw_hex):
        return None, "tx-hex"
    raw = bytes.fromhex(raw_hex[2:])
    if raw[0] != 0x02:
        return None, "tx-type"
    try:
        fields, end = _rlp_decode(raw, 1)
    except (ValueError, IndexError):
        return None, "tx-rlp"
    if end != len(raw) or not isinstance(fields, list) or len(fields) != 12:
        return None, "tx-rlp"
    chain_id, nonce, _tip, _fee, _gas, to, _value, data, access, y, r, s = fields
    scalars = [_rlp_uint(v) for v in (chain_id, nonce, _tip, _fee, _gas, _value)]
    if (
        any(v is None for v in scalars)
        or not isinstance(to, bytes) or len(to) not in (0, 20)
        or not isinstance(data, bytes) or not isinstance(access, list)
    ):
        return None, "tx-rlp"
    if y not in (b"", b"\x01") or any(
        not isinstance(v, bytes) or not 1 <= len(v) <= 32 or v[0] == 0 for v in (r, s)
    ):
        return None, "tx-sig"
    cid = scalars[0]
    if cid not in AXIOM_EVM_CHAIN_IDS:
        return None, "chain-id"
    return {
        "hash": "0x" + _keccak256(raw).hex(),
        "chainId": cid,
        "chain": AXIOM_EVM_CHAIN_IDS[cid],
        "nonce": scalars[1],
        "call": "approve" if data[:4].hex() == _ERC20_APPROVE_SELECTOR[2:] else "other",
        "to": "0x" + to.hex() if to else None,
        "_recover": (fields[:9], 1 if y else 0, int.from_bytes(r, "big"), int.from_bytes(s, "big")),
    }, None


def _axiom_evm_recover_facts(recover):
    """v10.41: _recover material of _axiom_evm_tx_facts → sender address or None. The signing hash is
    keccak256(0x02 ‖ rlp([chainId, nonce, tip, maxFee, gas, to, value, data, accessList]))."""
    try:
        unsigned, y_parity, r, s = recover
        sighash = _keccak256(b"\x02" + _rlp_encode(unsigned))
    except (TypeError, ValueError):
        return None
    return _evm_recover_sender(sighash, y_parity, r, s)


def _axiom_evm_send_txs(transport, headers, body):
    """In-memory parse of one Axiom EVM send request → (status, [facts…], reason).

    status "ok" (every tx decoded; reason None), "unproven" (fixed reason, nothing derived) or "ignore"
    (a sequencer JSON-RPC call that is not eth_sendRawTransaction — not a send). Origin must be exactly
    https://axiom.trade. api: JSON object whose "txs" is a list of 1..AXIOM_EVM_TXS_MAX raw txs (other keys
    are not read); sequencer: one JSON-RPC 2.0 object, method eth_sendRawTransaction, params == [raw].
    Any tx that does not decode, or whose chainId disagrees with the route, rejects the whole body."""
    try:
        origin = headers.get("origin")
    except Exception:
        origin = None
    if not isinstance(body, (bytes, bytearray)) or not 2 <= len(body) <= AXIOM_EVM_BODY_MAX:
        return ("unproven", [], "origin" if origin != AXIOM_ORIGIN else "size")
    try:
        obj = json.loads(bytes(body).decode("utf-8"))
    except Exception:
        obj = None
    if transport == "rh-sequencer":
        if isinstance(obj, dict) and obj.get("method") != "eth_sendRawTransaction":
            return ("ignore", [], None)
    if origin != AXIOM_ORIGIN:
        return ("unproven", [], "origin")
    if transport == "rh-sequencer":
        params = obj.get("params") if isinstance(obj, dict) else None
        if not isinstance(obj, dict) or obj.get("jsonrpc") != "2.0" or not isinstance(params, list) or len(params) != 1:
            return ("unproven", [], "body-shape")
        raws = params
    else:
        txs = obj.get("txs") if isinstance(obj, dict) else None
        if not isinstance(txs, list) or not 1 <= len(txs) <= AXIOM_EVM_TXS_MAX:
            return ("unproven", [], "body-shape")
        raws = txs
    out = []
    for raw in raws:
        facts, reason = _axiom_evm_tx_facts(raw)
        if facts is None:
            return ("unproven", [], reason)
        if facts["chainId"] != AXIOM_EVM_TRANSPORT_CHAIN_ID[transport]:
            return ("unproven", [], "route-chain")
        out.append(facts)
    return ("ok", out, None)


def _axiom_evm_rpc_host_chain(host):
    """v10.47: exact provider host form → chainId (56 | 4663) or None. The path (provider token) is not read."""
    m = AXIOM_EVM_RPC_HOST_RE.fullmatch(host or "")
    return AXIOM_EVM_RPC_HOST_CHAIN_IDS[m.group(1)] if m else None


def _axiom_evm_rpc_route(host, method):
    """v10.43: exact provider host form + POST → chainId (56 | 4663) or None. The path (provider token) is not read."""
    return _axiom_evm_rpc_host_chain(host) if method == "POST" else None


def _rpc_id_key(v):
    """A JSON-RPC id this parser pairs on (int that is not a bool, or a 1..64-char string), typed; else None."""
    if isinstance(v, int) and not isinstance(v, bool):
        return ("i", v)
    if isinstance(v, str) and 0 < len(v) <= 64:
        return ("s", v)
    return None


def _axiom_evm_rpc_receipt_items(chain_id, headers, body):
    """v10.43: in-memory parse of one JSON-RPC POST to the Axiom page's EVM provider → (items, reason).

    items = [(idKey, (chainId, lowercase hash)), …] for its eth_getTransactionReceipt calls (one JSON-RPC 2.0 object or
    a batch of ≤ AXIOM_EVM_RPC_BATCH_MAX). A body without that method name is not a receipt poll: ([], None), not
    counted. Rejects ([], reason in AXIOM_EVM_RPC_REQ_REJECTS): Origin not exactly https://axiom.trade, size, not
    JSON-RPC 2.0 with a pairable id, batch size, a duplicate id, receipt params not [0x + 64 hex]. Nothing is kept."""
    if not isinstance(body, (bytes, bytearray)) or AXIOM_EVM_RPC_RECEIPT_METHOD.encode() not in body:
        return [], None
    try:
        origin = headers.get("origin")
    except Exception:
        origin = None
    if origin != AXIOM_ORIGIN:
        return [], "origin"
    if len(body) > AXIOM_EVM_RPC_REQ_MAX:
        return [], "size"
    try:
        obj = json.loads(bytes(body).decode("utf-8"))
    except Exception:
        return [], "body-shape"
    calls = obj if isinstance(obj, list) else [obj]
    if not 1 <= len(calls) <= AXIOM_EVM_RPC_BATCH_MAX:
        return [], "batch-size"
    items, seen = [], set()
    for c in calls:
        k = _rpc_id_key(c.get("id")) if isinstance(c, dict) else None
        if k is None or c.get("jsonrpc") != "2.0":
            return [], "body-shape"
        if k in seen:
            return [], "batch-id"
        seen.add(k)
        if c.get("method") != AXIOM_EVM_RPC_RECEIPT_METHOD:
            continue
        params = c.get("params")
        if not isinstance(params, list) or len(params) != 1 or not isinstance(params[0], str) \
                or _AXIOM_EVM_HASH_RE.fullmatch(params[0]) is None:
            return [], "params"
        items.append((k, (chain_id, params[0].lower())))
    return items, None


def _response_bytes(resp):
    """Response body as bytes (content-encoding decoded), in memory only, never retained; None when unavailable
    (a streamed body, an undecodable encoding)."""
    try:
        b = getattr(resp, "content", None)
    except Exception:
        return None
    if isinstance(b, (bytes, bytearray)):
        return bytes(b)
    try:
        t = resp.get_text()
    except Exception:
        return None
    return t.encode("utf-8") if isinstance(t, str) else None


def _axiom_evm_rpc_receipt_outcomes(items, code, body):
    """v10.43: the provider's reply to a parsed receipt poll → (keys, labels).

    keys: the polled (chainId, hash) whose reply entry (same JSON-RPC id, jsonrpc 2.0) has a receipt result with
    transactionHash == that hash, a hex blockNumber and status "0x1". labels: one AXIOM_EVM_RPC_RESP_REJECTS label per
    polled item that is not such a receipt ("pending" = result null, "failed" = status 0x0), or a single label when the
    reply cannot be paired at all (HTTP status, size, shape, duplicate ids). The body is never kept."""
    if code != 200:
        return [], ["http-status"]
    if not isinstance(body, (bytes, bytearray)) or not 2 <= len(body) <= AXIOM_EVM_RPC_RESP_MAX:
        return [], ["size"]
    try:
        obj = json.loads(bytes(body).decode("utf-8"))
    except Exception:
        return [], ["body-shape"]
    by_id = {}
    for e in (obj if isinstance(obj, list) else [obj]):
        if not isinstance(e, dict) or e.get("jsonrpc") != "2.0":
            return [], ["body-shape"]
        k = _rpc_id_key(e.get("id"))
        if k is None:
            continue  # e.g. an id-null parse error: pairs with no poll
        if k in by_id:
            return [], ["body-shape"]
        by_id[k] = e
    keys, labels = [], []
    for k, key in items:
        e = by_id.get(k)
        if e is None:
            labels.append("id")
            continue
        if e.get("error") is not None or "result" not in e:
            labels.append("error")
            continue
        res = e["result"]
        if res is None:
            labels.append("pending")
            continue
        if not isinstance(res, dict) or not isinstance(res.get("blockNumber"), str) \
                or _HEX_QTY_RE.fullmatch(res["blockNumber"]) is None:
            labels.append("result-shape")
            continue
        th = res.get("transactionHash")
        if not isinstance(th, str) or th.lower() != key[1]:
            labels.append("hash-mismatch")
            continue
        status = res.get("status")
        if status == "0x1":
            keys.append(key)
        else:
            labels.append("failed" if status == "0x0" else "status-shape")
    return keys, labels


def _axiom_evm_rpc_ws_outcomes(chain_id, headers, payload, is_text=True):
    """v10.47: in-memory parse of one inbound WSS eth_subscription frame on Axiom's EVM RPC host → (keys, labels).

    Prefilters binary frames and frames without "eth_subscription" cleanly ([], []). Checks Origin == https://axiom.trade
    and size in [2, AXIOM_EVM_RPC_RESP_MAX]. Accepts params.result as either a single receipt dict or a list of 1..64
    receipt dicts (Geth transactionReceipts). Non-receipt eth_subscription payloads (newHeads without transactionHash,
    newPendingTransactions string, empty list) are ignored cleanly ([], []). Each receipt dict with transactionHash must
    have a hex blockNumber, 0x+64-hex transactionHash, and status "0x1" to yield (chain_id, hash.lower()); other outcomes
    emit labels in AXIOM_EVM_RPC_WS_REJECTS. Nothing is kept."""
    if not is_text:
        return [], []
    if isinstance(payload, str):
        body = payload.encode("utf-8")
    elif isinstance(payload, (bytes, bytearray)):
        body = bytes(payload)
    else:
        return [], []
    if AXIOM_EVM_RPC_WS_METHOD.encode() not in body:
        return [], []
    try:
        origin = headers.get("origin")
    except Exception:
        origin = None
    if origin != AXIOM_ORIGIN:
        return [], ["origin"]
    if not 2 <= len(body) <= AXIOM_EVM_RPC_RESP_MAX:
        return [], ["size"]
    try:
        obj = json.loads(body.decode("utf-8"))
    except Exception:
        return [], ["body-shape"]
    if not isinstance(obj, dict) or obj.get("jsonrpc") != "2.0" or obj.get("method") != AXIOM_EVM_RPC_WS_METHOD:
        return [], ["body-shape"]
    params = obj.get("params")
    if not isinstance(params, dict):
        return [], ["body-shape"]
    sub = params.get("subscription")
    if not isinstance(sub, str) or not sub or "result" not in params:
        return [], ["body-shape"]
    res = params["result"]
    if isinstance(res, dict):
        entries = [res]
    elif isinstance(res, list):
        if not res:
            return [], []
        if len(res) > AXIOM_EVM_RPC_WS_BATCH_MAX:
            return [], ["result-shape"]
        entries = res
    else:
        return [], []
    keys, labels = [], []
    for entry in entries:
        if not isinstance(entry, dict):
            labels.append("result-shape")
            continue
        if "transactionHash" not in entry:
            continue
        bn = entry.get("blockNumber")
        if not isinstance(bn, str) or _HEX_QTY_RE.fullmatch(bn) is None:
            labels.append("result-shape")
            continue
        th = entry.get("transactionHash")
        if not isinstance(th, str) or _AXIOM_EVM_HASH_RE.fullmatch(th) is None:
            labels.append("hash-shape")
            continue
        status = entry.get("status")
        if status == "0x1":
            keys.append((chain_id, th.lower()))
        else:
            labels.append("failed" if status == "0x0" else "status-shape")
    return keys, labels


def _j(payload):
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = bytes(payload).decode("utf8", "replace")
        except Exception:
            return None
    try:
        return json.loads(payload)
    except Exception:
        return None


def _decode_ws(payload):
    """WS 帧归一 → python 对象或 None。JSON 先试；bytes 再试 msgpack；再试
    nbstream 式二进制信封（utf8 后取第一个平衡 JSON 对象）。"""
    if isinstance(payload, str):
        return _j(payload)
    if not isinstance(payload, (bytes, bytearray)):
        return None
    b = bytes(payload)
    try:
        return json.loads(b.decode("utf8"))
    except Exception:
        pass
    if msgpack is not None:
        try:
            return msgpack.unpackb(b, raw=False)
        except Exception:
            pass
    # nbstream 二进制信封：utf8 replace 后找第一个平衡 {...}
    txt = b.decode("utf8", "replace")
    start = txt.find("{")
    if start < 0:
        return None
    depth = 0
    in_str = False
    esc = False
    for i in range(start, len(txt)):
        ch = txt[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return _j(txt[start : i + 1])
    return None


def _walk(obj, pred):
    """深度遍历 JSON/msgpack 对象，pred(node) 为真即返回该节点。"""
    stack = [obj]
    seen = 0
    while stack and seen < 4000:
        seen += 1
        cur = stack.pop()
        if isinstance(cur, dict):
            if pred(cur):
                return cur
            stack.extend(cur.values())
        elif isinstance(cur, list):
            stack.extend(cur)
    return None


def _chain_from_text(body):
    """从请求 body 尽力取链：chainId/chainIndex 数字 → 映射；chain:"BSC" 等字符串。"""
    j = _j(body)
    if j:
        data = j.get("data") if isinstance(j.get("data"), dict) else j
        for key in ("chainId", "chainIndex", "chain_id"):
            v = (data or {}).get(key) if isinstance(data, dict) else None
            if v is None and isinstance(j, dict):
                v = j.get(key)
            if v is not None:
                name = CHAIN_ID_TO_NAME.get(v) or CHAIN_ID_TO_NAME.get(str(v))
                if not name:
                    try:
                        name = CHAIN_ID_TO_NAME.get(int(str(v), 0))
                    except Exception:
                        name = None
                if name:
                    return name
        for key in ("chain", "chainName"):
            v = (data or {}).get(key) if isinstance(data, dict) else j.get(key)
            if isinstance(v, str):
                name = CHAIN_NAME_STR.get(v.lower())
                if name:
                    return name
    m = re.search(r"[?&]chain=(\w+)", body or "")
    if m:
        return CHAIN_NAME_STR.get(m.group(1).lower()) or None
    return None


def _legacy_regex_ids_diag(text):
    """旧整-body 正则抽取——**仅诊断**（记 leg._anchorDiag.legacyRegexDiverged，
    对照结构化锚是否分歧），永不写锚。保留它是为了量化键序/数字 id/嵌套 id
    误锚在生产上出现的频率。"""
    if not text:
        return {}
    out = {}
    m = _EVM_HASH_RE.search(text)
    if m:
        out["txHash"] = m.group(1)
    m = _ORDER_ID_RE.search(text)
    if m:
        out["orderId"] = m.group(1)
    return out


def _id_value(v):
    """schema-known 字段的订单身份值归一：非空 str（≤64）或 int（非 bool——数字
    orderId 无引号也归一）→ str；其余类型（float/list/dict/None）不是身份。"""
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return str(v)
    if isinstance(v, str):
        s = v.strip()
        return s if 0 < len(s) <= _ID_VALUE_MAX else None
    return None


def _ident_norm(k, v):
    """身份键比较归一：txHash 走交易 ID 形状归一（EVM 0x 小写；base58 保大小写；
    非法形状按原串比较，不猜）；orderId/clientOrderId 按 str 比较（数字/字符串同值）。"""
    if v is None:
        return None
    if k == "txHash":
        return _transaction_id_value(v) or str(v)
    return str(v)


def _anchor_verdict(anchor, ids):
    """帧 ids 与腿独立锚的正向匹配判定（与 scripts/lib/binance-ws.mjs anchorMatchVerdict
    同词汇）：共同身份键（orderId/clientOrderId/txHash）全部相等 → 'positive'；一部分相等
    一部分不等 → 'conflict'（同单身份自相矛盾，优先拒绝）；全部不等 → 'miss'（他单，
    不毒化）；无共同键 → 'none'。返回 (verdict, shared)。"""
    shared = [
        k
        for k in _IDENTITY_KEYS
        if anchor.get(k) is not None and ids.get(k) is not None
    ]
    if not shared:
        return "none", shared
    eq = [_ident_norm(k, anchor[k]) == _ident_norm(k, ids[k]) for k in shared]
    if all(eq):
        return "positive", shared
    if any(eq):
        return "conflict", shared
    return "miss", shared


def _collect_schema_values(obj, keys, max_depth=6):
    """有界遍历 JSON（深度 ≤max_depth、节点 ≤4000）：只收集 schema-known 键名下的
    标量值（str/int）。OKX/GMGN 响应嵌套层级文档未钉死（docs/okx.md 只列键名；
    scripts/lib/tx-hash.mjs 同样按键名有界遍历）——按键名而非路径抽取，但**键集合
    是白名单**（绝无 `id`/任意键）。返回 {key: [values…]}。"""
    found = {k: [] for k in keys}
    stack = [(obj, 0)]
    seen = 0
    while stack and seen < 4000:
        seen += 1
        cur, d = stack.pop()
        if isinstance(cur, dict):
            for k, v in cur.items():
                if k in found and isinstance(v, (str, int)) and not isinstance(v, bool):
                    found[k].append(v)
                elif isinstance(v, (dict, list)) and d < max_depth:
                    stack.append((v, d + 1))
        elif isinstance(cur, list):
            for v in cur:
                if isinstance(v, (dict, list)) and d < max_depth:
                    stack.append((v, d + 1))
    return found


def _single_value(values, norm):
    """多候选归一：恰一个不同值 → (value, False)；多个不同值 → (None, True)（歧义
    fail-closed，不取第一个）；无 → (None, False)。"""
    vals = {}
    for v in values:
        n = norm(v)
        if n is not None:
            vals.setdefault(n, v)
    if len(vals) == 1:
        return next(iter(vals)), False
    return None, len(vals) > 1


def _binance_resp_ids(text):
    """Binance place-order ack（docs/binance.md §API：`{code:"000000",success:true,
    data:{orderId, clientOrderId, message}}`，Sol 例外 data.signature）：schema-known
    路径 data.orderId 与 data.clientOrderId **分别**作为独立锚键（
    clientOrderId 值不得冒充 orderId）；hash 只取 data 同节点 orderTxId/txHash/signature/
    txId 归一一致的唯一值（>1 个不同值 = 帧自相矛盾 → 不取 hash，记 ambiguous）。
    失败 ack（code≠000000、无 data.orderId）不提供身份——请求体 clientOrderId 仍是锚。"""
    j = _j(text)
    data = (
        j.get("data")
        if isinstance(j, dict) and isinstance(j.get("data"), dict)
        else None
    )
    if not data:
        return {}
    out = {}
    oid = _id_value(data.get("orderId"))
    if oid:
        out["orderId"] = oid
    cid = _id_value(data.get("clientOrderId"))
    if cid:
        out["clientOrderId"] = cid
    hashes = _binance_entry_hashes(data)
    if len(hashes) == 1:
        h = _transaction_id_value(next(iter(hashes)))
        if h:
            out["txHash"] = h
    elif len(hashes) > 1:
        out["_ambiguous"] = ["txHash"]
    return out


def _resp_entries(obj, max_depth=6, max_entries=256):
    """响应 JSON 的 entry 列表——遍历中遇到的 list 的 dict 元素
    即 entry 边界（不下降进该 list）；无 list 时调用方回退整体单 entry。
    有界：节点 ≤4000、entry ≤max_entries。"""
    entries = []
    stack = [obj]
    seen = 0
    while stack and seen < 4000 and len(entries) < max_entries:
        seen += 1
        cur = stack.pop()
        if isinstance(cur, dict):
            for v in cur.values():
                if isinstance(v, list):
                    for e in v:
                        if isinstance(e, dict):
                            entries.append(e)
                            if len(entries) >= max_entries:
                                break
                elif isinstance(v, dict):
                    stack.append(v)
        elif isinstance(cur, list):  # 根列表：元素即 entry
            for e in cur:
                if isinstance(e, dict):
                    entries.append(e)
                    if len(entries) >= max_entries:
                        break
    return entries


def _collect_envelope_values(obj, keys, max_depth=6):
    """与 _collect_schema_values 同律但**不下降进 list**——envelope 层标量字段
    （列表之外）属于整个逻辑响应，可并入任一 entry；list 元素才是独立 entry。"""
    found = {k: [] for k in keys}
    stack = [(obj, 0)]
    seen = 0
    while stack and seen < 4000:
        seen += 1
        cur, d = stack.pop()
        if isinstance(cur, dict):
            for k, v in cur.items():
                if k in found and isinstance(v, (str, int)) and not isinstance(v, bool):
                    found[k].append(v)
                elif isinstance(v, dict) and d < max_depth:
                    stack.append((v, d + 1))
    return found


def _walk_resp_ids(text, order_keys, hash_keys):
    """OKX/GMGN 共用：**逐 entry** 键名遍历（白名单键集）——
    identity/hash 必须来自同一 entry（data 列表元素），绝不跨 entry 拼接
    （整 body 归并会把 entry1 的 orderId 与 entry2 的 hash 拼成同一锚——
    真实订单的成功帧 hash 随即与锚「冲突」，制造跨 entry 假冲突/误否决）。
    envelope（所有 list 之外的标量）并入每个 entry；多个身份 entry 正向一致
    （共同键全等且至少一个共同键）才并集，否则 fail-closed 不取并记 _ambiguous。
    单 entry（含无 list 的整体回退）行为不变。"""
    j = _j(text)
    if not isinstance(j, (dict, list)):
        return {}
    keys = tuple(order_keys) + tuple(hash_keys)
    entries = _resp_entries(j) or [j]  # 无 list —— 整体单 entry
    envelope = _collect_envelope_values(j, keys)
    per = []
    amb = []
    for e in entries:
        found = _collect_schema_values(e, keys)
        oid, oid_amb = _single_value(
            [v for k in order_keys for v in envelope[k] + found[k]], _id_value
        )
        h, h_amb = _single_value(
            [v for k in hash_keys for v in envelope[k] + found[k]],
            _transaction_id_value,
        )
        entry = {}
        if oid:
            entry["orderId"] = oid
        if h:
            entry["txHash"] = h
        if oid_amb:
            amb.append("orderId")
        if h_amb:
            amb.append("txHash")
        per.append(entry)
    ident = [
        p for p in per if p.get("orderId") is not None or p.get("txHash") is not None
    ]
    if not ident:
        return {"_ambiguous": sorted(set(amb))} if amb else {}
    # 跨 entry 合并：只并**正向一致**的 entry（≥1 共同身份键且共同键全等）；
    # 无共同键无法证明同单、共同键不等 = 多订单疑似——都不拼接
    groups = []
    conflict = False
    for p in ident:
        placed = False
        for g in groups:
            shared = [
                k
                for k in ("orderId", "txHash")
                if g.get(k) is not None and p.get(k) is not None
            ]
            if not shared:
                continue
            if all(_ident_norm(k, g[k]) == _ident_norm(k, p[k]) for k in shared):
                for k in ("orderId", "txHash"):
                    if g.get(k) is None:
                        g[k] = p.get(k)
                placed = True
                break
            conflict = True
        if not placed:
            groups.append(
                {k: p.get(k) for k in ("orderId", "txHash") if p.get(k) is not None}
            )
    if len(groups) == 1 and not conflict:
        out = dict(groups[0])
        if amb:
            out["_ambiguous"] = sorted(set(amb))
        return out
    for g in groups:
        amb.extend(k for k in ("orderId", "txHash") if g.get(k) is not None)
    return {"_ambiguous": sorted(set(amb))}


def _okx_resp_ids(text):
    """OKX /broadcast 响应（docs/okx.md §2.1：body 含 orderId、transactionHash、
    isSuccess；嵌套未钉死）：键白名单 orderId / transactionHash|txHash。
    逐 entry 解析（_walk_resp_ids——batchBroadcast 的 data 列表逐元素独立，
    不跨 entry 拼接身份）。透传平台，HK 下 hook 不触发——规则保留。"""
    return _walk_resp_ids(text, ("orderId",), ("transactionHash", "txHash"))


# Observed product fanout destinations. No arbitrary host or substring matching.
OKX_RPC_HOSTS = {
    "okx.bsc-rpc.com": "bsc", "okx.rpc.48.club": "bsc",
    "okx.builder.48.club": "bsc", "okx.bsc.blockrazor.xyz": "bsc",
    "okx.bscnetwork.blockrazor.io": "bsc",
    "rpc.mainnet.arc.io": "arc", "rpc.mainnet.chain.robinhood.com": "robinhood",
}
BLOCKRAZOR_SOL_SEND_HOSTS = {
    f"{region}{suffix}.solana.blockrazor.io"
    for region in ("frankfurt", "hongkong", "newyork", "tokyo") for suffix in ("", "2")
}
# Temporal Nozomi official endpoints, verified 2026-11-08:
# https://use.temporal.xyz/nozomi/endpoints
NOZOMI_SOL_SEND_HOSTS = (
    {"nozomi.temporal.xyz", "edge.nozomi.temporal.xyz"}
    | {f"{region}.nozomi.temporal.xyz" for region in
       ("pit1", "ewr1", "ash1", "lax1", "fra2", "ams1", "lon1", "tyo1", "sgp1")}
    | {f"{region}.nozomi.temporal.xyz" for region in
       ("pit", "ewr", "ash", "lax", "fra", "ams", "lon", "tyo", "sgp")}
)
OKX_SOL_SEND_HOSTS = BLOCKRAZOR_SOL_SEND_HOSTS | NOZOMI_SOL_SEND_HOSTS


def _rlp_decode(b, i=0):
    """Minimal RLP decoder → (item, next_index); item = bytes or list. Raises ValueError on malformed input."""
    if i >= len(b):
        raise ValueError("rlp: truncated")
    p = b[i]
    if p < 0x80:
        return b[i:i + 1], i + 1
    if p < 0xB8:
        n = p - 0x80
        if i + 1 + n > len(b):
            raise ValueError("rlp: truncated string")
        return b[i + 1:i + 1 + n], i + 1 + n
    if p < 0xC0:
        ln = p - 0xB7
        n = int.from_bytes(b[i + 1:i + 1 + ln], "big")
        start = i + 1 + ln
        if start + n > len(b):
            raise ValueError("rlp: truncated long string")
        return b[start:start + n], start + n
    if p < 0xF8:
        n, start = p - 0xC0, i + 1
    else:
        ln = p - 0xF7
        n = int.from_bytes(b[i + 1:i + 1 + ln], "big")
        start = i + 1 + ln
    end = start + n
    if end > len(b):
        raise ValueError("rlp: truncated list")
    out, j = [], start
    while j < end:
        item, j = _rlp_decode(b, j)
        out.append(item)
    if j != end:
        raise ValueError("rlp: list length mismatch")
    return out, end


def _evm_signed_tx_call(raw_hex):
    """Signed EVM tx (legacy / EIP-2930 / EIP-1559) → {"to": 0x-hex|None, "selector": 0x-8hex|"0x"}; None if not decodable."""
    try:
        raw = bytes.fromhex(raw_hex[2:]) if isinstance(raw_hex, str) and raw_hex.startswith("0x") else None
        if not raw:
            return None
        if raw[0] in (0x01, 0x02):
            fields, end = _rlp_decode(raw, 1)
            idx = (4, 6) if raw[0] == 0x01 else (5, 7)
        elif raw[0] >= 0xC0:
            fields, end = _rlp_decode(raw, 0)
            idx = (3, 5)
        else:
            return None
        if end != len(raw) or not isinstance(fields, list) or len(fields) <= idx[1]:
            return None
        to, data = fields[idx[0]], fields[idx[1]]
        if not isinstance(to, bytes) or not isinstance(data, bytes) or len(to) not in (0, 20):
            return None
        return {"to": ("0x" + to.hex()) if to else None, "selector": "0x" + data[:4].hex()}
    except (ValueError, IndexError):
        return None


_ERC20_APPROVE_SELECTOR = "0x095ea7b3"


def _okx_batch_broadcast_ids(rows):
    """OKX approve+swap batchBroadcast (transactions[].signedTx): the single non-approve signed tx is the order.
    Each row: keccak256(signedTx) must equal its transactionHash; classification from the SIGNED calldata only.
    Zero or >1 non-approve rows, undecodable/mismatched rows → {} (no anchor; fail-closed)."""
    if not isinstance(rows, list) or not 1 <= len(rows) <= 4:
        return {}
    swaps = []
    for row in rows:
        if not isinstance(row, dict):
            return {}
        raw = row.get("signedTx")
        if not isinstance(raw, str) or not re.fullmatch(r"0x(?:[0-9a-fA-F]{2}){16,131000}", raw):
            return {}
        h = _evm_raw_tx_hash(raw)
        claimed = _transaction_id_value(row.get("transactionHash"))
        if not h or (claimed is not None and claimed != h):
            return {}
        call = _evm_signed_tx_call(raw)
        if call is None:
            return {}
        if call["selector"] != _ERC20_APPROVE_SELECTOR:
            swaps.append((h, row))
    if len(swaps) != 1:
        return {}
    h, row = swaps[0]
    out = {"txHash": h}
    oid = _id_value(row.get("orderId"))
    if oid:
        out["orderId"] = oid
    return out


def _okx_broadcast_request_ids(body):
    """Only the observed single-transaction signedInfoList envelope (or the batchBroadcast transactions[]
    envelope, v10.13), never signatures."""
    if len(body) > 262144:
        return {}
    obj = _j(body)
    if not isinstance(obj, dict):
        return {}
    if "signedInfoList" not in obj and "transactions" in obj:
        return _okx_batch_broadcast_ids(obj.get("transactions"))
    rows = obj.get("signedInfoList")
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        return {}
    tx = _transaction_id_value(rows[0].get("txHash"))
    if not tx:
        return {}
    out = {"txHash": tx}
    oid = _id_value(obj.get("orderId"))
    if oid:
        out["orderId"] = oid
    return out


def _okx_rpc_send(call):
    """The signed raw tx of one JSON-RPC 2.0 eth_sendRawTransaction call with a usable id, or None."""
    if not isinstance(call, dict) or call.get("jsonrpc") != "2.0" or call.get("method") != "eth_sendRawTransaction":
        return None
    rid, params = call.get("id"), call.get("params")
    if isinstance(rid, bool) or not isinstance(rid, (str, int)) or len(str(rid)) > 128:
        return None
    if not isinstance(params, list) or len(params) != 1 or not isinstance(params[0], str):
        return None
    return params[0] if re.fullmatch(r"0x(?:[0-9a-fA-F]{2}){16,131000}", params[0]) else None


def _okx_rpc_request(host, path, method, headers, body):
    """Request classification only. Response on this exact flow supplies tx identity.
    Origin is a product-path filter, never an identity/security credential. Body/query
    and headers are neither retained nor sent anywhere by this observer.
    reqTxHash：请求体数学推导身份（keccak256(raw) / wire 首签名）——响应侧 hash 仍是
    交叉验证，冲突走锚否决律；签名原文不持久化（只有推导 hash 入锚）。
    """
    if method != "POST" or len(body) > 262144 or headers.get("origin") != "https://web3.okx.com":
        return None
    blockrazor_sol = host in BLOCKRAZOR_SOL_SEND_HOSTS and path == "/v2/sendTransaction"
    nozomi_sol = host in NOZOMI_SOL_SEND_HOSTS and path == "/api/sendTransaction2"
    if blockrazor_sol or nozomi_sol:
        # Both documented endpoints accept a text/plain bare base64 signed transaction.
        if 80 <= len(body) <= 16400 and re.fullmatch(r"[A-Za-z0-9+/]+={0,2}", body):
            out = {"chain": "solana", "source": "okx-solana-send", "id": None}
            if nozomi_sol:
                # Shared transport: only same-signature OKX /multi/broadcast dedup may bind it.
                out["platformOrderRequired"] = True
                out["responseKind"] = "http-2xx"
            sig = _sol_wire_first_sig(body)
            if sig:
                out["reqTxHash"] = sig
            return out
        return None
    if host not in OKX_RPC_HOSTS or path != "/":
        return None
    obj = _j(body)
    batch = isinstance(obj, list)
    if batch:
        # approve + swap as one JSON-RPC batch: the order is its single non-approve send, by the signed calldata
        # (same rule as _okx_batch_broadcast_ids). Anything else in the batch → not an order.
        if not 1 <= len(obj) <= 4:
            return None
        swaps = []
        for call in obj:
            raw_tx = _okx_rpc_send(call)
            tx = _evm_signed_tx_call(raw_tx)
            if tx is None:
                return None
            if tx["selector"] != _ERC20_APPROVE_SELECTOR:
                swaps.append((raw_tx, call))
        # Doubled ids: a reply could not be told apart from the approve's.
        if len(swaps) != 1 or len({(type(call["id"]), call["id"]) for call in obj}) != len(obj):
            return None
        raw_tx, obj = swaps[0]
    else:
        raw_tx = _okx_rpc_send(obj)
        if raw_tx is None:
            return None
    out = {"chain": OKX_RPC_HOSTS[host], "source": "okx-evm-send", "id": obj["id"]}
    if batch:
        out["batch"] = True
    txh = _evm_raw_tx_hash(raw_tx)
    if txh:
        out["reqTxHash"] = txh
    return out


def _okx_rpc_response(meta, response):
    """响应解析。返回 dict 可带 _reject 标记（调用方据此拒绝广播身份晋升）：
    非 200/超尺寸/非 JSON-RPC 信封/响应 id 与请求不配 = 传输或流完整性失败，
    该响应不是本平台受理证据；id 匹配的 JSON-RPC error（already known /
    nonce too low 等）= 端点已处理本请求，tx 身份请求侧数学推导已在锚，不标 _reject。
    Nozomi v2 例外：文档定义任意 2xx 为 transport ack、无 signature body；共享 transport 仍不得自行晋升。
    """
    if meta.get("responseKind") == "http-2xx":
        # Nozomi v2: any 2xx is a transport ack and there is no signature body.
        if not 200 <= response.status_code < 300:
            return {"_reject": f"http-{response.status_code}"}
        return {}
    if response.status_code != 200:
        return {"_reject": f"http-{response.status_code}"}
    body = response.get_text() or ""
    if len(body) > 4096:
        return {"_reject": "oversize"}
    if meta["source"] == "okx-solana-send":
        tx = _transaction_id_value(body.strip())
        return {"txHash": tx} if tx and not tx.startswith("0x") else {}
    obj = _j(body)
    if meta.get("batch"):  # only the entry that answers the order's own call; one object = the node refused the whole batch
        if not isinstance(obj, list):
            return {"_reject": "not-a-batch-reply"}
        own = [x for x in obj if isinstance(x, dict) and type(x.get("id")) is type(meta["id"]) and x.get("id") == meta["id"]]
        if len(own) != 1:
            return {"_reject": "id-mismatch"}
        obj = own[0]
    if not isinstance(obj, dict) or obj.get("jsonrpc") != "2.0":
        return {"_reject": "not-jsonrpc"}
    if obj.get("error") is not None:
        return {}
    if type(obj.get("id")) is not type(meta["id"]) or obj.get("id") != meta["id"]:
        return {"_reject": "id-mismatch"}
    tx = _transaction_id_value(obj.get("result"))
    return {"txHash": tx} if tx and tx.startswith("0x") else {}


_GMGN_ORDER_KEYS = ("orderId", "order_id", "oi")
_GMGN_HASH_KEYS = (
    "hash",
    "tx_hash",
    "txHash",
    "txhash",
    "transactionHash",
    "transaction_hash",
    "txid",
    "tx_id",
    "txId",
    "signature",
)


def _gmgn_order_mev(path, body):
    """Called only for gmgn.ai POST orders. Keep the two top-level values or no evidence."""
    if not re.fullmatch(r"/(?:mrtapi|tapi|td/api)/v[0-9]+/swap_batch_order", path):
        return None
    if not isinstance(body, str) or not 2 <= len(body) <= 262144:
        return None

    def unique_keys(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError
        return obj

    def reject_constant(_):
        raise ValueError  # json.loads otherwise accepts NaN and infinities

    try:
        obj = json.loads(body, object_pairs_hook=unique_keys, parse_constant=reject_constant)
    except (ValueError, RecursionError):
        return None
    if not isinstance(obj, dict) or not isinstance(obj.get("is_anti_mev"), bool):
        return None
    mode = obj.get("anti_mev_mode")
    if mode not in (None, "normal", "secure", "off"):
        return None
    return obj["is_anti_mev"], mode


def _gmgn_resp_ids(text):
    """GMGN swap_batch_order / txproxy send_transaction 响应：键白名单与 WS 条目键
    `oi`/`h` 及 scripts/lib/tx-hash.mjs HASH_KEYS 对齐（hash/tx_hash/txid/signature…）。
    逐 entry 解析（_walk_resp_ids——同一 entry 的身份/hash 才可组合，
    跨 entry 不拼接）。透传平台，HK 下 hook 不触发——规则保留。"""
    return _walk_resp_ids(text, _GMGN_ORDER_KEYS, _GMGN_HASH_KEYS)


def _padre_resp_ids(text):
    """Padre 出站锚是 Turnkey `sign_raw_payload`——真实响应是 ActivityResponse
    `{activity:{id,organizationId,status,type,intent:{signRawPayloadIntentV2:{signWith,
    payload,…}},result:{signRawPayloadResult:{r,s,v}},…}}`：**没有任何订单/交易身份字段**
    （activity.id 是签名活动 UUID，不是订单号；intent.payload 是签名摘要，不是 tx hash；
    r/s/v 是签名分量）。正则猜测会把 activity.id 误写成 orderId，让 DONE 帧「锚冲突」
    或永无正向匹配——sign 腿结构上不可晋升。本函数恒不提供锚：Padre HK-L1a′
    暂不可观测（无独立锚），腿如实 no-execution-proof；未来只能由 Padre 自有下单通道
    （client→_multiplex msgpack 请求帧）经真实脱敏帧验证后提供锚，不在此猜。"""
    return {}


def _fomo_resp_ids(text):
    """FOMO /swaps/v3 preview：只取来源与目标链诊断，不建立执行身份。

    responseObject.source=solana → F-SOL；relay → v2Swap.relaySwapId 是 unfrozen
    candidate；mobula → intentId 只属 Mobula，绝不返回为 Relay/order 锚。preview
    candidate 由 response() 写入 Store.fomo_previews，只有 post-execution subscribe
    与最新 candidate 相等才进入执行腿的独立锚。交易体、签名和 intentId 不保留。
    """
    j = _j(text)
    if not isinstance(j, dict) or j.get("success") is not True:
        return {}
    try:
        if j.get("statusCode") is not None and int(j.get("statusCode")) >= 400:
            return {}
    except (TypeError, ValueError):
        return {}
    ro = j.get("responseObject") if isinstance(j.get("responseObject"), dict) else {}
    source = ro.get("source")
    if source == "solana" and isinstance(ro.get("v1Swap"), dict):
        return {"chain": "solana", "_previewSource": "solana"}
    if source == "relay" and isinstance(ro.get("v2Swap"), dict):
        v2 = ro["v2Swap"]
        if not isinstance(v2.get("relayTransaction"), dict):
            return {}
        out = {"chain": "robinhood", "_previewSource": "relay"}
        dest = v2.get("destinationChainId")
        if dest is not None and not isinstance(dest, bool):
            try:
                out["_previewDestChainId"] = int(dest)
            except (TypeError, ValueError):
                out["_previewDestChainId"] = -1  # present but unparseable = not 4663
        rid = v2.get("relaySwapId")
        if isinstance(rid, str) and re.fullmatch(r"0[xX][0-9a-fA-F]{64}", rid):
            out["_previewRelayId"] = rid.lower()
        return out
    if source == "mobula" and isinstance(ro.get("mobulaSwap"), dict):
        # Mobula chain identity comes only from its schema-known destinationNetworkId. The shared
        # Solana origin never proves RH/BSC, and intentId never becomes a Relay/order anchor.
        # v10.27: a schema-shaped intentId is kept only as the Mobula status binding candidate.
        intent = ro["mobulaSwap"].get("intentId")
        extra = {"_previewIntentId": intent} if isinstance(intent, str) and _MOBULA_INTENT_RE.fullmatch(intent) else {}
        dest = ro["mobulaSwap"].get("destinationNetworkId")
        if isinstance(dest, bool):
            return {"chain": None, "_previewSource": "mobula", **extra}
        try:
            dest = int(dest)
        except (TypeError, ValueError):
            return {"chain": None, "_previewSource": "mobula", **extra}
        chain = "robinhood" if dest == 4663 else "bsc" if dest == 56 else None
        return {"chain": chain, "_previewSource": "mobula", **extra}
    return {}


# Product-proven Solana transports for one CTA-created transaction. The first request is
# the execution/order anchor; nearby fanout requests remain aliases of that observation.
FOMO_EXECUTION_FANOUT_MS = 2000.0
FOMO_SWAPS_SKEW_MS = 10000
# v10.23 relayWsFrames: distinct event/status/gate-reason labels per map (excess folds to "other").
RELAY_WS_DIAG_DISTINCT = 16
_RELAY_WS_MAPS = ("byEvent", "byStatus", "successGateFail")
_RELAY_WS_SCALARS = (
    "total", "decodeFail", "noIdentity", "statusUpdated", "client", "subscribe", "subscribeBound",
    "subscribeUnbound", "buffered", "noLegMatch", "routeRejected", "staleBeforeOrder", "routed",
    "successAdopted",
)


def _fold_relay_ws(diag, always=False, global_scope=False):
    """Flat `relayWs.*` counters → `{..., relayWsFrames: {scalars, byEvent, byStatus, successGateFail}}`.

    always=True emits zero counters too, so an empty Relay stream is a proven 0, not a missing key.
    """
    out, rw = {}, {}
    for k, v in diag.items():
        if not k.startswith("relayWs."):
            out[k] = v
            continue
        parts = k.split(".", 2)
        if len(parts) == 3 and parts[1] in _RELAY_WS_MAPS:
            rw.setdefault(parts[1], {})[parts[2]] = v
        else:
            rw[parts[1]] = v
    if rw or always:
        for key in _RELAY_WS_SCALARS + (("noWindow",) if global_scope else ()):
            rw.setdefault(key, 0)
        for key in _RELAY_WS_MAPS:
            rw.setdefault(key, {})
        out["relayWsFrames"] = rw
    return out
FOMO_SWAPS_SNAPSHOTS_PER_KEY = 4
FOMO_SWAPS_KEYS_PER_RUN = 32
_FOMO_SWAPS_PATH_RE = re.compile(
    r"^/v2/users/([0-9a-fA-F]{8}-[0-9a-fA-F-]{27,})/swaps$"
)
_FOMO_MINT_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
# Privy embedded-wallet share = in-page signing starts; the trade is committed to the product here.
FOMO_SIGN_HOST = "privy.fomo.family"
FOMO_SIGN_PATH_MASK = "/api/v1/embedded_wallets/<id>/share"
FOMO_SIGNS_PER_RUN = 16
_FOMO_SIGN_PATH_RE = re.compile(r"^/api/v1/embedded_wallets/[^/]{1,128}/share$")
FOMO_SIGN_MISSING_REASONS = (
    "fomo-sign-request-missing",
    "fomo-sign-request-ambiguous",
    "fomo-sign-request-overflow",
)


def _fomo_sign_request(host, path, method):
    """Classify the FOMO Privy share request by host/path/method only; the id segment is masked."""
    if str(method or "").upper() != "POST" or str(host or "").lower() != FOMO_SIGN_HOST:
        return None
    if not _FOMO_SIGN_PATH_RE.fullmatch(path or ""):
        return None
    return {"method": "POST", "path": FOMO_SIGN_PATH_MASK}


def _fomo_execution_route(host, path, method):
    """Current FOMO submission route; URL classification only, never an ACK by itself."""
    if str(method or "").upper() != "POST":
        return None
    p = (path or "/").rstrip("/") or "/"
    if host == "mainnet.hudson.jito.wtf" and p == "/api/v1/sendTransactionWeb":
        return {"kind": "solana-jito-web", "ack": "http"}
    if host == "mainnet.block-engine.jito.wtf" and p == "/api/v1/bundles":
        return {"kind": "solana-jito-bundle", "ack": "json-rpc", "sendMethods": {"sendBundle", "sendTransaction"}}
    if host == "sender.helius-rpc.com" and p == "/fast":
        return {"kind": "solana-helius-submit", "ack": "http"}
    if host == "cashback.circular.fi" and p == "/transactions":
        return {"kind": "solana-circular-submit", "ack": "http"}
    if host == "sender.lamport.dev":
        # Opaque route and every query value stay out of events/timeline.
        return {"kind": "solana-lamport-submit", "ack": "http"}
    if re.fullmatch(r"solana-provider-[123]\.prod-edge\.fomo\.family", host or "") and p == "/":
        return {"kind": "solana-fomo-rpc-submit", "ack": "json-rpc", "sendMethods": {"sendTransaction"}}
    return None


def _fomo_execution_request(host, path, method, body):
    """JSON-RPC transports additionally need an inline schema-known send method."""
    route = _fomo_execution_route(host, path, method)
    if not route:
        return None
    methods = route.get("sendMethods")
    if not methods:
        return route
    obj = _j(body)
    rows = obj if isinstance(obj, list) else [obj]
    if not rows:
        return None
    for row in rows:
        if isinstance(row, dict) and row.get("method") in methods:
            return route
    return None


# v10.28 execution-signature identity (owner rule 2026-11-14): the signed transaction body of a FOMO
# Solana execution transport is read IN MEMORY only to derive its first signature (public on chain).
# Nothing else from the body is persisted, logged or hashed. Formats confirmed from FOMO's swaps-v2
# bundle (signed wire tx = @scure/base base64 of the same bytes for every transport of one buy):
#   jito-web / lamport  : text/plain body = bare base64 tx
#   helius / provider   : {"method":"sendTransaction","params":[b64,{"encoding":"base64",…}]}
#   circular            : {"method":"sendTransaction","params":[b64,{"forward":false,"cashbackAddress":…}]}
#                         (no encoding key; the page sends base64)
#   jito bundle         : {"method":"sendBundle","params":[[b64 user tx, jitoTipTx],{"encoding":"base64"}]}
#                         (params[0][0] is the user tx; [1] is the separate tip tx)
FOMO_EXEC_SIG_REASONS = (
    "derived", "body-missing", "not-raw-base64", "not-json-rpc", "batch-unconfirmed",
    "method-unconfirmed", "params-shape", "encoding-unconfirmed", "decode-failed",
)
FOMO_EXEC_SIG_TRANSPORTS_MAX = 8
_FOMO_EXEC_SIG_FORMATS = {
    "solana-jito-web": {"raw": True},
    "solana-lamport-submit": {"raw": True},
    "solana-helius-submit": {"method": "sendTransaction", "defaultEncoding": None},
    "solana-fomo-rpc-submit": {"method": "sendTransaction", "defaultEncoding": None},
    "solana-circular-submit": {"method": "sendTransaction", "defaultEncoding": "base64"},
    "solana-jito-bundle": {"method": "sendBundle", "defaultEncoding": None, "bundle": True},
}


def _fomo_exec_tx_sig(kind, body):
    """(first signature | None, reason) for one FOMO execution transport body; reason ∈
    FOMO_EXEC_SIG_REASONS. Encoding is explicit: params[1].encoding "base64"/"base58", or the
    transport's code-confirmed default (Circular only); a missing encoding elsewhere is unconfirmed."""
    fmt = _FOMO_EXEC_SIG_FORMATS.get(kind)
    if fmt is None:
        return None, "method-unconfirmed"
    if not isinstance(body, str) or not body.strip():
        return None, "body-missing"
    if fmt.get("raw"):
        text = body.strip()
        if text[:1] in ("{", "["):
            return None, "not-raw-base64"
        sig = _sol_wire_first_sig(text)
        return (sig, "derived") if sig else (None, "decode-failed")
    obj = _j(body)
    if isinstance(obj, list):
        return None, "batch-unconfirmed"
    if not isinstance(obj, dict):
        return None, "not-json-rpc"
    if obj.get("method") != fmt["method"]:
        return None, "method-unconfirmed"
    params = obj.get("params")
    if not isinstance(params, list) or not params or len(params) > 2:
        return None, "params-shape"
    cfg = params[1] if len(params) == 2 else {}
    if not isinstance(cfg, dict):
        return None, "params-shape"
    encoding = cfg.get("encoding", fmt["defaultEncoding"])
    if encoding not in ("base64", "base58"):
        return None, "encoding-unconfirmed"
    tx = params[0]
    if fmt.get("bundle"):
        if not isinstance(tx, list) or not 1 <= len(tx) <= 5:
            return None, "params-shape"
        tx = tx[0]
    if not isinstance(tx, str):
        return None, "params-shape"
    sig = _sol_encoded_first_sig(tx, encoding)
    return (sig, "derived") if sig else (None, "decode-failed")


def _fomo_execution_ack(meta, status_code, body):
    """HTTP-ok endpoints follow response.ok; JSON-RPC also needs result and no error."""
    try:
        code = int(status_code)
    except (TypeError, ValueError):
        return False
    if code < 200 or code >= 300:
        return False
    if meta.get("ack") == "http":
        return True
    obj = _j(body)
    return isinstance(obj, dict) and obj.get("error") is None and obj.get("result") is not None


def _fomo_swaps_request(host, raw_path, method):
    """Classify the page's swaps GET without retaining user UUID, query or credentials."""
    if host != "prod-api.fomo.family" or str(method or "").upper() != "GET":
        return None
    try:
        u = urllib.parse.urlsplit(raw_path or "")
        match = _FOMO_SWAPS_PATH_RE.fullmatch(u.path)
        if not match:
            return None
        query = urllib.parse.parse_qs(u.query, keep_blank_values=True)
        tokens = query.get("tokenAddress") or []
        if len(tokens) != 1 or not _FOMO_MINT_RE.fullmatch(tokens[0]):
            return None
        # Only a keyed digest distinguishes account scopes internally; neither the UUID nor
        # the raw query enters events, logs or timeline. Exactly one valid mint is required.
        user_key = hashlib.sha256(match.group(1).lower().encode()).hexdigest()[:16]
        return {"userKey": user_key, "token": tokens[0]}
    except Exception:
        return None


_HEX32_RE = re.compile(r"0[xX][0-9a-fA-F]{64}")


def _fomo_status_request(host, raw_path, method):
    """v10.24 FOMO `/swaps/v2/status` request: {"preflight"} | {"relayId"} | {"invalid"} | None.

    Proven shape (2026-11-12 probe): GET with exactly one query key `relaySwapId` (0x + 64 hex).
    Any other shape is counted but never correlated. Nothing beyond the Relay id is retained.
    """
    if host != "prod-api.fomo.family":
        return None
    try:
        u = urllib.parse.urlsplit(raw_path or "")
    except Exception:
        return None
    if u.path.rstrip("/") != "/swaps/v2/status":
        return None
    m = str(method or "").upper()
    if m == "OPTIONS":
        return {"preflight": True}
    if m != "GET":
        return {"invalid": "method"}
    try:
        query = urllib.parse.parse_qs(u.query, keep_blank_values=True)
    except Exception:
        return {"invalid": "query"}
    ids = query.get("relaySwapId") or []
    if set(query) != {"relaySwapId"} or len(ids) != 1 or not _HEX32_RE.fullmatch(ids[0]):
        return {"invalid": "query"}
    return {"relayId": ids[0].lower()}


def _fomo_status_success(code, text):
    """None = success; otherwise the first failing check as a fixed diag label."""
    if code != 200:
        return "http-status"
    j = _j(text)
    if not isinstance(j, dict):
        return "not-json"
    if j.get("success") is not True:
        return "envelope-not-success"
    sc = j.get("statusCode")
    if sc is not None and (isinstance(sc, bool) or sc != 200):
        return "envelope-status-code"
    ro = j.get("responseObject")
    if not isinstance(ro, dict) or not isinstance(ro.get("status"), str):
        return "state-missing"
    if ro["status"] != "SUCCESS":
        return "state-not-success"
    return None


# v10.27 Mobula intent id: current schema = 7-7-3 lowercase hex segments (docs/fomo.md §Mobula).
_MOBULA_INTENT_RE = re.compile(r"[0-9a-f]{7}-[0-9a-f]{7}-[0-9a-f]{3}")
FOMO_MOBULA_STATUS_PATH = "/swaps/v3/status"


def _fomo_mobula_status_request(host, raw_path, method):
    """v10.27 FOMO Mobula `/swaps/v3/status` request: {"preflight"} | {"intentId"} | {"invalid"} | None.

    The page polls GET ?provider=mobula&intentId=<id>&wait=true (CORS preflight first). Only the
    exact key set {provider=mobula, intentId, wait} with one value each and a schema-shaped intent
    id is correlated; every other shape is counted, never used. Nothing else is read or retained.
    """
    if host != "prod-api.fomo.family":
        return None
    try:
        u = urllib.parse.urlsplit(raw_path or "")
    except Exception:
        return None
    if u.path.rstrip("/") != FOMO_MOBULA_STATUS_PATH:
        return None
    m = str(method or "").upper()
    if m == "OPTIONS":
        return {"preflight": True}
    if m != "GET":
        return {"invalid": "method"}
    try:
        query = urllib.parse.parse_qs(u.query, keep_blank_values=True)
    except Exception:
        return {"invalid": "query"}
    if set(query) != {"provider", "intentId", "wait"} or any(len(v) != 1 for v in query.values()):
        return {"invalid": "query"}
    if query["provider"][0] != "mobula" or not _MOBULA_INTENT_RE.fullmatch(query["intentId"][0]):
        return {"invalid": "query"}
    return {"intentId": query["intentId"][0], "wait": query["wait"][0] == "true"}


def _fomo_mobula_status_verdict(code, text):
    """("success"|"failed"|"pending"|"reject", label). The page's toast condition is exactly
    HTTP 200 + success === true + responseObject.status === "SUCCESS"; "FAILED" ends its loop."""
    if code != 200:
        return "reject", "http-status"
    j = _j(text)
    if not isinstance(j, dict):
        return "reject", "not-json"
    ro = j.get("responseObject")
    if not isinstance(ro, dict) or not isinstance(ro.get("status"), str):
        return "reject", "state-missing"
    state = ro["status"]
    if state == "FAILED":
        return "failed", "state-failed"
    if state == "SUCCESS":
        if j.get("success") is not True:
            return "reject", "envelope-not-success"
        return "success", None
    return "pending", "state-pending"


def _fomo_created_ms(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        dt = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            return None
        return int(dt.timestamp() * 1000)
    except (TypeError, ValueError, OverflowError):
        return None


def _fomo_swap_rows(text):
    """Bounded, schema-known swaps rows; no business response body is retained."""
    if not isinstance(text, str) or len(text) > 2 * 1024 * 1024:
        return None
    obj = _j(text)
    if not isinstance(obj, dict) or obj.get("success") is not True:
        return None
    ro = obj.get("responseObject") if isinstance(obj.get("responseObject"), dict) else {}
    raw = ro.get("swaps")
    if not isinstance(raw, list) or len(raw) > 1000:
        return None
    rows = []
    for row in raw:
        if not isinstance(row, dict):
            continue
        rows.append({
            "id": row.get("id") if isinstance(row.get("id"), str) and row.get("id") else None,
            "signature": _transaction_id_value(row.get("signature")),
            "outTokenAddress": row.get("outTokenAddress") if isinstance(row.get("outTokenAddress"), str) else None,
            "createdAtMs": _fomo_created_ms(row.get("createdAt")),
            "inNetworkId": row.get("inNetworkId"),
            "outNetworkId": row.get("outNetworkId"),
        })
    return rows


# ── 平台规则 ──


def _okx_ws_entries(payload):
    """dex-across/dex-swap-order-info 帧 → **逐 entry** 处理单元
    [{ids, success, side}…]——data 可为 dict（dexData）或 list（逐元素 dexData/元素本体），
    每个 entry 的身份（orderId/transactionHash|txHash|hash）、状态（status）、链
    （chainId）只取自**同一 entry**；目标在第二 entry 也照常关联（不首-entry-only）。
    success = 同 entry status==="1"（"0"/abnormalStatus "-1" = 创建帧，不算）。
    side 恒 None：dexData 无 schema-known 买卖方向字段（v10.29，不猜）。
    锚正向匹配由路由层（route_ws_frame）保证——帧自带 id 不得自证关联。
    非订单频道/非 dict 帧 = []（行情噪声静默跳过——**不**计 wsFrameRejected，
    那是「同 entry 自相矛盾整帧拒收」的词汇）；无 entry 身份键的单元同样不路由。"""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return []
    arg = obj.get("arg") or {}
    if not isinstance(arg, dict) or arg.get("channel") not in ("dex-across-order-info", "dex-swap-order-info"):
        return []
    data = obj.get("data")
    if isinstance(data, dict):
        nodes = [data]
    elif isinstance(data, list):
        nodes = [d for d in data if isinstance(d, dict)]
    else:
        return []
    out = []
    for node in nodes:
        dd = node.get("dexData") if "dexData" in node else node
        if not isinstance(dd, dict):
            continue
        ids = {}
        h = dd.get("transactionHash") or dd.get("txHash") or dd.get("hash")
        if h:
            ids["txHash"] = h
        if dd.get("orderId"):
            ids["orderId"] = dd["orderId"]
        if str(dd.get("chainId") or "") == "501":
            ids["chain"] = "solana"
        elif dd.get("chainId") is not None:
            c = CHAIN_ID_TO_NAME.get(str(dd["chainId"])) or CHAIN_ID_TO_NAME.get(
                dd["chainId"]
            )
            if c:
                ids["chain"] = c
        out.append({"ids": ids, "success": type(dd.get("status")) is str and dd.get("status") == "1", "side": None})
    return out


def _tg_frame_probe(payload):
    """gmgn 入站帧探针（2026-10-03 LA 排查：bsc/sol tg 推送 0/5——帧到没到代理
    一锤定音）。诊断最小化：频道名（有界截断）/data 形状/条数/身份键名/状态与
    方向枚举/链值——无帧体、无 query、无认证。返回 dict | None（非 dict 帧）。"""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return None
    ch = obj.get("channel")
    data = obj.get("data")
    info = {
        "channel": str(ch)[:32] if ch is not None else None,
        "dataShape": "list" if isinstance(data, list) else ("dict" if isinstance(data, dict) else "none"),
        "n": len(data) if isinstance(data, list) else 0,
        "idKeys": set(),
        "st": set(),
        "si": set(),
        "chains": set(),
    }
    if isinstance(data, list):
        for d0 in data[:8]:
            if not isinstance(d0, dict):
                continue
            for k in ("h", "oi"):
                if d0.get(k):
                    info["idKeys"].add(k)
            if d0.get("st") is not None:
                info["st"].add(str(d0["st"])[:16])
            if d0.get("si") is not None:
                info["si"].add(str(d0["si"])[:8])
            if d0.get("ch") is not None:
                info["chains"].add(str(d0["ch"])[:16])
    return info


def _gmgn_ws_entries(payload):
    """tg_order_info / tg_processed_order_info 帧 → **逐 entry**
    处理单元——data 列表每个元素独立：身份（oi→orderId / h→txHash）、状态（st）、
    方向（si）、链（ch）只取自同一 entry（docs/gmgn.md：「同 entry h/oi 命中本单
    且 st=successful」同律）；目标在第二 entry 也照常关联（不 data[0]-only）。
    success = 同 entry st==="successful" 且 si∈{"buy","sell"}（v10.29 起卖单出推送）；
    side = 同 entry 的 si（"buy"|"sell"），其它 si → side None 且不算成功。
    锚正向匹配由路由层保证——卖单成功只落在 oi/h 正向匹配的腿上。非订单频道/无 data 列表 = []
    （行情噪声静默跳过——不计 wsFrameRejected）。"""
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return []
    if str(obj.get("channel")) not in ("tg_order_info", "tg_processed_order_info"):
        return []
    data = obj.get("data")
    if not isinstance(data, list):
        return []
    out = []
    for d0 in data:
        if not isinstance(d0, dict):
            continue
        ids = {}
        if d0.get("h"):
            ids["txHash"] = d0["h"]
        if d0.get("oi"):
            ids["orderId"] = d0["oi"]
        if d0.get("ch"):
            c = CHAIN_NAME_STR.get(str(d0["ch"]).lower())
            if c:
                ids["chain"] = c
        side = str(d0.get("si")) if str(d0.get("si")) in ("buy", "sell") else None
        out.append(
            {
                "ids": ids,
                "success": str(d0.get("st")) == "successful" and side is not None,
                "side": side,
            }
        )
    return out


GMGN_TRADE_HASH_CHANNEL = "gmgn_trade_hash"


def _gmgn_trade_hash_entries(payload):
    """v10.32: `wallet_trade_data` frame → [(chain|None, txHash)] for GMGN page TradeHash successes.
    First-entry rule (owner decision, GMGN page `entries.filter(t==="hash").find(e => e.d.h === txHash)`): per
    frame and per hash, only the FIRST t=="hash" entry with a non-empty string d.h decides; it is a success iff
    its d.s is truthy (failure carries d.ec). Later entries with the same hash (normalized as `_ident_norm`
    txHash) are ignored either way. The entry's top-level `h` is a block height, never the tx hash.
    chain = same-entry `ch` when it maps to a known chain, else None (the leg's chain decides). Only the hash
    leaves this function; the frame body (wallet `wa`, tokens) is not kept.
    Substring pre-filter first: ws.gmgn.ai carries dense market frames that must not pay another JSON decode."""
    if isinstance(payload, (bytes, bytearray)):
        if b"wallet_trade_data" not in payload:
            return []
    elif not isinstance(payload, str) or "wallet_trade_data" not in payload:
        return []
    obj = _decode_ws(payload)
    if not isinstance(obj, dict) or obj.get("channel") != "wallet_trade_data":
        return []
    data = obj.get("data")
    if not isinstance(data, list):
        return []
    out = []
    decided = set()
    for e in data:
        if not isinstance(e, dict) or e.get("t") != "hash":
            continue
        d = e.get("d")
        if not isinstance(d, dict):
            continue
        h = d.get("h")
        if not isinstance(h, str) or not h:
            continue
        key = _ident_norm("txHash", h)
        if key in decided:
            continue  # the first entry with this hash already decided
        decided.add(key)
        if not d.get("s"):
            continue
        ch = e.get("ch")
        out.append((CHAIN_NAME_STR.get(ch.lower()) if isinstance(ch, str) else None, h))
    return out


_PADRE_HASH_KEYS = ("txnHash", "txHash", "transactionHash", "tx", "signature")


def _padre_done_node(obj):
    """找含 txnStatus=='DONE' 的节点（严格等于）。宽松终态词表
    （filled/completed/success/…）不得使用——非 DONE 帧冒充成功信号；
    非 DONE 帧不提供成功/hash/id。"""

    def is_done(n):
        st = n.get("txnStatus") or n.get("txStatus") or n.get("orderStatus")
        return isinstance(st, str) and st == "DONE"

    return _walk(obj, is_done)


def _padre_frame_fresh(payload, leg, ids):
    """独立锚和源时间分别过门；新鲜 DONE 不能自证属于本次 Turnkey 请求。
    正向 id 匹配也不绕过陈旧门，WS 学到的腿字段不成为独立锚。"""
    if not _padre_ids_correlate(ids, _AnchorView(leg)):
        return False
    obj = _decode_ws(payload)
    if obj is None:
        return False
    node = _padre_done_node(obj)
    if node is None:
        return False
    found = {}

    def grab(n):
        for key in (
            "creationTime",
            "firstUserClickMs",
            "createdAt",
            "createTime",
            "timestamp",
        ):
            v = n.get(key)
            if isinstance(v, (int, float)) and v > 10**9:
                found["ts"] = v
                return True
        return False

    _walk(node, grab)
    ts = found.get("ts")
    if ts is None:
        return False
    ts_ms = ts * 1000 if ts < 10**12 else ts
    leg_wall = leg.get("tOrderOutWallMs")
    if not leg_wall:
        return False
    return ts_ms >= leg_wall - 5000


def _padre_ws(payload, leg):
    # 与 hash 采纳共享同节点解析和独立锚判定；不能出现 ids 拒绝畸形 hash 而
    # 成功谓词仅凭其非空仍写 L1a'。调用方另经 _padre_frame_fresh 校验源时间。
    return _padre_ids_correlate(_padre_ws_ids(payload), leg)


def _transaction_id_value(value):
    """只验证 schema 字段的交易 ID 形状；形状不是交易归属/链上成功证明。"""
    if not isinstance(value, str):
        return None
    if re.fullmatch(r"0[xX][0-9a-fA-F]{64}", value):
        return value.lower()
    if re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{80,90}", value):
        return value
    return None


def _padre_ids_correlate(ids, anchor):
    """同节点合法 hash + 至少一个独立锚正向匹配；任何已知锚冲突均拒绝。"""
    if not ids or not _transaction_id_value(ids.get("txHash")):
        return False
    positive = False
    for key in ("orderId", "txHash"):
        expected, observed = anchor.get(key), ids.get(key)
        if expected is None or observed is None:
            continue
        if key == "txHash":
            expected, observed = (
                _transaction_id_value(expected),
                _transaction_id_value(observed),
            )
            if expected is None or observed is None:
                return False
        if str(expected) != str(observed):
            return False
        positive = True
    return positive


def _padre_ws_ids(payload):
    """与 _padre_ws 共用同一 DONE 节点定位——hash/orderId 只从该节点取；
    无 DONE 节点的帧不提供任何 id/hash（兄弟节点的 hash 不得拼接给 DONE 节点，
    成功节点 hash=B 而腿挂 sibling 的 A = 跨交易拼接）。"""
    obj = _decode_ws(payload)
    if obj is None:
        return {}
    node = _padre_done_node(obj)
    if node is None:
        return {}
    out = {}
    hashes = set()
    for key in _PADRE_HASH_KEYS:
        value = node.get(key)
        if value is None or value == "":
            continue
        value = _transaction_id_value(value)
        if value is None:
            return None  # 畸形/互相矛盾的同 entry 字段 → 整帧拒收
        hashes.add(value)
    if len(hashes) != 1:
        return None
    out["txHash"] = next(iter(hashes))
    for k in ("orderId", "order_id", "oid"):
        if node.get(k):
            out["orderId"] = node[k]
            break
    return out


_BINANCE_BIZ_RE = re.compile(
    r"^(WEB3_DEX_.*_ORDER_CHANGE|DEX_ALL_ORDER|marketOrderInfo)$"
)

# 同一 content entry 的 schema hash 字段集合（与 binance-ws.mjs 同四键）
_BINANCE_HASH_KEYS = ("orderTxId", "txHash", "signature", "txId")


def _binance_entry_hashes(content):
    """同一 content entry 的全部 schema hash 字段归一（0x 前缀大小写归一；base58
    签名保大小写）。与 scripts/lib/binance-ws.mjs anchorMatchVerdict /
    extractOrderHistoryHash 同律（python 侧重写，非 import）——同节点多 hash 字段
    必须归一一致；>1 个不同值 = 帧自相矛盾，fail-closed 不猜。"""
    vals = set()
    for k in _BINANCE_HASH_KEYS:
        v = content.get(k)
        if isinstance(v, str) and v:
            vals.add(v.lower() if v[:2].lower() == "0x" else v)
    return vals


def _binance_frames(payload):
    """WS 帧归一合同：**只取第一个平衡 JSON 对象**（_decode_ws：JSON → msgpack →
    nbstream 式二进制信封 utf8 后首个平衡 {...}；信封内其余 JSON 段不解析不产出）。"""
    obj = _decode_ws(payload)
    return [obj] if isinstance(obj, dict) else []


def _binance_ws(payload, leg):
    for obj in _binance_frames(payload):
        data = obj.get("data") if isinstance(obj.get("data"), dict) else None
        content = data.get("content") if isinstance(data.get("content"), dict) else None
        if not data or not content:
            continue
        if not _BINANCE_BIZ_RE.match(str(data.get("bizKey") or "")):
            continue
        if str(content.get("status")) != "FINISHED":
            continue
        if len(_binance_entry_hashes(content)) > 1:
            continue  # 同 entry hash 归一不一致——帧自相矛盾，不得凭锚匹配充成功
        oid = content.get("orderId")
        cid = content.get("clientOrderId")
        # FINISHED 帧必须正向等于请求/响应锚的
        # orderId/clientOrderId——腿锚由 _AnchorView 供给，帧自带 id 先写入腿再
        # 自证关联不算数；缺 id 或无锚的 FINISHED 不得凭时间窗充数（陈旧重放假成功）。
        if leg.get("orderId") and oid and str(oid) == str(leg.get("orderId")):
            return True
        if (
            leg.get("clientOrderId")
            and cid
            and str(cid) == str(leg.get("clientOrderId"))
        ):
            return True
    return False


def _binance_ws_ids(payload):
    """返回 ids dict；**None = 整帧拒收**（任一 content entry 的 schema hash
    字段归一不一致——帧自相矛盾，调用方整帧弃用，成功判定同弃）。"""
    out = {}
    for obj in _binance_frames(payload):
        data = obj.get("data") if isinstance(obj.get("data"), dict) else None
        content = data.get("content") if isinstance(data.get("content"), dict) else None
        if not data or not content:
            continue
        if len(_binance_entry_hashes(content)) > 1:
            return None  # 归一不一致 → 整帧拒收
        # 归一已校验一致——以下首见即代表全部同值字段
        # PENDING 帧的 orderTxId = hash 首见（PENDING≠成功，只取 hash）
        for hk in _BINANCE_HASH_KEYS:
            if content.get(hk) and not out.get("txHash"):
                out["txHash"] = content[hk]
        if content.get("orderId") and not out.get("orderId"):
            out["orderId"] = content["orderId"]
        if content.get("clientOrderId") and not out.get("clientOrderId"):
            out["clientOrderId"] = content["clientOrderId"]
        bcid = content.get("binanceChainId")
        if bcid is not None and not out.get("chain"):
            c = CHAIN_ID_TO_NAME.get(str(bcid)) or CHAIN_ID_TO_NAME.get(bcid)
            if c:
                out["chain"] = c
    return out


def _fomo_relay_gate(payload, leg):
    """Relay success gate for an execution-bound Robinhood order, never F-SOL/Mobula.

    None = every check passes. Otherwise the first failing check as a fixed label
    (v10.23 diagnostics only: `relayWsFrames.successGateFail`, never a success input).
    """
    obj = _decode_ws(payload)
    if not isinstance(obj, dict) or obj.get("event") != "request.status.updated":
        return "not-status-updated"
    if leg.get("orderRequestSource") != "fomo-solana-execution":
        return "leg-not-execution"
    if not leg.get("_fomoRelayFrozen"):
        return "leg-not-relay-frozen"
    d = obj.get("data") if isinstance(obj.get("data"), dict) else {}
    if str(d.get("status") or "").lower() != "success":
        return "status-not-success"
    rid = d.get("requestId")
    if not isinstance(rid, str) or not re.fullmatch(r"0[xX][0-9a-fA-F]{64}", rid):
        return "request-id-invalid"
    if not leg.get("orderId") or rid.lower() != str(leg.get("orderId")).lower():
        return "request-id-mismatch"
    try:
        if int(d.get("destinationChainId")) != 4663:
            return "destination-chain"
    except (TypeError, ValueError):
        return "destination-chain"
    hashes = d.get("txHashes")
    if not isinstance(hashes, list) or not hashes or not _transaction_id_value(hashes[0]) or not str(hashes[0]).lower().startswith("0x"):
        return "fill-hash-invalid"
    published = obj.get("publishedAt")
    if isinstance(published, bool) or not isinstance(published, (int, float)):
        return "published-at-missing"
    wall = leg.get("tOrderOutWallMs")
    if not isinstance(wall, (int, float)):
        return "execution-wall-missing"
    if published < wall - 5000:
        return "published-at-stale"
    return None


def _fomo_relay_success(payload, leg):
    return _fomo_relay_gate(payload, leg) is None


def _fomo_ws(payload, leg):
    return _fomo_relay_success(payload, leg)


def _fomo_ws_frame_fresh(payload, leg, ids):
    # Apply the complete success gate before any frame-provided hash/chain can settle.
    return _fomo_relay_success(payload, leg)


def _fomo_status_success_replaceable(platform, leg, ids):
    """v10.26 (caller holds STORE.lock): may this Relay WS unit replace the leg's success?

    Only the Relay WS success is a push signal; a `fomo-status-http` adoption is a diagnostic
    and must not block it. True only when the leg's current success came from the status poll
    and this unit's fill hash is the leg's own txHash, i.e. the frame already passed routing,
    the full Relay gate, the leg-conflict check and cross-leg dedup, and the receipt poll was
    claimed with that hash. Every other adopted success (a Relay WS success, `fomo-swaps-rest`,
    any OKX/GMGN/Padre/Binance leg) stays frozen.
    """
    if platform != "fomo":
        return False
    if (leg.get("successEvidence") or {}).get("channel") != "fomo-status-http":
        return False
    tx = _transaction_id_value(ids.get("txHash"))
    h = leg.get("txHash")
    return bool(tx and h and _ident_norm("txHash", h) == _ident_norm("txHash", tx))


def _fomo_ws_ids(payload):
    obj = _decode_ws(payload)
    if not isinstance(obj, dict):
        return {}
    d = obj.get("data") if isinstance(obj.get("data"), dict) else {}
    out = {}
    rid = d.get("requestId")
    if isinstance(rid, str) and re.fullmatch(r"0[xX][0-9a-fA-F]{64}", rid):
        out["orderId"] = rid.lower()
    txh = d.get("txHashes")
    if isinstance(txh, list) and txh and isinstance(txh[0], str) and re.fullmatch(r"0[xX][0-9a-fA-F]{64}", txh[0]):
        out["txHash"] = txh[0].lower()
    try:
        if int(d.get("destinationChainId")) == 4663:
            out["chain"] = "robinhood"
    except (TypeError, ValueError):
        pass
    return out


RULES = {
    "okx": {
        "match_order": lambda h, p, m: (
            h == "web3.okx.com"
            and m == "POST"
            and re.search(r"/priapi/v6/dx/trade/multi/(batch)?[Bb]roadcast", p)
            is not None
        ),
        "extract_ids": _okx_resp_ids,
        "ws_hosts": ("wsdexpri.okx.com",),
        # 逐 entry 单元解析取代首-entry-only 的 ws_success/ws_ids
        "ws_entries": _okx_ws_entries,
        "extract_chain": _chain_from_text,
    },
    "gmgn": {
        "match_order": lambda h, p, m: (
            h == "gmgn.ai"
            and m == "POST"
            and ("swap_batch_order" in p or "/txproxy/v2/send_transaction" in p)
        ),
        "extract_ids": _gmgn_resp_ids,
        "ws_hosts": ("ws.gmgn.ai",),
        "ws_entries": _gmgn_ws_entries,
        "extract_chain": _chain_from_text,
    },
    "padre": {
        # 下单走 WS msgpack（方法串未钉死）——出站时刻用次优 HTTP：Turnkey 签名调用。
        # Turnkey ActivityResponse 不含订单/交易身份 → 无独立锚 → sign 腿
        # 结构上不可晋升（HK-L1a′ 暂不可观测）；DONE 门/新鲜度门保留给未来锚源。
        "match_order": lambda h, p, m: (
            h == "api.turnkey.com"
            and m == "POST"
            and "/public/v1/submit/sign_raw_payload" in p
        ),
        "extract_ids": _padre_resp_ids,
        "ws_hosts": (
            "backend3.padre.gg",
            "backend.padre.gg",
            "backend2.padre.gg",
            "txn-service.padre.gg",
        ),
        "ws_success": _padre_ws,
        "ws_ids": _padre_ws_ids,
        "extract_chain": _chain_from_text,
        # 无可用的请求/响应交易身份时保留缺失，不以源时间新鲜自证关联。
        # ws_frame_fresh 在 ids 写入腿之前校验独立锚与源时间。
        "ws_frame_fresh": _padre_frame_fresh,
    },
    "binance": {
        "match_order": lambda h, p, m: (
            m == "POST"
            and "/bapi/defi/v2/private/wallet-direct/web-dex/place-order" in p
        ),
        "extract_ids": _binance_resp_ids,
        "ws_hosts": (
            "nbstream.binance.com",
            "web3-stream.binance.com",
            "data-stream.binance.vision",
            "stream.binance.com",
        ),
        "ws_success": _binance_ws,
        "ws_ids": _binance_ws_ids,
        "extract_chain": _chain_from_text,
    },
    "fomo": {
        # /swaps/v3 is quote/transaction construction only. Execution transports are
        # classified separately by _fomo_execution_request and never alias /swaps/v2*.
        "match_order": lambda h, p, m: (
            h == "prod-api.fomo.family" and p == "/swaps/v3" and m == "POST"
        ),
        "extract_ids": _fomo_resp_ids,
        "ws_hosts": ("ws.relay.link",),
        "ws_success": _fomo_ws,
        "ws_ids": _fomo_ws_ids,
        "ws_frame_fresh": _fomo_ws_frame_fresh,
        "extract_chain": _chain_from_text,
    },
}


def _jsonrpc(url, method, params, timeout=10):
    body = json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    ).encode()
    # 默认 Python-urllib UA 被 robinhood RPC 403（HK 出证实测）；换显式 UA 即通
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "content-type": "application/json",
            "User-Agent": "speedex-hk-timing/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode()).get("result")


class RpcHttpError(RuntimeError):
    """非 200 HTTP 应答（保留 status 供链头轮询识别 429 退避）；文案同旧版 `rpc http N`。"""

    def __init__(self, status):
        super().__init__(f"rpc http {status}")
        self.status = status


def _http_status(exc):
    """异常携带的 HTTP 状态码（RpcHttpError.status / urllib HTTPError.code）；无则 None。"""
    for attr in ("status", "code"):
        v = getattr(exc, attr, None)
        if type(v) is int:
            return v
    return None


# ── 链头采样节拍（2026-10-07 v10.5，batch 1791324021620-3y0e1 审计）──
# EVM 链头 WS newHeads 在主 RPC 静默失败 → 实际全靠 500ms 轮询，样本龄达 ~670ms；
# Robinhood 出块 ~45–100ms，t+N 被抬高至多 ~10 块。轮询改为按链节拍（固定频率，扣除
# 本轮 rtt），RH/Arc 200ms、BSC 保持 500ms；快照 intervalMs 按链如实上报。
# 5 req/s/chain 公共 RPC 限额：200ms 恰为上限，出错/429 指数退避（429 起步更高）。
HEAD_POLL_INTERVAL_S = {"bsc": 0.5, "robinhood": 0.2, "arc": 0.2, "solana": 0.5}
HEAD_POLL_DEFAULT_INTERVAL_S = 0.5
HEAD_POLL_BACKOFF_MAX_S = 5.0
HEAD_POLL_429_FLOOR_S = 1.0
# WS newHeads 端点：主 RPC 先试，再试 rpcFallbacks 中「同 host/path 已知说 WSS」的提供方
# （数据驱动、保守：只认下列 host 后缀；其余 HTTP-only 端点不臆造 wss）。端点混用安全——
# add() 的 hash/parentHash（Solana parent slot）连续性检查跨端点同样生效。
HEAD_WS_PROVIDER_SUFFIXES = ("publicnode.com", "blxrbdn.com")
HEAD_WS_RETRY_S = 0.5  # 同一轮内换下一个端点前的间隔
# v10.16：主 RPC 拒绝 WSS 升级的链——已知 WSS 后备排在主端点之前（主端点留作最后一档）
HEAD_WS_FALLBACK_FIRST = frozenset({"robinhood"})
HEAD_WS_CYCLE_BACKOFF_S = (2.0, 30.0)  # 整轮端点都失败后的退避（起步, 上限）
HEAD_WS_STALL_S = 10.0  # 已订阅却无通知超过此值 → 视为失效换端点
# v10.17：EVM 头块龄上限（墙钟 − 块时间）。BSC 有毫秒时间戳；其余 EVM 链整秒（下取整，最多多算 ~1s）。
HEAD_MAX_BLOCK_AGE_MS = {"bsc": 2000}
HEAD_MAX_BLOCK_AGE_DEFAULT_MS = 3000
HEAD_WS_STALE_RECONNECT = 8  # 同一 ws 会话连续陈旧帧数 → 断开重连


def _evm_block_ts_ms(chain, header):
    """EVM 头的块时间（ms）；缺失/非法 → None。BSC 自 Lorentz（BEP-520）mixHash 为零前缀毫秒 0–999。"""
    try:
        ts = int(header["timestamp"], 16) * 1000
    except (TypeError, ValueError, KeyError):
        return None
    if chain == "bsc":
        try:
            ms = int(header.get("mixHash") or "0x0", 16)
        except (TypeError, ValueError):
            ms = 0
        if 0 <= ms < 1000:
            ts += ms
    return ts


def _head_poll_interval_s(chain):
    return HEAD_POLL_INTERVAL_S.get(chain, HEAD_POLL_DEFAULT_INTERVAL_S)


def _head_poll_delay_s(chain, fails, status=None):
    """下一轮轮询前的等待：无失败 = 节拍；连续失败 = 节拍×2^n（429 起步 ≥1s），封顶。"""
    base = _head_poll_interval_s(chain)
    if fails <= 0:
        return base
    delay = base * (2 ** min(fails, 8))
    if status == 429:
        delay = max(delay, HEAD_POLL_429_FLOOR_S * (2 ** min(fails - 1, 8)))
    return min(delay, HEAD_POLL_BACKOFF_MAX_S)


def _ws_url(http_url):
    if http_url.startswith("https://"):
        return "wss://" + http_url[len("https://"):]
    if http_url.startswith("http://"):
        return "ws://" + http_url[len("http://"):]
    return None


def _host_of(url):
    from urllib.parse import urlsplit

    try:
        return urlsplit(url).hostname or "?"
    except Exception:
        return "?"


def _head_ws_urls(chain):
    """主 RPC 的 ws 形 + 已知 WSS 提供方的 fallback；去重、保序。HEAD_WS_FALLBACK_FIRST 链主端点排最后。"""
    spec = CHAINS[chain]
    out = []
    primary = _ws_url(spec["rpc"])
    if primary and chain not in HEAD_WS_FALLBACK_FIRST:
        out.append(primary)
    for u in spec.get("rpcFallbacks", []):
        host = _host_of(u)
        if not any(
            host == sfx or host.endswith("." + sfx) for sfx in HEAD_WS_PROVIDER_SUFFIXES
        ):
            continue
        w = _ws_url(u)
        if w and w not in out:
            out.append(w)
    if primary and primary not in out:
        out.append(primary)
    return out


def _ws_err_class(exc):
    """有界、无 secret 的错误摘要：异常类名 + 可得的 HTTP 状态码（不带消息体/头）。"""
    name = type(exc).__name__
    status = _http_status(exc)
    if status is None:
        resp = getattr(exc, "response", None)
        status = getattr(resp, "status_code", None) if resp is not None else None
    return f"{name}:{status}" if type(status) is int else name


class KeepAliveJsonRpc:
    """Keep-alive JSON-RPC client for the head poller.

    单次 urlopen 每轮新建 TCP+TLS（HK→RPC 实测 250–1000ms/轮），批量采集窗口内
    轮询线程被事件流量挤压时无法维持 ~1s 节拍（2026-09-12 iyqzt RH 链头样本在
    锚点 5–23s 陈旧、超 maxAgeMs=2000 → 整腿 round-reference-unverified）。
    keep-alive 复用连接把单轮压到 ~30–100ms：轮询循环在事件流量缝隙的 CPU 片内
    即可完成。连接级错误 → 下次调用重建；UA 与 _jsonrpc 一致（robinhood 403 规避）。
    """

    def __init__(self, url, timeout=1.5, user_agent="speedex-hk-timing/1.0"):
        from urllib.parse import urlsplit

        self._parts = urlsplit(url)
        self.timeout = timeout
        self.user_agent = user_agent
        self._conn = None

    def _connect(self):
        if self._parts.scheme != "https":
            raise ValueError("keep-alive rpc only supports https")
        self._conn = http.client.HTTPSConnection(
            self._parts.netloc, timeout=self.timeout
        )

    def __call__(self, method, params, timeout=None):
        body = json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        )
        headers = {"content-type": "application/json", "User-Agent": self.user_agent}
        path = self._parts.path or "/"
        for attempt in range(2):
            try:
                if self._conn is None:
                    self._connect()
                self._conn.timeout = timeout if timeout is not None else self.timeout
                self._conn.request("POST", path, body=body, headers=headers)
                r = self._conn.getresponse()
                data = r.read()
                if r.status != 200:
                    raise RpcHttpError(r.status)
                return json.loads(data.decode()).get("result")
            except RpcHttpError:
                # HTTP 层拒绝（含 429）不立即重试——重试只会加倍打限流端点；由调用方退避
                raise
            except Exception:
                try:
                    if self._conn is not None:
                        self._conn.close()
                except Exception:
                    pass
                self._conn = None
                if attempt == 1:
                    raise
        return None


class ChainHeadWindow:
    """Read-only, bounded head observations owned by one active capture window.

    No network is started by Store/tests. Control /mark explicitly starts this
    collector. Hook snapshots only consult samples received before hook entry.
    """

    def __init__(self, rpc_call=_jsonrpc, connect=ws_connect, clock=None, wall_clock=None):
        self.rpc_call = rpc_call
        self.connect = connect
        self.clock = clock or (lambda: _mono_ms())
        # v10.17：块龄门只用墙钟（块时间是墙钟域）；observedTs 仍是单调钟
        self.wall_clock = wall_clock or (lambda: time.time() * 1000)
        self.lock = threading.Lock()
        self.run_id = None
        self.samples = {}
        self.stop = threading.Event()
        self.sockets = []
        self.threads = []
        self.expiry = None
        # keep-alive 轮询客户端（per-chain 懒建；注入 rpc_call 时尊重注入，不建）
        self._ka = {}
        # 轮询可观测：成功/失败/末次错误（/health.diag.headPoll 透出，2026-09-12 head-v4）
        self.diag = {
            "pollOk": defaultdict(int),
            "pollFail": defaultdict(int),
            "lastErr": {},
            # v10.5：节拍/退避/限流可观测
            "intervalMs": {},
            "backoffMs": {},
            "rateLimited": defaultdict(int),
            "pollBehind": defaultdict(int),
            # v10.15（AG-3 B）：多源 Solana ws-head 中被丢弃的落后/重复 slot 通知数，与各源领先次数
            "wsBehind": defaultdict(int),
            "wsLead": defaultdict(int),
            # v10.17：块龄超限被丢弃的 EVM 头（ws + 轮询）
            "headStale": defaultdict(int),
        }
        # v10.5：WS newHeads 可观测（原先失败静默吞掉）。只记 host + 异常类名/状态码，
        # 计数有界（每链固定键），无 URL query/消息体/头。
        self.ws_diag = {
            "attempts": defaultdict(int),
            "subscribed": defaultdict(int),
            "fail": defaultdict(int),
            "lastErr": {},
            "active": {},
        }
        # v10.15（Kimi review）：每链当前已订阅的 ws 源 host 集——多源时单个源断开不得清掉他源仍在推的头
        self.ws_live = defaultdict(set)

    def diag_snapshot(self):
        with self.lock:
            return {
                "pollOk": dict(self.diag["pollOk"]),
                "pollFail": dict(self.diag["pollFail"]),
                "lastErr": dict(self.diag["lastErr"]),
                "intervalMs": dict(self.diag["intervalMs"]),
                "backoffMs": dict(self.diag["backoffMs"]),
                "rateLimited": dict(self.diag["rateLimited"]),
                "pollBehind": dict(self.diag["pollBehind"]),
                "wsBehind": dict(self.diag["wsBehind"]),
                "wsLead": dict(self.diag["wsLead"]),
                "headStale": dict(self.diag["headStale"]),
            }

    def ws_diag_snapshot(self):
        with self.lock:
            return {
                "attempts": dict(self.ws_diag["attempts"]),
                "subscribed": dict(self.ws_diag["subscribed"]),
                "fail": dict(self.ws_diag["fail"]),
                "lastErr": dict(self.ws_diag["lastErr"]),
                "active": dict(self.ws_diag["active"]),
            }

    def _ws_fail(self, chain, host, reason):
        with self.lock:
            self.ws_diag["fail"][chain] += 1
            self.ws_diag["lastErr"][chain] = f"{host}: {reason}"[:120]
            self.ws_live[chain].discard(host)
            self.ws_diag["active"][chain] = ",".join(sorted(self.ws_live[chain])) or None

    def _poll_call(self, chain, method, params):
        """单次轮询调用：默认走 keep-alive 客户端；测试注入 rpc_call 时走注入。"""
        if self.rpc_call is not _jsonrpc:
            return self.rpc_call(CHAINS[chain]["rpc"], method, params, timeout=1.5)
        client = self._ka.get(chain)
        if client is None:
            client = KeepAliveJsonRpc(CHAINS[chain]["rpc"], timeout=1.5)
            self._ka[chain] = client
        return client(method, params)

    def close(self):
        self.stop.set()
        if self.expiry is not None:
            self.expiry.cancel()
        with self.lock:
            sockets = list(self.sockets)
        for ws in sockets:
            try:
                ws.close()
            except Exception:
                pass
        for thread in self.threads:
            thread.join(timeout=2)

    def start(self, run_id, chains):
        self.run_id = run_id
        self.expiry = threading.Timer(MARK_TTL_S, self.close)
        self.expiry.daemon = True
        self.expiry.start()
        for chain in chains:
            if chain not in CHAINS:
                continue
            self.samples[chain] = deque(maxlen=512)
            # v10.15（AG-3 选项 B，owner 2026-10-22）：Solana 对每个已登记 WSS 源各开一条 slotSubscribe，
            # 取最高 slot——公共 api.mainnet-beta 流间歇落后 20–39 slot 却不断线（HK 实测），按失败换源的
            # 单源轮换会一直吃滞后流。EVM 维持单源 + 失败轮换。
            if chain == "solana" and self.connect is not None:
                jobs = [(self._ws_fixed, (chain, url)) for url in _head_ws_urls(chain)]
            else:
                jobs = [(self._ws, (chain,))]
            jobs.append((self._poll, (chain,)))
            for worker, args in jobs:
                thread = threading.Thread(target=worker, args=args, daemon=True)
                self.threads.append(thread)
                thread.start()

    def add(self, chain, result, source, sent=None, origin=None):
        """接受/丢弃一个链头。返回 'ok'（入缓冲）、'stale'（v10.17 块龄超限）、'behind'（低于已缓冲头）或 None（无效/关窗）。"""
        sol = chain == "solana"
        try:
            height = (
                result.get("slot")
                if sol and isinstance(result, dict)
                else result
                if sol
                else int(result["number"], 16)
            )
            block_hash = None if sol else result["hash"]
            if (
                type(height) is not int
                or height < 0
                or (not sol and not re.fullmatch(r"0x[0-9a-fA-F]{64}", block_hash))
            ):
                return
            # Solana 在 processed 承诺下无区块 hash——slotSubscribe 的 parent 槽位是
            # 唯一的分叉连续性证据；getSlot 轮询是裸整数（无 parent，同今的降级回退：
            # 无连续性证据即不判冲突）。
            parent = None
            if sol and isinstance(result, dict):
                p = result.get("parent")
                if type(p) is int and p >= 0:
                    parent = p
        except (TypeError, ValueError, KeyError):
            return None
        block_ts = None if sol else _evm_block_ts_ms(chain, result)
        stale = block_ts is not None and self.wall_clock() - block_ts > HEAD_MAX_BLOCK_AGE_MS.get(
            chain, HEAD_MAX_BLOCK_AGE_DEFAULT_MS
        )
        at = self.clock()
        with self.lock:
            if self.stop.is_set() or chain not in self.samples:
                return None
            if stale:
                self.diag["headStale"][chain] += 1
                return "stale"
            buf = self.samples[chain]
            previous = buf[-1] if buf else None
            # v10.11（2026-10-08 9u757 RH 实证）：轮询读数低于已缓冲最新高度 = 该 RPC 节点 latest 滞后
            # （Robinhood 公共节点系统性落后 7–9 块），不是分叉——丢弃，绝不清缓冲后以旧高度作链头。
            if source == "rpc-poll" and previous and height < previous["height"]:
                self.diag["pollBehind"][chain] += 1
                return "behind"
            # v10.17（c0u66 BSC）：EVM ws 头低于已缓冲最新高度 = 该流落后，不是分叉——丢弃计数，不清缓冲。
            if not sol and source == "ws-head" and previous and height < previous["height"]:
                self.diag["wsBehind"][chain] += 1
                return "behind"
            # v10.15（AG-3 B，多源 Solana）：ws slot 低于已接受头 = 该源落后，不是回退——丢弃计数；同 slot
            # 再到（他源，parent 相同/未知）= 重复，首到为准。同 slot 异 proven parent 仍落入下方分叉清空。
            if (
                sol
                and source == "ws-head"
                and previous
                and (
                    height < previous["height"]
                    or (
                        height == previous["height"]
                        and (
                            parent is None
                            or previous.get("parent") is None
                            or parent == previous["parent"]
                        )
                    )
                )
            ):
                self.diag["wsBehind"][chain] += 1
                return "behind"
            # A regression/conflicting head breaks continuity; never select a
            # pre-fork buffered head for a later hook. Solana heads carry no hash —
            # the parent slot is the continuity link: same height with a different
            # proven parent is a fork (clears, mirroring the EVM hash/parentHash rule).
            # v10.14（2026-10-22，speedex AG-2 同步）：更高 slot 的 parent 不是上一头 = 跳过
            # （漏通知，或 Alpenglow 下候选 slot 开始后被跳过），不是分叉——slot 号单调，旧样本
            # 仍是有效 slot 刻度，不清缓冲。高度回退仍清（上面 height < previous）。
            if previous and (
                height < previous["height"]
                or (height == previous["height"] and block_hash != previous["hash"])
                or (
                    not sol
                    and height == previous["height"] + 1
                    and result.get("parentHash", "").lower() != previous["hash"].lower()
                )
                or (
                    sol
                    and parent is not None
                    and height == previous["height"]
                    and previous.get("parent") is not None
                    and previous["parent"] != parent
                )
            ):
                buf.clear()
            buf.append(
                {
                    "height": height,
                    "hash": block_hash,
                    "parent": parent,
                    "observedTs": at,
                    "source": source,
                    "roundtripMs": None if sent is None else at - sent,
                    **({"wsOrigin": origin} if sol and origin else {}),
                }
            )
            if sol and origin and source == "ws-head":
                self.diag["wsLead"][f"{chain}|{origin}"] += 1
        return "ok"

    def snapshot(self, run_id, at):
        with self.lock:
            if self.run_id != run_id or self.stop.is_set():
                return {}
            out = {}
            for chain, buf in self.samples.items():
                sample = next((x for x in reversed(buf) if x["observedTs"] <= at), None)
                base = {
                    "version": 1,
                    "chain": chain,
                    "epoch": run_id,
                    "anchor": "proxy-order-request",
                    "vantage": "hk",
                    "commitment": "processed" if chain == "solana" else "latest",
                    "anchorTs": at,
                    "clockErrorMs": 0,
                    "intervalMs": int(round(_head_poll_interval_s(chain) * 1000)),
                    "maxAgeMs": 2000,
                }
                if sample:
                    age = at - sample["observedTs"]
                    out[chain] = {
                        **base,
                        **sample,
                        "sampleAgeMs": age,
                        "status": "ok" if age <= 2000 else "stale-head",
                    }
                else:
                    out[chain] = {**base, "status": "no-pre-anchor-head"}
            return out

    def _poll_once(self, chain):
        """一轮轮询（ws-head 新鲜时跳过）。返回 (ok, http_status)；ok=None 表示跳过。"""
        with self.lock:
            buf = self.samples[chain]
            fresh = bool(
                buf
                and buf[-1]["source"] == "ws-head"
                and self.clock() - buf[-1]["observedTs"] < 1000
            )
        if fresh:
            return None, None
        sent = self.clock()
        try:
            sol = chain == "solana"
            result = self._poll_call(
                chain,
                "getSlot" if sol else "eth_getBlockByNumber",
                [{"commitment": "processed"}] if sol else ["latest", False],
            )
            self.add(chain, result, "rpc-poll", sent)
            with self.lock:
                self.diag["pollOk"][chain] += 1
            return True, None
        except Exception as e:
            status = _http_status(e)
            with self.lock:
                self.diag["pollFail"][chain] += 1
                if status == 429:
                    self.diag["rateLimited"][chain] += 1
                self.diag["lastErr"][chain] = f"{type(e).__name__}: {str(e)[:80]}"
            return False, status

    def _poll(self, chain):
        interval = _head_poll_interval_s(chain)
        with self.lock:
            self.diag["intervalMs"][chain] = int(round(interval * 1000))
            self.diag["backoffMs"][chain] = 0
        fails = 0
        while not self.stop.is_set():
            began = time.monotonic()
            ok, status = self._poll_once(chain)
            if ok is False:
                fails += 1
            else:
                # 成功或因 WS 头新鲜而跳过（未发请求、无限速压力）均清零退避——否则 WS 恢复后
                # 再断时首轮轮询会被旧退避拖到 ≤5s，样本龄可能越过 EU 2000ms 门（Kimi v10.5 审查）。
                fails = 0
            delay = _head_poll_delay_s(chain, fails, status)
            with self.lock:
                self.diag["backoffMs"][chain] = (
                    int(round(delay * 1000)) if fails else 0
                )
            # 固定频率：节拍扣除本轮耗时（rtt 超节拍则立即下一轮——串行，速率 ≤ 1/rtt）；
            # 退避期不扣除，完整等待。
            wait = max(0.0, delay - (time.monotonic() - began)) if not fails else delay
            self.stop.wait(wait)

    def _ws(self, chain):
        if self.connect is None:
            return
        urls = _head_ws_urls(chain)
        if not urls:
            return
        idx = 0
        cycle_fails = 0
        while not self.stop.is_set():
            url = urls[idx]
            host = _host_of(url)
            got_frame = self._ws_session(chain, url, host)
            if self.stop.is_set():
                break
            if got_frame:
                # 曾正常出头后断开：从首选端点（urls[0]；v10.16 RH 为 publicnode）重新开始，退避清零
                idx, cycle_fails = 0, 0
                self.stop.wait(HEAD_WS_RETRY_S)
                continue
            idx = (idx + 1) % len(urls)
            if idx == 0:
                cycle_fails += 1
                lo, hi = HEAD_WS_CYCLE_BACKOFF_S
                self.stop.wait(min(hi, lo * (2 ** min(cycle_fails - 1, 8))))
            else:
                self.stop.wait(HEAD_WS_RETRY_S)

    def _ws_fixed(self, chain, url):
        """v10.15：单一端点常驻订阅（多源 Solana 用）——断开/失败只重连本端点，退避与轮换模式同参。"""
        host = _host_of(url)
        fails = 0
        while not self.stop.is_set():
            got_frame = self._ws_session(chain, url, host)
            if self.stop.is_set():
                break
            if got_frame:
                fails = 0
                self.stop.wait(HEAD_WS_RETRY_S)
            else:
                fails += 1
                lo, hi = HEAD_WS_CYCLE_BACKOFF_S
                self.stop.wait(min(hi, lo * (2 ** min(fails - 1, 8))))

    def _ws_session(self, chain, url, host):
        """单个端点的一次订阅会话。返回是否收到过有效通知；失败/静默一律记 headWs 诊断。"""
        sol = chain == "solana"
        got_frame = False
        with self.lock:
            self.ws_diag["attempts"][chain] += 1
        try:
            with self.connect(url, open_timeout=2, close_timeout=1) as ws:
                with self.lock:
                    self.sockets.append(ws)
                try:
                    ws.send(
                        json.dumps(
                            {
                                "jsonrpc": "2.0",
                                "id": 1,
                                "method": "slotSubscribe" if sol else "eth_subscribe",
                                "params": [] if sol else ["newHeads"],
                            }
                        )
                    )
                    subscription = None
                    last_progress = time.monotonic()
                    reason = None
                    stale_run = 0
                    while not self.stop.is_set():
                        if time.monotonic() - last_progress > HEAD_WS_STALL_S:
                            reason = "stall" if subscription is not None else "no-subscribe-ack"
                            break
                        try:
                            msg = json.loads(ws.recv(timeout=1))
                        except TimeoutError:
                            continue
                        if not isinstance(msg, dict):
                            continue
                        if msg.get("id") == 1:
                            if msg.get("error"):
                                err = msg.get("error")
                                code = err.get("code") if isinstance(err, dict) else None
                                reason = (
                                    f"subscribe-error:{code}"
                                    if type(code) is int
                                    else "subscribe-error"
                                )
                                break
                            subscription = msg.get("result")
                            last_progress = time.monotonic()
                            with self.lock:
                                self.ws_diag["subscribed"][chain] += 1
                                self.ws_live[chain].add(host)
                                self.ws_diag["active"][chain] = ",".join(sorted(self.ws_live[chain]))
                        elif (
                            subscription is not None
                            and (msg.get("params") or {}).get("subscription")
                            == subscription
                            and msg.get("method")
                            == ("slotNotification" if sol else "eth_subscription")
                        ):
                            verdict = self.add(chain, msg["params"]["result"], "ws-head", origin=host)
                            last_progress = time.monotonic()
                            # v10.17：陈旧帧不算有效通知；连续陈旧 → 断开重连（换流）
                            if verdict == "stale":
                                stale_run += 1
                                if stale_run >= HEAD_WS_STALE_RECONNECT:
                                    reason = "stale-stream"
                                    break
                            else:
                                stale_run = 0
                                got_frame = True
                    if reason is None and not self.stop.is_set():
                        reason = "closed"
                    if reason is not None:
                        self._ws_fail(chain, host, reason)
                finally:
                    with self.lock:
                        if ws in self.sockets:
                            self.sockets.remove(ws)
                        self.ws_live[chain].discard(host)
                        # 窗口运行中某源断开 → active 只留仍订阅的源；正常关窗（stop）保留最后服务源供诊断
                        if not self.stop.is_set():
                            self.ws_diag["active"][chain] = ",".join(sorted(self.ws_live[chain])) or None
                        # 只有该链再无任何已订阅 ws 源时才清空 ws 头（多源时他源仍在推，不得连坐）
                        if (
                            not self.ws_live[chain]
                            and self.samples.get(chain)
                            and self.samples[chain][-1]["source"] == "ws-head"
                        ):
                            self.samples[chain].clear()
        except Exception as e:
            if not self.stop.is_set():
                self._ws_fail(chain, host, _ws_err_class(e))
        return got_frame


HEADS = ChainHeadWindow()
HEAD_CONTROL_LOCK = threading.Lock()


def _start_heads(run_id, manifest):
    global HEADS
    HEADS.close()
    HEADS = ChainHeadWindow()
    legs = (manifest or {}).get("legs") or []
    chains = sorted({x.get("chain") for x in legs if x.get("chain") in CHAINS})
    HEADS.start(run_id, chains or list(CHAINS))


# ── HK 原生探测（/egress + /latency——EU 拉取，不含 EU↔HK 段）──────────────
# 口径与 speedex scripts/lib/platform-ws-latency.mjs 对齐（method 名一致）；
# 失败一律 None——绝不发明数字。


def _probe_http_ping(host, path, timeout=6, conn_cls=None):
    """binance 口径：同一 keep-alive 连接上预热 1 次（丢弃）+ 3 热样本中位数；
    ms=round(rtt/2)，与 EU httpPingRtt 同口径。http.client 显式复用连接
    （body 读空才可复用；urllib/标准库默认每样本新连接，「热」名不副实）。
    失败一律 None。conn_cls 测试注入。"""
    cls = conn_cls or http.client.HTTPSConnection
    try:
        conn = cls(host, timeout=timeout)
        try:

            def once():
                t0 = time.monotonic()
                conn.request(
                    "GET",
                    path,
                    headers={"accept": "*/*", "user-agent": "speedex-hk-probe"},
                )
                r = conn.getresponse()
                r.read()  # 读空 body——连接才可复用（keep-alive）
                return round((time.monotonic() - t0) * 1000)

            once()  # 预热：TCP+TLS 握手吸收在第一次
            samples = sorted(once() for _ in range(3))
            rtt = samples[1]
            return {
                "ms": max(1, round(rtt / 2)),
                "rttMs": rtt,
                "method": "http-ping",
                "at": int(time.time() * 1000),
            }
        finally:
            conn.close()
    except Exception:
        return None


def _probe_https_warm(host, path, timeout=6, conn_cls=None):
    """gmgn 口径（与 EU platform-ws-latency httpsWarmRtt 同律）：同一 keep-alive
    连接预热 1 次（TCP+TLS 握手吸收在第一次）+ 第 2 次热请求整 RTT——ms=rttMs
    **不减半**，method https-warm 如实区分。http.client 显式复用连接（body 读空
    才可复用；标准库 urllib 单次冷连接不算 https-warm）。失败一律 None。
    conn_cls 测试注入。"""
    cls = conn_cls or http.client.HTTPSConnection
    try:
        conn = cls(host, timeout=timeout)
        try:

            def once():
                t0 = time.monotonic()
                conn.request(
                    "GET",
                    path,
                    headers={"accept": "*/*", "user-agent": "speedex-hk-probe"},
                )
                r = conn.getresponse()
                r.read()  # 读空 body——连接才可复用（keep-alive）
                return round((time.monotonic() - t0) * 1000)

            once()  # 预热：握手吸收在第一次
            rtt = once()  # 热连接第二次 ≈ 1×RTT + 服务器处理（EU httpsWarmRtt 同口径）
            return {
                "ms": rtt,
                "rttMs": rtt,
                "method": "https-warm",
                "at": int(time.time() * 1000),
            }
        finally:
            conn.close()
    except Exception:
        return None


def _probe_okx_ws(timeout=6):
    """OKX wsdexpri：text ping|<hex32>|<ts> → pong|<hex>（严格配对）。
    先完成连接握手再单计 ping RTT（与 EU wsPingOnce 同口径）——
    握手不得计入 ping 再除二（会系统性偏大）。"""
    if ws_connect is None:
        return None
    try:
        nonce = hashlib.md5(str(time.monotonic_ns()).encode()).hexdigest()
        with ws_connect(
            "wss://wsdexpri.okx.com/ws/v5/ipublic",
            open_timeout=timeout,
            close_timeout=2,
        ) as ws:
            t0 = time.monotonic()  # 握手完成后才起表
            ws.send(f"ping|{nonce}|{int(time.time() * 1000)}")
            while time.monotonic() - t0 < timeout:
                msg = ws.recv(timeout=max(0.1, timeout - (time.monotonic() - t0)))
                m = re.match(r"^pong\|([0-9a-f]{32})$", str(msg), re.I)
                if m and m.group(1).lower() == nonce:
                    rtt = round((time.monotonic() - t0) * 1000)
                    return {
                        "ms": max(1, round(rtt / 2)),
                        "rttMs": rtt,
                        "method": "ws-ping",
                        "at": int(time.time() * 1000),
                    }
        return None
    except Exception:
        return None


def _probe_padre_ws(timeout=6):
    """Padre _multiplex msgpack [8,id,'/ping/ping',uuid] → [9,id,…]。
    同 OKX：握手不计入 ping。"""
    if ws_connect is None or msgpack is None:
        return None
    try:
        mid = int(time.time() * 1000) % 0x7FFFFFFF
        frame = msgpack.packb([8, mid, "/ping/ping", f"hk-{mid:x}"])
        with ws_connect(
            "wss://backend3.padre.gg/_multiplex", open_timeout=timeout, close_timeout=2
        ) as ws:
            t0 = time.monotonic()  # 握手完成后才起表
            ws.send(frame)
            while time.monotonic() - t0 < timeout:
                msg = ws.recv(timeout=max(0.1, timeout - (time.monotonic() - t0)))
                try:
                    v = msgpack.unpackb(
                        msg if isinstance(msg, bytes) else bytes(msg), raw=False
                    )
                except Exception:
                    continue
                if isinstance(v, list) and len(v) >= 2 and v[0] == 9 and v[1] == mid:
                    rtt = round((time.monotonic() - t0) * 1000)
                    return {
                        "ms": max(1, round(rtt / 2)),
                        "rttMs": rtt,
                        "method": "ws-ping",
                        "at": int(time.time() * 1000),
                    }
        return None
    except Exception:
        return None


def _probe_fomo_ws(timeout=6):
    """FOMO：连接即推 challenge——冷连接全链路（含握手），不减半。"""
    if ws_connect is None:
        return None
    try:
        t0 = time.monotonic()
        with ws_connect(
            "wss://prod-api.fomo.family/ws", open_timeout=timeout, close_timeout=2
        ) as ws:
            while time.monotonic() - t0 < timeout:
                msg = ws.recv(timeout=max(0.1, timeout - (time.monotonic() - t0)))
                if "challenge" in str(msg):
                    rtt = round((time.monotonic() - t0) * 1000)
                    return {
                        "ms": rtt,
                        "rttMs": rtt,
                        "method": "ws-challenge",
                        "at": int(time.time() * 1000),
                    }
        return None
    except Exception:
        return None


_LATENCY_CACHE = {"at": 0, "data": None, "inflight": False}
_LATENCY_TTL_S = 60


def _collect_latency():
    out = {
        "gmgn": _probe_https_warm("gmgn.ai", "/defi/quotation/v1/chains"),
        "okx": _probe_okx_ws(),
        "padre": _probe_padre_ws(),
        "binance": _probe_http_ping("api.binance.com", "/api/v3/ping"),
        "fomo": _probe_fomo_ws(),
        "at": int(time.time() * 1000),
        # vantage 由 /egress 实测 countryCode 推导（hk-proxy/sg-proxy…；
        # 未知 → unknown-proxy），不硬编码 hk-local
        "vantage": _vantage(fetch=True),
    }
    return out


def get_latency():
    now = time.monotonic()
    if _LATENCY_CACHE["data"] and now - _LATENCY_CACHE["at"] < _LATENCY_TTL_S:
        return _LATENCY_CACHE["data"]
    if _LATENCY_CACHE["inflight"]:
        return _LATENCY_CACHE["data"]  # SWR：旧值先回
    _LATENCY_CACHE["inflight"] = True
    try:
        _LATENCY_CACHE["data"] = _collect_latency()
        _LATENCY_CACHE["at"] = time.monotonic()
    finally:
        _LATENCY_CACHE["inflight"] = False
    return _LATENCY_CACHE["data"]


_EGRESS_CACHE = {"at": 0, "data": None}
_EGRESS_TTL_S = 600
# v10.40: background refresh period well inside the TTL (a success always lands before the entry expires) and a
# short, bounded retry after a failed lookup (2/min, far below ip-api's free-tier limit).
_EGRESS_REFRESH_S = _EGRESS_TTL_S / 2
_EGRESS_RETRY_S = 30


def _egress_now():
    """egress 缓存时钟（测试可替换，不动全局 time.monotonic）。"""
    return time.monotonic()


def get_egress():
    if _EGRESS_CACHE["data"] and _egress_now() - _EGRESS_CACHE["at"] < _EGRESS_TTL_S:
        return _EGRESS_CACHE["data"]
    _refresh_egress()
    return _EGRESS_CACHE["data"]


def _refresh_egress():
    """无条件查一次 ip-api；status=success 才写 data/at（at 取查询开始时刻，偏保守）。
    返回是否成功——失败不清旧缓存，读侧按 TTL 自然过期。"""
    now = _egress_now()
    try:
        req = urllib.request.Request(
            "http://ip-api.com/json/?fields=status,country,countryCode,regionName,city,isp,query",
            headers={"user-agent": "speedex-hk-probe"},
        )
        with urllib.request.urlopen(req, timeout=8) as r:
            j = json.loads(r.read().decode())
        if j.get("status") == "success":
            _EGRESS_CACHE["data"] = {
                "ip": j.get("query"),
                "label": " / ".join(
                    x
                    for x in (j.get("country"), j.get("regionName"), j.get("city"))
                    if x
                ),
                "isp": j.get("isp"),
                "countryCode": j.get("countryCode"),  # vantage 推导源
            }
            _EGRESS_CACHE["at"] = now
            return True
    except Exception:
        pass
    return False


def _vantage(fetch=False):
    """采集 vantage 由 /egress 实测 countryCode 推导（'hk-proxy'/'sg-proxy'…），
    未实测/未知 → 'unknown-proxy'——不硬编码 'hk-local'。timeline 拉取路径
    fetch=False 只读缓存（不得为打标签发网）；/latency 路径 fetch=True。"""
    eg = None
    if fetch:
        eg = get_egress()
    elif (
        _EGRESS_CACHE["data"] and _egress_now() - _EGRESS_CACHE["at"] < _EGRESS_TTL_S
    ):
        eg = _EGRESS_CACHE["data"]
    cc = (eg or {}).get("countryCode")
    return (
        f"{cc.strip().lower()}-proxy"
        if isinstance(cc, str) and cc.strip()
        else "unknown-proxy"
    )


def _collection_identity():
    """timeline 自带方法版本与采集环境身份——sidecar 自证采集口径
    （vantage 实测推导不硬编码；method 静态标注 hook 观测点语义，不宣称物理离站）。
    五件身份 vantage/instanceId/addonVersion/mitmproxyVersion/pythonVersion 与
    /health build manifest 同源（client hkTimingEnvironment 取 timeline 优先）。
    另带 captureIdentity——本实例实际生效的采集/解密身份
    （allow_hosts 宿主模式集 + 来源 + 控制面端口），每批持久化，不按当前矩阵反填。"""
    return {
        "method": "hook-observed@v2",
        "vantage": _vantage(),
        "instanceId": INSTANCE_ID,
        "addonVersion": ADDON_VERSION,
        "mitmproxyVersion": _mitmproxy_version(),
        "pythonVersion": platform.python_version(),
        "captureIdentity": _capture_identity(),
    }


def _ctrl_port():
    """控制面监听端口：SPEEDEX_HK_CTRL_PORT 可覆盖（隔离实验 unit 与生产同机并存
    ——speedex-mitm-exp.service 设 18072）；缺省/非法（非有限整数、越界）一律
    回退 8072——绝不因坏 env 崩溃。只读该具名变量，不 dump environ。"""
    raw = os.environ.get("SPEEDEX_HK_CTRL_PORT")
    if raw is None:
        return 8072
    try:
        p = int(str(raw).strip(), 10)
    except Exception:
        return 8072
    return p if 1 <= p <= 65535 else 8072


ALLOW_HOSTS_PREVIEW_MAX_PATTERNS = 16
ALLOW_HOSTS_PREVIEW_MAX_CHARS = 512


def _full_allow_hosts():
    """addon 实际生效的 allow_hosts 宿主模式集全量（mitmdump `--set allow_hosts=…`），不截断。
    优先 mitmproxy `ctx.options.allow_hosts`（真实生效值——含空列表 = 未设白名单
    即全量拦截，如实报告）；addon 无法自观测（非 mitmproxy 环境/选项不可读，
    如离线单测）→ 回退 SPEEDEX_HK_ALLOW_HOSTS env（systemd unit 声明值，来源
    如实标注 'env'）；两者都无 → (None, 'unavailable')——未知不猜。
    返回 (patterns|None, source)。只读 host 正则配置事实，不落凭据、不 dump 其他 env。"""
    try:
        from mitmproxy import ctx  # mitmproxy 运行期注入；离线环境 ImportError

        v = ctx.options.allow_hosts  # 可读即权威（真实生效值优先于 env 声明）
    except Exception:
        v = None
    if v is not None:
        try:
            return [str(p) for p in list(v)], "mitmproxy-options"
        except Exception:
            pass
    raw = os.environ.get("SPEEDEX_HK_ALLOW_HOSTS")
    if isinstance(raw, str) and raw.strip():
        return [raw.strip()], "env"
    return None, "unavailable"


def _effective_allow_hosts():
    """allow_hosts 有界预览 (patterns|None, source)：≤16 条、每条 ≤512 字符。
    有界的理由：captureIdentity 每批随 timeline 持久化、经 /health 透出并进公开投影，
    运维可写的任意长正则不得让每个产物无界增长。预览只供人读，不是范围身份——
    生产 allow_hosts 是一条约 1000 字符的 alternation，第 512 字符之后的增删
    （如 v10.43 加宽）预览看不出；范围身份见 _allow_hosts_digest。"""
    hosts, source = _full_allow_hosts()
    return _allow_hosts_preview(hosts), source


def _allow_hosts_preview(hosts):
    """全量模式列表 → 有界预览（≤16 条、每条 ≤512 字符）；None 原样。"""
    if hosts is None:
        return None
    return [p[:ALLOW_HOSTS_PREVIEW_MAX_CHARS] for p in hosts[:ALLOW_HOSTS_PREVIEW_MAX_PATTERNS]]


def _allow_hosts_digest(hosts):
    """v10.44 全量范围身份：sha256（小写 hex）over UTF-8 的规范 JSON 数组
    json.dumps(全量模式列表, ensure_ascii=False, separators=(",", ":"))——unit 声明值
    `X` 的期望摘要即 sha256('["' + JSON 转义后的 X + '"]')；+ 全量条数与字符总数
    （与预览对照即知是否截断）。未知（None）→ 三者皆 None，不猜。"""
    if hosts is None:
        return {"allowHostsSha256": None, "allowHostsCount": None, "allowHostsChars": None}
    canon = json.dumps(hosts, ensure_ascii=False, separators=(",", ":"))
    return {
        "allowHostsSha256": hashlib.sha256(canon.encode("utf-8")).hexdigest(),
        "allowHostsCount": len(hosts),
        "allowHostsChars": sum(len(p) for p in hosts),
    }


def _capture_identity():
    """采集/解密身份——每批持久化该实例实际生效的 allow_hosts
    宿主模式集（决定哪些平台可被 HK 观测——切换解密模式后历史批不得拿当前配置
    解释）+ 控制面端口（运行事实：实验实例 18072 与生产 8072 可区分）。
    allowHosts = 有界预览（_effective_allow_hosts）；allowHostsSha256/Count/Chars =
    同一次读取的全量值身份（v10.44；预览与摘要同源，不会一读一换）。
    全部配置事实；allowHostsSource 标明证据等级（mitmproxy-options 真实生效值 >
    env unit 声明 > unavailable 未知）。"""
    hosts, source = _full_allow_hosts()
    return {
        "allowHosts": _allow_hosts_preview(hosts),
        "allowHostsSource": source,
        **_allow_hosts_digest(hosts),
        "ctrlPort": _ctrl_port(),
    }


class Store:
    """线程安全状态：mark 窗口 + 每 runId 的 legs 关联态。

    窗口纪律：拒绝多窗并存——mark_open 显式关闭其余开窗；
    关窗（close/TTL/被新窗顶掉）即冻结该 run 全部腿（windowClosed）并撤销
    open_legs 映射：后续 WS 帧不更新、receipt 线程回写丢弃，保留其既有
    incomplete/成功状态不动。建腿原子化：order_in_open_window 把
    rid 选取+开窗复验+事件/腿写入放进同一 lock 临界区——关窗后到达的下单请求
    一律拒绝（diag['orderReqNoWindow'] 计数）。内存有界：完成的 run 超
    RETENTION_RUNS 即回收（timeline 标 gone），活动 poller 腿 pin 住不回收。
    单 run 腿/事件预算（MAX_LEGS_PER_RUN/MAX_EVENTS_PER_RUN），超限截断
    并计 overflow。明细 manifest 的授权槽绑定（_bind_slot_locked）——
    order 腿建腿绑槽、preview/sign 腿晋升时补绑；无槽可绑标 unbound
    （diag['orderReqUnbound'] 计数），不冒充槽位；关窗逐腿补缺失状态。
    绑定前按订单身份去重（_dedup_order_identity_locked——
    orderId/clientOrderId 正向匹配已绑槽腿即归入同一授权槽，标 dup 诊断；
    身份缺失/冲突不猜）；晋升时链未实证标 pendingBind，receipt 实证链回写时
    回填 leg.chain 并补绑（_receipt_backfill_rebind_locked），关窗 freeze 时
    仍未实证的 pendingBind 腿转 unbound 落定；observed 只计绑槽 order 腿。
    身份冲突 = 否决条件（_veto_leg_locked——锚自相矛盾的腿
    降级 diagnostic：路由/晋升/成功/receipt 轮询关闭，incomplete=anchor-conflict，
    observed 不增加）；同单去重带 platform 维度（同 orderId 跨平台不合并）；
    响应揭示身份且存在更早同身份 order 腿时 formal 资格归最早请求
    （_transfer_formal_locked，响应/receipt 补链路径）；dup 腿身份与 formal 冲突（或 formal
    被否决）→ 重开为独立候选（_reopen_dup_locked，计 diag.orderDupReopened）。
    否决腿的合格指标在 timeline 序列化层统一撤销
    （hkL1aMs/hkL3Ms → null，撤销值入 *Vetoed 诊断键 + anchorVeto:true——内部原始
    事件时间保留）；入站 WS 帧逐单元处理（okx/gmgn 一帧多 entry 逐 entry 独立
    路由/判定，_ws_units/_adopt_ws_unit）；早到 WS 帧缓冲（ws_buffer——零命中
    且该平台还有无锚腿时保留源时间/窗口/方向暂存，锚建立后同一管线重审；freeze
    即弃并按零命中计数）。"""

    def __init__(self):
        self.lock = threading.Lock()
        self.window_epoch = 0
        self.marks = {}
        self.legs = defaultdict(list)
        self.open_legs = {}  # platform -> 等待成功信号的最近腿（关窗即撤销）
        self.events = defaultdict(list)
        self.gone = deque(maxlen=GONE_IDS_MAX)  # 已回收 runId 墓碑
        self.diag = defaultdict(
            int
        )  # 诊断计数（如 orderReqNoWindow——关窗后拒绝的下单请求）
        # per-run 诊断计数（timeline.diag 透出——WS 帧带身份却无腿可归属 /
        # 锚冲突拒收 / 锚身份冲突 / 歧义等「静默丢失」全部可见）
        self.run_diag = defaultdict(lambda: defaultdict(int))
        self.overflow = defaultdict(lambda: {"legs": 0, "events": 0})  # 预算截断计数
        # 早到 WS 帧缓冲——rid → [单元]（源时间/窗口 epoch/方向保留）；
        # 关窗 freeze 即弃并按零命中计数，窗口身份不符不得采纳
        self.ws_buffer = defaultdict(list)
        # FOMO current-path side state: latest valid v3 preview per run and bounded
        # pre-execution swaps snapshots keyed by run/epoch/account-digest/mint.
        # Values contain only schema-known IDs/metadata, never URLs, headers or bodies.
        self.fomo_previews = {}
        # v10.27: latest Mobula v3 preview per run {intentId, chain, observedMs}; internal binding
        # candidate only (never serialized into events/timeline).
        self.fomo_mobula_previews = {}
        # v10.28: latest valid v3 preview source per run {source: solana|relay|mobula, observedMs};
        # frozen onto an execution leg at its first transport (same rule as the Mobula candidate).
        self.fomo_preview_source = {}
        self.fomo_swaps = {}
        # FOMO Privy share requests per run: hook time/wall/head snapshots only (no path id, body or header).
        self.fomo_signs = {}
        # v10.33: per run, Axiom signatures that conflicted inside a send fanout (never get a leg).
        self.axiom_conflict_sigs = {}
        # v10.41: per run {"started": n, "entries": {(chainId, hash): {state, t, sha, host, side}}} — same-nonce
        # replacement lookups; the first frame's time/sha/host are frozen; no wallet is kept here.
        self.axiom_evm_replacements = {}

    def _freeze_run_locked(self, run_id):
        """关窗即冻结——腿标 windowClosed（后续帧不更新、receipt 回写丢弃），
        撤销活动腿映射。incomplete/成功状态保留不动（缺失状态由 timeline 输出层
        对冻结腿补写，见 timeline()——不改内部态，活动 poller pin 语义不受影响）。
        freeze 时仍未实证链的 pendingBind 腿
        转 unbound 落定（计 diag.orderReqUnbound——执行观察始终绑不上授权槽，
        不猜链）。关窗即弃本 run 的早到 WS 缓冲——缓冲单元始终
        未获正向匹配的按零命中终态计 wsFrameNoLegMatch（与实时帧同词汇，不静默）。"""
        for ent in self.ws_buffer.pop(run_id, []):
            self.diag["wsFrameNoLegMatch"] += 1
            self.run_diag[run_id]["wsFrameNoLegMatch"] += 1
        for leg in self.legs.get(run_id, []):
            leg["windowClosed"] = True
            leg.pop("_axiomEvmRecover", None)  # v10.41: recovery material lives only while the window is open
            if leg.get("pendingBind"):
                leg["pendingBind"] = False
                leg["unbound"] = True
                self.diag["orderReqUnbound"] += 1
        for p, leg in list(self.open_legs.items()):
            if leg.get("runId") == run_id:
                del self.open_legs[p]
        self.fomo_previews.pop(run_id, None)
        self.fomo_mobula_previews.pop(run_id, None)
        self.fomo_preview_source.pop(run_id, None)
        self.fomo_signs.pop(run_id, None)
        self.axiom_conflict_sigs.pop(run_id, None)
        self.axiom_evm_replacements.pop(run_id, None)
        for key in list(self.fomo_swaps):
            if key[0] == run_id:
                self.fomo_swaps.pop(key, None)

    def _run_pinned_locked(self, run_id):
        """pin：开窗中的 run、或有活动 poller（未 settle 未 incomplete）的腿。"""
        m = self.marks.get(run_id)
        if m and m["closed"] is None:
            return True
        return any(
            leg.get("receiptPolling")
            and leg.get("tReceiptMs") is None
            and not leg.get("incomplete")
            for leg in self.legs.get(run_id, [])
        )

    def _prune_locked(self):
        """有界 retention——完成的 run 只留最近 RETENTION_RUNS 个，其余回收
        （墓碑进 gone，timeline 明确标 gone 而非空完整 timeline）。"""
        kept = 0
        for rid in sorted(
            self.marks, key=lambda r: self.marks[r]["opened"], reverse=True
        ):
            if self._run_pinned_locked(rid):
                continue
            if kept < RETENTION_RUNS:
                kept += 1
                continue
            self.marks.pop(rid, None)
            for leg in self.legs.get(rid, []):
                leg.pop("_axiomEvmRecover", None)
            self.legs.pop(rid, None)
            self.events.pop(rid, None)
            self.overflow.pop(rid, None)
            self.run_diag.pop(rid, None)
            self.ws_buffer.pop(rid, None)  # 回收前窗口已 freeze（缓冲已弃），防御性清理
            self.fomo_signs.pop(rid, None)
            self.axiom_conflict_sigs.pop(rid, None)
            self.axiom_evm_replacements.pop(rid, None)
            for p, leg in list(self.open_legs.items()):
                if leg.get("runId") == rid:
                    del self.open_legs[p]
            if rid not in self.gone:
                self.gone.append(rid)

    def mark_open(self, run_id, note="", manifest=None):
        """开窗。manifest（可选）：{"rounds": n} 或 {"version",…,"legs":
        [{platform, chain, rounds}…]}——授权轮次登记，timeline 输出
        requested/attempted/observed/unbound + 缺失腿占位；无 manifest 行为同今。
        legs 明细带 per-leg rounds（缺失/非法按 1 计）时 requested=Σ
        legs[i].rounds（明细优先于顶层 rounds——顶层 rounds 是每腿轮次而非总数）。
        明细在时 order 腿建腿即绑定授权槽（只绑槽位容量，
        不写 round——授权轮号不由到达序推导，见 _new_leg_locked）。
        新窗显式关闭其余开窗（旧腿冻结）。"""
        requested = None
        manifest_legs = None
        if isinstance(manifest, dict):
            ml = manifest.get("legs")
            if isinstance(ml, list):
                # 内存有界：明细 ≤256 条、per-leg rounds ∈[1,64]、总轮次 ≤4096
                manifest_legs = []
                total = 0
                for x in ml:
                    if not isinstance(x, dict):
                        continue
                    r = x.get("rounds")
                    r = (
                        r
                        if isinstance(r, int)
                        and not isinstance(r, bool)
                        and 1 <= r <= 64
                        else 1
                    )
                    if len(manifest_legs) >= 256 or total + r > 4096:
                        break
                    manifest_legs.append(
                        {
                            "platform": (
                                str(x.get("platform"))[:32]
                                if x.get("platform")
                                else None
                            ),
                            "chain": (
                                str(x.get("chain"))[:32] if x.get("chain") else None
                            ),
                            "rounds": r,
                        }
                    )
                    total += r
                requested = total
            else:
                r = manifest.get("rounds")
                if isinstance(r, int) and not isinstance(r, bool) and r >= 0:
                    requested = r
        with self.lock:
            now = time.monotonic()
            for rid, m in self.marks.items():
                if m["closed"] is None:
                    m["closed"] = now  # 拒绝多窗并存
                    self._freeze_run_locked(rid)
            self.window_epoch += 1
            self.marks[run_id] = {
                "epoch": self.window_epoch,
                "opened": now,
                "opened_wall": _wall_iso(),
                "closed": None,
                "note": note,
                "requested": requested,
                "manifestLegs": manifest_legs,
            }
            self._prune_locked()

    def mark_close(self, run_id):
        with self.lock:
            m = self.marks.get(run_id)
            if m and m["closed"] is None:
                m["closed"] = time.monotonic()
                self._freeze_run_locked(run_id)

    def any_open(self):
        with self.lock:
            now = time.monotonic()
            return any(
                m["closed"] is None and now - m["opened"] < MARK_TTL_S
                for m in self.marks.values()
            )

    def _open_run_ids_locked(self, now):
        """（须持锁）开窗 run 列表，最新在前；TTL 到期的窗口顺手关闭+冻结。"""
        out = []
        # 最新在前（插入序取最旧是错的）；TTL 到期自动关窗+冻结
        for rid, m in sorted(
            self.marks.items(), key=lambda kv: kv[1]["opened"], reverse=True
        ):
            if m["closed"] is None and now - m["opened"] < MARK_TTL_S:
                out.append(rid)
            elif m["closed"] is None:
                m["closed"] = now
                self._freeze_run_locked(rid)
        return out

    def open_run_ids(self):
        with self.lock:
            return self._open_run_ids_locked(time.monotonic())

    def _add_event_locked(self, run_id, ev):
        """单 run 事件预算——超限丢弃并计 overflow（内存有界）。"""
        if len(self.events[run_id]) >= MAX_EVENTS_PER_RUN:
            self.overflow[run_id]["events"] += 1
            return False
        self.events[run_id].append(ev)
        return True

    def add_event(self, run_id, ev):
        with self.lock:
            self._add_event_locked(run_id, ev)

    def _bind_slot_locked(self, run_id, platform, chain):
        """把一次下单观察绑定到 manifest 授权槽（platform×chain 槽位容量）。
        返回槽位下标；无明细 manifest / 腿 chain 未知 / 无匹配或已满槽 → None
        （调用方按 unbound 或 pendingBind 诊断处理，绝不冒充授权槽位；
        同单重复请求先经 _dedup_order_identity_locked 归并，不走容量判定）。
        槽位只证明容量占用——授权轮号不从「已绑数量+1」推导
        （首轮未观测时到达序整体前移）；腿 round 恒 null=未知，
        到达序见 observationIndex，授权轮由 EU 侧唯一关联回填 authorizedRound。"""
        mark = self.marks.get(run_id) or {}
        detail = mark.get("manifestLegs")
        if not detail or not platform or not chain:
            return None
        for i, spec in enumerate(detail):
            if spec.get("platform") and spec["platform"] != platform:
                continue
            # 腿 chain 必须正向等于 spec chain——chain 未知的请求不得吞掉某链的槽位
            if spec.get("chain") and str(spec["chain"]) != str(chain):
                continue
            bound = sum(1 for x in self.legs[run_id] if x.get("slot") == i)
            if bound < (spec.get("rounds") or 1):
                return i
        return None

    def _same_order_bound_leg_locked(
        self, run_id, ident, except_leg=None, platform=None, chain=None
    ):
        """（须持锁）同 run 内与 ident 同订单的已绑槽腿。正向匹配——
        至少一个共同身份键（orderId/clientOrderId）且全部共同键相等；共同键冲突或
        无共同键 = 无法证明同单，不匹配（不猜）。dup/未绑槽的腿不作归并目标。
        带 platform 维度——同 orderId 跨平台不合并；被否决
        （_anchorVeto）的腿锚已自相矛盾，同样不作归并目标。"""
        for other in self.legs.get(run_id, []):
            if (
                other is except_leg
                or other.get("dup")
                or other.get("slot") is None
                or other.get("_anchorVeto")
            ):
                continue
            if platform is not None and other.get("platform") != platform:
                continue
            if platform == "okx" and chain and other.get("chain") and other["chain"] != chain:
                continue
            keys = _IDENTITY_KEYS if platform == "okx" else ("orderId", "clientOrderId")
            other_ids = (other.get("_anchor") or {}) if platform == "okx" else other
            shared = [k for k in keys if ident.get(k) is not None and other_ids.get(k) is not None]
            if shared and all(_ident_norm(k, other_ids[k]) == _ident_norm(k, ident[k]) for k in shared):
                return other
        return None

    def _dedup_order_identity_locked(self, leg, allow_transfer=False):
        """（须持锁）本腿与同 run 已绑槽腿正向同单 → 归入同一授权槽——
        释放占用槽、round 置 null、标 dup 诊断（计 diag.orderReqDuplicate，不新增
        attempted、不占新槽、不计 unbound）。身份缺失/冲突不猜（返回 False，调用方
        走容量/unbound 律）。建腿（请求侧身份）/响应（响应抽取身份）/晋升（执行
        证据落地）三处调用。
        已判 dup 的腿收到冲突身份（与 formal 共同身份键两侧都有值
        且不等）= 同单证明被推翻 → 重开为独立候选（_reopen_dup_locked），不永远
        扣在 dup 上吞掉后续帧；allow_transfer（响应/receipt 补链路径）且本腿是
        更早的 order 腿时 formal 资格归最早请求（_transfer_formal_locked）——后请求
        先响应不独占 formal（成功起点按最早请求）。"""
        if leg.get("_anchorVeto"):
            return True  # 锚自相矛盾的腿保持 diagnostic——不改判、不消费新槽
        if leg.get("dup"):
            formal0 = leg.get("_dupOf")
            if (
                isinstance(formal0, dict)
                and not formal0.get("windowClosed")
                and self._dup_identity_conflict_locked(leg, formal0)
            ):
                self._reopen_dup_locked(leg)
                return False
            # A pending request can already be an alias when its own receipt
            # finally proves the chain. Reconsider ownership only with that
            # independent chain proof; never borrow the formal leg's chain.
            if not allow_transfer or not leg.get("chain"):
                return True
        source = (leg.get("_anchor") or {}) if leg.get("platform") == "okx" else leg
        keys = _IDENTITY_KEYS if leg.get("platform") == "okx" else ("orderId", "clientOrderId")
        ident = {k: source.get(k) for k in keys if source.get(k) is not None}
        if not ident:
            return bool(leg.get("dup"))  # 身份缺失——不猜、不重开既有 alias
        formal = self._same_order_bound_leg_locked(
            leg.get("runId"), ident, leg, platform=leg.get("platform"), chain=leg.get("chain")
        )
        if formal is None:
            return bool(leg.get("dup"))
        if (
            allow_transfer
            and leg.get("anchorRole") == "order"
            and not leg.get("pendingBind")
            and formal.get("anchorRole") == "order"
            and isinstance(leg.get("tOrderOutMs"), (int, float))
            and isinstance(formal.get("tOrderOutMs"), (int, float))
            and not leg.get("_rpcRejected")
            and (leg["tOrderOutMs"] < formal["tOrderOutMs"] or formal.get("_rpcRejected"))
        ):
            # 请求无身份、身份由响应揭示时，后请求可能先响应先成 formal；
            # 最早请求的身份揭示后 formal 资格归最早请求（成功时刻按最早请求）
            self._transfer_formal_locked(leg, formal)
            return True
        if leg.get("dup"):
            return True
        if leg.get("unbound"):
            # 建腿时容量耗尽/链未知可能已先标 unbound——正向同单证据到达后改判 dup，
            # unbound 诊断计数同步改记（不留假 unbound）
            leg["unbound"] = False
            self.diag["orderReqUnbound"] = max(0, self.diag["orderReqUnbound"] - 1)
        leg["slot"] = None
        leg["round"] = None
        leg["pendingBind"] = False
        leg["dup"] = True
        self.diag["orderReqDuplicate"] += 1
        self._mark_dup_of_locked(leg, formal)
        return True

    def _merge_late_sends_locked(self, formal):
        """(lock held) v10.31: a formal OKX leg that binds its slot late (pendingBind ->
        receipt backfill) absorbs same-run send legs that arrived after it with an
        identical txHash; their request-time dedup ran while it had no slot. An earlier
        send may still prove the start itself, so it stays pending, unless its node
        refused it (_rpcRejected): then it is only another copy of this order.
        reopened (_multiOrderSuspect) legs are never re-merged."""
        if (
            formal.get("platform") != "okx"
            or formal.get("anchorRole") != "order"
            or formal.get("dup")
            or formal.get("slot") is None
            or formal.get("_anchorVeto")
            or formal.get("windowClosed")
        ):
            return
        tx = (formal.get("_anchor") or {}).get("txHash")
        t0 = formal.get("tOrderOutMs")
        if not tx or not isinstance(t0, (int, float)):
            return
        for other in self.legs.get(formal.get("runId"), []):
            other_tx = (other.get("_anchor") or {}).get("txHash")
            if (
                other is formal
                or other.get("platform") != "okx"
                or other.get("anchorRole") != "send"
                or other.get("slot") is not None
                or other.get("dup")
                or other.get("windowClosed")
                or other.get("_anchorVeto")
                or other.get("_multiOrderSuspect")
                or not isinstance(other.get("tOrderOutMs"), (int, float))
                or (other["tOrderOutMs"] < t0 and not other.get("_rpcRejected"))
                or not other_tx
                or _ident_norm("txHash", other_tx) != _ident_norm("txHash", tx)
            ):
                continue
            # Same gates as request-time dedup (chain, all shared keys, veto).
            self._dedup_order_identity_locked(other)

    def _dup_identity_conflict_locked(self, leg, formal):
        """（须持锁）dup 腿与其 formal 的同单证明是否被后续身份证据
        推翻——共同身份键（orderId/clientOrderId/txHash）两侧都有值且不等 = 冲突
        （一侧缺失不算——缺失不是反证）；OKX 已知链冲突同样拒绝归并。"""
        if (
            leg.get("platform") == "okx"
            and leg.get("chain")
            and formal.get("chain")
            and leg["chain"] != formal["chain"]
        ):
            return True
        la, fa = leg.get("_anchor") or {}, formal.get("_anchor") or {}
        for k in _IDENTITY_KEYS:
            if (
                la.get(k) is not None
                and fa.get(k) is not None
                and _ident_norm(k, la[k]) != _ident_norm(k, fa[k])
            ):
                return True
        return False

    def _reopen_dup_locked(self, leg):
        """（须持锁）dup 判定被推翻（与 formal 身份冲突 / formal 被否决）
        → 重开为独立候选：撤销 dup 归并、计数改记（orderReqDuplicate−1、
        orderDupReopened+1——multi-order-suspect 如实可见，docs/binance.md：一轮 >1
        distinct orderId）、按自身身份重新绑槽（无槽/链未知 → unbound 律，计数如实）。
        已并入 formal 的等值锚不回收（同值无害）；冲突值从未覆盖 formal 锚（首次写入
        冻结）。被否决的腿自身不重开（保持 diagnostic）。"""
        if not leg.get("dup") or leg.get("_anchorVeto"):
            return
        leg["dup"] = False
        leg["_dupOf"] = None
        leg["_multiOrderSuspect"] = True  # 内部审计标记（不出 timeline，DTO 未登记）
        self.diag["orderReqDuplicate"] = max(0, self.diag["orderReqDuplicate"] - 1)
        self.diag["orderDupReopened"] += 1
        if leg.get("runId"):
            self.run_diag[leg["runId"]]["orderDupReopened"] += 1
        mark = self.marks.get(leg.get("runId")) or {}
        if (
            mark.get("manifestLegs")
            and leg.get("anchorRole") == "order"
            and leg.get("slot") is None
            and not leg.get("unbound")
        ):
            chain = leg.get("chain")
            b = (
                self._bind_slot_locked(leg["runId"], leg["platform"], chain)
                if chain
                else None
            )
            if b is not None:
                leg["slot"] = b
                self._merge_late_sends_locked(leg)
            else:
                leg["unbound"] = True
                self.diag["orderReqUnbound"] += 1

    def _transfer_formal_locked(self, leg, formal):
        """（须持锁）formal 资格归最早请求——本腿（更早的 order 腿）接过
        授权槽与已落地的成功/receipt 证据，后请求腿改判 dup 归并进来。成功时刻不变、
        起点按最早请求（hkL1aMs = tSuccessPushMs − 最早 tOrderOutMs，与 docs/binance.md
        §90「平台重发含在 L1a′ 内」同口径）。formal 在飞的 receipt poller 经
        _settle_receipt 的 dup→formal 重定向落到新 formal（闩锁随之移交，不起第二
        poller）。响应/receipt 补链路径调用——preview/sign 晋升路径不做（FOMO v3 preview
        与 execution transport 分腿，绝不按最晚 preview 迁移 formal 资格）。"""
        if leg.get("dup"):
            leg["dup"] = False
            leg["_dupOf"] = None
            self.diag["orderReqDuplicate"] = max(0, self.diag["orderReqDuplicate"] - 1)
        if leg.get("slot") is None:
            leg["slot"] = formal.get("slot")
            if leg.get("unbound"):
                # 容量耗尽/链未知先标 unbound 的最早请求接过 formal 槽位——不留假 unbound
                leg["unbound"] = False
                self.diag["orderReqUnbound"] = max(0, self.diag["orderReqUnbound"] - 1)
        formal["slot"] = None
        formal["round"] = None
        formal["pendingBind"] = False
        formal["dup"] = True
        formal["_dupOf"] = leg
        # Keep fanout aliases flat when out-of-order responses repeatedly transfer
        # the slot. Receipt callbacks and identity claims must reach one owner.
        for alias in self.legs.get(leg.get("runId"), []):
            if alias is not formal and alias.get("_dupOf") is formal:
                alias["_dupOf"] = leg
        self.diag["orderReqDuplicate"] += 1
        # 已落地证据随 formal 资格移交（首写不覆盖本腿已有值）；dup 腿清空成功/receipt
        # ——成功永不留在 dup 腿（移交同律）
        for k in (
            "tSuccessPushMs",
            "wsSha",
            "successEvidence",
            "successAnchorKeys",
            "txHash",
        ):
            if leg.get(k) is None and formal.get(k) is not None:
                leg[k] = formal[k]
            if k != "txHash":
                formal[k] = None
        # Both copies poll the same receipt: keep the first observation, whichever leg made it.
        if formal.get("tReceiptMs") is not None and (
            leg.get("tReceiptMs") is None or formal["tReceiptMs"] < leg["tReceiptMs"]
        ):
            leg["tReceiptMs"], leg["receipt"] = formal["tReceiptMs"], formal.get("receipt")
        formal["tReceiptMs"] = formal["receipt"] = None
        # Chain-channel diagnostics share the same request anchor. An alias was
        # excluded from collection, so retain each channel's first observation
        # when that earlier request becomes formal after receipt backfill.
        for channel, arrival in formal.pop("_channelArrivals", {}).items():
            arrivals = leg.setdefault("_channelArrivals", {})
            first = arrivals.get(channel)
            if first is None or arrival["tMs"] < first["tMs"]:
                arrivals[channel] = arrival
        if formal.get("receiptPolling"):
            # 闩锁移交（不是复制）——在飞 poller 回写经 _settle_receipt/_settle_incomplete
            # 的 dup→formal 重定向落本腿；旧 formal 闩锁必须释放，否则其永挂
            # （无 receipt/无 incomplete）→ run 被 retention pin 死永不回收
            leg["receiptPolling"] = True
            formal["receiptPolling"] = False
        self._merge_anchor_locked(leg, formal.get("_anchor") or {}, source_leg=formal)
        self._merge_late_sends_locked(leg)  # the fanout copies between the two requests

    def _mark_dup_of_locked(self, leg, formal):
        """dup 腿登记归并目标 formal（已绑槽腿）并把 dup 腿已建立的独立锚
        （请求体/响应抽取的 orderId/clientOrderId/txHash——**不是** WS 学到的值）并入
        formal 锚：同单的第二次 ack 常带首次失败 ack 缺失的 orderId（100001005 →
        000000，docs/binance.md §90），成功帧据此仍能正向落到 formal 腿。首次观察冻结
        ——formal 已有的键不覆盖；不等 = 身份冲突（不猜，记 diag.anchorConflict）。"""
        leg["_dupOf"] = formal
        self._merge_anchor_locked(formal, leg.get("_anchor") or {}, source_leg=leg)

    def _merge_anchor_locked(self, target, kv, source_leg=None):
        """（须持锁）把独立锚键值并入 target 腿（首次写入；冲突不覆盖、记诊断）。
        被否决（_anchorVeto）的 target 锚已自相矛盾——不再并入任何值。"""
        if target.get("windowClosed") or target.get("_anchorVeto"):
            return
        anchor = target.setdefault("_anchor", {})
        for k, v in kv.items():
            if k not in _IDENTITY_KEYS or v is None:
                continue
            if anchor.get(k) is None:
                anchor[k] = v
                if target.get(k) is None:
                    target[k] = v
            elif _ident_norm(k, anchor[k]) != _ident_norm(k, v):
                diag = target.setdefault("_anchorDiag", {})
                conflicts = diag.setdefault("conflicts", [])
                if k not in conflicts:
                    conflicts.append(k)
                if source_leg is not None:
                    sd = source_leg.setdefault("_anchorDiag", {}).setdefault(
                        "conflicts", []
                    )
                    if k not in sd:
                        sd.append(k)
                self.diag["anchorConflict"] += 1
                if target.get("runId"):
                    self.run_diag[target["runId"]]["anchorConflict"] += 1

    def dedup_order_identity(self, leg):
        """响应建立订单身份后调用（冻结腿不处理）。
        响应路径允许 formal 资格向最早请求转移（allow_transfer）。"""
        with self.lock:
            if leg.get("windowClosed"):
                return
            if not self._dedup_order_identity_locked(leg, allow_transfer=True):
                self._merge_late_sends_locked(leg)

    def reject_broadcast(self, leg):
        """The node refused this request: it proves nothing, so it never starts the clock.
        If a receipt had already made it the formal order, the earliest other copy takes over."""
        with self.lock:
            if leg.get("windowClosed"):
                return
            leg["_rpcRejected"] = True
            copies = [x for x in self.legs.get(leg.get("runId"), []) if x.get("_dupOf") is leg]
            for copy in sorted(copies, key=lambda x: x["tOrderOutMs"]):
                self._dedup_order_identity_locked(copy, allow_transfer=True)

    def bind_shared_sol_send(self, leg):
        """Bind an OKX platform order to the earliest exact shared-transport send.

        Nozomi cannot consume a slot from its own ack/receipt. Once OKX
        /multi/broadcast supplies the same signature, its chain-proof may complete
        a pending Solana slot, then transfer the formal slot to the earliest send.
        """
        with self.lock:
            if (
                leg.get("platform") != "okx"
                or leg.get("orderRequestSource") != "platform-order"
                or leg.get("dup")
                or leg.get("unbound")
                or leg.get("windowClosed")
                or leg.get("_anchorVeto")
                or (leg.get("slot") is None and not leg.get("pendingBind"))
            ):
                return False
            anchor = leg.get("_anchor") or {}
            tx = anchor.get("txHash")
            if not tx:
                return False
            candidates = []
            for other in self.legs.get(leg.get("runId"), []):
                if (
                    not other.get("_platformOrderRequired")
                    or other.get("anchorRole") != "send"
                    or other.get("dup")
                    or other.get("windowClosed")
                    or other.get("_anchorVeto")
                    or (leg.get("chain") and other.get("chain") != leg.get("chain"))
                    or _ident_norm("txHash", (other.get("_anchor") or {}).get("txHash"))
                    != _ident_norm("txHash", tx)
                ):
                    continue
                verdict, _ = _anchor_verdict(other.get("_anchor") or {}, anchor)
                if verdict == "positive":
                    candidates.append(other)
            candidates = [x for x in candidates if x.get("tOrderOutMs") <= leg.get("tOrderOutMs")]
            if not candidates:
                return False
            target = min(candidates, key=lambda x: x["tOrderOutMs"])
            if leg.get("slot") is None:
                # Solana /broadcast has no numeric chain ID. The exact matched
                # Nozomi request already proves Solana, so this is not a chain guess.
                chain = target.get("chain")
                if not chain:
                    return False
                slot = self._bind_slot_locked(leg.get("runId"), "okx", chain)
                if slot is None:
                    return False
                leg["chain"] = chain
                leg["pendingBind"] = False
                leg["slot"] = slot
            target["anchorRole"] = "order"
            self._transfer_formal_locked(target, leg)
            for other in candidates:
                if other is not target:
                    self._dedup_order_identity_locked(other, allow_transfer=True)
            return True

    def confirm_broadcast_identity(self, leg):
        """A raw RPC response proves identity/acceptance, never platform success.
        Identity-pending requests do not consume slots. On confirmation, deduplicate
        and transfer the formal slot to the earliest request before binding anew.
        """
        with self.lock:
            if leg.get("windowClosed") or leg.get("_anchorVeto") or not (leg.get("_anchor") or {}).get("txHash"):
                return
            if leg.get("_rpcRejected"):
                return  # the receipt proves the transaction, not this refused copy of it
            # Shared Nozomi transport cannot self-prove OKX platform ownership.
            # Only same-signature /multi/broadcast dedup may transfer a formal slot.
            if leg.get("_platformOrderRequired") and leg.get("anchorRole") == "send":
                return
            leg["anchorRole"] = "order"
            if not self._dedup_order_identity_locked(leg, allow_transfer=True):
                self._promote_leg_locked(leg)

    def _receipt_backfill_rebind_locked(self, leg, receipt):
        """（须持锁，_settle_receipt 写入 receipt 前调用）receipt 实证链
        （receipt 门已过——transactionHash≡腿 hash + status=1 + 块身份齐全的轮询胜出
        候选）回填 leg.chain——不猜链时的唯一合法来源；pendingBind 腿随即按 manifest
        槽补绑（DONE·receipt 两种事件顺序同计数同腿身份）。容量/槽位不匹配 →
        unbound 落定；链仍未实证 → 保持 pendingBind 至关窗。不取消既有关联/新鲜度门。"""
        rchain = receipt.get("chain")
        if rchain and leg.get("chain") is None and CHAINS.get(rchain):
            leg["chain"] = rchain
        if leg.get("dup"):
            self._dedup_order_identity_locked(leg, allow_transfer=True)
        if not leg.get("pendingBind"):
            return
        chain = leg.get("chain")
        if not chain:
            return  # 链仍未实证——继续等（关窗 freeze 时 unbound 落定）
        leg["pendingBind"] = False
        if leg.get("slot") is not None:
            return  # A reopened alias may already have reclaimed its own slot.
        # Receipt backfill is another binding path: use the same exact-order
        # identity gate before consuming capacity, and retain the earliest anchor.
        if self._dedup_order_identity_locked(leg, allow_transfer=True):
            return
        b = self._bind_slot_locked(leg["runId"], leg["platform"], chain)
        if b is not None:
            leg["slot"] = b  # 槽位绑定不写 round（授权轮号不由到达序推导）
            self._merge_late_sends_locked(leg)
        else:
            leg["unbound"] = True
            self.diag["orderReqUnbound"] += 1

    def _promote_leg_locked(self, leg):
        """preview/sign 腿被成功帧正向匹配 = 执行证据（须持锁）——原子晋升 'order'
        并补授权槽绑定。绑定前先做订单身份去重——同单已绑槽 → dup
        诊断归并，不占新槽；链未实证（腿无 chain 且尚无 receipt 实证链）→
        pendingBind 等待 receipt 补绑（不猜链；关窗仍未实证 → freeze 时 unbound
        落定）；链已实证但容量/槽位不匹配 → unbound 诊断。链取自腿自身 chain；
        缺失时退用 receipt 实证链（该 receipt 已经 transactionHash≡腿 hash +
        status=1 + 块身份门核验，非猜测）。被否决腿不晋升。"""
        if leg.get("_anchorVeto"):
            return
        leg["anchorRole"] = "order"
        mark = self.marks.get(leg.get("runId")) or {}
        if (
            mark.get("manifestLegs")
            and leg.get("slot") is None
            and not leg.get("unbound")
        ):
            if self._dedup_order_identity_locked(leg):
                return
            chain = leg.get("chain") or (leg.get("receipt") or {}).get("chain")
            if not chain:
                leg["pendingBind"] = True
                return
            b = self._bind_slot_locked(leg["runId"], leg["platform"], chain)
            if b is not None:
                leg["slot"] = b  # 槽位绑定不写 round（授权轮号不由到达序推导）
                self._merge_late_sends_locked(leg)
            else:
                leg["unbound"] = True
                self.diag["orderReqUnbound"] += 1

    def _new_leg_locked(self, run_id, platform, chain, ev):
        """建腿（须持锁）。FOMO /swaps/v3 恒为独立 preview；execution transport
        由 ev.anchorRole='order' 建独立执行腿。padre 的 Turnkey sign_raw_payload 未证明与 order 一一对应 →
        'sign'。preview/sign 均不计 attempted、不消费 manifest 槽位、不单独产成功；
        有明细 manifest 时 order 腿建腿即绑定授权槽；无槽可绑 → unbound
        诊断腿（不计 attempted）。绑定前先做订单身份去重——请求侧
        身份（ev 携带，如 binance clientOrderId）正向匹配同 run 已绑槽腿 → dup
        诊断（不占新槽、不新增 attempted）；身份缺失/冲突不猜（走容量/unbound
        律）。round 恒 None——manifest 只带 platform×chain×rounds
        数量、请求不带轮号，到达序不等于授权轮（首轮未观测时整体前移）；
        到达序另记 observationIndex（platform×chain 内从 1 起，纯观察事实，
        chain 按建腿时所知——未知链自成一序），授权轮由 EU 侧唯一关联
        （精确 tx / 订单身份）回填 authorizedRound。单 run 腿预算超限 → None
        并计 overflow。"""
        if len(self.legs[run_id]) >= MAX_LEGS_PER_RUN:
            self.overflow[run_id]["legs"] += 1
            return None
        mark = self.marks.get(run_id) or {}
        detail = mark.get("manifestLegs")
        role = ev.get("anchorRole") or (
            "preview"
            if platform == "fomo"
            else ("sign" if platform == "padre" else "order")
        )
        if ev.get("orderRequestSource") in ("okx-evm-send", "okx-solana-send"):
            role = "send"  # identity-pending fanout: no authorized slot until exact-flow ack
        slot = None
        unbound = False
        pending_bind = False
        dup = False
        dup_of = None
        if detail and role == "order":
            ident = {
                k: ev.get(k)
                for k in (_IDENTITY_KEYS if platform == "okx" else ("orderId", "clientOrderId"))
                if ev.get(k) is not None
            }
            formal = (
                self._same_order_bound_leg_locked(run_id, ident, platform=platform, chain=chain)
                if ident
                else None
            )
            if formal is not None:
                # 同单重复请求归入同一授权槽（诊断腿，不占新槽）；登记
                # 归并目标——成功帧按身份路由时归到 formal 腿，永不留在 dup 腿
                dup = True
                dup_of = formal
                self.diag["orderReqDuplicate"] += 1
            else:
                b = self._bind_slot_locked(run_id, platform, chain)
                if b is not None:
                    slot = b
                elif chain is None:
                    pending_bind = True
                else:
                    unbound = True
                    self.diag["orderReqUnbound"] += 1
        # 到达序是纯观察事实（含 preview/sign/dup/unbound 腿——到达即序）
        obs_idx = (
            sum(
                1
                for x in self.legs[run_id]
                if x["platform"] == platform and x.get("chain") == chain
            )
            + 1
        )
        leg = {
            "platform": platform,
            "chain": chain,
            "runId": run_id,
            "round": None,  # 授权轮号未知——唯一关联（EU 侧 tx/身份回配）前不填写
            "observationIndex": obs_idx,  # platform×chain 内到达序（纯观察事实）
            "anchorRole": role,
            "slot": slot,  # 绑定的 manifest 槽位下标（内部态，不出 timeline）
            "unbound": unbound,  # 明细 manifest 下无槽可绑的下单观察（诊断）
            "dup": dup,  # 与同 run 已绑槽腿正向同单的重复请求（诊断）
            "pendingBind": pending_bind,  # order 链未实证——等 receipt 补绑
            "tOrderOutMs": ev["t"],
            "_headSnapshots": ev["headSnapshots"] if "headSnapshots" in ev else HEADS.snapshot(run_id, ev["t"]),
            "orderRequestSource": ev.get("orderRequestSource", "platform-order"),
            "tOrderOutWallMs": ev.get("twms"),
            "orderFlowId": ev.get("flowId"),
            "tFirstRespMs": None,
            "tSuccessPushMs": None,
            "tReceiptMs": None,
            "txHash": None,
            "orderId": None,
            "clientOrderId": None,
            "wsSha": None,
            "successEvidence": None,
            "receipt": None,
            "incomplete": None,
            "receiptPolling": False,  # receipt poller 闩锁（每腿至多一个）
            "windowClosed": False,  # 关窗冻结标记
            "_anchor": {},  # 请求/响应建立的独立锚（成功/hash 采纳只认它）
            # 锚诊断（键名/布尔，不含身份值）——旧正则是否与结构化锚分歧、冲突键、
            # 歧义键；成功帧正向命中的锚键；dup 归并目标（内部引用，不出 timeline）
            "_anchorDiag": {},
            "_dupOf": dup_of,
            "successAnchorKeys": None,
            "at_wall": ev["tw"],
            "_fomoLastTransportMs": ev["t"] if ev.get("orderRequestSource") == "fomo-solana-execution" else None,
        }
        self.legs[run_id].append(leg)
        if platform != "fomo" or role == "order":
            self.open_legs[platform] = leg
        return leg

    def new_leg(self, run_id, platform, chain, ev):
        with self.lock:
            return self._new_leg_locked(run_id, platform, chain, ev)

    def capture_window(self, observed_ms):
        """hook 入口绑定窗口身份；之后解析不能把旧请求重新归给新窗口。"""
        with self.lock:
            now = time.monotonic()
            for r, m in sorted(
                self.marks.items(), key=lambda kv: kv[1]["opened"], reverse=True
            ):
                if m["closed"] is None and now - m["opened"] < MARK_TTL_S:
                    if observed_ms >= m["opened"] * 1000:
                        return r, m["epoch"]
                    return None  # 观察后才打开的窗口不能接收该事件
                if m["closed"] is None:
                    m["closed"] = now
                    self._freeze_run_locked(r)
            return None

    def order_in_open_window(self, window, platform, chain, ev, exec_sig=None, *, gmgn_mev=None):
        """解析结束后只复验入口捕获的 runId+epoch；失效则丢弃，绝不重新选窗。
        窗口复验、事件和腿写入同锁，覆盖 close、TTL、新窗与同 runId 重开。"""
        with self.lock:
            rid, epoch = window
            mark = self.marks.get(rid)
            now = time.monotonic()
            if mark and mark["closed"] is None and now - mark["opened"] >= MARK_TTL_S:
                mark["closed"] = now
                self._freeze_run_locked(rid)
            if (
                not mark
                or mark["closed"] is not None
                or mark.get("epoch") != epoch
                or ev["t"] < mark["opened"] * 1000
            ):
                self.diag["orderReqNoWindow"] += 1
                return None, None
            if len(self.legs[rid]) >= MAX_LEGS_PER_RUN:
                self.overflow[rid]["legs"] += 1  # 腿预算超限——事件连同腿一起丢弃
                return None, None
            if platform == "fomo" and ev.get("orderRequestSource") == "fomo-solana-execution":
                # Parallel product transports for one CTA are one logical order. Only a
                # near-simultaneous fanout folds into the first request; later candidates
                # stay separate so a swaps record with multiple possible owners is rejected.
                for prior in reversed(self.legs[rid]):
                    if prior.get("platform") != "fomo" or prior.get("orderRequestSource") != "fomo-solana-execution":
                        continue
                    last = prior.get("_fomoLastTransportMs")
                    # v10.28: a transport carrying the same derived signature is the same transaction
                    # (e.g. provider fallback after the 2 s Hudson timeout) — never a second order.
                    same_sig = bool(exec_sig) and prior.get("_fomoExecSig") == exec_sig
                    near = isinstance(last, (int, float)) and 0 <= ev["t"] - last <= FOMO_EXECUTION_FANOUT_MS
                    if (
                        (prior.get("tSuccessPushMs") is None or same_sig)
                        and not prior.get("windowClosed")
                        and isinstance(last, (int, float))
                        and (same_sig or near)
                    ):
                        if same_sig and not (near and prior.get("tSuccessPushMs") is None):
                            # counted only where the time rule alone would have opened a new order
                            self.diag["fomoExecSigFold"] += 1
                            self.run_diag[rid]["fomoExecSigFold"] += 1
                        prior["_fomoLastTransportMs"] = ev["t"]
                        ev["kind"] = "fomo_transport_req"
                        self._add_event_locked(rid, ev)
                        return rid, prior
                    break
            sign = (
                self._fomo_sign_for_execution_locked(rid, ev["t"])
                if platform == "fomo" and ev.get("orderRequestSource") == "fomo-solana-execution"
                else None
            )
            self._add_event_locked(rid, ev)
            leg = self._new_leg_locked(rid, platform, chain, ev)
            if leg is None:
                return None, None
            if platform == "gmgn" and gmgn_mev is not None:
                leg["_gmgnMev"] = gmgn_mev  # immutable pair, frozen with this flow under the window lock
            if sign is not None:
                if sign.get("missing"):
                    leg["_fomoSignMissing"] = sign["missing"]
                    self.diag["fomoSignAnchorMissing"] += 1
                    self.run_diag[rid]["fomoSignAnchorMissing"] += 1
                else:
                    leg["_fomoSign"] = sign["request"]
            if platform == "fomo" and ev.get("orderRequestSource") == "fomo-solana-execution":
                # v10.27: the Mobula candidate is the latest Mobula preview response observed at or
                # before this execution transport; later re-quotes cannot rebind this leg.
                # Legs without a candidate keep their pre-v10.27 shape (no fomoMobulaStatus block).
                cand = self.fomo_mobula_previews.get(rid)
                if cand and cand["observedMs"] <= ev["t"]:
                    leg["_fomoMobulaIntent"] = dict(cand)
                    leg["_fomoMobula"] = {"candidate": True, "bound": False}
                # v10.28: the route the page signed for = latest preview source at/before the transport.
                # Only "solana" (v1Swap, same-chain) makes the provider signature WS a success signal.
                src = self.fomo_preview_source.get(rid)
                if src and src["observedMs"] <= ev["t"]:
                    leg["_fomoPreviewSource"] = src["source"]
            return rid, leg

    def note_fomo_sign(self, window, ev):
        """Record one Privy share request in the window captured at hook entry (bounded)."""
        with self.lock:
            rid, epoch = window
            mark = self.marks.get(rid)
            if (
                not mark
                or mark["closed"] is not None
                or mark.get("epoch") != epoch
                or ev["t"] < mark["opened"] * 1000
            ):
                return False
            state = self.fomo_signs.setdefault(rid, {"items": [], "overflow": False})
            self.diag["fomoSignRequests"] += 1
            self.run_diag[rid]["fomoSignRequests"] += 1
            if len(state["items"]) >= FOMO_SIGNS_PER_RUN:
                state["overflow"] = True
                self.diag["fomoSignOverflow"] += 1
                self.run_diag[rid]["fomoSignOverflow"] += 1
                return False
            state["items"].append(ev)
            return True

    def _fomo_sign_for_execution_locked(self, rid, t_exec):
        """Exactly one share request after the previous execution observation and not after this
        transport is the commit anchor; none/several/overflow keep an explicit missing reason."""
        state = self.fomo_signs.get(rid) or {"items": [], "overflow": False}
        if state.get("overflow"):
            return {"missing": "fomo-sign-request-overflow"}
        floor = max(
            (
                prior.get("_fomoLastTransportMs")
                for prior in self.legs.get(rid, [])
                if prior.get("platform") == "fomo"
                and prior.get("orderRequestSource") == "fomo-solana-execution"
                and isinstance(prior.get("_fomoLastTransportMs"), (int, float))
            ),
            default=None,
        )
        hits = [
            s for s in state["items"]
            if s["t"] <= t_exec and (floor is None or s["t"] > floor)
        ]
        if not hits:
            return {"missing": "fomo-sign-request-missing"}
        if len(hits) > 1:
            return {"missing": "fomo-sign-request-ambiguous"}
        return {"request": hits[0]}

    def note_fomo_preview(self, leg, ids, observed_ms):
        """Latest valid v3 response is only an unfrozen candidate (even after execution)."""
        source = ids.get("_previewSource")
        if source in ("solana", "relay", "mobula"):
            with self.lock:
                if not leg.get("windowClosed") and leg.get("anchorRole") == "preview":
                    self.fomo_preview_source[leg.get("runId")] = {"source": source, "observedMs": observed_ms}
        if source == "mobula":
            self._note_fomo_mobula_preview(leg, ids, observed_ms)
            return
        # Match the EU candidate lifecycle: only an actual v2Swap.relaySwapId updates
        # the unfrozen candidate. Solana/Mobula/intent-only previews never clear or replace it.
        if source != "relay" or not ids.get("_previewRelayId"):
            return
        with self.lock:
            rid = leg.get("runId")
            if leg.get("windowClosed") or leg.get("anchorRole") != "preview":
                return
            self.fomo_previews[rid] = {
                "source": "relay",
                "relayId": ids.get("_previewRelayId"),
                "chain": ids.get("chain"),
                "destChainId": ids.get("_previewDestChainId"),
                "observedMs": observed_ms,
            }

    def _note_fomo_mobula_preview(self, leg, ids, observed_ms):
        """v10.27: only a Mobula preview with a schema-shaped intentId updates the Mobula candidate
        (the Relay candidate is untouched, as before). Malformed/missing ids are counted."""
        with self.lock:
            rid = leg.get("runId")
            if leg.get("windowClosed") or leg.get("anchorRole") != "preview":
                return
            if not ids.get("_previewIntentId"):
                self.diag["fomoMobulaPreviewIntentInvalid"] += 1
                self.run_diag[rid]["fomoMobulaPreviewIntentInvalid"] += 1
                return
            self.diag["fomoMobulaPreviewIntent"] += 1
            self.run_diag[rid]["fomoMobulaPreviewIntent"] += 1
            self.fomo_mobula_previews[rid] = {
                "intentId": ids["_previewIntentId"],
                "chain": ids.get("chain"),
                "observedMs": observed_ms,
            }

    def bind_fomo_subscribe(self, fid):
        """Bind Relay execution identity only to a transport-anchored order.

        The latest v3 response must be a Relay preview whose v2Swap.relaySwapId equals
        filters.id. Solana/Mobula/missing candidates never bind. After the first freeze,
        a different execution subscribe is an anchor conflict; late previews cannot veto.
        """
        if not isinstance(fid, str) or not re.fullmatch(r"0[xX][0-9a-fA-F]{64}", fid):
            return None
        fid = fid.lower()
        with self.lock:
            leg = self.open_legs.get("fomo")
            if (
                leg is None
                or leg.get("windowClosed")
                or leg.get("_anchorVeto")
                or leg.get("incomplete")
                or leg.get("orderRequestSource") != "fomo-solana-execution"
            ):
                return None
            anchor = leg.setdefault("_anchor", {})
            if anchor.get("orderId") is not None:
                if _ident_norm("orderId", anchor["orderId"]) == _ident_norm("orderId", fid):
                    return leg
                # A second, different post-execution subscribe is execution evidence,
                # not a late preview candidate: freeze the first identity and veto.
                conflicts = leg.setdefault("_anchorDiag", {}).setdefault("conflicts", [])
                if "orderId" not in conflicts:
                    conflicts.append("orderId")
                self.diag["anchorConflict"] += 1
                self.run_diag[leg["runId"]]["anchorConflict"] += 1
                self._veto_leg_locked(leg)
                return None
            preview = self.fomo_previews.get(leg.get("runId")) or {}
            if preview.get("source") != "relay" or not preview.get("relayId"):
                leg["incomplete"] = leg.get("incomplete") or "relay-preview-missing"
                self.diag["fomoRelayPreviewMissing"] += 1
                self.run_diag[leg["runId"]]["fomoRelayPreviewMissing"] += 1
                return None
            if _ident_norm("orderId", preview["relayId"]) != _ident_norm("orderId", fid):
                leg["incomplete"] = leg.get("incomplete") or "relay-preview-mismatch"
                self.diag["fomoRelayPreviewMismatch"] += 1
                self.run_diag[leg["runId"]]["fomoRelayPreviewMismatch"] += 1
                return None
            anchor["orderId"] = fid
            leg["orderId"] = fid
            leg["_fomoRelayFrozen"] = True
            # v10.24: the frozen candidate's chain facts (Relay preview → robinhood; optional
            # v2Swap.destinationChainId) are the HK chain proof for the hashless status signal.
            leg["_fomoRelayPreviewChain"] = preview.get("chain")
            leg["_fomoRelayDestChainId"] = preview.get("destChainId")
            return leg

    def observe_fomo_swaps(self, window, scope, rows, t_obs, t_wall_ms, body_sha):
        """Adopt one unique F-SOL record, or retain an explicit incomplete reason.

        Correlation = same run/epoch + same account-digest/mint GET + a response observed
        before this execution + exactly one eligible execution leg + exactly one new row
        whose outTokenAddress, createdAt, same-chain network IDs and Sol signature all pass.
        No record ID, mint, account key or response body is serialized into the timeline.
        """
        rid, epoch = window
        key = (rid, epoch, scope["userKey"], scope["token"])
        with self.lock:
            mark = self.marks.get(rid)
            if not mark or mark.get("closed") is not None or mark.get("epoch") != epoch:
                return None
            history = list(self.fomo_swaps.get(key) or [])
            history.append({
                "observedMs": t_obs,
                "ids": {row["id"] for row in rows if row.get("id")},
            })
            history = history[-FOMO_SWAPS_SNAPSHOTS_PER_KEY:]
            if key not in self.fomo_swaps:
                run_keys = [k for k in self.fomo_swaps if k[0] == rid]
                if len(run_keys) >= FOMO_SWAPS_KEYS_PER_RUN:
                    oldest = min(run_keys, key=lambda k: self.fomo_swaps[k][0]["observedMs"] if self.fomo_swaps[k] else 0)
                    self.fomo_swaps.pop(oldest, None)
                    self.diag["fomoSwapsBaselineOverflow"] += 1
                    self.run_diag[rid]["fomoSwapsBaselineOverflow"] += 1
            self.fomo_swaps[key] = history

            eligible = [
                leg for leg in self.legs.get(rid, [])
                if leg.get("platform") == "fomo"
                and leg.get("orderRequestSource") == "fomo-solana-execution"
                and leg.get("anchorRole") == "order"
                and leg.get("tSuccessPushMs") is None
                and not leg.get("windowClosed")
                and not leg.get("dup")
                and not leg.get("unbound")
                and not leg.get("_anchorVeto")
                and not leg.get("incomplete")
                # v10.23：已由 Relay subscribe 冻结（orderId 锚）的 RH 执行腿走 Relay 成功门，
                # 不是 F-SOL swaps 候选——此前会被误标 swaps-baseline-missing 或挤成 ambiguous。
                and not leg.get("_fomoRelayFrozen")
                # v10.27: a leg bound to a Mobula status poll is a proven Mobula (RH/BSC) order.
                and not (leg.get("_fomoMobula") or {}).get("bound")
                and (leg.get("_anchor") or {}).get("orderId") is None
                and isinstance(leg.get("tOrderOutMs"), (int, float))
                and leg["tOrderOutMs"] <= t_obs
            ]
            if not eligible:
                return None
            if len(eligible) != 1:
                for leg in eligible:
                    leg["incomplete"] = "ambiguous-execution-candidate"
                self.diag["fomoSwapsAmbiguousExecution"] += 1
                self.run_diag[rid]["fomoSwapsAmbiguousExecution"] += 1
                return None
            leg = eligible[0]
            baselines = [s for s in history[:-1] if s["observedMs"] < leg["tOrderOutMs"]]
            if not baselines:
                leg["incomplete"] = "swaps-baseline-missing"
                self.diag["fomoSwapsBaselineMissing"] += 1
                self.run_diag[rid]["fomoSwapsBaselineMissing"] += 1
                return None
            baseline_ids = baselines[-1]["ids"]
            claimed = {
                other.get("_fomoSwapRecordId")
                for other in self.legs.get(rid, [])
                if other is not leg and other.get("_fomoSwapRecordId")
            }
            wall = leg.get("tOrderOutWallMs")
            if not isinstance(wall, (int, float)):
                leg["incomplete"] = "execution-wall-clock-missing"
                return None
            hits = []
            for row in rows:
                if not row.get("id") or row["id"] in baseline_ids or row["id"] in claimed:
                    continue
                if row.get("outTokenAddress") != scope["token"]:
                    continue
                if row.get("createdAtMs") is None or row["createdAtMs"] < wall - FOMO_SWAPS_SKEW_MS:
                    continue
                if str(row.get("inNetworkId")) != "1399811149" or str(row.get("outNetworkId")) != "1399811149":
                    continue
                sig = row.get("signature")
                if not sig or sig.startswith("0x"):
                    continue
                hits.append(row)
            if len(hits) > 1:
                leg["incomplete"] = "ambiguous-swap-record"
                self.diag["fomoSwapsAmbiguousRecord"] += 1
                self.run_diag[rid]["fomoSwapsAmbiguousRecord"] += 1
                return None
            if not hits:
                return None
            row = hits[0]
            if leg.get("chain") not in (None, "solana"):
                leg["incomplete"] = "swap-record-chain-conflict"
                return None
            # v10.28: with a derived execution signature the record must carry that exact signature.
            if leg.get("_fomoExecSig") and row["signature"] != leg["_fomoExecSig"]:
                leg["incomplete"] = "swap-record-sig-conflict"
                self.diag["fomoSwapsExecSigConflict"] += 1
                self.run_diag[rid]["fomoSwapsExecSigConflict"] += 1
                return None
            leg["chain"] = "solana"
            leg["txHash"] = row["signature"]
            leg["_fomoSwapRecordId"] = row["id"]
            leg["tSuccessPushMs"] = t_obs
            leg["wsSha"] = body_sha
            leg["successAnchorKeys"] = ["executionFlow"]
            digest = hashlib.sha256(row["signature"].encode()).hexdigest()
            leg["successEvidence"] = {
                "version": 1,
                "platform": "fomo",
                "channel": "fomo-swaps-rest",
                "status": "success",
                "txHash": row["signature"],
                "txDigest": "-".join(digest[i:i+16] for i in range(0, 64, 16)),
                "matchedKeys": ["executionFlow"],
                "correlation": "swaps-baseline-diff+outToken+createdAt+unique-execution",
                "observedAtMs": t_obs,
                "frameSha": body_sha,
            }
            if leg.get("pendingBind"):
                leg["pendingBind"] = False
            self._promote_leg_locked(leg)
            self._add_event_locked(rid, {
                "t": t_obs,
                "tw": _wall_iso(),
                "kind": "fomo_swap_success",
                "platform": "fomo",
                "host": "prod-api.fomo.family",
                "sha": body_sha,
            })
            return leg

    def _fomo_status_diag_locked(self, rid, key, leg=None):
        self.diag[key] += 1
        if rid:
            self.run_diag[rid][key] += 1
        if leg is not None:
            d = leg.setdefault("_fomoStatus", {})
            d[key] = d.get(key, 0) + 1

    def observe_fomo_status(self, window, relay_id, t_req, t_obs, body_sha):
        """v10.24 F-RH success from FOMO's own `/swaps/v2/status` 200 SUCCESS response.

        Correlation is by request: the same flow's query relaySwapId must equal the Relay id
        that a post-execution subscribe already froze on exactly one open execution leg.
        Request and response must both be at/after that leg's order anchor. Chain proof =
        the frozen candidate was a Relay preview (→ robinhood) whose optional
        destinationChainId is 4663. The body carries no hash, so no txHash/receipt poll is
        produced here: the exact fill tx is checked on the EU side against the same Relay id.
        A status after any adopted success only counts fomoStatusAfterSuccess. v10.26: this
        adoption is a diagnostic, not a push; a later fully gated Relay WS success carrying the
        leg's fill hash replaces it in _adopt_ws_unit (counted fomoStatusReplacedByWs).
        """
        rid, epoch = window
        with self.lock:
            mark = self.marks.get(rid)
            if not mark or mark.get("closed") is not None or mark.get("epoch") != epoch:
                self._fomo_status_diag_locked(None, "fomoStatusWindowClosed")
                return None
            legs = [
                leg for leg in self.legs.get(rid, [])
                if leg.get("platform") == "fomo"
                and leg.get("orderRequestSource") == "fomo-solana-execution"
                and leg.get("_fomoRelayFrozen")
                and _ident_norm("orderId", (leg.get("_anchor") or {}).get("orderId") or "") == _ident_norm("orderId", relay_id)
            ]
            if not legs:
                self._fomo_status_diag_locked(rid, "fomoStatusNoFrozenLeg")
                return None
            if len(legs) != 1:
                self._fomo_status_diag_locked(rid, "fomoStatusAmbiguousLeg")
                return None
            leg = legs[0]
            if leg.get("windowClosed") or leg.get("_anchorVeto") or leg.get("dup") or leg.get("incomplete"):
                self._fomo_status_diag_locked(rid, "fomoStatusLegIneligible", leg)
                return None
            if leg.get("tSuccessPushMs") is not None:
                self._fomo_status_diag_locked(rid, "fomoStatusAfterSuccess", leg)
                return None
            t_order = leg.get("tOrderOutMs")
            if (
                not isinstance(t_order, (int, float))
                or not isinstance(t_req, (int, float))
                or t_req < t_order
                or t_obs < t_order
            ):
                self._fomo_status_diag_locked(rid, "fomoStatusBeforeOrder", leg)
                return None
            dest = leg.get("_fomoRelayDestChainId")
            if (
                leg.get("_fomoRelayPreviewChain") != "robinhood"
                or (dest is not None and dest != 4663)
                or leg.get("chain") not in (None, "robinhood")
            ):
                self._fomo_status_diag_locked(rid, "fomoStatusChainUnproven", leg)
                return None
            leg["chain"] = "robinhood"
            leg["tSuccessPushMs"] = t_obs
            leg["wsSha"] = body_sha
            leg["successAnchorKeys"] = ["orderId"]
            leg["successEvidence"] = {
                "version": 1,
                "platform": "fomo",
                "channel": "fomo-status-http",
                "status": "success",
                "txHash": None,
                "txDigest": None,
                "matchedKeys": ["orderId"],
                "correlation": "status-query-relaySwapId",
                "observedAtMs": t_obs,
                "requestObservedAtMs": t_req,
                "frameSha": body_sha,
            }
            if leg.get("pendingBind"):
                leg["pendingBind"] = False
                self._promote_leg_locked(leg)
            self._fomo_status_diag_locked(rid, "fomoStatusAdopted", leg)
            self._add_event_locked(rid, {
                "t": t_obs,
                "tw": _wall_iso(),
                "kind": "fomo_status_success",
                "platform": "fomo",
                "host": "prod-api.fomo.family",
                "sha": body_sha,
            })
            return leg

    def _fomo_mobula_diag_locked(self, rid, key, leg=None, leg_key=None):
        self.diag[key] += 1
        if rid:
            self.run_diag[rid][key] += 1
        if leg is not None and leg_key:
            st = leg.setdefault("_fomoMobula", {})
            st[leg_key] = st.get(leg_key, 0) + 1

    @staticmethod
    def _fomo_mobula_leg_open(leg):
        return (
            leg.get("platform") == "fomo"
            and leg.get("orderRequestSource") == "fomo-solana-execution"
            and leg.get("anchorRole") == "order"
            and not leg.get("windowClosed")
            and not leg.get("_anchorVeto")
            and not leg.get("dup")
            and not leg.get("_fomoRelayFrozen")
            and (leg.get("_anchor") or {}).get("orderId") is None
        )

    def bind_fomo_mobula_status(self, window, intent_id, t_req):
        """v10.27 request hook: route one Mobula `/swaps/v3/status` GET to its execution leg.

        A leg already bound to this intentId takes every later poll (counted). Otherwise the
        first GET at/after an open execution leg's transport whose intentId equals that leg's
        candidate (latest Mobula preview observed at/before the transport) binds the leg.
        No execution leg yet / mismatch / several matching legs / intent already bound →
        not bound, counted with a reason. Returns the leg or None; the id is never logged.
        """
        rid, epoch = window
        with self.lock:
            mark = self.marks.get(rid)
            if not mark or mark.get("closed") is not None or mark.get("epoch") != epoch:
                self._fomo_mobula_diag_locked(None, "fomoMobulaStatusWindowClosed")
                return None
            legs = self.legs.get(rid, [])
            bound = [
                leg for leg in legs
                if (leg.get("_fomoMobula") or {}).get("bound")
                and (leg.get("_fomoMobulaIntent") or {}).get("intentId") == intent_id
            ]
            if bound:
                leg = bound[0]
                if leg.get("windowClosed"):
                    self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusLegIneligible")
                    return None
                st = leg["_fomoMobula"]
                st["statusRequests"] = st.get("statusRequests", 0) + 1
                # A later execution whose candidate is the same, already bound intent cannot bind.
                for other in legs:
                    if (
                        other is not leg
                        and not (other.get("_fomoMobula") or {}).get("bound")
                        and (other.get("_fomoMobulaIntent") or {}).get("intentId") == intent_id
                        and isinstance(other.get("tOrderOutMs"), (int, float))
                        and other["tOrderOutMs"] <= t_req
                    ):
                        other["_fomoMobula"]["bindMissing"] = "intent-already-bound"
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusRequestRouted")
                return leg
            execs = [
                leg for leg in legs
                if self._fomo_mobula_leg_open(leg)
                and isinstance(leg.get("tOrderOutMs"), (int, float))
                and leg["tOrderOutMs"] <= t_req
            ]
            if not execs:
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusNoExecutionLeg")
                return None
            candidates = [
                leg for leg in execs
                if leg.get("_fomoMobulaIntent") and not leg["_fomoMobula"].get("bound")
            ]
            if not candidates:
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusNoCandidate")
                return None
            hits = [leg for leg in candidates if leg["_fomoMobulaIntent"]["intentId"] == intent_id]
            if not hits:
                one = candidates[0] if len(candidates) == 1 else None
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusIntentMismatch", one, "intentMismatch")
                return None
            if len(hits) > 1:
                for leg in hits:
                    leg["_fomoMobula"]["bindMissing"] = "ambiguous-execution-candidate"
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusAmbiguousLeg")
                return None
            leg = hits[0]
            if leg.get("incomplete") or leg.get("tSuccessPushMs") is not None:
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusLegIneligible", leg, "ineligible")
                return None
            st = leg["_fomoMobula"]
            st["bound"] = True
            st.pop("bindMissing", None)
            st["statusRequests"] = 1
            st["firstRequestMs"] = t_req
            self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusBound")
            self._add_event_locked(rid, {
                "t": t_req,
                "tw": _wall_iso(),
                "kind": "fomo_mobula_status_bound",
                "platform": "fomo",
                "host": "prod-api.fomo.family",
            })
            return leg

    def observe_fomo_mobula_status(self, window, leg, t_req, t_obs, verdict, label, body_sha):
        """v10.27 response hook (t_obs frozen at hook entry) for a GET bound to `leg`.

        The FIRST HTTP 200 + success===true + responseObject.status=="SUCCESS" response is the
        leg's platform success (channel fomo-mobula-status-http). "FAILED" is recorded as failure
        evidence and ends the leg's status success path. Per leg: response count, pending count,
        max/success server hold (response − request of the same flow, HK monotonic ms).
        Chain proof = the bound candidate preview's destinationNetworkId (robinhood/bsc).
        """
        rid, epoch = window
        with self.lock:
            mark = self.marks.get(rid)
            if (
                not mark or mark.get("closed") is not None or mark.get("epoch") != epoch
                or leg.get("windowClosed")
            ):
                self._fomo_mobula_diag_locked(None, "fomoMobulaStatusWindowClosed")
                return None
            st = leg.setdefault("_fomoMobula", {})
            held = round(t_obs - t_req, 1)
            st["responses"] = st.get("responses", 0) + 1
            if st.get("maxHeldMs") is None or held > st["maxHeldMs"]:
                st["maxHeldMs"] = held
            if verdict == "reject":
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusReject." + label, leg, "rejected")
                return None
            if verdict == "pending":
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusPending", leg, "pending")
                return None
            if leg.get("tSuccessPushMs") is not None:
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusAfterSuccess", leg, "afterSuccess")
                return None
            if st.get("failedAtMs") is not None:
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusAfterFailed", leg, "afterFailed")
                return None
            if verdict == "failed":
                st["failedAtMs"] = t_obs
                st["failedRequestMs"] = t_req
                leg["incomplete"] = leg.get("incomplete") or "mobula-status-failed"
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusFailed")
                self._add_event_locked(rid, {
                    "t": t_obs,
                    "tw": _wall_iso(),
                    "kind": "fomo_mobula_status_failed",
                    "platform": "fomo",
                    "host": "prod-api.fomo.family",
                    "sha": body_sha,
                })
                return None
            if leg.get("_anchorVeto") or leg.get("dup") or leg.get("incomplete"):
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusLegIneligible", leg, "ineligible")
                return None
            t_exec = leg.get("tOrderOutMs")
            if not isinstance(t_exec, (int, float)) or t_req < t_exec or t_obs < t_exec:
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusBeforeExecution", leg, "beforeExecution")
                return None
            chain = (leg.get("_fomoMobulaIntent") or {}).get("chain")
            if chain not in ("robinhood", "bsc") or leg.get("chain") not in (None, chain):
                self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusChainUnproven", leg, "chainUnproven")
                return None
            leg["chain"] = chain
            leg["tSuccessPushMs"] = t_obs
            leg["wsSha"] = body_sha
            leg["successAnchorKeys"] = ["intentId"]
            leg["successEvidence"] = {
                "version": 1,
                "platform": "fomo",
                "channel": "fomo-mobula-status-http",
                "status": "success",
                "txHash": None,
                "txDigest": None,
                "matchedKeys": ["intentId"],
                "correlation": "status-query-intentId+preview-candidate",
                "observedAtMs": t_obs,
                "requestObservedAtMs": t_req,
                "frameSha": body_sha,
            }
            st["firstSuccessResponseMs"] = t_obs
            st["successRequestMs"] = t_req
            st["successHeldMs"] = held
            if leg.get("pendingBind"):
                leg["pendingBind"] = False
                self._promote_leg_locked(leg)
            self._fomo_mobula_diag_locked(rid, "fomoMobulaStatusAdopted")
            self._add_event_locked(rid, {
                "t": t_obs,
                "tw": _wall_iso(),
                "kind": "fomo_mobula_status_success",
                "platform": "fomo",
                "host": "prod-api.fomo.family",
                "sha": body_sha,
            })
            return leg

    # ── v10.28 FOMO Solana: execution signature → provider signatureSubscribe → signatureNotification ──
    _FOMO_REST_INCOMPLETE = frozenset((
        "swaps-baseline-missing", "ambiguous-execution-candidate", "ambiguous-swap-record",
        "execution-wall-clock-missing",
    ))

    def _fomo_provider_diag_locked(self, rid, key, leg=None, leg_key=None):
        self.diag[key] += 1
        if rid:
            self.run_diag[rid][key] += 1
        if leg is not None and leg_key:
            st = leg.setdefault("_fomoProvider", {})
            st[leg_key] = st.get(leg_key, 0) + 1

    def note_fomo_exec_sig(self, leg, kind, sig, reason):
        """v10.28: record one execution transport's derived first signature on its (fanout-folded) leg.

        Only the signature (public on chain) is kept, as the private `_fomoExecSig`; per transport a
        bounded {transport, sigDerived, reason}. Every derived signature of one execution must agree,
        else the leg has no identity (`fomo-exec-sig-conflict`). Undecodable formats are counted only.
        """
        with self.lock:
            if leg.get("windowClosed"):
                return
            rid = leg.get("runId")
            st = leg.setdefault("_fomoExecSigDiag", {"transports": [], "overflow": 0, "conflict": False})
            label = reason if reason in FOMO_EXEC_SIG_REASONS else "decode-failed"
            self._fomo_provider_diag_locked(rid, "fomoExecSig." + label)
            if len(st["transports"]) < FOMO_EXEC_SIG_TRANSPORTS_MAX:
                st["transports"].append({"transport": kind, "sigDerived": sig is not None, "reason": label})
            else:
                st["overflow"] += 1
                self._fomo_provider_diag_locked(rid, "fomoExecSigTransportOverflow")
            if sig is None or st["conflict"]:
                return
            cur = leg.get("_fomoExecSig")
            if cur is None:
                leg["_fomoExecSig"] = sig
                self._fomo_provider_diag_locked(rid, "fomoExecSigIdentity")
            elif cur != sig:
                st["conflict"] = True
                leg["_fomoExecSig"] = None
                self._fomo_provider_diag_locked(rid, "fomoExecSigConflict")

    def _fomo_exec_sig_legs_locked(self, sig):
        out = []
        for rid in self._open_run_ids_locked(time.monotonic()):
            for leg in self.legs.get(rid, []):
                if (
                    leg.get("platform") == "fomo"
                    and leg.get("orderRequestSource") == "fomo-solana-execution"
                    and leg.get("anchorRole") == "order"
                    and leg.get("_fomoExecSig") == sig
                ):
                    out.append(leg)
        return out

    def bind_fomo_provider_subscribe(self, sig, t_sub):
        """v10.28 client frame: the page's signatureSubscribe(params[0]=sig) on the FOMO provider WS
        binds the one open execution leg whose derived signature equals sig. The subscribe must come at
        or after that leg's first execution transport. No leg / several legs / earlier / closed or vetoed
        leg → not bound, counted. Returns the leg or None; the signature is never logged."""
        with self.lock:
            hits = self._fomo_exec_sig_legs_locked(sig)
            rids = self._open_run_ids_locked(time.monotonic())
            rid0 = rids[0] if rids else None
            if not hits:
                self._fomo_provider_diag_locked(rid0, "fomoProviderSubscribeNoLeg")
                return None
            if len(hits) > 1:
                for leg in hits:
                    leg.setdefault("_fomoProvider", {})["bindMissing"] = "ambiguous-exec-sig"
                self._fomo_provider_diag_locked(rid0, "fomoProviderSubscribeAmbiguous")
                return None
            leg = hits[0]
            rid = leg.get("runId")
            if leg.get("windowClosed") or leg.get("_anchorVeto") or leg.get("dup"):
                self._fomo_provider_diag_locked(rid, "fomoProviderSubscribeLegIneligible")
                return None
            t_exec = leg.get("tOrderOutMs")
            if not isinstance(t_exec, (int, float)) or t_sub < t_exec:
                self._fomo_provider_diag_locked(rid, "fomoProviderSubscribeBeforeExecution", leg, "subscribeBeforeExecution")
                return None
            st = leg.setdefault("_fomoProvider", {})
            st["subscribes"] = st.get("subscribes", 0) + 1
            if st.get("bound"):
                self._fomo_provider_diag_locked(rid, "fomoProviderSubscribeRepeat")
                return leg
            st["bound"] = True
            st.pop("bindMissing", None)
            st["subscribeMs"] = t_sub
            self._fomo_provider_diag_locked(rid, "fomoProviderSubscribeBound")
            self._add_event_locked(rid, {
                "t": t_sub, "tw": _wall_iso(), "kind": "fomo_provider_subscribe_bound",
                "platform": "fomo", "host": FOMO_PROVIDER_WS_HOST,
            })
            return leg

    def _fomo_provider_gate_locked(self, leg, sig):
        """None = the leg may take this exact-signature notification as F-SOL platform success."""
        if leg.get("_anchorVeto") or leg.get("dup"):
            return "leg-ineligible"
        if leg.get("_fomoRelayFrozen") or (leg.get("_anchor") or {}).get("orderId") is not None:
            return "leg-relay-bound"
        if (leg.get("_fomoMobula") or {}).get("bound"):
            return "leg-mobula-bound"
        if leg.get("incomplete") and leg["incomplete"] not in self._FOMO_REST_INCOMPLETE:
            return "leg-incomplete"
        if leg.get("_fomoPreviewSource") != "solana":
            return "preview-not-solana"
        if leg.get("chain") not in (None, "solana"):
            return "chain-conflict"
        if leg.get("txHash") is not None and leg["txHash"] != sig:
            return "tx-conflict"
        return None

    def observe_fomo_provider_signature(self, sig, verdict, t_obs, frame_sha):
        """v10.28 server frame (t_obs frozen at frame arrival, HK monotonic): the first mapped
        signatureNotification for a bound leg's own signature. value.err null → platform success
        (channel fomo-provider-signature-ws; the page's "Bought" toast condition); non-null → failure
        evidence. A `fomo-swaps-rest` success with the same signature is replaced (WS wins); every
        other adopted success stays frozen. Returns the leg on success adoption, else None."""
        with self.lock:
            hits = [
                leg for leg in self._fomo_exec_sig_legs_locked(sig)
                if (leg.get("_fomoProvider") or {}).get("bound")
            ]
            rids = self._open_run_ids_locked(time.monotonic())
            rid0 = rids[0] if rids else None
            if len(hits) != 1:
                self._fomo_provider_diag_locked(rid0, "fomoProviderNotifyNoLeg")
                return None
            leg = hits[0]
            rid = leg.get("runId")
            st = leg["_fomoProvider"]
            st["notifications"] = st.get("notifications", 0) + 1
            if leg.get("windowClosed"):
                self._fomo_provider_diag_locked(rid, "fomoProviderWindowClosed")
                return None
            if st.get("firstNotifyMs") is not None:
                self._fomo_provider_diag_locked(rid, "fomoProviderNotifyRepeat")
                return None
            if t_obs < st.get("subscribeMs", float("inf")):
                self._fomo_provider_diag_locked(rid, "fomoProviderNotifyBeforeSubscribe")
                return None
            st["firstNotifyMs"] = t_obs
            if verdict == "failed":
                st["failure"] = {
                    "version": 1, "platform": "fomo", "channel": FOMO_PROVIDER_WS_CHANNEL,
                    "status": "failed", "txHash": sig, "matchedKeys": ["txHash"],
                    "correlation": "provider-signature-subscribe+exec-sig",
                    "observedAtMs": t_obs, "frameSha": frame_sha,
                }
                if leg.get("tSuccessPushMs") is None and (
                    not leg.get("incomplete") or leg["incomplete"] in self._FOMO_REST_INCOMPLETE
                ):
                    leg["incomplete"] = "fomo-provider-signature-failed"
                self._fomo_provider_diag_locked(rid, "fomoProviderSignatureFailed")
                self._add_event_locked(rid, {
                    "t": t_obs, "tw": _wall_iso(), "kind": "fomo_provider_signature_failed",
                    "platform": "fomo", "host": FOMO_PROVIDER_WS_HOST, "sha": frame_sha,
                })
                return None
            gate = self._fomo_provider_gate_locked(leg, sig)
            if gate:
                st["successGateFail"] = gate
                self._fomo_provider_diag_locked(rid, "fomoProviderSuccessGate." + gate)
                return None
            prior = leg.get("successEvidence") or {}
            if leg.get("tSuccessPushMs") is not None:
                if prior.get("channel") != "fomo-swaps-rest" or leg.get("txHash") != sig:
                    self._fomo_provider_diag_locked(rid, "fomoProviderAfterSuccess")
                    return None
                st["replacedRestAtMs"] = leg["tSuccessPushMs"]
                self._fomo_provider_diag_locked(rid, "fomoProviderReplacedRest")
            if leg.get("incomplete") in self._FOMO_REST_INCOMPLETE:
                st["restIncomplete"] = leg["incomplete"]
                leg["incomplete"] = None
            leg["chain"] = "solana"
            leg["txHash"] = sig
            leg["tSuccessPushMs"] = t_obs
            leg["wsSha"] = frame_sha
            leg["successAnchorKeys"] = ["txHash"]
            digest = hashlib.sha256(sig.encode()).hexdigest()
            leg["successEvidence"] = {
                "version": 1,
                "platform": "fomo",
                "channel": FOMO_PROVIDER_WS_CHANNEL,
                "status": "success",
                "txHash": sig,
                "txDigest": "-".join(digest[i:i+16] for i in range(0, 64, 16)),
                "matchedKeys": ["txHash"],
                "correlation": "provider-signature-subscribe+exec-sig",
                "observedAtMs": t_obs,
                "subscribeObservedAtMs": st.get("subscribeMs"),
                "frameSha": frame_sha,
            }
            if leg.get("pendingBind"):
                leg["pendingBind"] = False
                self._promote_leg_locked(leg)
            self._fomo_provider_diag_locked(rid, "fomoProviderSignatureAdopted")
            self._add_event_locked(rid, {
                "t": t_obs, "tw": _wall_iso(), "kind": "fomo_provider_signature_success",
                "platform": "fomo", "host": FOMO_PROVIDER_WS_HOST, "sha": frame_sha,
            })
            return leg

    # ── v10.33 Axiom ──────────────────────────────────────────────────────────
    def _axiom_diag_locked(self, rid, key):
        self.diag[key] += 1
        if rid:
            self.run_diag[rid][key] += 1

    def _axiom_window_locked(self, window, t):
        """(lock held) The run of the window captured at hook entry, or None (closed/TTL/reopened)."""
        rid, epoch = window
        mark = self.marks.get(rid)
        now = time.monotonic()
        if mark and mark["closed"] is None and now - mark["opened"] >= MARK_TTL_S:
            mark["closed"] = now
            self._freeze_run_locked(rid)
        if not mark or mark["closed"] is not None or mark.get("epoch") != epoch or t < mark["opened"] * 1000:
            return None
        return rid

    def note_axiom_send_unproven(self, window, transport, reason, t_obs):
        """A send request on an exact Axiom host/path whose Origin/body is not the proven shape: counted only
        (no leg, no event, no value)."""
        label = reason if reason in AXIOM_SEND_UNPROVEN_REASONS else "body-shape"
        with self.lock:
            rid = self._axiom_window_locked(window, t_obs)
            self._axiom_diag_locked(rid, f"axiomSendUnproven.{transport}.{label}")

    def note_axiom_api_flags(self, window, flags, t_obs):
        """v10.45: one api.axiom.trade send whose signature was derived (parsed only under a capture window) → the
        global diag and, while the hook-entry window is still open, the run's diag count it under its leading-number
        pair (bounded per counter, _axiom_api_flags_key). Diag only: no leg, event or value; numbers never interpreted."""
        with self.lock:
            rid = self._axiom_window_locked(window, t_obs)
            self.diag[_axiom_api_flags_key(self.diag, flags)] += 1
            if rid:
                counter = self.run_diag[rid]
                counter[_axiom_api_flags_key(counter, flags)] += 1

    def axiom_send_in_open_window(self, window, ev, sig, transport):
        """v10.33: one proven Axiom send (signature derived in memory) → (rid, leg | None, verdict).

        verdict: "new" = the first send of this signature opened an order leg (anchor = this request hook,
        chain solana, head snapshot frozen by the caller); "fold" = same signature as an existing leg of this
        run (the Hellomoon fanout + Axiom API send of one tx, at any time) → same leg, counted per transport;
        "conflict" = a different signature within AXIOM_SEND_FANOUT_MS of the latest leg's first send → that
        leg is vetoed (incomplete axiom-send-sig-conflict) and this signature never gets a leg in the run;
        "no-window" / "overflow" → nothing. The signature is kept only as the leg's anchor txHash."""
        with self.lock:
            rid = self._axiom_window_locked(window, ev["t"])
            if rid is None:
                self.diag["orderReqNoWindow"] += 1
                return None, None, "no-window"
            t = ev["t"]
            axiom_legs = [
                x for x in self.legs[rid]
                if x.get("platform") == AXIOM_PLATFORM and x.get("orderRequestSource") == AXIOM_SEND_SOURCE
            ]
            conflicted = self.axiom_conflict_sigs.setdefault(rid, set())
            if sig in conflicted:
                self._axiom_diag_locked(rid, "axiomSendConflictSig")
                return rid, None, "conflict"
            same = next((x for x in axiom_legs if x.get("_axiomSig") == sig), None)
            if same is not None:
                st = same["_axiomSend"]
                st["transports"][transport] = st["transports"].get(transport, 0) + 1
                st["lastMs"] = max(st["lastMs"], t)
                self._axiom_diag_locked(rid, "axiomSendFold")
                self._add_event_locked(rid, {
                    "t": t, "tw": ev["tw"], "kind": "axiom_send_req", "platform": AXIOM_PLATFORM,
                    "host": ev["host"], "transport": transport, "flowId": ev["flowId"],
                })
                return rid, same, "fold"
            latest = axiom_legs[-1] if axiom_legs else None
            if (
                latest is not None
                and isinstance(latest.get("tOrderOutMs"), (int, float))
                and abs(t - latest["tOrderOutMs"]) <= AXIOM_SEND_FANOUT_MS
            ):
                conflicted.add(sig)
                latest["_axiomSend"]["conflict"] = True
                if not latest.get("incomplete"):
                    latest["incomplete"] = "axiom-send-sig-conflict"
                self._veto_leg_locked(latest)
                self._axiom_diag_locked(rid, "axiomSendSigConflict")
                self._add_event_locked(rid, {
                    "t": t, "tw": ev["tw"], "kind": "axiom_send_conflict", "platform": AXIOM_PLATFORM,
                    "host": ev["host"], "transport": transport, "flowId": ev["flowId"],
                })
                return rid, None, "conflict"
            if len(self.legs[rid]) >= MAX_LEGS_PER_RUN:
                self.overflow[rid]["legs"] += 1
                return None, None, "overflow"
            self._add_event_locked(rid, ev)
            leg = self._new_leg_locked(rid, AXIOM_PLATFORM, "solana", ev)
            if leg is None:
                return None, None, "overflow"
            leg["_axiomSig"] = sig
            leg["_anchor"]["txHash"] = sig
            leg["txHash"] = sig
            leg["_axiomSend"] = {
                "transports": {transport: 1}, "firstTransport": transport, "lastMs": t, "conflict": False,
            }
            self._axiom_diag_locked(rid, "axiomSendLeg")
            return rid, leg, "new"

    def observe_axiom_user_tx(self, sig, side, t_obs, frame_sha, host):
        """v10.33: a cluster user-tx frame whose content[0] equals an open Axiom leg's own send signature is
        that leg's platform success (t_obs = frame hook entry). First adoption frozen; vetoed / closed /
        before-send / unknown signature → counted only. Returns the leg on adoption."""
        with self.lock:
            return self._observe_axiom_user_tx_locked(
                lambda leg: leg.get("_axiomSig") == sig, sig, False, side, t_obs, frame_sha, host)[0]

    def observe_axiom_evm_user_tx(self, key, side, t_obs, frame_sha, host, wallet=None):
        """v10.38: a bnb-v2|rh-v2 user-tx entry (chainId, lowercase hash) is the platform success of the Axiom EVM
        order leg with that exact (chainId, hash) — never an approve leg. Same gates as Solana (open window,
        at/after the send, first adoption frozen). Returns the leg on adoption, else None.

        v10.41: a leg bound to a same-nonce replacement also matches its replacement key (later frames for it
        count axiomUserTxRepeat). An entry that matched no leg by hash (not ambiguous/ineligible) on a chain in
        AXIOM_EVM_REPLACEMENT_CHAIN_IDS with side "sell" records a pending replacement (first frame's time/sha/
        host frozen) and starts one resolver off the hook (_axiom_evm_replacement_resolve). The wallet is only
        handed to that resolver for the in-memory comparison; it is never stored."""
        rid = None
        with self.lock:
            leg, verdict = self._observe_axiom_user_tx_locked(
                lambda x: x.get("_axiomEvmKey") == key or x.get("_axiomEvmReplacementKey") == key,
                key[1], True, side, t_obs, frame_sha, host)
            if verdict == "no-leg" and key[0] in AXIOM_EVM_REPLACEMENT_CHAIN_IDS and side == "sell":
                rid = self._axiom_evm_replacement_pending_locked(key, side, t_obs, frame_sha, host)
        if rid is not None:
            _axiom_evm_spawn(_axiom_evm_replacement_resolve, self, rid, key, wallet, _jsonrpc)
        return leg

    def _observe_axiom_user_tx_locked(self, match, tx_hash, order_only, side, t_obs, frame_sha, host):
        """(lock held) Shared Axiom user-tx adoption (Solana and EVM). order_only: EVM — approve legs never bind.
        → (leg | None, verdict); verdict ∈ adopted | no-leg | ambiguous | ineligible | before-send | repeat."""
        rids = self._open_run_ids_locked(time.monotonic())
        rid0 = rids[0] if rids else None
        hits = [
            leg for rid in rids for leg in self.legs.get(rid, [])
            if leg.get("platform") == AXIOM_PLATFORM and match(leg)
        ]
        if len(hits) != 1:
            self._axiom_diag_locked(rid0, "axiomUserTxNoLeg" if not hits else "axiomUserTxAmbiguous")
            return None, ("no-leg" if not hits else "ambiguous")
        leg = hits[0]
        rid = leg.get("runId")
        if (
            leg.get("windowClosed") or leg.get("_anchorVeto") or leg.get("dup")
            or (order_only and leg.get("anchorRole") != "order")
        ):
            self._axiom_diag_locked(rid, "axiomUserTxLegIneligible")
            return None, "ineligible"
        t0 = leg.get("tOrderOutMs")
        if not isinstance(t0, (int, float)) or t_obs < t0:
            self._axiom_diag_locked(rid, "axiomUserTxBeforeSend")
            return None, "before-send"
        if leg.get("tSuccessPushMs") is not None:
            self._axiom_diag_locked(rid, "axiomUserTxRepeat")
            return None, "repeat"
        self._axiom_diag_locked(rid, "axiomUserTxAdopted")
        self._adopt_axiom_success_locked(leg, tx_hash, side, t_obs, frame_sha, host, "user-tx-room+send-sig")
        return leg, "adopted"

    def _adopt_axiom_success_locked(self, leg, tx_hash, side, t_obs, frame_sha, host, correlation):
        """(lock held) Write an Axiom user-tx success onto leg — one shape for the exact-hash path and the v10.41
        same-nonce replacement path (the caller has passed every gate; first adoption is frozen by the caller)."""
        leg["tSuccessPushMs"] = t_obs
        leg["wsSha"] = frame_sha
        leg["successAnchorKeys"] = ["txHash"]
        digest = hashlib.sha256(tx_hash.encode()).hexdigest()
        leg["successEvidence"] = {
            "version": 1,
            "platform": AXIOM_PLATFORM,
            "channel": AXIOM_SUCCESS_CHANNEL,
            "status": "success",
            "txHash": tx_hash,
            "txDigest": "-".join(digest[i:i+16] for i in range(0, 64, 16)),
            "matchedKeys": ["txHash"],
            "correlation": correlation,
            "observedAtMs": t_obs,
            "frameSha": frame_sha,
            "side": side if side in ("buy", "sell") else None,
        }
        self._add_event_locked(leg.get("runId"), {
            "t": t_obs, "tw": _wall_iso(), "kind": "ws_success", "platform": AXIOM_PLATFORM,
            "host": host, "sha": frame_sha,
        })

    # ── v10.43 Axiom EVM page RPC confirmation (toast source) ─────────────────
    def note_axiom_evm_rpc(self, window, t_obs, channel, label, n=1):
        """v10.43: count one fixed label of an Axiom EVM page-RPC channel (axiomEvmRpc.<channel>.<label>), globally
        and on the window's run while it is open. Counts only: no value, no leg, no event."""
        with self.lock:
            rid = self._axiom_window_locked(window, t_obs)
            key = f"axiomEvmRpc.{channel}.{label}"
            self.diag[key] += n
            if rid:
                self.run_diag[rid][key] += n

    def observe_axiom_evm_rpc_arrival(self, window, t_req, key, channel, api, t_obs):
        """v10.43: a page-side confirmation of the exact Axiom EVM tx `key` (chainId, lowercase hash), seen at the
        proxy at t_obs → chain-domain arrival `channel` on that tx's order leg: `_channelArrivals[channel] = {tMs, api}`
        (the shape note_channel_arrival writes; first arrival per leg and channel frozen). The leg must be the only
        Axiom leg of the run whose window was open at the poll's request (t_req) with that effective key — the send key,
        or the same-nonce replacement key once bound (v10.41; a bound leg no longer answers to its replaced send key)
        — anchorRole order (never approve), not dup/vetoed/window-closed, sent at or before t_obs. Never platform
        success, hkL1aMs, eligibility or anchor. → verdict in AXIOM_EVM_RPC_VERDICTS, counted per channel."""
        with self.lock:
            rid = self._axiom_window_locked(window, t_req)
            hits = [
                leg for leg in (self.legs.get(rid, []) if rid else [])
                if leg.get("platform") == AXIOM_PLATFORM
                and key in (leg.get("_axiomEvmKey"), leg.get("_axiomEvmReplacementKey"))
            ]
            leg = hits[0] if len(hits) == 1 else None
            if rid is None:
                verdict = "no-window"
            elif leg is None:
                verdict = "no-leg" if not hits else "ambiguous"
            elif leg.get("windowClosed") or leg.get("_anchorVeto") or leg.get("dup") \
                    or leg.get("anchorRole") != "order":
                verdict = "ineligible"
            elif leg.get("_axiomEvmReplacementKey") not in (None, key):
                verdict = "replaced"
            elif not isinstance(leg.get("tOrderOutMs"), (int, float)) or t_obs < leg["tOrderOutMs"]:
                verdict = "before-send"
            elif channel in (leg.get("_channelArrivals") or {}):
                verdict = "repeat"
            else:
                leg.setdefault("_channelArrivals", {})[channel] = {"tMs": t_obs, "api": api}
                self.diag["chainChannelArrivals"] = self.diag.get("chainChannelArrivals", 0) + 1
                verdict = "adopted"
            self._axiom_diag_locked(rid, f"axiomEvmRpc.{channel}.{verdict}")
            return verdict

    # ── v10.41 Axiom EVM same-nonce replacement ───────────────────────────────
    def _axiom_evm_replacement_diag_locked(self, rid, key):
        """Global + per-run counter; a run that is already pruned gets no per-run entry back."""
        self._axiom_diag_locked(rid if rid in self.marks else None, key)

    def _axiom_evm_replacement_pending_locked(self, key, side, t_obs, frame_sha, host):
        """(lock held) Record / re-arm the pending replacement for (chainId, hash) in the newest open run → that
        run id when a resolver must start, else None. Repeats dedupe while pending or bound
        (axiomEvmReplacementDedup); at most AXIOM_EVM_REPLACEMENT_RESOLVERS_PER_RUN resolvers per run
        (axiomEvmReplacementCapped). A failed lookup re-arms on a later frame, keeping the FIRST frame's
        time/sha/host."""
        rids = self._open_run_ids_locked(time.monotonic())
        if not rids:
            return None
        rid = rids[0]
        st = self.axiom_evm_replacements.setdefault(rid, {"started": 0, "entries": {}})
        ent = st["entries"].get(key)
        if ent is not None and ent["state"] in ("pending", "bound"):
            self._axiom_diag_locked(rid, "axiomEvmReplacementDedup")
            return None
        if st["started"] >= AXIOM_EVM_REPLACEMENT_RESOLVERS_PER_RUN:
            self._axiom_diag_locked(rid, "axiomEvmReplacementCapped")
            return None
        if ent is None:
            ent = st["entries"][key] = {"t": t_obs, "sha": frame_sha, "host": host, "side": side}
        ent["state"] = "pending"
        st["started"] += 1
        self._axiom_diag_locked(rid, "axiomEvmReplacementStarted")
        return rid

    def _axiom_evm_replacement_entry_locked(self, rid, key):
        return ((self.axiom_evm_replacements.get(rid) or {}).get("entries") or {}).get(key)

    def axiom_evm_replacement_failed(self, rid, key, reason):
        """v10.41: the eth_getTransactionByHash proof failed → axiomEvmReplacementLookup.<reason>; no bind. The
        pending entry is re-armable by a later frame (within the per-run cap)."""
        label = reason if reason in AXIOM_EVM_REPLACEMENT_LOOKUP_REASONS else "shape"
        with self.lock:
            ent = self._axiom_evm_replacement_entry_locked(rid, key)
            if ent is not None and ent["state"] == "pending":
                ent["state"] = "failed"
            self._axiom_evm_replacement_diag_locked(rid, "axiomEvmReplacementLookup." + label)

    def _axiom_evm_replacement_gate_locked(self, rid, key, wallet, ytx, open_rids):
        """(lock held) Gates shared by the candidate pick and the bind → (entry, [candidate legs]) or (None, reason).

        The pending entry's run is still open (WindowClosed); the frame wallet equals Y.from (WalletMismatch);
        candidates are open-run Axiom legs with anchorRole order, orderRequestSource axiom-evm-send, recovery
        material (BSC order legs), the same chainId and nonce as Y, signed `to` == Y.to, not dup / vetoed / closed,
        no success, no receipt and no replacement yet."""
        ent = self._axiom_evm_replacement_entry_locked(rid, key)
        if ent is None or ent["state"] != "pending" or rid not in open_rids:
            return None, "WindowClosed"
        if wallet is None or wallet != ytx["from"]:
            return None, "WalletMismatch"
        chain_id = key[0]
        return ent, [
            leg for r in open_rids for leg in self.legs.get(r, [])
            if leg.get("platform") == AXIOM_PLATFORM
            and leg.get("anchorRole") == "order"
            and leg.get("orderRequestSource") == AXIOM_EVM_SEND_SOURCE
            and leg.get("_axiomEvmRecover") is not None
            and (leg.get("_axiomEvmSend") or {}).get("chainId") == chain_id
            and leg["_axiomEvmSend"].get("nonce") == ytx["nonce"]
            and leg.get("_axiomEvmTo") == ytx["to"]
            and not leg.get("dup") and not leg.get("_anchorVeto") and not leg.get("windowClosed")
            and leg.get("tSuccessPushMs") is None and leg.get("successEvidence") is None
            and leg.get("tReceiptMs") is None and leg.get("receipt") is None
            and leg.get("_axiomEvmReplacementKey") is None
            and leg.get("incomplete") in (None, "receipt poll timeout")
        ]

    def _axiom_evm_replacement_miss_locked(self, rid, key, reason):
        """(lock held) A failed gate: the pending entry becomes re-armable, axiomEvmReplacement<reason> counted."""
        ent = self._axiom_evm_replacement_entry_locked(rid, key)
        if ent is not None and ent["state"] == "pending":
            ent["state"] = "failed"
        self._axiom_evm_replacement_diag_locked(rid, "axiomEvmReplacement" + reason)
        return None

    def axiom_evm_replacement_candidates(self, rid, key, wallet, ytx):
        """v10.41: after a successful lookup, pick the legs whose sender must be recovered → [(leg, recovery
        material)] (1..AXIOM_EVM_REPLACEMENT_RECOVER_MAX), or None with the miss counted (WindowClosed /
        WalletMismatch / NoLeg / Ambiguous). The material is copied out so recovery runs outside the lock."""
        with self.lock:
            ent, cands = self._axiom_evm_replacement_gate_locked(
                rid, key, wallet, ytx, self._open_run_ids_locked(time.monotonic()))
            if ent is None:
                return self._axiom_evm_replacement_miss_locked(rid, key, cands)
            if not cands:
                return self._axiom_evm_replacement_miss_locked(rid, key, "NoLeg")
            if len(cands) > AXIOM_EVM_REPLACEMENT_RECOVER_MAX:
                return self._axiom_evm_replacement_miss_locked(rid, key, "Ambiguous")
            return [(leg, leg["_axiomEvmRecover"]) for leg in cands]

    def bind_axiom_evm_replacement(self, rid, key, wallet, ytx, senders):
        """v10.41: bind a proven replacement Y = key (chainId, hash) — ytx {from, nonce, to} from the chain — to the
        one Axiom EVM order leg it replaces. senders = [(candidate leg, sender recovered outside the lock | None)].
        → (leg, receipt hash to poll | None) on bind, else (None, None).

        Every gate is re-checked under the lock (state may have changed during recovery; each failure counts
        axiomEvmReplacement<Reason> and binds nothing): _axiom_evm_replacement_gate_locked (WindowClosed /
        WalletMismatch); a candidate that was not part of the recovery → Ambiguous; exactly one candidate whose
        recovered sender == Y.from (== the frame wallet), else Ambiguous (several), SenderUnproven (none, and a
        recovery returned None) or NoLeg (none); the frozen frame time is at/after its send (BeforeSend) and inside
        its run window (WindowClosed). On bind: txHash = Y, _axiomEvmKey (X) and _anchor stay,
        _axiomEvmReplacementKey = Y, the recovery material is dropped, success adopted with the frozen frame
        (correlation user-tx-room+same-nonce-replacement), the receipt poll switches to Y with its deadline extended
        to ≥ now + AXIOM_EVM_REPLACEMENT_RECEIPT_EXTEND_S."""
        restart = None
        with self.lock:
            now = time.monotonic()
            ent, cands = self._axiom_evm_replacement_gate_locked(rid, key, wallet, ytx, self._open_run_ids_locked(now))

            def miss(reason):
                self._axiom_evm_replacement_miss_locked(rid, key, reason)
                return None, None

            if ent is None:
                return miss(cands)
            recovered = []
            for leg in cands:
                hit = next((s for x, s in senders if x is leg), Ellipsis)
                if hit is Ellipsis:
                    return miss("Ambiguous")  # a candidate appeared after the pick: not proven unique
                recovered.append((leg, hit))
            matched = [leg for leg, sender in recovered if sender == ytx["from"]]
            if len(matched) != 1:
                if matched:
                    return miss("Ambiguous")
                return miss("SenderUnproven" if any(sender is None for _, sender in recovered) else "NoLeg")
            leg = matched[0]
            t_obs = ent["t"]
            t0 = leg.get("tOrderOutMs")
            if not isinstance(t0, (int, float)) or t_obs < t0:
                return miss("BeforeSend")
            mark = self.marks.get(leg.get("runId")) or {}
            if mark.get("closed") is not None or not isinstance(mark.get("opened"), (int, float)) \
                    or t_obs < mark["opened"] * 1000:
                return miss("WindowClosed")
            chain_id, y_hash = key
            leg.pop("_axiomEvmRecover", None)
            leg["txHash"] = y_hash
            leg["_axiomEvmReplacementKey"] = key
            leg["_axiomEvmReplacement"] = {
                "signedTxHash": leg["_axiomEvmKey"][1], "txHash": y_hash, "chainId": chain_id, "nonce": ytx["nonce"],
            }
            self._adopt_axiom_success_locked(
                leg, y_hash, ent["side"], t_obs, ent["sha"], ent["host"], AXIOM_EVM_REPLACEMENT_SUCCESS_CORRELATION)
            ent["state"] = "bound"
            # The live poller picks this up on its next round (or atomically at its deadline, _receipt_poll_finish);
            # a poller that already ended (timeout) or never started is restarted on Y below.
            leg["_receiptSwitch"] = {"txHash": y_hash, "deadline": now + AXIOM_EVM_REPLACEMENT_RECEIPT_EXTEND_S}
            if leg.get("incomplete") == "receipt poll timeout":
                leg["incomplete"] = None
                leg["receiptPolling"] = False
                restart = leg
            elif not leg.get("receiptPolling"):
                restart = leg
            self._axiom_evm_replacement_diag_locked(rid, "axiomEvmReplacementBound")
        h = self.claim_receipt_poll(restart) if restart is not None else None
        return leg, h

    # ── v10.36 Axiom EVM ──────────────────────────────────────────────────────
    def note_axiom_evm_send_unproven(self, window, transport, reason, t_obs):
        """An Axiom EVM send on an exact host/path whose Origin/body/tx is not the proven shape: counted only
        (axiomEvmSendUnproven.<transport>.<reason>; no leg, no event, no value)."""
        label = reason if reason in AXIOM_EVM_UNPROVEN_REASONS else "body-shape"
        with self.lock:
            rid = self._axiom_window_locked(window, t_obs)
            self._axiom_diag_locked(rid, f"axiomEvmSendUnproven.{transport}.{label}")

    def note_axiom_evm_sequencer_other(self, window, t_obs):
        with self.lock:
            self._axiom_diag_locked(self._axiom_window_locked(window, t_obs), "axiomEvmSequencerOther")

    def _axiom_evm_chain_authorized_locked(self, rid, chain):
        """No detail manifest → no chain authorization to check (same as every other platform). With one, an
        axiom (or platform-less) spec must name this chain."""
        detail = (self.marks.get(rid) or {}).get("manifestLegs")
        if not detail:
            return True
        return any(
            (not spec.get("platform") or spec["platform"] == AXIOM_PLATFORM)
            and (not spec.get("chain") or str(spec["chain"]) == chain)
            for spec in detail
        )

    def axiom_evm_send_in_open_window(self, window, ev, facts, transport):
        """v10.36: one decoded Axiom EVM send tx → (rid, leg | None, verdict).

        Legs are keyed by (chainId, hash) within the run. verdict: "new" = first observation of this tx opened a
        leg (anchor = this request hook; chain from the signed tx; swap → anchorRole "order" bound to its
        axiom×chain slot, approve → anchorRole "approve", never a slot); "fold" = same (chainId, hash) as an
        existing leg (api + sequencer fanout, any time in the window) → counted per transport, fanout += 1;
        "unauthorized" = a detail manifest without an axiom spec for this chain → counted, no leg;
        "no-window" / "overflow" → nothing. Different hashes never fold or veto each other."""
        with self.lock:
            rid = self._axiom_window_locked(window, ev["t"])
            if rid is None:
                self.diag["orderReqNoWindow"] += 1
                return None, None, "no-window"
            t = ev["t"]
            key = (facts["chainId"], facts["hash"])
            same = next((
                x for x in self.legs[rid]
                if x.get("platform") == AXIOM_PLATFORM and x.get("_axiomEvmKey") == key
            ), None)
            if same is not None:
                st = same["_axiomEvmSend"]
                st["transports"][transport] = st["transports"].get(transport, 0) + 1
                st["fanout"] += 1
                self._axiom_diag_locked(rid, "axiomEvmSendFold")
                self._add_event_locked(rid, {
                    "t": t, "tw": ev["tw"], "kind": "axiom_evm_send_req", "platform": AXIOM_PLATFORM,
                    "host": ev["host"], "transport": transport, "flowId": ev["flowId"],
                })
                return rid, same, "fold"
            if not self._axiom_evm_chain_authorized_locked(rid, facts["chain"]):
                self._axiom_diag_locked(rid, "axiomEvmSendChainUnauthorized")
                return rid, None, "unauthorized"
            if len(self.legs[rid]) >= MAX_LEGS_PER_RUN:
                self.overflow[rid]["legs"] += 1
                return None, None, "overflow"
            ev = dict(ev, anchorRole="approve" if facts["call"] == "approve" else "order")
            self._add_event_locked(rid, ev)
            leg = self._new_leg_locked(rid, AXIOM_PLATFORM, facts["chain"], ev)
            if leg is None:
                return None, None, "overflow"
            leg["_axiomEvmKey"] = key
            leg["_anchor"]["txHash"] = facts["hash"]
            leg["txHash"] = facts["hash"]
            leg["_axiomEvmSend"] = {
                "chainId": facts["chainId"], "nonce": facts["nonce"], "call": facts["call"],
                "firstTransport": transport, "transports": {transport: 1}, "fanout": 1,
            }
            if facts["chainId"] in AXIOM_EVM_REPLACEMENT_CHAIN_IDS and leg["anchorRole"] == "order":
                # v10.41 (private, in memory, never serialized): signed `to` + the recovery material (unsigned
                # fields, yParity, r, s). The sender is recovered lazily, only by a same-nonce replacement resolver
                # after its chain lookup — never at the send. The material is dropped on bind and when the window
                # freezes (close / TTL / superseded) or the run is pruned.
                leg["_axiomEvmTo"] = facts.get("to")
                leg["_axiomEvmRecover"] = facts.get("_recover")
            self._axiom_diag_locked(rid, "axiomEvmSendLeg" if facts["call"] != "approve" else "axiomEvmSendApproveLeg")
            return rid, leg, "new"

    def route_ws_frame(self, platform, ids, defer_nomatch=False):
        """入站 WS 帧按**锚身份**路由到目标腿——候选是
        所有开窗 run 内该平台未冻结的腿（不只平台最新腿：最新腿是 dup/后一轮时
        前一轮成功帧不得被整帧丢弃、成功不得落在 dup 腿）。判定：
        ①无身份键（orderId/clientOrderId/txHash）的帧不路由；
        ②与腿独立锚 _anchor 正向匹配（≥1 共同键且全部相等）的腿为候选；候选按
          非 dup > 已绑槽 > 最早出站排序；
        ③命中 dup 腿 → 归到其 formal 腿（_dupOf 链）——成功永不留在 dup 腿；formal
          与帧冲突 → 整帧不归属（多订单疑似，不猜）；
        ④零命中 → 不归属并计 diag（wsFrameNoLegMatch / wsFrameAnchorConflict）——
          缺失可见，不静默。返回 (leg|None, reason)。
        被否决腿（_anchorVeto，锚自相矛盾）不作候选——冲突帧不得驱动
        其晋升/成功；帧只命中被否决腿 → 计 wsFrameAnchorVeto（区别于锚值互斥的
        wsFrameAnchorConflict）；dup 归并目标被否决 → 同键拒收。
        defer_nomatch=True 时 no-leg-match 暂不计数——调用方可能
        把早到帧（响应未到、锚待定）缓冲后重审；冲突/否决仍是终态，照常计数。"""
        with self.lock:
            if not any(ids.get(k) is not None for k in _IDENTITY_KEYS):
                return None, "no-identity"
            now = time.monotonic()
            rids = self._open_run_ids_locked(now)
            positives, conflicts, vetoed = [], 0, 0
            for rid in rids:
                for leg in self.legs.get(rid, []):
                    if leg["platform"] != platform or leg.get("windowClosed"):
                        continue
                    verdict, _ = _anchor_verdict(leg.get("_anchor") or {}, ids)
                    if verdict == "positive":
                        if leg.get("_anchorVeto"):
                            vetoed += 1
                        else:
                            positives.append(leg)
                    elif verdict == "conflict":
                        conflicts += 1
            newest = rids[0] if rids else None
            if not positives:
                if vetoed:
                    reason, key = "anchor-veto", "wsFrameAnchorVeto"
                elif conflicts:
                    reason, key = "anchor-conflict", "wsFrameAnchorConflict"
                else:
                    reason, key = "no-leg-match", "wsFrameNoLegMatch"
                if not (defer_nomatch and key == "wsFrameNoLegMatch"):
                    # 缓冲候选的零命中推迟计数（缓冲/重审后仍零命中才计）；
                    # 冲突/否决是终态，照常即计
                    self.diag[key] += 1
                    if newest:
                        self.run_diag[newest][key] += 1
                return None, reason

            # 候选排序：非 dup > 已绑槽（formal）> 最早出站时刻。
            # FOMO v3 preview 没有执行锚，不参与候选；执行 transport 锚首写冻结。
            def _pref(x):
                t = x.get("tOrderOutMs") or 0
                return (
                    bool(x.get("dup")),
                    x.get("slot") is None,
                    t,
                )

            positives.sort(key=_pref)
            target = positives[0]
            reason = "positive"
            if target.get("dup"):
                formal = target.get("_dupOf")
                hops = 0
                while formal is not None and formal.get("dup") and hops < 8:
                    formal = formal.get("_dupOf")
                    hops += 1
                if formal is None or formal.get("windowClosed"):
                    self.diag["wsFrameDupNoFormal"] += 1
                    if newest:
                        self.run_diag[newest]["wsFrameDupNoFormal"] += 1
                    return None, "dup-without-formal"
                if formal.get("_anchorVeto"):
                    self.diag["wsFrameAnchorVeto"] += 1
                    if newest:
                        self.run_diag[newest]["wsFrameAnchorVeto"] += 1
                    return None, "dup-formal-vetoed"
                verdict, _ = _anchor_verdict(formal.get("_anchor") or {}, ids)
                if verdict in ("conflict", "miss"):
                    self.diag["wsFrameAnchorConflict"] += 1
                    if newest:
                        self.run_diag[newest]["wsFrameAnchorConflict"] += 1
                    return None, "dup-formal-conflict"
                target = formal
                reason = "dup-merged"
            return target, reason

    def buffer_ws_unit(
        self, platform, host, payload, ids, success, t, tw, count_diag=True, side=None
    ):
        """WS 成功/身份帧可能先于其 HTTP 响应到达（docs/okx.md §2.4：
        Sol 的 /broadcast 常晚于 WS 确认）——零命中且本开窗该平台还有**无锚腿**
        （响应未到、锚待定）时缓冲该单元：保留单调源时间 t / 墙钟 tw / 窗口身份
        （runId+epoch）/ 方向（fromClient），响应/subscribe 建立锚后按与实时帧
        相同的门重审（take_ws_buffer → _adopt_ws_unit）。该平台开窗腿均已有锚 =
        零命中终态 → 不缓冲（调用方即计 wsFrameNoLegMatch）；关窗 freeze 即弃；
        有界（MAX_WS_BUFFER_PER_RUN，超限计 wsBufferOverflow 并拒绝）。返回是否
        已缓冲。"""
        with self.lock:
            now = time.monotonic()
            rids = self._open_run_ids_locked(now)
            rid = rids[0] if rids else None
            if rid is None:
                return False
            anchorless = any(
                leg["platform"] == platform
                and not leg.get("windowClosed")
                and not (leg.get("_anchor") or {})
                for leg in self.legs.get(rid, [])
            )
            if not anchorless:
                return False
            mark = self.marks.get(rid) or {}
            buf = self.ws_buffer[rid]
            if len(buf) >= MAX_WS_BUFFER_PER_RUN:
                self.diag["wsBufferOverflow"] += 1
                self.run_diag[rid]["wsBufferOverflow"] += 1
                return False
            buf.append(
                {
                    "platform": platform,
                    "host": host,
                    "payload": payload,
                    "ids": {k: v for k, v in (ids or {}).items() if v is not None},
                    "success": success,
                    "side": side,  # v10.29：同 entry 买卖方向，重审时随成功写入证据
                    "t": t,  # 单调源时间（hook 入口冻结）——采纳时成功时刻用它，不用重审时刻
                    "tw": tw,
                    "epoch": mark.get("epoch"),
                    "fromClient": False,  # 方向：只缓冲入站帧（出站帧无成功语义）
                }
            )
            if count_diag:
                self.diag["wsFrameBuffered"] += 1
                self.run_diag[rid]["wsFrameBuffered"] += 1
            return True

    def take_ws_buffer(self, run_id, platform):
        """响应/subscribe 建立锚后取出本 run 该平台全部缓冲单元
        重审——窗口必须仍开且 epoch 一致（关窗/重开的缓冲已由 freeze 丢弃；防御性
        不符即弃）。取出的单元由调用方按实时帧同一管线重审，仍零命中且无锚腿待定
        的可回缓冲。"""
        with self.lock:
            mark = self.marks.get(run_id)
            if not mark or mark.get("closed") is not None:
                self.ws_buffer.pop(run_id, None)
                return []
            taken, rest = [], []
            for e in self.ws_buffer.get(run_id) or []:
                if e.get("platform") == platform and e.get("epoch") == mark.get(
                    "epoch"
                ):
                    taken.append(e)
                else:
                    rest.append(e)
            if rest:
                self.ws_buffer[run_id] = rest
            else:
                self.ws_buffer.pop(run_id, None)
            return taken

    def note_relay_ws(self, key, sub=None, run_id=None, leg=None, global_only=False):
        """v10.23 Relay WS (ws.relay.link) frame diagnostics: counts only, never a success input.

        Flat `relayWs.<key>[.<sub>]` counters in `diag` and per-run `run_diag` (run = the leg's run,
        else the newest open window), folded into `relayWsFrames` on output. `sub` is a bounded
        token (event/status/gate reason); unknown shapes and the 17th distinct value fold to "other".
        A leg also gets `_relayWs` (routed / successGateFail / successAdopted) for its timeline evidence.
        """
        name = f"relayWs.{key}"
        tok = None
        if sub is not None:
            tok = sub if isinstance(sub, str) and re.fullmatch(r"[A-Za-z0-9._-]{1,48}", sub) else "other"
        with self.lock:
            if tok is not None:
                prefix = name + "."
                if (prefix + tok) not in self.diag and sum(1 for k in self.diag if k.startswith(prefix)) >= RELAY_WS_DIAG_DISTINCT:
                    tok = "other"
                name = prefix + tok
            self.diag[name] += 1
            if global_only:
                return
            rid = (leg or {}).get("runId") or run_id
            if rid is None:
                rids = self._open_run_ids_locked(time.monotonic())
                rid = rids[0] if rids else None
            if rid is not None:
                self.run_diag[rid][name] += 1
            if leg is not None:
                rw = leg.setdefault("_relayWs", {})
                if key == "successGateFail":
                    gate = rw.setdefault("successGateFail", {})
                    gate[name.rsplit(".", 1)[-1]] = gate.get(name.rsplit(".", 1)[-1], 0) + 1
                elif key == "successAdopted":
                    rw["successAdopted"] = True
                else:
                    rw[key] = rw.get(key, 0) + 1

    def note_frame_diag(self, key):
        """路由层之外（缓冲拒绝/终态）的帧诊断计数——与 route_ws_frame 同
        口径（全局 + 最新开窗 run）。"""
        with self.lock:
            self.diag[key] += 1
            rids = self._open_run_ids_locked(time.monotonic())
            if rids:
                self.run_diag[rids[0]][key] += 1

    def update_leg(self, leg, kv):
        with self.lock:
            if leg.get("windowClosed"):
                return
            for k, v in kv.items():
                if v is not None and leg.get(k) is None:
                    leg[k] = v

    def update_anchor(self, leg, kv):
        """请求/响应（独立锚）建立的 id/chain——腿字段首次写入 + 锚登记。
        成功判定与 hash 采纳只认锚：WS 帧自带 id 先写入腿再自证关联不算数。
        已有锚键值不等 = 身份冲突（不覆盖、记 _anchorDiag.conflicts +
        diag.anchorConflict）；dup 腿的锚同步并入其 formal 腿（_mark_dup_of_locked 同律）。
        身份冲突 = 否决条件——腿的 relayId/orderId 一经响应/subscribe
        确证，冲突身份使锚自相矛盾 → _veto_leg_locked 降级 diagnostic（路由/晋升/
        成功/receipt 轮询全部关闭，observed 不增加）。"""
        with self.lock:
            if leg.get("windowClosed"):
                return
            anchor = leg.setdefault("_anchor", {})
            vetoed = False
            for k, v in kv.items():
                if v is None:
                    continue
                if k in _IDENTITY_KEYS:
                    if anchor.get(k) is None:
                        anchor[k] = v
                        if leg.get(k) is None:
                            leg[k] = v
                    elif _ident_norm(k, anchor[k]) != _ident_norm(k, v):
                        conflicts = leg.setdefault("_anchorDiag", {}).setdefault(
                            "conflicts", []
                        )
                        if k not in conflicts:
                            conflicts.append(k)
                        self.diag["anchorConflict"] += 1
                        if leg.get("runId"):
                            self.run_diag[leg["runId"]]["anchorConflict"] += 1
                        vetoed = True
                elif leg.get(k) is None:
                    leg[k] = v
            if vetoed:
                self._veto_leg_locked(leg)
            formal = leg.get("_dupOf")
            if formal is not None and not leg.get("_anchorVeto"):
                self._merge_anchor_locked(
                    formal, {k: kv.get(k) for k in _IDENTITY_KEYS}, source_leg=leg
                )

    def _veto_leg_locked(self, leg):
        """（须持锁）锚身份自相矛盾的腿降级 diagnostic——
        incomplete=anchor-conflict（首写），route_ws_frame 候选排除 + 成功写入/晋升/
        receipt 闩锁各自带守卫，observed 不增加。被否决 formal 的 dup 子腿同单证明
        同失效 → 重开为独立候选（_reopen_dup_locked）。
        否决前已落地的成功/receipt 不删除（内部原始时间保留），
        合格指标由 timeline 序列化层统一撤销（hkL1aMs/hkL3Ms → null，撤销值入
        hkL1aMsVetoed/hkL3MsVetoed 诊断键 + anchorVeto:true）——late veto 后无合格
        值漏出。"""
        if leg.get("_anchorVeto"):
            return
        leg["_anchorVeto"] = True
        if not leg.get("incomplete"):
            leg["incomplete"] = "anchor-conflict"
        for other in self.legs.get(leg.get("runId"), []):
            if other.get("dup") and other.get("_dupOf") is leg:
                self._reopen_dup_locked(other)

    def note_anchor_diag(self, leg, structured, legacy, ambiguous=None):
        """记录锚来源诊断（仅键名/布尔）：结构化锚键、旧整-body 正则是否分歧
        （legacyRegexDiverged——旧正则会写出的 orderId/txHash 与结构化值不等，或只有
        一侧有值）、歧义键（同节点/白名单键多值不一致 → 不取，记 ambiguous）。"""
        with self.lock:
            diag = leg.setdefault("_anchorDiag", {})
            diverged = False
            for k in ("orderId", "txHash"):
                a, b = structured.get(k), legacy.get(k)
                if (a is None) != (b is None) or (
                    a is not None and _ident_norm(k, a) != _ident_norm(k, b)
                ):
                    diverged = True
            diag["legacyRegexDiverged"] = diverged
            if ambiguous:
                amb = diag.setdefault("ambiguous", [])
                for k in ambiguous:
                    if k not in amb:
                        amb.append(k)
                self.diag["anchorAmbiguous"] += 1
                if leg.get("runId"):
                    self.run_diag[leg["runId"]]["anchorAmbiguous"] += 1

    def claim_receipt_poll(self, leg):
        """receipt poller 原子闩锁（HTTP/WS 入口共用）——每腿至多一个 poller，
        轮询腿锁定的 hash；已 settle/已轮询/已冻结 → None。
        被否决腿不起 poller（observed 不增加）。未知链的更早 OKX order alias
        仍须独立核验自己的精确 tx，才能接回最早请求锚；其余 dup 不起 poller。"""
        with self.lock:
            if (
                leg.get("windowClosed")
                or leg.get("_anchorVeto")
                or leg.get("tReceiptMs") is not None
                or leg.get("receiptPolling")
            ):
                return None
            h = leg.get("txHash")
            if leg.get("dup"):
                formal = leg.get("_dupOf") or {}
                anchor_h = (leg.get("_anchor") or {}).get("txHash")
                formal_h = (formal.get("_anchor") or {}).get("txHash")
                if not (
                    leg.get("platform") == "okx"
                    and leg.get("anchorRole") == "order"
                    and leg.get("chain") is None
                    and formal.get("runId") == leg.get("runId")
                    and formal.get("platform") == "okx"
                    and formal.get("slot") is not None
                    and not formal.get("dup")
                    and not formal.get("windowClosed")
                    and not formal.get("_anchorVeto")
                    and h and anchor_h and formal_h
                    and _ident_norm("txHash", h) == _ident_norm("txHash", anchor_h)
                    and _ident_norm("txHash", anchor_h) == _ident_norm("txHash", formal_h)
                    and not self._dup_identity_conflict_locked(leg, formal)
                    and isinstance(leg.get("tOrderOutMs"), (int, float))
                    and isinstance(formal.get("tOrderOutMs"), (int, float))
                    and leg["tOrderOutMs"] < formal["tOrderOutMs"]
                ):
                    return None
            if not h or not _receipt_candidates(leg.get("chain"), h):
                return None
            leg["receiptPolling"] = True
            _maybe_probe_fullnode(leg, h)
            return h

    def note_channel_arrival(self, chain, tx_value, channel, api, t_ms, platform=None):
        """v10：链域通道（nodeone/fullnode，www.okx.com）成功通知到达登记——HK 钟。
        仅精确 tx 身份匹配（锚内 txHash 恒等）的开窗腿；每腿每通道首到冻结。
        与成功判定管线完全分离：不触成功/资格/锚门，纯到达时刻记录。
        v10.30：platform 非空时只登记该平台的腿（Helius = OKX Solana 页面的订阅）。
        v10.32: returns the number of legs that got a new (first) arrival for this channel."""
        recorded = 0
        if not tx_value:
            return recorded
        with self.lock:
            now = time.monotonic()
            for rid in self._open_run_ids_locked(now):
                for leg in self.legs.get(rid, []):
                    if leg.get("dup") or leg.get("windowClosed") or leg.get("_anchorVeto"):
                        continue
                    if platform and leg.get("platform") != platform:
                        continue
                    anchor = (leg.get("_anchor") or {}).get("txHash")
                    if anchor is None:
                        continue
                    if _ident_norm("txHash", anchor) != _ident_norm("txHash", tx_value):
                        continue
                    if chain and leg.get("chain") and leg["chain"] != chain:
                        continue
                    arr = leg.setdefault("_channelArrivals", {})
                    if channel not in arr:
                        arr[channel] = {"tMs": t_ms, "api": api}
                        self.diag["chainChannelArrivals"] = self.diag.get("chainChannelArrivals", 0) + 1
                        recorded += 1
        return recorded

    def id_claimed(self, run_id, key, value, except_leg=None):
        """同 run 内某 id/hash 是否已被其他腿占用（防陈旧/跨批重放帧把旧值挂到新腿）。
        只对 txHash/orderId/clientOrderId 调用——chain 是属性不是身份，不去重。"""
        if value is None:
            return False
        with self.lock:
            for leg in self.legs.get(run_id, []):
                if leg is except_leg:
                    continue
                # r8：dup 腿与其 formal 腿是同一订单的别名——同 id 不算跨腿占用
                if except_leg is not None and (
                    leg.get("_dupOf") is except_leg or except_leg.get("_dupOf") is leg
                ):
                    continue
                if leg.get(key) is not None and _ident_norm(
                    key, leg[key]
                ) == _ident_norm(key, value):
                    return True
        return False

    def timeline(self, run_id, full=False):
        with self.lock:
            legs = []
            for x in self.legs.get(run_id, []):
                c = dict(x)
                c.pop("_axiomEvmRecover", None)  # v10.41: recovery material never leaves the leg (not serialized)
                # r8：dup 归并目标以 formal 腿的 orderFlowId 输出（不暴露内部引用）
                formal = x.get("_dupOf")
                c["_mergedIntoFlowId"] = (
                    formal.get("orderFlowId") if isinstance(formal, dict) else None
                )
                c["_anchorDiag"] = dict(x.get("_anchorDiag") or {})
                c["_anchor"] = dict(x.get("_anchor") or {})
                if x.get("_relayWs"):
                    rw = dict(x["_relayWs"])
                    if "successGateFail" in rw:
                        rw["successGateFail"] = dict(rw["successGateFail"])
                    c["_relayWs"] = rw
                legs.append(c)
            mark = dict(self.marks.get(run_id) or {})
            gone = not legs and not mark and run_id in self.gone
            ov = dict(self.overflow.get(run_id) or {})
            rdiag = dict(self.run_diag.get(run_id) or {})
        if gone:
            # 已回收 run 明确标 gone——区别于「从未见过的 run」（空 timeline）
            return {
                "schemaVersion": 2,
                "runId": run_id,
                "gone": True,
                "hkClockAt": _wall_iso(),
                "legs": [],
                **_collection_identity(),
            }
        if not legs and not mark and run_id in _dropped_run_ids():
            # 热重载接管前旧实例的 run——Store 不随重载交接，如实标 dropped
            # （区别于 gone=retention 回收、以及从未见过的空 timeline）
            return {
                "schemaVersion": 2,
                "runId": run_id,
                "gone": True,
                "droppedInReload": True,
                "detail": "addon 热重载接管：旧实例采集态未交接，本 run 证据丢失",
                "hkClockAt": _wall_iso(),
                "legs": [],
                **_collection_identity(),
            }
        out = []
        for x in legs:
            t0 = x["tOrderOutMs"]
            incomplete = x.get("incomplete")
            if incomplete is None and x.get("windowClosed"):
                # 窗口结束逐腿补缺失状态（输出层补写，不改内部态）——
                # 关窗后无任何结果的腿 incomplete=null，缺失不可见。preview/sign 腿
                # 从未获执行证据 → no-execution-proof；order 腿无成功观察 →
                # no-success-observed；有成功无 receipt → no-receipt-observed。
                # dup 腿的成功一律归 formal 腿——关窗后如实标 duplicate-of-bound-leg
                # （不是 no-success-observed：同单证据在 formal 腿上，见 evidence.mergedIntoFlowId）
                if x.get("anchorRole") == "send":
                    incomplete = "broadcast-identity-unconfirmed"
                elif x.get("anchorRole") in ("preview", "sign"):
                    incomplete = "no-execution-proof"
                elif x.get("dup"):
                    incomplete = "duplicate-of-bound-leg"
                elif x.get("tSuccessPushMs") is None:
                    incomplete = "no-success-observed"
                elif x.get("tReceiptMs") is None:
                    incomplete = "no-receipt-observed"
            # 锚冲突否决腿（_anchorVeto）的合格指标统一撤销——
            # 序列化层单点收口，success/promotion/receipt 先于否决落定的所有 late-veto
            # 路径同律：hkL1aMs/hkL3Ms 置 null，被撤销值保留在 hkL1aMsVetoed/
            # hkL3MsVetoed 诊断键；腿带 anchorVeto:true 不再以 bound/eligible 呈现
            # （消费者按 anchorVeto 排除）。内部腿的原始事件时间戳保留不动——证据不删。
            vetoed = bool(x.get("_anchorVeto"))
            # 毒化源 = 身份未解决的更早同链 send（juk09/7ngeq 边界：它可能就是后续
            # 订单的真实广播，锚起点不可信——不放宽）。dup（已归并）腿不是毒化源：
            # 其广播身份已被正向同单匹配归并到已绑槽 formal 腿（成功/receipt/poller
            # 闩锁同律归 formal），身份数学上已解决，不再是未知广播——solana 扇出
            # 形态下页中止的重复扇出流永不获响应（dup 腿不起 poller、保持
            # anchorRole=send），若仍计毒化源，R1 的已归并 send 会毒化全部后续轮
            # （2026-09-22 批 1g7ms 实证：R2-R8 broadcast-anchor-unconfirmed 全灭）。
            # 归并证明被推翻（身份冲突/formal 否决 → _reopen_dup_locked）的腿恢复
            # 非 dup，重新参与毒化。
            unresolved_send = x.get("platform") == "okx" and x.get("anchorRole") == "order" and any(
                prior.get("platform") == "okx" and prior.get("anchorRole") == "send"
                and not prior.get("dup")
                and prior.get("chain") == x.get("chain")
                and prior.get("tOrderOutMs", float("inf")) < t0
                for prior in legs
            )
            if unresolved_send:
                incomplete = "broadcast-anchor-unconfirmed"
            chain_head = _head_with_receipt(x)
            if unresolved_send and chain_head:
                chain_head = {**chain_head, "status": "broadcast-anchor-unconfirmed"}
            # v10.21 FOMO：执行腿内部仍以首个 transport 为执行时刻（成功关联不变）；序列化的
            # order 锚是唯一 Privy share 请求。缺失/歧义 → 合格时长与链头置空，绝不回退 transport。
            source_out = x.get("orderRequestSource")
            at_wall = x.get("at_wall")
            transport_ms = None
            anchor_missing = None
            if x.get("platform") == "fomo" and source_out == "fomo-solana-execution":
                transport_ms = t0
                sign = x.get("_fomoSign")
                if sign:
                    t0 = sign["t"]
                    source_out = "fomo-privy-sign"
                    at_wall = sign.get("tw")
                    chain_head = _head_with_receipt({**x, "_headSnapshots": sign.get("headSnapshots") or {}})
                else:
                    anchor_missing = x.get("_fomoSignMissing") or "fomo-sign-request-missing"
                    chain_head = None
            l1a = _delta(x.get("tSuccessPushMs"), t0)
            l3 = _delta(x.get("tReceiptMs"), t0)
            if anchor_missing:
                l1a = l3 = None
            adiag = x.get("_anchorDiag") or {}
            anchor_ev = {
                # 独立锚键名（值不出缺省模式；full=1 的 orderId/clientOrderId 另列）——
                # 空列表 = 无独立锚 → 成功帧结构上不可能正向关联（缺失原因可见）
                "keys": sorted(
                    k
                    for k in _IDENTITY_KEYS
                    if (x.get("_anchor") or {}).get(k) is not None
                ),
                "legacyRegexDiverged": adiag.get("legacyRegexDiverged"),
                "conflicts": list(adiag.get("conflicts") or []),
                "ambiguous": list(adiag.get("ambiguous") or []),
            }
            out.append(
                {
                    "chain": x.get("chain"),
                    "platform": x["platform"],
                    # round = 授权轮号，addon 侧恒 None（到达序不等于
                    # 授权轮——首轮未观测后整体前移）；授权轮由 EU 侧唯一
                    # 关联（精确 tx / 订单身份）回填 authorizedRound，见 client
                    "round": x.get("round"),
                    "observationIndex": x.get(
                        "observationIndex"
                    ),  # platform×chain 内到达序（纯观察事实）
                    # fomo v3 preview 与 padre sign 不计 attempted/不占槽；
                    # FOMO execution transport 直接建 order，padre DONE 正向匹配才晋升
                    "anchorRole": x.get("anchorRole"),
                    # 明细 manifest 下无槽可绑的下单观察（链未知/超额）
                    # ——留诊断不冒充授权槽位，不计 attempted/observed
                    "unbound": bool(x.get("unbound")),
                    # 与同 run 已绑槽腿正向同单的重复请求（归入同一授权槽，
                    # 不占新槽、不新增 attempted）；pendingBind：已晋升 order 但链未实证、
                    # 等 receipt 补绑的开窗暂态（关窗落定 unbound 或绑槽）
                    "dup": bool(x.get("dup")),
                    "pendingBind": bool(x.get("pendingBind")),
                    "tOrderOutMs": t0,
                    "orderRequestSource": source_out,
                    # v10.21：FOMO 执行 transport（提交上链）是 order 锚之后的独立标记；
                    # orderAnchorMissing = 无唯一 share 请求时的显式缺失原因
                    "tExecutionTransportMs": transport_ms,
                    "orderAnchorMissing": anchor_missing,
                    # v10：链域通道（nodeone/fullnode）首到成功通知——HK 钟、精确 tx 身份
                    # 匹配、与成功判定管线分离；ms 相对本腿 tOrderOutMs（与 hkL1aMs 同锚）
                    "channelArrivals": None if anchor_missing else [
                        {"channel": c, "api": v.get("api"), "ms": _delta(v.get("tMs"), t0)}
                        for c, v in sorted((x.get("_channelArrivals") or {}).items())
                        if _delta(v.get("tMs"), t0) is not None
                    ] or None,
                    "chainHead": chain_head,
                    "tFirstRespMs": x.get("tFirstRespMs"),
                    "tSuccessPushMs": x.get("tSuccessPushMs"),
                    "tReceiptMs": x.get("tReceiptMs"),
                    # 否决腿合格指标 null + 撤销值入诊断键
                    "hkL1aMs": (None if vetoed or unresolved_send else l1a),
                    # v10.41: a same-nonce-replacement leg polls Y only after its success frame + lookup, so
                    # its receipt delta would time our own lookup → hkL3Ms null (tReceiptMs/receipt kept).
                    "hkL3Ms": (None if vetoed or unresolved_send or x.get("_axiomEvmReplacement") else l3),
                    "anchorVeto": vetoed,
                    "hkL1aMsVetoed": (l1a if vetoed else None),
                    "hkL3MsVetoed": (l3 if vetoed else None),
                    # full=1（loopback 控制面专用，证据恢复用）：完整 hash；缺省截短（公开安全）
                    "txHash": (
                        x.get("txHash") if full else _short_hash(x.get("txHash"))
                    ),
                    # full=1：请求/响应建立的订单身份（独立锚）——EU 侧 authorizedRound
                    # 唯一关联的另一证据；缺省不暴露（公开投影也不登记）
                    "orderId": (
                        (x.get("_anchor") or {}).get("orderId") if full else None
                    ),
                    "clientOrderId": (
                        (x.get("_anchor") or {}).get("clientOrderId") if full else None
                    ),
                    # v10.27 full=1 only (same exposure as orderId): the Mobula intentId a status poll
                    # bound this leg with — the EU round-binding key (run.mobulaIntentId); never an
                    # order/Relay anchor, never in the default/public timeline, events or logs.
                    "mobulaIntentId": (
                        (x.get("_fomoMobulaIntent") or {}).get("intentId")
                        if full and (x.get("_fomoMobula") or {}).get("bound") else None
                    ),
                    # v10.28 full=1 only (same exposure as orderId): the FOMO execution signature derived
                    # in memory from the signed transport body; never in the default/public timeline.
                    "fomoExecutionSig": x.get("_fomoExecSig") if full else None,
                    "evidence": {
                        "orderFlowId": x.get("orderFlowId"),
                        "wsFrameSha": x.get("wsSha"),
                        "success": ({**x["successEvidence"], "txHash": x["successEvidence"]["txHash"] if full else _short_hash(x["successEvidence"]["txHash"])} if x.get("successEvidence") else None),
                        "receipt": x.get("receipt"),
                        # 锚诊断（私有 raw；public DTO 未登记 → fail-closed 不投影）：
                        "anchor": anchor_ev,  # 锚键名/诊断（无身份值）
                        "successAnchorKeys": x.get(
                            "successAnchorKeys"
                        ),  # 成功帧正向命中的锚键
                        "mergedIntoFlowId": x.get(
                            "_mergedIntoFlowId"
                        ),  # dup 腿 → formal 腿 orderFlowId
                        **({"gmgnMev": {
                            "isAntiMev": x["_gmgnMev"][0],
                            "antiMevMode": x["_gmgnMev"][1],
                        }} if "_gmgnMev" in x else {}),
                        # v10.23：本腿 Relay 帧诊断（私有 raw；public DTO 未登记 → drop）
                        **({"relayWs": {
                            "routed": x["_relayWs"].get("routed", 0),
                            "subscribeBound": x["_relayWs"].get("subscribeBound", 0),
                            "staleBeforeOrder": x["_relayWs"].get("staleBeforeOrder", 0),
                            "successGateFail": dict(x["_relayWs"].get("successGateFail") or {}),
                            "successAdopted": bool(x["_relayWs"].get("successAdopted")),
                        }} if x.get("_relayWs") else {}),
                        # v10.24: per-leg /swaps/v2/status correlation counters (private raw; not in the public DTO)
                        **({"fomoStatus": dict(x["_fomoStatus"])} if x.get("_fomoStatus") else {}),
                        # v10.27: per-leg Mobula /swaps/v3/status timing (HK monotonic ms; no intentId)
                        **({"fomoMobulaStatus": _fomo_mobula_status_evidence(x)} if x.get("_fomoMobula") else {}),
                        # v10.28: per-transport signature derivation + provider WS correlation (no values)
                        **({"fomoExecSig": _fomo_exec_sig_evidence(x)} if x.get("_fomoExecSigDiag") else {}),
                        **({"fomoProviderWs": _fomo_provider_ws_evidence(x, full)} if x.get("_fomoProvider") else {}),
                        # v10.33: Axiom send fanout folded into this leg (transport counts only; no body/value)
                        **({"axiomSend": {
                            "firstTransport": x["_axiomSend"].get("firstTransport"),
                            "transports": dict(x["_axiomSend"].get("transports") or {}),
                            "conflict": bool(x["_axiomSend"].get("conflict")),
                        }} if x.get("_axiomSend") else {}),
                        # v10.36: Axiom EVM send — chain/nonce from the decoded signed tx, call class, fanout
                        # counts (no raw tx, body, header or signature)
                        **({"axiomEvmSend": {
                            "chainId": x["_axiomEvmSend"]["chainId"],
                            "nonce": x["_axiomEvmSend"]["nonce"],
                            "call": x["_axiomEvmSend"]["call"],
                            "firstTransport": x["_axiomEvmSend"]["firstTransport"],
                            "transports": dict(x["_axiomEvmSend"]["transports"]),
                            "fanout": x["_axiomEvmSend"]["fanout"],
                        }} if x.get("_axiomEvmSend") else {}),
                        # v10.41: the leg's signed tx X was replaced on chain by Y (same chain, sender, nonce, to);
                        # txHash/success/receipt are Y's. Hashes formatted like txHash; never the sender.
                        **({"axiomEvmReplacement": {
                            "version": 1,
                            "signedTxHash": (x["_axiomEvmReplacement"]["signedTxHash"] if full
                                             else _short_hash(x["_axiomEvmReplacement"]["signedTxHash"])),
                            "txHash": (x["_axiomEvmReplacement"]["txHash"] if full
                                       else _short_hash(x["_axiomEvmReplacement"]["txHash"])),
                            "chainId": x["_axiomEvmReplacement"]["chainId"],
                            "nonce": x["_axiomEvmReplacement"]["nonce"],
                            "correlation": AXIOM_EVM_REPLACEMENT_CORRELATION,
                        }} if x.get("_axiomEvmReplacement") else {}),
                    },
                    "incomplete": incomplete,
                    "atWall": at_wall,
                }
            )
        # 授权轮次计数 + 缺失腿占位（incomplete=no-order-observed）。
        # attempted/observed 同一集合——绑槽 order 腿（anchorRole=order
        # 且排除 unbound 诊断、dup 同单重复、pendingBind 待实证链）；observed 是该
        # 集合中有成功推送或 receipt 观察的子集（observed ⊆ attempted——sign/preview
        # 腿的 receipt 只作诊断与晋升依据，晋升失败不单独计入）。
        # 锚冲突否决腿（_anchorVeto）不计 observed——否决先于成功/
        # receipt 写入（各入口带守卫），此处是 receipt 先于否决落定的残余防线。
        # 否决腿的合格时长已在上方序列化层撤销（hkL1aMs/hkL3Ms
        # null + *Vetoed 诊断键），此计数口径不变（槽已消费的否决腿仍占 attempted）。
        bound_orders = [
            (i, x)
            for i, x in enumerate(out)
            if x.get("anchorRole") == "order"
            and not x.get("unbound")
            and not x.get("dup")
            and not x.get("pendingBind")
        ]
        attempted = len(bound_orders)
        observed = sum(
            1
            for i, x in bound_orders
            if (x["tSuccessPushMs"] is not None or x["tReceiptMs"] is not None)
            and not legs[i].get("_anchorVeto")
        )
        unbound = sum(1 for x in out if x.get("unbound"))
        requested = mark.get("requested")
        detail = mark.get("manifestLegs") or []
        placeholders = []
        if detail:
            # 占位按建腿时的显式槽位绑定计算（不贪心配对——贪心会让
            # chain 未知的请求吞掉某链的缺失占位）；未绑定的授权轮次逐槽出占位
            requested = 0
            for i, spec in enumerate(detail):
                need = spec.get("rounds") or 1  # per-leg rounds（缺失按 1——旧明细形）
                requested += need
                bound = sum(1 for x in legs if x.get("slot") == i)
                for _ in range(max(0, need - bound)):
                    placeholders.append(
                        _placeholder_leg(spec.get("platform"), spec.get("chain"))
                    )
        elif isinstance(requested, int) and requested > attempted:
            for _ in range(requested - attempted):
                placeholders.append(_placeholder_leg(None, None))
        result = {
            "schemaVersion": 2,
            "runId": run_id,
            "mark": mark,
            "hkClockAt": _wall_iso(),
            "counts": {
                "requested": requested,
                "attempted": attempted,
                "observed": observed,
                "unbound": unbound,
            },
            "legs": out + placeholders,
            # per-run 诊断计数——带身份却无腿可归属的帧 / 锚冲突拒收 / 身份冲突 /
            # 歧义（缺失可见；空 dict = 本 run 无此类事件）。v10.23：relayWs.* 折叠为
            # relayWsFrames；FOMO run（manifest 或腿）恒出该键，0 = 本窗未见 Relay 帧。
            "diag": _fold_relay_ws(
                rdiag,
                always=any(x.get("platform") == "fomo" for x in legs)
                or any((m or {}).get("platform") == "fomo" for m in (mark.get("manifestLegs") or [])),
            ),
            # 方法版本 + 采集环境身份（sidecar 自证采集口径）
            **_collection_identity(),
        }
        if ov.get("legs") or ov.get("events"):
            result["overflow"] = ov  # 单窗预算截断如实标注
        return result


def _head_with_receipt(leg):
    sample = (leg.get("_headSnapshots") or {}).get(leg.get("chain"))
    if sample is None:
        return None
    receipt = leg.get("receipt") or {}
    height = receipt.get("blockNumber")
    try:
        height = (
            int(height, 16)
            if isinstance(height, str) and height.startswith("0x")
            else height
        )
    except ValueError:
        height = None
    return {**sample, "inclusion": {"hash": receipt.get("blockHash"), "height": height}}


def _fomo_mobula_status_evidence(leg):
    """v10.27 private-raw per-leg Mobula status block. All times are HK monotonic ms (same clock
    as tOrderOutMs); heldMs = response hook − request hook of the same flow. The status body has
    no fill hash, so HK-L3' stays missing with an explicit reason instead of an invented scan."""
    st = leg.get("_fomoMobula") or {}
    out = {
        "candidate": bool(st.get("candidate")),
        "bound": bool(st.get("bound")),
        "bindMissing": st.get("bindMissing") or (
            None if st.get("bound") else
            "intent-mismatch" if st.get("intentMismatch") else
            "status-request-not-observed"
        ),
        "statusRequests": st.get("statusRequests", 0),
        "responses": st.get("responses", 0),
        "pending": st.get("pending", 0),
        "firstRequestMs": st.get("firstRequestMs"),
        "firstSuccessResponseMs": st.get("firstSuccessResponseMs"),
        "successRequestMs": st.get("successRequestMs"),
        "successHeldMs": st.get("successHeldMs"),
        "maxHeldMs": st.get("maxHeldMs"),
        "failedAtMs": st.get("failedAtMs"),
        "failedRequestMs": st.get("failedRequestMs"),
        "l3MissingReason": (
            "mobula-status-no-fill-hash"
            if (leg.get("successEvidence") or {}).get("channel") == "fomo-mobula-status-http"
            and leg.get("tReceiptMs") is None
            else None
        ),
    }
    for k in ("intentMismatch", "rejected", "afterSuccess", "afterFailed", "ineligible",
              "beforeExecution", "chainUnproven"):
        if st.get(k):
            out[k] = st[k]
    return out


def _fomo_exec_sig_evidence(leg):
    """v10.28 private-raw: per-transport derivation labels only (no signature, no body bytes)."""
    st = leg.get("_fomoExecSigDiag") or {}
    return {
        "derived": leg.get("_fomoExecSig") is not None,
        "conflict": bool(st.get("conflict")),
        "missingReason": (
            "fomo-exec-sig-conflict" if st.get("conflict")
            else None if leg.get("_fomoExecSig") is not None
            else "fomo-exec-sig-not-derived"
        ),
        "transports": [dict(t) for t in st.get("transports") or []],
        "overflow": st.get("overflow", 0),
        "previewSource": leg.get("_fomoPreviewSource"),
    }


def _fomo_provider_ws_evidence(leg, full=False):
    """v10.28 private-raw provider WS block (HK monotonic ms, same clock as tOrderOutMs)."""
    st = leg.get("_fomoProvider") or {}
    failure = st.get("failure")
    if failure:
        failure = {**failure, "txHash": failure["txHash"] if full else _short_hash(failure["txHash"])}
    out = {
        "bound": bool(st.get("bound")),
        "bindMissing": st.get("bindMissing") or (None if st.get("bound") else "subscribe-not-observed"),
        "subscribes": st.get("subscribes", 0),
        "subscribeMs": st.get("subscribeMs"),
        "notifications": st.get("notifications", 0),
        "firstNotifyMs": st.get("firstNotifyMs"),
        "successGateFail": st.get("successGateFail"),
        "replacedRestAtMs": st.get("replacedRestAtMs"),
        "restIncomplete": st.get("restIncomplete"),
        "failure": failure,
    }
    if st.get("subscribeBeforeExecution"):
        out["subscribeBeforeExecution"] = st["subscribeBeforeExecution"]
    return out


def _placeholder_leg(platform, chain):
    """授权轮次登记了但未观察到下单请求的缺失腿占位——incomplete 如实标注，
    绝不发明时间戳。"""
    return {
        "chain": chain,
        "platform": platform,
        "round": None,
        "observationIndex": None,  # 占位腿无到达观察
        "anchorRole": None,
        "unbound": False,
        "dup": False,
        "pendingBind": False,
        "tOrderOutMs": None,
        "tExecutionTransportMs": None,
        "orderAnchorMissing": None,
        "tFirstRespMs": None,
        "tSuccessPushMs": None,
        "tReceiptMs": None,
        "hkL1aMs": None,
        "hkL3Ms": None,
        "anchorVeto": False,  # 占位腿无否决（形状齐整）
        "hkL1aMsVetoed": None,
        "hkL3MsVetoed": None,
        "txHash": None,
        "evidence": {
            "orderFlowId": None,
            "wsFrameSha": None,
            "receipt": None,
            "anchor": None,
            "successAnchorKeys": None,
            "mergedIntoFlowId": None,
        },
        "incomplete": "no-order-observed",
        "atWall": None,
    }


class _AnchorView:
    """ws_success 判定看到的腿视图：id 键只暴露请求/响应（独立锚）建立的值，
    其余键透传腿本体——帧自带 id 不得先写入腿再自证关联。"""

    __slots__ = ("_leg",)

    def __init__(self, leg):
        self._leg = leg

    def get(self, k, default=None):
        if k in ("orderId", "clientOrderId", "txHash"):
            return (self._leg.get("_anchor") or {}).get(k, default)
        return self._leg.get(k, default)


def _delta(t, t0):
    return (
        round(t - t0, 1)
        if isinstance(t, (int, float)) and isinstance(t0, (int, float))
        else None
    )


def _short_hash(h):
    if not h or not isinstance(h, str):
        return h or None
    return h[:10] + "…" + h[-6:] if len(h) > 20 else h


def _wall_iso_from_ms(ms):
    sec, rem = divmod(ms, 1000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec)) + f".{rem:03d}Z"


def _wall_ms_and_iso(now_s=None):
    if now_s is None:
        now_s = time.time()
    ms = int(now_s * 1000)
    return ms, _wall_iso_from_ms(ms)


def _wall_iso():
    return _wall_ms_and_iso()[1]


def _mono_ms():
    """腿时间戳统一毫秒（字段名 *Ms）。历史 bug：曾存 monotonic 秒，hkL1aMs 0.6 实为 0.6s。"""
    return time.monotonic() * 1000.0


STORE = Store()


def _receipt_candidates(chain, tx_hash):
    """receipt 轮询候选链：chain 已知 → 单候选；未知 → hash 形状推断
    （0x+64hex → 已登记 EVM 链依序；base58 长串 → solana）。空 = 不可轮询。"""
    if chain and CHAINS.get(chain):
        return [chain]
    if isinstance(tx_hash, str) and tx_hash.startswith("0x") and len(tx_hash) == 66:
        return [name for name, cfg in CHAINS.items() if cfg["family"] == "evm"]
    if isinstance(tx_hash, str) and not tx_hash.startswith("0x") and len(tx_hash) >= 80:
        return ["solana"]
    return []


# ── fullnode 按笔推送实证探针（默认关闭）─────────────────────────────────
# 背景：2026-10-03 起 OKX 页面不再对本批订单发按笔链域订阅（前端把订阅门控到
# 静默签名），channelArrivals 全空。本探针在腿首次锁到精确 tx（receipt 闩锁
# 同一时机）时，由代理侧直连 fullnode 对该 tx 发同构订阅，把全部入站帧落
# JSONL——回答「服务端对开窗期 tx 还推不推 eth_subscription/signatureNotification」。
# 纯侧信道：不读不写 Store 状态、不参与成功/资格/锚判定、不持久化任何凭据
# （帧内容是公开链上通知）。仅在 _PROBE_FLAG 文件存在时启用；删文件即失效，
# 无需重启。日志 0600，键无 secret 形。
_PROBE_FLAG = "/opt/speedex-mitm/fullnode-probe.enabled"
_PROBE_LOG = "/opt/speedex-mitm/fullnode-probe.jsonl"
_PROBE_WINDOW_S = 90
_PROBE_PING_S = 10
_PROBE_URLS = {
    "bsc": ("evm", "wss://www.okx.com/fullnode/bsc/discover/ws"),
    "robinhood": ("evm", "wss://www.okx.ac/fullnode/robinhood/discover/ws"),
    "solana": ("sol", "wss://www.okx.com/fullnode/sol/discover/ws"),
}


def _probe_log(rec):
    try:
        line = json.dumps(rec, ensure_ascii=False)
        fd = os.open(_PROBE_LOG, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as f:
            f.write(line + "\n")
    except Exception:
        pass


def _fullnode_probe_worker(chain, tx_hash, run_id, t_order_out_ms):
    import asyncio

    kind, url = _PROBE_URLS[chain]

    async def _run():
        try:
            import websockets
        except Exception as e:
            _probe_log({"event": "no-websockets", "detail": repr(e)[:120]})
            return
        t0 = time.monotonic()

        def rec(event, **kw):
            _probe_log({"event": event, "atMs": round((time.monotonic() - t0) * 1000, 1),
                        "wall": _wall_iso(), "runId": run_id, "chain": chain,
                        "tx": tx_hash, "tOrderOutMs": t_order_out_ms, **kw})

        try:
            async with websockets.connect(
                url, origin="https://web3.okx.com", ping_interval=None,
                max_size=4 * 1024 * 1024, open_timeout=15,
            ) as ws:
                if kind == "evm":
                    sub = {"jsonrpc": "2.0", "id": tx_hash, "method": "eth_subscribe",
                           "params": ["newTransactionSubscribe", [{"hash": tx_hash, "status": "syncTxPush"}]]}
                    ping = {"jsonrpc": "2.0", "method": "net_version", "id": 1, "params": []}
                else:
                    sub = {"jsonrpc": "2.0", "id": tx_hash, "method": "signatureSubscribe",
                           "params": [tx_hash, {"commitment": "processed", "enableReceivedNotification": False}]}
                    ping = {"jsonrpc": "2.0", "method": "ping", "id": 0}
                await ws.send(json.dumps(sub))
                rec("subscribed")
                end = time.monotonic() + _PROBE_WINDOW_S
                next_ping = time.monotonic() + _PROBE_PING_S
                while time.monotonic() < end:
                    try:
                        frame = await asyncio.wait_for(
                            ws.recv(), timeout=max(0.1, min(float(_PROBE_PING_S), end - time.monotonic())))
                        rec("frame", payload=(frame if isinstance(frame, str) else frame.hex())[:1200])
                    except asyncio.TimeoutError:
                        pass
                    except Exception as e:
                        rec("closed", detail=repr(e)[:160])
                        return
                    if time.monotonic() >= next_ping:
                        try:
                            await ws.send(json.dumps(ping))
                        except Exception:
                            return
                        next_ping = time.monotonic() + _PROBE_PING_S
                rec("window-end")
        except Exception as e:
            rec("error", detail=repr(e)[:200])

    try:
        asyncio.run(_run())
    except Exception:
        pass


def _probe_enabled():
    return os.path.exists(_PROBE_FLAG)


def _maybe_probe_fullnode(leg, tx_hash):
    """receipt 闩锁同一时机点火——每腿至多一次（闩锁保证）。默认关闭。"""
    try:
        if leg.get("platform") != "okx":
            return
        chain = leg.get("chain")
        if chain not in _PROBE_URLS or not tx_hash or not _probe_enabled():
            return
        threading.Thread(
            target=_fullnode_probe_worker,
            args=(chain, tx_hash, leg.get("runId"), leg.get("tOrderOutMs")),
            daemon=True,
        ).start()
    except Exception:
        pass


def _poll_receipt(run_id, leg_ref, chain, tx_hash, jsonrpc=None):
    """HK 直发链 RPC 轮询 receipt（HK-L3'）。线程内执行——不阻塞 mitm 事件循环。
    由 Store.claim_receipt_poll 闩锁启动（每腿至多一个，轮询腿锁定 hash）。
    EVM 必须 receipt.transactionHash≡本腿 hash 才采纳，存 blockHash/
    blockNumber；Sol 存 slot——不核身份的回执不算证据。块身份门：
    status=1+hash 匹配但缺 blockHash/blockNumber（或 Sol 缺 slot）= 证据不足——
    L3 留 null + incomplete='receipt-missing-block-identity'，不猜。
    jsonrpc 在 spawn 时捕获（缺省取启动瞬间的模块 _jsonrpc）——测试替换模块级
    _jsonrpc 不影响在飞 poller（否则旧 poller 会把调用记进新用例的桩）。"""
    _rpc = jsonrpc if jsonrpc is not None else _jsonrpc
    candidates = _receipt_candidates(chain, tx_hash)
    if not candidates:
        _settle_incomplete(leg_ref, "no-chain-for-receipt")
        return
    t0 = time.monotonic()
    deadline = t0 + RECEIPT_POLL_TIMEOUT_S
    state = {c: {"rpcs": _receipt_rpcs(CHAINS[c]), "idx": 0, "misses": 0} for c in candidates}
    errors, consecutive_errors, last_error = 0, 0, None
    while True:
        # v10.41: a same-nonce replacement bound to this leg (Store.bind_axiom_evm_replacement) switches the poll
        # to the replacement hash, deadline ≥ bind + AXIOM_EVM_REPLACEMENT_RECEIPT_EXTEND_S; identity checks
        # below then pin that hash. No switch → unchanged behaviour.
        sw = leg_ref.get("_receiptSwitch")
        if sw and sw["txHash"] != tx_hash:
            tx_hash, deadline = sw["txHash"], max(deadline, sw["deadline"])
        if time.monotonic() >= deadline:
            sw = _receipt_poll_finish(leg_ref, tx_hash, "receipt poll timeout")
            if sw is None:
                break
            tx_hash, deadline = sw["txHash"], max(deadline, sw["deadline"])
        round_error = False
        for cand in candidates:
            spec = CHAINS[cand]
            st = state[cand]
            url = st["rpcs"][st["idx"] % len(st["rpcs"])]
            try:
                if spec["family"] == "evm":
                    r = _rpc(url, "eth_getTransactionReceipt", [tx_hash])
                    if (
                        r
                        and str(r.get("transactionHash") or "").lower()
                        != str(tx_hash).lower()
                    ):
                        r = None  # 交易身份不符的回执不采纳（继续轮询至超时）
                    if r and str(r.get("status", "0x0")).lower() == "0x1":
                        # 块身份门：status=1+hash 匹配但缺 blockHash/blockNumber
                        # = 证据不足（pending/畸形回执）——L3 留 null + incomplete，不猜
                        if not r.get("blockHash") or not r.get("blockNumber"):
                            _settle_incomplete(
                                leg_ref, "receipt-missing-block-identity"
                            )
                            return
                        _settle_receipt(
                            leg_ref,
                            {
                                "rpc": url,
                                "chain": cand,
                                "pollIntervalMs": int(RECEIPT_POLL_INTERVAL_S * 1000),
                                "status": 1,
                                "blockHash": r.get("blockHash"),
                                "blockNumber": r.get("blockNumber"),
                            },
                        )
                        return
                    if (
                        r
                        and str(r.get("status", "")).lower() == "0x0"
                        and r.get("blockNumber")
                    ):
                        _settle_incomplete(leg_ref, "receipt status=0 (reverted)")
                        return
                else:
                    r = _rpc(
                        url,
                        "getSignatureStatuses",
                        [[tx_hash], {"searchTransactionHistory": True}],
                    )
                    v = (r or {}).get("value") or [None]
                    st0 = v[0] if v else None
                    if (
                        st0
                        and st0.get("confirmationStatus") in ("confirmed", "finalized")
                        and st0.get("err") is None
                    ):
                        # 块身份门：缺 slot = 缺块身份——同律不猜
                        if st0.get("slot") is None:
                            _settle_incomplete(
                                leg_ref, "receipt-missing-block-identity"
                            )
                            return
                        _settle_receipt(
                            leg_ref,
                            {
                                "rpc": url,
                                "chain": cand,
                                "pollIntervalMs": int(RECEIPT_POLL_INTERVAL_S * 1000),
                                "status": 1,
                                "slot": st0.get("slot"),
                            },
                        )
                        return
                    if st0 and st0.get("err") is not None:
                        _settle_incomplete(leg_ref, "signature err")
                        return
                # 本端点本轮「未见」——连续 N 次换端点（节点滞后/索引延迟）
                st["misses"] += 1
                if st["misses"] >= RECEIPT_ROTATE_AFTER_MISSES:
                    st["idx"] += 1
                    st["misses"] = 0
            except Exception as e:
                errors += 1
                round_error = True
                last_error = type(e).__name__ + (f" {e.code}" if hasattr(e, "code") else "")
                st["idx"] += 1  # 出错即换下一个端点
                st["misses"] = 0
            if time.monotonic() >= deadline:
                break
        consecutive_errors = consecutive_errors + 1 if round_error else 0
        time.sleep(min(RECEIPT_POLL_INTERVAL_S * (2 ** consecutive_errors), RECEIPT_POLL_BACKOFF_MAX_S))
    if errors:
        print(
            f"[speedex_hk_timing] receipt poll timeout chain={','.join(candidates)} errors={errors} last={last_error}",
            file=sys.stderr,
        )


def _receipt_poll_finish(leg_ref, tx_hash, why):
    """Poller deadline: under STORE.lock either pick up a receipt switch to another hash (v10.41 same-nonce
    replacement bound after the poller's last check) → the switch, or settle `why` → None. Atomic, so a bind
    can never land between the poller's last look and its timeout write."""
    with STORE.lock:
        sw = leg_ref.get("_receiptSwitch")
        if sw and sw["txHash"] != tx_hash and not leg_ref.get("windowClosed"):
            return sw
        _settle_incomplete_locked(leg_ref, why)
    return None


# ── v10.41 Axiom EVM same-nonce replacement (off-hook workers) ────────────────
def _hex_qty(v):
    return int(v, 16) if isinstance(v, str) and _HEX_QTY_RE.fullmatch(v) else None


def _axiom_evm_replacement_tx(r, chain_id, tx_hash):
    """eth_getTransactionByHash result → (None, {from, nonce, to}) or (reason, None). Requires hash == tx_hash,
    type 0x2, the chainId, a non-null blockNumber, from and nonce (to = address or null)."""
    if r is None:
        return "not-found", None
    if not isinstance(r, dict):
        return "shape", None
    h = r.get("hash")
    if not isinstance(h, str) or h.lower() != tx_hash:
        return "hash-mismatch", None
    frm, to, nonce = r.get("from"), r.get("to"), _hex_qty(r.get("nonce"))
    if (
        _hex_qty(r.get("type")) != 2
        or _hex_qty(r.get("chainId")) != chain_id
        or _hex_qty(r.get("blockNumber")) is None
        or nonce is None
        or not isinstance(frm, str) or not _AXIOM_EVM_ADDR_RE.fullmatch(frm)
        or not (to is None or (isinstance(to, str) and _AXIOM_EVM_ADDR_RE.fullmatch(to)))
    ):
        return "shape", None
    return None, {"from": frm.lower(), "nonce": nonce, "to": to.lower() if to else None}


def _axiom_evm_replacement_resolve(store, rid, key, wallet, rpc):
    """Resolver for one pending replacement (chainId, Y): eth_getTransactionByHash(Y) on the chain's receipt RPC
    list (AXIOM_EVM_REPLACEMENT_LOOKUP_TRIES tries, endpoints rotate, AXIOM_EVM_REPLACEMENT_LOOKUP_GAP_S apart),
    then Store.axiom_evm_replacement_candidates (≤ AXIOM_EVM_REPLACEMENT_RECOVER_MAX legs, material copied out
    under the lock), the candidates' senders recovered here outside the lock (the only place recovery runs), and
    Store.bind_axiom_evm_replacement, which re-checks every gate. A bind that needs a (re)started receipt poll
    gets it here. Nothing from the lookup is stored except what the bind writes (Y, nonce); senders and the
    frame wallet are compared, never kept."""
    chain_id, tx_hash = key
    spec = CHAINS[AXIOM_EVM_CHAIN_IDS[chain_id]]
    rpcs = _receipt_rpcs(spec)
    reason, ytx = "rpc-error", None
    for i in range(AXIOM_EVM_REPLACEMENT_LOOKUP_TRIES):
        if i:
            time.sleep(AXIOM_EVM_REPLACEMENT_LOOKUP_GAP_S)
        try:
            r = rpc(rpcs[i % len(rpcs)], "eth_getTransactionByHash", [tx_hash],
                    timeout=AXIOM_EVM_REPLACEMENT_LOOKUP_TIMEOUT_S)
        except Exception:
            reason = "rpc-error"
            continue
        reason, ytx = _axiom_evm_replacement_tx(r, chain_id, tx_hash)
        if ytx is not None:
            break
    if ytx is None:
        store.axiom_evm_replacement_failed(rid, key, reason)
        return
    picked = store.axiom_evm_replacement_candidates(rid, key, wallet, ytx)
    if not picked:
        return
    senders = [(leg, _axiom_evm_recover_facts(material)) for leg, material in picked]
    picked = None
    leg, h = store.bind_axiom_evm_replacement(rid, key, wallet, ytx, senders)
    if leg is not None and h:
        _axiom_evm_spawn(_poll_receipt, leg.get("runId"), leg, leg.get("chain"), h, rpc)


def _settle_receipt(leg_ref, receipt):
    promote = None
    with STORE.lock:
        if leg_ref.get("windowClosed") or leg_ref.get("_anchorVeto"):
            leg_ref["receiptPolling"] = False
            return
        # Chain proof belongs to the poller's original request. Resolve pending
        # binding/ownership before writing first receipt, including an earlier
        # request that became an alias while waiting for its own chain proof.
        STORE._receipt_backfill_rebind_locked(leg_ref, receipt)
        # formal 资格转移后，旧 formal 在飞 poller 的回写经
        # dup→formal 链重定向到新 formal——receipt 同成功一样永不留在 dup 腿
        leg = leg_ref
        hops = 0
        while leg.get("dup") and isinstance(leg.get("_dupOf"), dict) and hops < 8:
            leg = leg["_dupOf"]
            hops += 1
        if leg is not leg_ref:
            # 重定向即释放旧腿闩锁（闩锁在转移时已移交/归属落定腿）——否则旧腿
            # 闩锁永挂（无 receipt/无 incomplete）→ run 被 retention pin 死
            leg_ref["receiptPolling"] = False
        if leg.get("windowClosed"):
            # 回写前核验腿未被冻结——关窗后的回写丢弃并释放闩锁
            leg_ref["receiptPolling"] = False
            leg["receiptPolling"] = False
            return
        if leg.get("_anchorVeto"):
            # 被否决腿不收 receipt（observed 不增加），释放闩锁
            leg_ref["receiptPolling"] = False
            leg["receiptPolling"] = False
            return
        if leg.get("tReceiptMs") is not None:
            return  # 首次成功时刻只写一次
        leg["tReceiptMs"] = _mono_ms()
        leg["receipt"] = receipt
        if leg.get("anchorRole") == "send":
            promote = leg
    # v9（2026-09-19）：响应缺失的广播流（OKX 页扇出中止——tFirstRespMs 恒 null
    # 实证）——链上 receipt 落定本身就是受理证据（poller 只轮本腿 hash，身份
    # 数学精确且已过 status=1+块身份门）。send 腿在此经同一 confirm 路径
    # 晋升/绑槽/转移；响应在场时 confirm 已在 response() 先发生（幂等）。
    # 锁外调用：confirm_broadcast_identity 自持锁（锁内嵌套 = 自死锁）。
    if promote is not None:
        STORE.confirm_broadcast_identity(promote)


def _settle_incomplete(leg_ref, why):
    with STORE.lock:
        _settle_incomplete_locked(leg_ref, why)


def _settle_incomplete_locked(leg_ref, why):
    """(STORE.lock held) _settle_incomplete body."""
    if leg_ref.get("dup") and leg_ref.get("chain") is None:
        # The earlier alias was polling to establish its own chain. A failed
        # probe cannot establish that chain, so it cannot fail the formal
        # request either. Keep its diagnostic and one-poller latch locally.
        if leg_ref.get("windowClosed"):
            leg_ref["receiptPolling"] = False
        elif leg_ref.get("tReceiptMs") is None and not leg_ref.get("incomplete"):
            leg_ref["incomplete"] = why
        return
    # 与 _settle_receipt 同律——dup 腿/旧 formal 的在飞 poller
    # 失败回写经 dup→formal 链重定向（receipt 路径归落定腿）。闩锁纪律：
    # 落定腿闩锁保持（「每腿至多一个 poller」——incomplete 落定后不起
    # 第二 poller）；leg_ref 重定向后释放。闩锁+incomplete/receipt 必居其一，
    # run 不被 retention pin 死。
    leg = leg_ref
    hops = 0
    while leg.get("dup") and isinstance(leg.get("_dupOf"), dict) and hops < 8:
        leg = leg["_dupOf"]
        hops += 1
    if leg is not leg_ref:
        leg_ref["receiptPolling"] = False
    if leg.get("windowClosed"):
        # 关窗后的回写丢弃并释放闩锁（含重定向目标）
        leg_ref["receiptPolling"] = False
        leg["receiptPolling"] = False
        return
    # 已有 receipt（在飞第二 poller 先落定）或已有 incomplete → 不覆盖
    if leg.get("tReceiptMs") is None and not leg.get("incomplete"):
        leg["incomplete"] = why


def _classify_order(host, path, method):
    for name, rule in RULES.items():
        try:
            if rule["match_order"](host, path, method):
                return name
        except Exception:
            continue
    return None


def _classify_ws(host):
    for name, rule in RULES.items():
        # exact host 或 "."+host 后缀边界——裸 endswith(w) 无点边界，会把
        # notnbstream.binance.com 这类同后缀异主机误分类进平台规则
        if any(host == w or host.endswith("." + w) for w in rule["ws_hosts"]):
            return name
    return None


# ── market tap（行情观测支线，与订单锚管线完全分离；2026-09-22 v10.1-mkt-tap1 / v10.50 频道门控 / v10.51 OKX logo）──
# 只观测行情 WS host 的 server→client 文本帧：channel、帧长，以及发现/缩略图频道内的首见合约地址（有界 FIFO）：
#   - EVM `0x`（40 hex）：仅 `_MARKET_EVM_CHANNELS`（GMGN `trs_delta` `bscv2_nc_*`/`rb_nc_*`、OKX `dex-market-memepump-new-token`）
#   - Solana base58（引号定界 32..44 位，排除 base64 logo 子串与 87-88 位签名）：仅 `_MARKET_B58_CHANNELS`（GMGN `trenches_delta` `sol_nc_*`、OKX `dex-market-memepump-new-token`）
#   - OKX `dex-market-new-token-logo-update`（≤ 512 KiB，绝不跑正则）：仅解析 JSON `data[:64]` 中 `logoBase64` 非空条目的 `contractAddress` + `sendTimeMillis`（`logoBase64` 从不保留）
# 其余频道只计 `frames`/`bytes`/`channels`，不写 `addrFirst`。不存完整 payload/query/auth header；
# t 为 websocket_message 入口 mono（observer time，同进程同钟，跨 host 直接可比）。不依赖开窗（mark），由控制面显式开关，默认关闭。
_MARKET_TAP_HOSTS = ("ws.gmgn.ai", "wsdexpri.okx.com")
_MARKET_ADDR_RE = re.compile(r"0x[0-9a-fA-F]{40}")
_MARKET_CH_RE = re.compile(r'"channel"\s*:\s*"([^"]{1,80})"')
_MARKET_TAP_MAX_ADDR = 60000
_MARKET_B58_RE = re.compile(r'"([1-9A-HJ-NP-Za-km-z]{32,44})"')
_MARKET_B58_EXACT_RE = re.compile(r"[1-9A-HJ-NP-Za-km-z]{32,44}")
_MARKET_EVM_CHANNELS = frozenset(("trs_delta", "dex-market-memepump-new-token"))
_MARKET_B58_CHANNELS = frozenset(("trenches_delta", "dex-market-memepump-new-token"))
_OKX_NEW_TOKEN_CH = "dex-market-memepump-new-token"
_OKX_LOGO_UPDATE_CH = "dex-market-new-token-logo-update"
_OKX_NEW_TOKEN_HOST = "wsdexpri.okx.com"
_OKX_NEW_TOKEN_JSON_MAX = 65536
_OKX_LOGO_UPDATE_JSON_MAX = 524288
_OKX_NEW_TOKEN_MAX_ITEMS = 64
_OKX_SEND_TS_MIN = 1_000_000_000_000


def _parse_okx_send_ts(v):
    """Parse OKX sendTimestamp (epoch ms >= 1e12) from int (not bool) or trimmed ASCII digit string; no fallback."""
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v if v >= _OKX_SEND_TS_MIN else None
    if isinstance(v, str):
        s = v.strip()
        if s and len(s) <= 20 and s.isascii() and s.isdigit():
            ts = int(s)
            return ts if ts >= _OKX_SEND_TS_MIN else None
    return None


def _norm_market_ca(ca):
    if not isinstance(ca, str):
        return None
    if _MARKET_ADDR_RE.fullmatch(ca):
        return ca.lower()
    if _MARKET_B58_EXACT_RE.fullmatch(ca):
        return ca
    return None


def _nearest_rank_summary(values):
    xs = sorted(
        x for x in values
        if isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)
    )
    n = len(xs)
    if not n:
        return {"n": 0, "method": "nearest-rank"}

    def _pick(p):
        return xs[min(n - 1, max(0, (p * n + 99) // 100 - 1))]

    return {
        "n": n,
        "method": "nearest-rank",
        "min": xs[0],
        "p25": _pick(25),
        "p50": _pick(50),
        "p75": _pick(75),
        "p90": _pick(90),
        "max": xs[-1],
    }


class _MarketTap:
    def __init__(self):
        self.lock = threading.Lock()
        self.enabled = False
        self.since = None
        self.frames = 0
        self.bytes = 0
        self.channels = {}
        self.addr_first = {}
        self._order = deque()

    def reset(self, enabled):
        with self.lock:
            self.enabled = enabled
            self.frames = 0
            self.bytes = 0
            self.channels = {}
            self.addr_first = {}
            self._order.clear()
            self.since = _wall_iso()

    def set_enabled(self, enabled):
        with self.lock:
            self.enabled = enabled

    def note(self, host, content, t_obs, t_wall_ms=None, t_wall_iso=None):
        if t_wall_ms is None:
            t_wall_ms, t_wall_iso = _wall_ms_and_iso()
        elif t_wall_iso is None:
            t_wall_iso = _wall_iso_from_ms(t_wall_ms)
        # mitmproxy WS 消息 content 是 bytes——utf8 归一后抽取；无法解码则只计体量
        n = len(content) if isinstance(content, (str, bytes, bytearray)) else 0
        if isinstance(content, (bytes, bytearray)):
            try:
                content = bytes(content).decode("utf-8", "ignore")
            except Exception:
                content = None
        head = content[:20000] if isinstance(content, str) else None
        ch = None
        if head:
            m = _MARKET_CH_RE.search(head[:4000])
            ch = m.group(1) if m else None
        addrs = None
        okx_send_ts = None
        if head:
            addrs = set()
            if ch in _MARKET_EVM_CHANNELS:
                addrs.update(_MARKET_ADDR_RE.findall(head))
            if ch in _MARKET_B58_CHANNELS:
                addrs.update(_MARKET_B58_RE.findall(head))
            if (
                ch == _OKX_NEW_TOKEN_CH
                and (host == _OKX_NEW_TOKEN_HOST or host.endswith("." + _OKX_NEW_TOKEN_HOST))
                and isinstance(content, str)
                and len(content) <= _OKX_NEW_TOKEN_JSON_MAX
            ):
                okx_send_ts = {}
                try:
                    obj = json.loads(content)
                except Exception:
                    obj = None
                if isinstance(obj, dict) and isinstance(obj.get("data"), list):
                    for e in obj["data"][:_OKX_NEW_TOKEN_MAX_ITEMS]:
                        if not isinstance(e, dict):
                            continue
                        norm_ca = _norm_market_ca(e.get("ca"))
                        if norm_ca is None:
                            continue
                        addrs.add(norm_ca)
                        if norm_ca not in okx_send_ts:
                            send_ts = _parse_okx_send_ts(e.get("sendTimestamp"))
                            if send_ts is not None:
                                okx_send_ts[norm_ca] = send_ts
            elif (
                ch == _OKX_LOGO_UPDATE_CH
                and (host == _OKX_NEW_TOKEN_HOST or host.endswith("." + _OKX_NEW_TOKEN_HOST))
                and isinstance(content, str)
                and len(content) <= _OKX_LOGO_UPDATE_JSON_MAX
            ):
                okx_send_ts = {}
                try:
                    obj = json.loads(content)
                except Exception:
                    obj = None
                if isinstance(obj, dict) and obj.get("event") is None and isinstance(obj.get("data"), list):
                    for e in obj["data"][:_OKX_NEW_TOKEN_MAX_ITEMS]:
                        if not isinstance(e, dict):
                            continue
                        logo_b64 = e.get("logoBase64")
                        if not isinstance(logo_b64, str) or not logo_b64:
                            continue
                        norm_ca = _norm_market_ca(e.get("contractAddress"))
                        if norm_ca is None:
                            continue
                        addrs.add(norm_ca)
                        if norm_ca not in okx_send_ts:
                            send_ts = _parse_okx_send_ts(e.get("sendTimeMillis"))
                            if send_ts is not None:
                                okx_send_ts[norm_ca] = send_ts
        with self.lock:
            self.frames += 1
            self.bytes += n
            ck = f"{host}|{ch or '-'}"
            c = self.channels.get(ck)
            if c is None:
                self.channels[ck] = {"frames": 1, "bytes": n, "firstT": t_obs, "lastT": t_obs}
            else:
                c["frames"] += 1
                c["bytes"] += n
                c["lastT"] = t_obs
            if not addrs:
                return
            for a in addrs:
                # 按 host|channel|addr 记首见——同一地址可能先后到达多个频道，
                # host 级首见由消费端取 min 归并（同订阅面竞速需要频道级粒度）
                norm_a = a.lower() if a.startswith("0x") else a  # base58 区分大小写
                key = f"{host}|{ch or '-'}|{norm_a}"
                if key in self.addr_first:
                    continue
                while len(self._order) >= _MARKET_TAP_MAX_ADDR:
                    self.addr_first.pop(self._order.popleft(), None)
                self._order.append(key)
                rec = {"t": t_obs, "tw": t_wall_iso, "twMs": t_wall_ms, "ch": ch}
                if okx_send_ts:
                    send_ts = okx_send_ts.get(norm_a)
                    if send_ts is not None:
                        rec["sendTs"] = send_ts
                        rec["sendToProxyMs"] = t_wall_ms - send_ts
                self.addr_first[key] = rec

    def snapshot(self, include_summary=True, include_addrs=True):
        with self.lock:
            out = {
                "enabled": self.enabled,
                "since": self.since,
                "frames": self.frames,
                "bytes": self.bytes,
                "channels": {k: dict(v) for k, v in self.channels.items()},
            }
            if include_addrs:
                addr_copy = dict(self.addr_first)
                out["addrFirst"] = addr_copy
                deltas = None
                logo_deltas = None
            else:
                out["addrCount"] = len(self.addr_first)
                addr_copy = None
                if include_summary:
                    source_vals = self.addr_first.values()
                    deltas = [
                        v["sendToProxyMs"]
                        for v in source_vals
                        if "sendToProxyMs" in v and v.get("ch") == _OKX_NEW_TOKEN_CH
                    ]
                    logo_deltas = [
                        v["sendToProxyMs"]
                        for v in source_vals
                        if "sendToProxyMs" in v and v.get("ch") == _OKX_LOGO_UPDATE_CH
                    ]
                else:
                    deltas = None
                    logo_deltas = None
        if include_summary:
            if deltas is None:
                source_vals = addr_copy.values()
                deltas = [
                    v["sendToProxyMs"]
                    for v in source_vals
                    if "sendToProxyMs" in v and v.get("ch") == _OKX_NEW_TOKEN_CH
                ]
                logo_deltas = [
                    v["sendToProxyMs"]
                    for v in source_vals
                    if "sendToProxyMs" in v and v.get("ch") == _OKX_LOGO_UPDATE_CH
                ]
            out["okxSendToProxy"] = _nearest_rank_summary(deltas)
            out["okxLogoSendToProxy"] = _nearest_rank_summary(logo_deltas)
        return out


MARKET_TAP = _MarketTap()


class _ProcSampler:
    """进程 CPU% 与节点 steal%（自上次采样以来的区间均值）——market-tap 观测期的负载守卫用（v10.7）。
    只读 time.process_time() 与 /proc/stat，不派生任何业务数据。"""

    def __init__(self):
        self.lock = threading.Lock()
        self.last = None  # (mono, cpu, stat_total, stat_steal)

    @staticmethod
    def _stat():
        try:
            with open("/proc/stat") as f:
                parts = f.readline().split()
            vals = [int(x) for x in parts[1:]]
            steal = vals[7] if len(vals) > 7 else 0
            return sum(vals[:8]), steal
        except Exception:
            return None, None

    def sample(self):
        now = time.monotonic()
        cpu = time.process_time()
        total, steal = self._stat()
        with self.lock:
            prev = self.last
            self.last = (now, cpu, total, steal)
        if not prev or now - prev[0] < 0.5:
            return {"cpuPct": None, "stealPct": None, "intervalS": None}
        dt = now - prev[0]
        cpu_pct = round(max(0.0, (cpu - prev[1]) / dt * 100.0), 1)
        steal_pct = None
        if total is not None and prev[2] is not None and total > prev[2]:
            steal_pct = round(max(0.0, (steal - prev[3]) / (total - prev[2]) * 100.0), 1)
        return {"cpuPct": cpu_pct, "stealPct": steal_pct, "intervalS": round(dt, 1)}


PROC_SAMPLER = _ProcSampler()


def _market_tap_note(flow, content, t_obs, t_wall_ms=None, t_wall_iso=None):
    host = flow.request.pretty_host
    if any(host == h or host.endswith("." + h) for h in _MARKET_TAP_HOSTS):
        if t_wall_ms is None:
            t_wall_ms, t_wall_iso = _wall_ms_and_iso()
        elif t_wall_iso is None:
            t_wall_iso = _wall_iso_from_ms(t_wall_ms)
        MARKET_TAP.note(host, content, t_obs, t_wall_ms, t_wall_iso)


# ── 行情 WS 原样中继（2026-10-07 v10.6）──
# py-spy（hk-vmiss-1，6 个 Trenches/Meme Pump 标签）：mitmdump 99.9% CPU 中 mitmproxy 自身逐帧
# 处理占绝大部分（hook 派发 ~30%、层机制 ~28%、permessage-deflate 解压+重压 ~15%、wsproto
# 帧 ~6%），TLS 加解密 ~4%、本 addon ~1%。高流量连接在代理内积压 60-120s，会拖慢同进程
# 所有在途腿。下列 (host, path) 只承载行情、不承载任何成功判据（OKX 成功帧在
# /ws/v5/iprivate(+/dex)，GMGN 在 /v2/ws；见 speedex docs/okx.md、docs/gmgn.md），
# 101 升级时清 flow.websocket → mitmproxy 走 rawtcp TCPLayer：TLS 照常终结，帧不解析、
# 不重压缩、无逐帧 hook（扩展协商头原样透传，deflate 端到端）。v10.8：market-tap 开启时仍中继，
# tap 改为对中继字节流被动嗅探（_WsSniff：服务端→客户端帧头解析 + 同步解压，只把含发现频道名的
# 消息交给 MARKET_TAP.note；字节原样转发、从不修改）。嗅探只对 tap 开启后升级的连接建立（解压上下文
# 需从连接起点同步）——研究采集须在开 tap 后再开页面。
_WS_RAW_RELAY = (
    ("wsdexpri.okx.com", "/ws/v5/ipublic"),
    ("ws.gmgn.ai", "/trs_ws"),
)
_WS_RAW_RELAY_KEY = "speedex_ws_raw_relay"
_WS_SNIFF_KEY = "speedex_ws_sniff"
# 只有这些频道名出现的消息才进 tap（Trenches 新币 trenches_delta / trs_delta、Meme Pump 新币与缩略图 logo 更新）；其余行情消息只解压不解析
_WS_SNIFF_NEEDLES = (b"trenches_delta", b"trs_delta", b"dex-market-memepump-new-token", b"dex-market-new-token-logo-update")
_WS_SNIFF_MAX_BUF = 16 * 1024 * 1024
# 101 升级后 mitmproxy 为 rawtcp 新建 TCPFlow（HTTPFlow.metadata 不随行）——response 按客户端连接 id
# 登记嗅探器，tcp_start 领取挂到 TCPFlow.metadata；有界 FIFO 防未领取残留。
_WS_SNIFF_PENDING = {}
_WS_SNIFF_PENDING_MAX = 256
# 中继/嗅探计数（market-tap 快照 `sniff` 键；/health diag 不含帧诊断）
_WS_SNIFF_STATS = defaultdict(int)


def _conn_id(flow):
    try:
        return flow.client_conn.id
    except Exception:
        return None


class _WsSniff:
    """原样中继流的被动 WS 嗅探（v10.8，只读服务端→客户端方向）。

    RFC 6455 帧头解析（服务端帧不带掩码；带掩码/未知操作码/超限即判死，停止嗅探但不影响转发）；
    permessage-deflate（RSV1）：上下文接管时整条连接共用一个解压器——必须解压每条压缩消息才能保持
    滑动窗口同步；server_no_context_takeover 时每条消息新建。解压在 zlib C 实现内完成，
    含发现频道名的消息才走 Python 侧 JSON/地址提取。"""

    __slots__ = ("host", "buf", "deflate", "no_ctx", "inflater", "frag", "frag_rsv1", "dead", "msgs", "hits")

    def __init__(self, host, extensions=""):
        ext = (extensions or "").lower()
        self.host = host
        self.buf = bytearray()
        self.deflate = "permessage-deflate" in ext
        self.no_ctx = "server_no_context_takeover" in ext
        self.inflater = zlib.decompressobj(-15) if self.deflate else None
        self.frag = None
        self.frag_rsv1 = False
        self.dead = None
        self.msgs = 0
        self.hits = 0

    def _kill(self, why):
        self.dead = why
        self.buf = bytearray()
        self.frag = None

    def feed(self, data, t_obs, t_wall_ms=None, t_wall_iso=None):
        """喂一段服务端→客户端明文字节；完整消息含发现频道名 → MARKET_TAP.note(host, 消息, t_obs, t_wall_ms, t_wall_iso)。"""
        if self.dead or not data:
            return
        if t_wall_ms is None:
            t_wall_ms = int(time.time() * 1000)
        self.buf += data
        if len(self.buf) > _WS_SNIFF_MAX_BUF:
            return self._kill("buffer-overflow")
        while True:
            b = self.buf
            if len(b) < 2:
                return
            b0, b1 = b[0], b[1]
            if b1 & 0x80:
                return self._kill("masked-server-frame")
            n = b1 & 0x7F
            off = 2
            if n == 126:
                if len(b) < 4:
                    return
                n = int.from_bytes(b[2:4], "big")
                off = 4
            elif n == 127:
                if len(b) < 10:
                    return
                n = int.from_bytes(b[2:10], "big")
                off = 10
            if n > _WS_SNIFF_MAX_BUF:
                return self._kill("frame-too-large")
            if len(b) < off + n:
                return
            payload = bytes(b[off:off + n])
            del b[:off + n]
            op = b0 & 0x0F
            if op >= 8:
                continue  # 控制帧（ping/pong/close）不参与消息与解压上下文
            if op in (1, 2):
                if self.frag is not None:
                    return self._kill("interleaved-message")
                self.frag = [payload]
                self.frag_rsv1 = bool(b0 & 0x40)
            elif op == 0:
                if self.frag is None:
                    return self._kill("orphan-continuation")
                self.frag.append(payload)
            else:
                return self._kill("unknown-opcode")
            if not (b0 & 0x80):
                continue
            msg = b"".join(self.frag)
            comp = self.frag_rsv1
            self.frag = None
            if comp:
                if not self.deflate:
                    return self._kill("rsv1-without-deflate")
                try:
                    if self.no_ctx:
                        self.inflater = zlib.decompressobj(-15)
                    msg = self.inflater.decompress(msg + b"\x00\x00\xff\xff")
                except zlib.error:
                    return self._kill("inflate-error")
            self.msgs += 1
            # 全消息字节查找（memchr 级，C 实现）——频道名不在头部的消息也不漏
            if any(nd in msg for nd in _WS_SNIFF_NEEDLES):
                self.hits += 1
                if t_wall_iso is None:
                    t_wall_iso = _wall_iso_from_ms(t_wall_ms)
                MARKET_TAP.note(self.host, msg, t_obs, t_wall_ms, t_wall_iso)


def _ws_raw_relay_host(flow):
    """101 WS 升级且 (host, path) 精确命中行情中继表 → 返回 host，否则 None。"""
    if getattr(flow, "websocket", None) is None:
        return None
    try:
        host = flow.request.pretty_host
        path = (flow.request.path or "").split("?", 1)[0].rstrip("/")
    except Exception:
        return None
    for h, p in _WS_RAW_RELAY:
        if host == h and path == p:
            return h
    return None


_EGRESS_REFRESH_EPOCH = 0


def _egress_refresh_loop(epoch, sleep=time.sleep):
    """后台 egress 续期（load 起线程）：成功后 _EGRESS_REFRESH_S（TTL/2）再查，失败后
    _EGRESS_RETRY_S 重试直到成功；每次醒来先核 epoch，热重载换代即退出。"""
    while _EGRESS_REFRESH_EPOCH == epoch:
        try:
            ok = _refresh_egress()
        except Exception:
            ok = False
        sleep(_EGRESS_REFRESH_S if ok else _EGRESS_RETRY_S)


class SpeedexHkTiming:
    """mitmproxy addon hooks。"""

    seen_req = 0  # 调试计数：request 钩子触发总数（/health 透出）

    def load(self, loader):
        # v10.1（2026-09-19 c9tar 实证）：进程/热重载后 egress 缓存为空 → timeline
        # vantage 落 'unknown-proxy'，EU canonical 推送全批被 hk-clock-unverified 抑制。
        # 加载即起后台刷新线程：即时一次 + 每 TTL/2 续期、失败 30s 重试（v10.40；原每 TTL
        # 一次 → 每轮过期空窗 + 失败后整轮过期，timeline 落 unknown-proxy）。读侧不放宽。
        # epoch 守卫——addon 热重载会再起一代线程，旧代发现 epoch 漂移即退出。
        global _EGRESS_REFRESH_EPOCH
        _EGRESS_REFRESH_EPOCH += 1
        threading.Thread(
            target=_egress_refresh_loop, args=(_EGRESS_REFRESH_EPOCH,), daemon=True
        ).start()

    def requestheaders(self, flow):
        # v10.42：/rtt-ping 数据面回声——在读请求体前、上游连接前直接应答（proxyauth 已先行校验）
        if getattr(flow, "response", None) is not None or not _is_rtt_ping(flow):
            return
        try:
            flow.response = _rtt_ping_response()
        except Exception:
            return  # 无法构造应答 → 原样放行（EU 判 addon-unsupported）
        flow.metadata[_RTT_PING_FLAG] = True
        with STORE.lock:
            STORE.diag["rttPingServed"] += 1

    def request(self, flow):
        if flow.metadata.get(_RTT_PING_FLAG):
            return  # v10.42 回声请求：不计 seenReq、不开窗、不写 Store
        SpeedexHkTiming.seen_req += 1
        # hook 入口立即冻结 observer 时间戳——tOrderOut* 语义是
        # request-observed（代理观察到请求的时刻；不宣称物理离站），解析后只引用冻结值。
        t_obs = _mono_ms()
        window = STORE.capture_window(t_obs)
        if window is None:
            return
        t_wall = _wall_iso()
        t_wall_ms = int(time.time() * 1000)
        host = flow.request.pretty_host
        raw_path = flow.request.path or ""
        path = raw_path.split("?")[0]
        method = flow.request.method
        platform = _classify_order(host, path, method)

        swaps_scope = _fomo_swaps_request(host, raw_path, method)
        if swaps_scope:
            # Owner-approved 2026-11-07: only this exact read-only FOMO swaps GET loses
            # cache validators so HK can observe a full baseline. No value is read/logged;
            # order/execution traffic and every other request/platform remain untouched.
            stripped = False
            for header in ("If-None-Match", "If-Modified-Since"):
                try:
                    del flow.request.headers[header]
                    stripped = True
                except (KeyError, AttributeError):
                    pass
            if stripped:
                STORE.note_frame_diag("fomoSwapsConditionalStripped")
            flow.metadata["speedex_fomo_swaps"] = {"window": window, **swaps_scope}
            return

        status_req = _fomo_status_request(host, raw_path, method)
        if status_req:
            # v10.24: read-only status poll. Only the query Relay id and the hook-entry time are
            # kept for pairing this flow's own response; headers/body are never read.
            if status_req.get("preflight"):
                STORE.note_frame_diag("fomoStatusPreflight")
            elif status_req.get("invalid"):
                STORE.note_frame_diag("fomoStatusRequestInvalid")
            else:
                STORE.note_frame_diag("fomoStatusRequest")
                flow.metadata["speedex_fomo_status"] = {
                    "window": window, "relayId": status_req["relayId"], "tReq": t_obs,
                }
            return

        mobula_req = _fomo_mobula_status_request(host, raw_path, method)
        if mobula_req:
            # v10.27: Mobula status poll. Only the hook-entry time and the bound leg are kept for
            # this flow's own response; the intentId is compared, never logged; headers/body unread.
            if mobula_req.get("preflight"):
                STORE.note_frame_diag("fomoMobulaStatusPreflight")
            elif mobula_req.get("invalid"):
                STORE.note_frame_diag("fomoMobulaStatusRequestInvalid")
            else:
                STORE.note_frame_diag("fomoMobulaStatusRequest")
                if not mobula_req.get("wait"):
                    STORE.note_frame_diag("fomoMobulaStatusRequestNoWait")
                leg = STORE.bind_fomo_mobula_status(window, mobula_req["intentId"], t_obs)
                flow.metadata["speedex_fomo_mobula_status"] = {
                    "window": window, "leg": leg, "tReq": t_obs,
                }
            return

        if _fomo_sign_request(host, path, method):
            # Request hook only: no body, header, query or id segment is read or retained.
            STORE.note_fomo_sign(window, {
                "t": t_obs,
                "tw": t_wall,
                "twms": t_wall_ms,
                "headSnapshots": HEADS.snapshot(window[0], t_obs),
            })
            return

        if host == FOMO_PROVIDER_WS_HOST and str(method or "").upper() == "POST":
            # v10.28: the page's fallback getSignatureStatuses polling is diagnostic only (counted by
            # method name; params/headers/query never retained). Never a success signal.
            try:
                rpc = _j(flow.request.get_text() or "")
            except Exception:
                rpc = None
            if isinstance(rpc, dict) and rpc.get("method") == "getSignatureStatuses":
                STORE.note_frame_diag("fomoProviderStatusPoll")
            return

        axiom_evm_transport = _axiom_evm_send_route(host, path, method)
        if axiom_evm_transport:
            self._handle_axiom_evm_send(flow, window, axiom_evm_transport, host, path, t_obs, t_wall, t_wall_ms)
            return

        rpc_chain_id = _axiom_evm_rpc_route(host, method)
        if rpc_chain_id:
            self._handle_axiom_evm_rpc_request(flow, window, rpc_chain_id, t_obs)
            return

        axiom_transport = _axiom_send_route(host, path, method)
        if axiom_transport:
            self._handle_axiom_send(flow, window, axiom_transport, host, path, t_obs, t_wall, t_wall_ms)
            return

        fomo_route = _fomo_execution_route(host, path, method)
        raw_candidate = method == "POST" and (host in OKX_RPC_HOSTS or host in OKX_SOL_SEND_HOSTS)
        if not platform and not raw_candidate and not fomo_route:
            return
        head_snapshots = HEADS.snapshot(window[0], t_obs)
        # body 解析在锁外完成；完成后复验入口捕获的不可变窗口身份再建腿。
        # close A/open B 或同 runId 重开都使该请求失效，不能借新窗口继续采纳。
        body = ""
        try:
            body = flow.request.get_text() or ""
        except Exception:
            pass
        raw = _okx_rpc_request(host, path, method, getattr(flow.request, "headers", {}), body) if raw_candidate else None
        fomo_execution = _fomo_execution_request(host, path, method, body) if fomo_route else None
        if fomo_route and not fomo_execution:
            STORE.note_frame_diag("fomoExecutionUnproven")
            return
        # v10.28: derive the execution signature in memory (outside the lock); only the public
        # signature and a fixed reason label leave this function — never the body or its bytes/hash.
        exec_sig = _fomo_exec_tx_sig(fomo_execution["kind"], body) if fomo_execution else None
        if not platform and not raw and not fomo_execution:
            return
        if raw:
            platform = "okx"
            flow.metadata["speedex_rpc"] = raw
        elif fomo_execution:
            platform = "fomo"
        request_ids = _okx_broadcast_request_ids(body) if platform == "okx" and not raw else {}
        chain = None
        try:
            # FOMO chain is proven by its success record/Relay destination, never guessed
            # from a signed Solana origin transaction shared by RH and F-SOL.
            chain = raw["chain"] if raw else (None if platform == "fomo" else RULES[platform]["extract_chain"](body))
        except Exception:
            chain = None
        source = (
            "fomo-solana-execution" if fomo_execution
            else raw["source"] if raw
            else "fomo-preview-v3" if platform == "fomo"
            else "platform-order"
        )
        ev = {
            "t": t_obs,
            "tw": t_wall,
            "twms": t_wall_ms,
            "kind": "order_req",
            "platform": platform,
            "host": host,
            # Lamport's opaque route and every execution query stay unpersisted.
            "path": None if fomo_execution else path,
            "flowId": flow.id,
            # v10.28: a FOMO execution body is a signed transaction — no hash of it is kept.
            "bodySha": hashlib.sha256(body.encode()).hexdigest()[:16] if body and not fomo_execution else None,
            "headSnapshots": head_snapshots,
            "orderRequestSource": source,
            **({"anchorRole": "order", "transport": fomo_execution["kind"]} if fomo_execution else {}),
            **request_ids,
        }
        # Binance：出站请求体即知 clientOrderId（比等 ack 更早）——
        # 建腿前抽取为订单身份去重输入（同单重复请求归入同一授权槽，不占新槽）
        if platform == "binance" and body:
            bj0 = _j(body) or {}
            if bj0.get("clientOrderId"):
                ev["clientOrderId"] = str(bj0["clientOrderId"])[:64]
        rid, leg = STORE.order_in_open_window(
            window, platform, chain, ev, exec_sig=exec_sig[0] if exec_sig else None,
            gmgn_mev=_gmgn_order_mev(path, body) if platform == "gmgn" else None,
        )
        if leg is None:
            return
        flow.metadata["speedex_leg"] = (leg, rid)  # 直接持引用
        if raw and raw.get("platformOrderRequired"):
            leg["_platformOrderRequired"] = True
        if fomo_execution:
            flow.metadata["speedex_fomo_execution"] = fomo_execution
            STORE.note_fomo_exec_sig(leg, fomo_execution["kind"], exec_sig[0], exec_sig[1])
        if raw and raw.get("reqTxHash"):
            # OKX 广播请求体数学推导身份（keccak256(raw)/solana wire 首签名）——
            # 请求到达即知 tx 身份；响应侧 hash 仍是交叉验证（不一致 → 锚冲突否决律）。
            # 签名原文不持久化，只有推导 hash 入锚。
            STORE.update_anchor(leg, {"txHash": raw["reqTxHash"]})
            STORE.dedup_order_identity(leg)
            # v9（2026-09-19）：响应可能永不到达（OKX 页扇出后中止重复请求——
            # tFirstRespMs 恒 null，cjxmw 实证）——请求侧身份在场即起 receipt 轮询；
            # 链上 receipt 落定（status=1+hash 匹配+块身份）本身就是受理证据，
            # _settle_receipt 内经同一 confirm 路径晋升/绑槽。响应到达时
            # response() 的 confirm/poller 闩锁均幂等（每腿至多一个 poller）。
            h = STORE.claim_receipt_poll(leg)
            if h:
                threading.Thread(
                    target=_poll_receipt,
                    args=(rid, leg, leg.get("chain"), h, _jsonrpc),
                    daemon=True,
                ).start()
        if request_ids:
            STORE.update_anchor(leg, request_ids)
            STORE.dedup_order_identity(leg)
            STORE.bind_shared_sol_send(leg)
            self._drain_ws_buffer(rid, platform)
        # Binance：请求体 clientOrderId 写入请求侧独立锚（成功判定只认锚；
        # 建腿前的去重抽取见上方 ev 构造）
        if platform == "binance" and body:
            bj = _j(body) or {}
            kv = {}
            if bj.get("clientOrderId"):
                kv["clientOrderId"] = bj["clientOrderId"]
            if bj.get("chain"):
                c = CHAIN_NAME_STR.get(str(bj["chain"]).lower())
                if c:
                    kv["chain"] = c
            if kv:
                STORE.update_anchor(leg, kv)

    @staticmethod
    def _handle_axiom_send(flow, window, transport, host, path, t_obs, t_wall, t_wall_ms):
        """v10.33 Axiom send (exact host + POST + path already matched). Head snapshot frozen at hook entry;
        the body is parsed in memory for the public signature only (bytes/prefix/headers/query dropped)."""
        head_snapshots = HEADS.snapshot(window[0], t_obs)
        body = _request_bytes(flow.request)
        sig, reason, flags = _axiom_send_sig(transport, getattr(flow.request, "headers", {}), body)
        body = None
        if not sig:
            STORE.note_axiom_send_unproven(window, transport, reason, t_obs)
            return
        if flags is not None:
            STORE.note_axiom_api_flags(window, flags, t_obs)
        ev = {
            "t": t_obs,
            "tw": t_wall,
            "twms": t_wall_ms,
            "kind": "order_req",
            "platform": AXIOM_PLATFORM,
            "host": host,
            "path": path,
            "flowId": flow.id,
            "bodySha": None,  # signed transaction body — no hash of it is kept
            "headSnapshots": head_snapshots,
            "orderRequestSource": AXIOM_SEND_SOURCE,
            "anchorRole": "order",
            "transport": transport,
        }
        rid, leg, verdict = STORE.axiom_send_in_open_window(window, ev, sig, transport)
        if leg is None:
            return
        flow.metadata["speedex_leg"] = (leg, rid)
        flow.metadata["speedex_axiom_send"] = {"transport": transport}
        if verdict == "new":
            # Exact signature + chain solana known at the request: start the Solana receipt/slot observation.
            h = STORE.claim_receipt_poll(leg)
            if h:
                threading.Thread(
                    target=_poll_receipt,
                    args=(rid, leg, leg.get("chain"), h, _jsonrpc),
                    daemon=True,
                ).start()

    @staticmethod
    def _handle_axiom_evm_send(flow, window, transport, host, path, t_obs, t_wall, t_wall_ms):
        """v10.36 Axiom EVM send (exact host + POST + path already matched). Head snapshot frozen at hook entry;
        the body is decoded in memory for hash/chainId/nonce/call class only (raw, r/s, headers dropped).
        v10.38: a new order leg (not approve) starts the existing exact-hash EVM receipt poll (HK-L3′).
        v10.41: a new BSC order leg keeps the recovery material as a private in-memory field; no recovery work
        runs here (it runs only in a replacement resolver, after its chain lookup)."""
        head_snapshots = HEADS.snapshot(window[0], t_obs)
        body = _request_bytes(flow.request)
        status, txs, reason = _axiom_evm_send_txs(transport, getattr(flow.request, "headers", {}), body)
        body = None
        if status == "ignore":
            STORE.note_axiom_evm_sequencer_other(window, t_obs)
            return
        if status != "ok":
            STORE.note_axiom_evm_send_unproven(window, transport, reason, t_obs)
            return
        legs = []  # v10.37: every distinct leg this POST opened or folded into (frame order)
        for facts in txs:
            ev = {
                "t": t_obs,
                "tw": t_wall,
                "twms": t_wall_ms,
                "kind": "order_req",
                "platform": AXIOM_PLATFORM,
                "host": host,
                "path": path,
                "flowId": flow.id,
                "bodySha": None,  # signed transaction body — no hash of it is kept
                "headSnapshots": head_snapshots,
                "orderRequestSource": AXIOM_EVM_SEND_SOURCE,
                "transport": transport,
            }
            rid, leg, verdict = STORE.axiom_evm_send_in_open_window(window, ev, facts, transport)
            facts.pop("_recover", None)  # v10.41: kept only on a new BSC order leg (private), never recovered here
            if leg is not None and verdict == "new" and leg.get("anchorRole") == "order":
                # Exact hash + chain known at the request: start the EVM receipt observation (HK-L3′).
                h = STORE.claim_receipt_poll(leg)
                if h:
                    threading.Thread(
                        target=_poll_receipt,
                        args=(rid, leg, leg.get("chain"), h, _jsonrpc),
                        daemon=True,
                    ).start()
            if leg is not None and not any(x is leg for x, _ in legs):
                legs.append((leg, rid))
        if legs:
            flow.metadata["speedex_leg"] = legs[0]
            flow.metadata["speedex_axiom_evm_legs"] = legs
            flow.metadata["speedex_axiom_send"] = {"transport": transport}

    @staticmethod
    def _handle_axiom_evm_rpc_request(flow, window, chain_id, t_obs):
        """v10.43: a POST to the Axiom page's EVM provider (exact host form already matched). Only the JSON-RPC ids and
        polled (chainId, hash) of its eth_getTransactionReceipt calls go into flow.metadata, for this flow's own reply;
        the path (provider token), query, headers and body are never kept."""
        body = _request_bytes(flow.request)
        items, reason = _axiom_evm_rpc_receipt_items(chain_id, getattr(flow.request, "headers", {}), body)
        body = None
        if reason:
            STORE.note_axiom_evm_rpc(window, t_obs, AXIOM_EVM_RPC_RECEIPT_CHANNEL, "req." + reason)
        elif items:
            STORE.note_axiom_evm_rpc(window, t_obs, AXIOM_EVM_RPC_RECEIPT_CHANNEL, "polls", len(items))
            flow.metadata[_AXIOM_EVM_RPC_META] = {"window": window, "tReq": t_obs, "items": items}

    @staticmethod
    def _handle_axiom_evm_rpc_response(flow, meta, t_obs):
        """v10.43: pair the provider's reply with this flow's receipt polls (by JSON-RPC id); each successful receipt is
        offered to its order leg as the rpc-receipt arrival at this hook's entry time. Body in memory only."""
        try:
            code = int(getattr(flow.response, "status_code", None))
        except (TypeError, ValueError):
            code = None
        body = _response_bytes(flow.response) if code == 200 else None
        keys, labels = _axiom_evm_rpc_receipt_outcomes(meta["items"], code, body)
        body = None
        for label in labels:
            STORE.note_axiom_evm_rpc(meta["window"], meta["tReq"], AXIOM_EVM_RPC_RECEIPT_CHANNEL, "resp." + label)
        for key in keys:
            STORE.observe_axiom_evm_rpc_arrival(meta["window"], meta["tReq"], key, AXIOM_EVM_RPC_RECEIPT_CHANNEL,
                                                AXIOM_EVM_RPC_RECEIPT_METHOD, t_obs)

    @staticmethod
    def _handle_axiom_evm_rpc_ws(flow, window, chain_id, msg, t_obs):
        """v10.47: inbound WSS eth_subscription receipt push on Axiom's EVM RPC provider host → rpc-receipt arrival.
        URL path (provider token), headers and frame payload are never retained."""
        try:
            is_text = bool(getattr(msg, "is_text", True))
        except Exception:
            is_text = True
        try:
            headers = getattr(flow.request, "headers", {})
        except Exception:
            headers = {}
        keys, labels = _axiom_evm_rpc_ws_outcomes(chain_id, headers, getattr(msg, "content", None), is_text=is_text)
        for label in labels:
            STORE.note_axiom_evm_rpc(window, t_obs, AXIOM_EVM_RPC_RECEIPT_CHANNEL, "ws." + label)
        for key in keys:
            STORE.observe_axiom_evm_rpc_arrival(window, t_obs, key, AXIOM_EVM_RPC_RECEIPT_CHANNEL,
                                                AXIOM_EVM_RPC_WS_METHOD, t_obs)

    def response(self, flow):
        if flow.metadata.get(_RTT_PING_FLAG):
            return  # v10.42 回声应答：无采集
        t_obs = _mono_ms()  # hook 入口冻结（同 request 侧）
        relay_host = _ws_raw_relay_host(flow)
        if relay_host:
            flow.websocket = None  # → rawtcp 原样中继（见 _WS_RAW_RELAY）
            flow.metadata[_WS_RAW_RELAY_KEY] = relay_host
            STORE.note_frame_diag(f"wsRawRelay.{relay_host}")
            _WS_SNIFF_STATS[f"relay.{relay_host}"] += 1
            if MARKET_TAP.enabled:
                # v10.8：tap 开启时对中继流被动嗅探（升级即建，解压上下文从连接起点同步）
                try:
                    ext = flow.response.headers.get("sec-websocket-extensions", "")
                except Exception:
                    ext = ""
                cid = _conn_id(flow)
                if cid is not None:
                    while len(_WS_SNIFF_PENDING) >= _WS_SNIFF_PENDING_MAX:
                        _WS_SNIFF_PENDING.pop(next(iter(_WS_SNIFF_PENDING)))
                    _WS_SNIFF_PENDING[cid] = _WsSniff(relay_host, ext)
                    STORE.note_frame_diag(f"wsSniff.{relay_host}")
                    _WS_SNIFF_STATS[f"registered.{relay_host}"] += 1
            return

        rpc_meta = flow.metadata.get(_AXIOM_EVM_RPC_META)
        if rpc_meta:
            self._handle_axiom_evm_rpc_response(flow, rpc_meta, t_obs)
            return

        swaps_meta = flow.metadata.get("speedex_fomo_swaps")
        if swaps_meta:
            try:
                code = int(getattr(flow.response, "status_code", None))
            except (TypeError, ValueError):
                code = None
            STORE.note_frame_diag(
                "fomoSwapsResp200" if code == 200 else "fomoSwapsResp304" if code == 304 else "fomoSwapsRespOther"
            )
            # A raw 304 has no authoritative rows, even if Chrome later serves cached rows
            # to the page. Empty/invalid responses never create or replace HK snapshots.
            if code == 304 or code is None or code < 200 or code >= 300:
                return
            try:
                body = flow.response.get_text() or ""
            except Exception:
                return
            if not body.strip():
                return
            rows = _fomo_swap_rows(body)
            if rows is None:
                return
            body_sha = hashlib.sha256(body.encode()).hexdigest()[:16]
            wall_ms = int(time.time() * 1000)
            leg = STORE.observe_fomo_swaps(
                swaps_meta["window"], swaps_meta, rows, t_obs, wall_ms, body_sha
            )
            if leg is not None:
                h = STORE.claim_receipt_poll(leg)
                if h:
                    threading.Thread(
                        target=_poll_receipt,
                        args=(leg.get("runId"), leg, leg.get("chain"), h, _jsonrpc),
                        daemon=True,
                    ).start()
            return

        status_meta = flow.metadata.get("speedex_fomo_status")
        if status_meta:
            try:
                code = int(getattr(flow.response, "status_code", None))
            except (TypeError, ValueError):
                code = None
            body = ""
            if code == 200:
                try:
                    body = flow.response.get_text() or ""
                except Exception:
                    body = ""
            fail = _fomo_status_success(code, body)
            if fail:
                STORE.note_frame_diag("fomoStatusReject." + fail)
                return
            STORE.observe_fomo_status(
                status_meta["window"], status_meta["relayId"], status_meta["tReq"], t_obs,
                hashlib.sha256(body.encode()).hexdigest()[:16],
            )
            return

        mobula_meta = flow.metadata.get("speedex_fomo_mobula_status")
        if mobula_meta:
            try:
                code = int(getattr(flow.response, "status_code", None))
            except (TypeError, ValueError):
                code = None
            if mobula_meta["leg"] is None:
                STORE.note_frame_diag("fomoMobulaStatusRespUnbound")
                return
            body = ""
            if code == 200:
                try:
                    body = flow.response.get_text() or ""
                except Exception:
                    body = ""
            verdict, label = _fomo_mobula_status_verdict(code, body)
            STORE.observe_fomo_mobula_status(
                mobula_meta["window"], mobula_meta["leg"], mobula_meta["tReq"], t_obs, verdict, label,
                hashlib.sha256(body.encode()).hexdigest()[:16],
            )
            return

        meta = flow.metadata.get("speedex_leg")
        if not meta:
            return
        leg, rid = meta
        # v10.37: an Axiom EVM POST may carry several txs (swap + approve) → every distinct leg it opened or
        # folded into gets this response time under the same first-observation rule. Other paths: one leg.
        resp_legs = flow.metadata.get("speedex_axiom_evm_legs") or (meta,)
        with STORE.lock:
            for x, _ in resp_legs:
                if not x.get("windowClosed") and x.get("tFirstRespMs") is None:
                    x["tFirstRespMs"] = t_obs
        axiom_send = flow.metadata.get("speedex_axiom_send")
        if axiom_send:
            # v10.33: status/transport only; the response body is never read.
            code = getattr(flow.response, "status_code", None)
            STORE.add_event(rid, {
                "t": t_obs,
                "tw": _wall_iso(),
                "kind": "axiom_send_ack",
                "platform": AXIOM_PLATFORM,
                "transport": axiom_send["transport"],
                "code": code,
                "ok": isinstance(code, int) and 200 <= code < 300,
            })
            return
        body = ""
        try:
            body = flow.response.get_text() or ""
        except Exception:
            pass

        fomo_execution = flow.metadata.get("speedex_fomo_execution")
        if fomo_execution:
            ok = _fomo_execution_ack(
                fomo_execution, getattr(flow.response, "status_code", None), body
            )
            # Status/kind only: signed request params, response bodies and query credentials
            # are never copied into the event. ACK failure never erases the execution anchor.
            STORE.add_event(rid, {
                "t": t_obs,
                "tw": _wall_iso(),
                "kind": "fomo_transport_ack",
                "platform": "fomo",
                "transport": fomo_execution["kind"],
                "code": getattr(flow.response, "status_code", None),
                "ok": ok,
            })
            return

        rule = RULES[leg["platform"]]
        try:
            raw = flow.metadata.get("speedex_rpc")
            ids = _okx_rpc_response(raw, flow.response) if raw else (rule["extract_ids"](body) or {})
        except Exception:
            # 解析崩溃的响应不能充当受理证据（raw RPC 流）：拒绝晋升；锚写入不受影响
            # （_reject 非身份键，update_anchor 键白名单忽略）
            ids = {"_reject": "parse-error"} if flow.metadata.get("speedex_rpc") else {}
        if leg.get("platform") == "fomo" and leg.get("anchorRole") == "preview":
            STORE.note_fomo_preview(leg, ids, t_obs)
        # 响应抽取的 id/chain 是独立锚（成功判定/hash 采纳只认锚）：
        # 结构化 schema-known 抽取——orderId 与 clientOrderId 分键写锚；旧整-body 正则
        # 只算诊断（legacyRegexDiverged），永不写锚。FOMO v3 的 _preview* 键只进
        # candidate side state，绝不进入 _anchor。
        STORE.update_anchor(
            leg,
            {k: ids.get(k) for k in ("txHash", "orderId", "clientOrderId", "chain")},
        )
        try:
            STORE.note_anchor_diag(
                leg, ids, _legacy_regex_ids_diag(body), ids.get("_ambiguous")
            )
        except Exception:
            pass
        # 响应建立订单身份后正向去重——同 run 同单已绑槽 → 本腿归入
        # 同一授权槽（释放占用槽、标 dup 诊断）；身份缺失/冲突不猜。
        # 晋升门（2026-09-19 v8）：响应 _reject（非 200/超尺寸/非 JSON-RPC/id 不配）
        # 不晋升——传输/流完整性失败时请求侧推导身份不能单独证明受理；JSON-RPC
        # error（already known/nonce too low 等，id 匹配）= 端点已处理，晋升照常。
        if flow.metadata.get("speedex_rpc"):
            if ids.get("_reject"):
                STORE.reject_broadcast(leg)
            else:
                STORE.confirm_broadcast_identity(leg)
        STORE.dedup_order_identity(leg)
        STORE.bind_shared_sol_send(leg)
        # 闩锁启动 poller——每腿至多一个，轮询腿锁定 hash
        h = STORE.claim_receipt_poll(leg)
        if h:
            threading.Thread(
                target=_poll_receipt,
                args=(rid, leg, leg.get("chain"), h, _jsonrpc),
                daemon=True,
            ).start()
        # FOMO preview candidate is not an execution anchor and must not replay buffered
        # Relay success into a preview leg. Only a subscribe-bound execution can drain it.
        if not (leg.get("platform") == "fomo" and leg.get("anchorRole") == "preview"):
            self._drain_ws_buffer(rid, leg["platform"])

    def websocket_message(self, flow):
        # 内存有界：mitmproxy 会把每条 WS 消息无界累积到 flow.websocket.messages，
        # 长连行情流在小内存 VM 上必然 OOM（HK-1 已两次 oom-kill）。无论是否处理，
        # 每条消息过后只保留最新一条——本钩子与 mitmproxy 内部都只读 [-1]。
        t_obs = _mono_ms()  # 入口冻结——decode/判定耗时不计入 tSuccessPush
        try:
            msgs = flow.websocket.messages
            msg = msgs[-1]
        except Exception:
            return
        if not msg.from_client and MARKET_TAP.enabled:
            # 行情支线：入口 mono 时刻即打戳，独立于订单开窗管线
            try:
                _market_tap_note(flow, msg.content, t_obs)
            except Exception:
                pass
        try:
            self._handle_ws_message(flow, msg, t_obs)
        finally:
            try:
                del msgs[:-1]
            except Exception:
                pass

    def tcp_start(self, flow):
        # v10.8：领取 response 登记的嗅探器（同一客户端连接的 rawtcp 新 TCPFlow）
        try:
            sn = _WS_SNIFF_PENDING.pop(_conn_id(flow), None)
            if sn is not None:
                flow.metadata[_WS_SNIFF_KEY] = sn
                _WS_SNIFF_STATS[f"attached.{sn.host}"] += 1
        except Exception:
            pass

    def tcp_message(self, flow):
        # 原样中继的行情 WS 走 TCPLayer，mitmproxy 把每个 chunk 追加到 flow.messages——
        # 与 websocket_message 同律只留最新一条（TCPLayer 转发用局部变量，不读该列表）。
        t_obs = _mono_ms()  # hook 入口冻结（与 websocket_message 同口径）
        try:
            msgs = flow.messages
            if len(msgs) > 1:
                del msgs[:-1]
        except Exception:
            return
        # v10.8 market-tap 被动嗅探：只读服务端方向、只在 tap 开启时；tap 关闭即永久停嗅（解压上下文已断）
        try:
            sn = flow.metadata.get(_WS_SNIFF_KEY)
            if sn is None or sn.dead:
                return
            if not MARKET_TAP.enabled:
                sn._kill("tap-disabled")
                return
            msg = msgs[-1] if msgs else None
            if msg is None or getattr(msg, "from_client", True):
                return
            t_wall_ms = int(time.time() * 1000)
            m0, h0 = sn.msgs, sn.hits
            sn.feed(msg.content, t_obs, t_wall_ms)
            _WS_SNIFF_STATS[f"msgs.{sn.host}"] += sn.msgs - m0
            _WS_SNIFF_STATS[f"hits.{sn.host}"] += sn.hits - h0
            if sn.dead:
                STORE.note_frame_diag(f"wsSniffDead.{sn.dead}")
                _WS_SNIFF_STATS[f"dead.{sn.dead}"] += 1
        except Exception:
            pass

    def websocket_end(self, flow):
        # v10.2：连接关闭即清 solana 订阅映射（flow.metadata 随 flow 生命周期，
        # 显式清理防止长驻连接表残留；订阅映射永不在连接间复用）。
        try:
            flow.metadata.pop(_SOL_SUBS_KEY, None)
            flow.metadata.pop(_HELIUS_SUBS_KEY, None)
            flow.metadata.pop(_AXIOM_HELIUS_SUBS_KEY, None)
        except Exception:
            pass

    def _handle_ws_message(self, flow, msg, t_obs):
        if not STORE.any_open():
            try:
                h0 = flow.request.pretty_host
                if h0 == "ws.relay.link" or h0.endswith(".ws.relay.link"):
                    STORE.note_relay_ws("noWindow", global_only=True)
            except Exception:
                pass
            return
        host = flow.request.pretty_host
        # v10：链域通道（www.okx.com/.ac /fullnode|/nodeone）——成功通知到达时刻（HK 钟）
        # 窄提取，与平台成功判定管线完全分离（不进 ws_entries/ws_buffer/成功资格门）。
        # v10.2：solana fullnode 双向——出站 signatureSubscribe 登记、入站响应绑定
        # subId→sig、通知帧经映射还原签名（真实帧不含签名）。
        if host in _OKX_CHAIN_WS_HOSTS:
            path = (flow.request.path or "").split("?")[0]
            m = _OKX_CHAIN_WS_PATH.match(path)
            if m:
                channel = m.group(1).lower()
                chain = {"sol": "solana"}.get(m.group(2).lower(), m.group(2).lower())
                if msg.from_client:
                    if channel == "fullnode" and chain == "solana":
                        _sol_fullnode_client_frame(flow, msg.content)
                else:
                    hit = (
                        _sol_fullnode_server_identity(flow, msg.content)
                        if channel == "fullnode" and chain == "solana"
                        else None
                    )
                    txv = hit[0] if hit else None
                    api = hit[1] if hit else None
                    if txv is None and not (channel == "fullnode" and chain == "solana"):
                        txv = _okx_chain_frame_identity(msg.content, channel, chain)
                        api = "eth_subscription" if txv else None
                    if txv:
                        STORE.note_channel_arrival(chain, txv, channel,
                            api or ("signatureNotification" if chain == "solana" else "eth_subscription"), t_obs)
            return
        if host == FOMO_PROVIDER_WS_HOST:
            self._handle_fomo_provider_ws(flow, msg, t_obs)
            return
        if host == HELIUS_ATLAS_WS_HOST:
            # v10.30：Helius transactionSubscribe(failed:false) → 映射通知 → OKX Solana 腿链域到达（HK 钟）。
            # 只用 host 分派；query（api-key）与帧体不读不存。
            if msg.from_client:
                key = _helius_client_frame(flow, msg.content)
                sig = None
            else:
                key, sig = _helius_server_frame(flow, msg.content)
            if key:
                STORE.note_frame_diag(key)
            if sig:
                STORE.note_channel_arrival("solana", sig, HELIUS_CHANNEL, "transactionNotification", t_obs,
                                           platform="okx")
            return
        if AXIOM_CLIENT_WS_HOST_RE.fullmatch(host or ""):
            # v10.33: Axiom user-tx room → platform success of the leg with that exact send signature.
            # Client frames and every other room are ignored (prefilter before decode); nothing is retained.
            if not msg.from_client:
                try:
                    is_text = bool(getattr(msg, "is_text", True))
                except Exception:
                    is_text = True
                keys, entries = _axiom_user_tx_frame(msg.content, is_text)
                for key in keys:
                    STORE.note_frame_diag(key)
                if entries:
                    payload = msg.content
                    frame_sha = hashlib.sha256(
                        payload if isinstance(payload, bytes) else str(payload).encode()
                    ).hexdigest()[:16]
                    # v10.35: each distinct signature of the frame is tried against the send legs on its own
                    # (exact signature match; all gates per entry); same frame time t_obs for every entry.
                    # v10.38: EVM entries (tuple keys) bind by exact (chainId, hash) on the order leg.
                    # v10.41: the EVM wallet goes only to a BSC sell's same-nonce replacement check (never stored).
                    for key, side, wallet in entries:
                        if isinstance(key, tuple):
                            STORE.observe_axiom_evm_user_tx(key, side, t_obs, frame_sha, host, wallet)
                        else:
                            STORE.observe_axiom_user_tx(key, side, t_obs, frame_sha, host)
            return
        if AXIOM_HELIUS_WS_HOST_RE.fullmatch(host or ""):
            # v10.33: Axiom page Helius signatureSubscribe → mapped signatureNotification (err null) →
            # Axiom leg chain-domain arrival (HK clock). Host dispatch only; query and frame bodies unread/unkept.
            if msg.from_client:
                key = _axiom_helius_client_frame(flow, msg.content)
                sig = None
            else:
                key, sig = _axiom_helius_server_frame(flow, msg.content)
            if key:
                STORE.note_frame_diag(key)
            if sig:
                STORE.note_channel_arrival("solana", sig, HELIUS_CHANNEL, "signatureNotification", t_obs,
                                           platform=AXIOM_PLATFORM)
            return
        rpc_ws_chain_id = _axiom_evm_rpc_host_chain(host)
        if rpc_ws_chain_id:
            if not msg.from_client:
                window = STORE.capture_window(t_obs)
                if window is not None:
                    self._handle_axiom_evm_rpc_ws(flow, window, rpc_ws_chain_id, msg, t_obs)
            return
        platform = _classify_ws(host)
        if not platform:
            return
        payload = msg.content
        tw_obs = _wall_iso()  # 与 t_obs 同刻的墙钟——缓冲单元保留源时间
        if msg.from_client:
            # FOMO：页面出站 subscribe 帧带 filters.id——把 ws 通道与 requestId 绑定
            # （出站页面数据，与请求/响应同为独立锚）
            if platform == "fomo":
                STORE.note_relay_ws("client")
                obj = _decode_ws(payload)
                if isinstance(obj, dict) and obj.get("type") == "subscribe":
                    STORE.note_relay_ws("subscribe")
                    fid = ((obj.get("filters") or {}).get("id")) or None
                    leg = STORE.bind_fomo_subscribe(fid) if fid else None
                    STORE.note_relay_ws("subscribeBound" if leg is not None else "subscribeUnbound", leg=leg)
                    if leg is not None:
                        # subscribe 也是锚源——建立后重审早到缓冲帧
                        self._drain_ws_buffer(leg.get("runId"), "fomo")
            return
        if platform == "fomo":
            try:
                self._note_relay_server_frame(payload)
            except Exception:
                pass
        # TG 帧探针（2026-10-03 LA 排查：bsc/sol tg 推送 0/5——帧到没到代理一锤
        # 定音）。计数恒开（/health diag 可查）；SPEEDEX_TG_DEBUG=1 时逐帧一行。
        if platform == "gmgn":
            info = _tg_frame_probe(payload)
            with STORE.lock:
                if info is None:
                    STORE.diag["tgProbeNonDict"] += 1
                else:
                    STORE.diag["tgProbeFrames"] += 1
                    STORE.diag[f"tgProbeChan.{info['channel'] or '(none)'}"] += 1
                    if info["dataShape"] != "list":
                        STORE.diag["tgProbeDataNotList"] += 1
                    if not info["idKeys"]:
                        STORE.diag["tgProbeNoIds"] += 1
                for rid0 in STORE._open_run_ids_locked(time.monotonic())[:1]:
                    STORE.run_diag[rid0]["tgProbeNonDict" if info is None else "tgProbeFrames"] += 1
            if _TG_DEBUG and info is not None:
                print(
                    f"TG-FRAME ch={info['channel']} shape={info['dataShape']} n={info['n']} "
                    f"ids={sorted(info['idKeys'])} st={sorted(info['st'])} si={sorted(info['si'])} chains={sorted(info['chains'])}"
                )
            # v10.32: wallet_trade_data t=="hash" success → GMGN leg chain-domain arrival (t_obs = hook entry).
            # Arrival record only; the frame still goes through the unit pipeline below (no success there).
            try:
                for chain_h, tx_h in _gmgn_trade_hash_entries(payload):
                    STORE.note_frame_diag("gmgnTradeHashEntries")
                    n_new = STORE.note_channel_arrival(chain_h, tx_h, GMGN_TRADE_HASH_CHANNEL,
                                                       "wallet_trade_data", t_obs, platform="gmgn")
                    for _ in range(n_new):
                        STORE.note_frame_diag("gmgnTradeHashArrivals")
            except Exception:
                pass
        # WS 帧可先见 hash（OKX sol / Binance PENDING / GMGN hash-ack）——先解析再判成功。
        # 逐单元处理——okx/gmgn 一帧多 entry 逐 entry 独立（身份/状态/
        # 链只取同一 entry；目标在第二 entry 也照常关联），其余平台整帧一单元。
        try:
            units = self._ws_units(platform, payload)
        except Exception:
            units = None
        # ws_ids 返回 None = 整帧拒收（binance 同 entry 多 hash 字段归一
        # 不一致——帧自相矛盾，ids/成功一概不认）
        if units is None:
            with STORE.lock:
                STORE.diag["wsFrameRejected"] += 1
                for rid in STORE._open_run_ids_locked(time.monotonic())[:1]:
                    STORE.run_diag[rid]["wsFrameRejected"] += 1
            return
        for unit in units:
            try:
                self._adopt_ws_unit(
                    platform,
                    host,
                    payload,
                    unit["ids"],
                    unit.get("success"),
                    t_obs,
                    tw_obs,
                    side=unit.get("side"),
                )
            except Exception:
                pass

    @staticmethod
    def _handle_fomo_provider_ws(flow, msg, t_obs):
        """v10.28 FOMO provider WS (exact host). Client signatureSubscribe → reqId→sig mapping (the
        OKX fullnode helper) + bind to the execution leg with that derived signature; server frames →
        subscribe-response mapping / mapped signatureNotification → success or failure at frame arrival."""
        payload = msg.content
        if msg.from_client:
            STORE.note_frame_diag("fomoProviderWsClient")
            _sol_fullnode_client_frame(flow, payload)
            obj = _decode_ws(payload)
            if isinstance(obj, dict) and obj.get("method") == "signatureSubscribe":
                params = obj.get("params")
                sig = params[0] if isinstance(params, list) and params else None
                STORE.note_frame_diag("fomoProviderSubscribe")
                if isinstance(sig, str) and _SOL_SIG_RE.fullmatch(sig):
                    STORE.bind_fomo_provider_subscribe(sig, t_obs)
                else:
                    STORE.note_frame_diag("fomoProviderSubscribeInvalid")
            return
        STORE.note_frame_diag("fomoProviderWsServer")
        kind, sig = _fomo_provider_server_frame(flow, payload)
        if kind == "unmapped":
            STORE.note_frame_diag("fomoProviderNotifyUnmapped")
            return
        if kind not in ("success", "failed"):
            return
        STORE.note_frame_diag("fomoProviderNotify")
        frame_sha = hashlib.sha256(
            payload if isinstance(payload, bytes) else str(payload).encode()
        ).hexdigest()[:16]
        leg = STORE.observe_fomo_provider_signature(sig, kind, t_obs, frame_sha)
        if leg is not None:
            # Exact signature + Solana chain proof → the existing Solana receipt/slot observation.
            h = STORE.claim_receipt_poll(leg)
            if h:
                threading.Thread(
                    target=_poll_receipt,
                    args=(leg.get("runId"), leg, leg.get("chain"), h, _jsonrpc),
                    daemon=True,
                ).start()

    @staticmethod
    def _note_relay_server_frame(payload):
        """v10.23: classify one inbound Relay frame for relayWsFrames (labels/counts only)."""
        STORE.note_relay_ws("total")
        obj = _decode_ws(payload)
        if not isinstance(obj, dict):
            STORE.note_relay_ws("decodeFail")
            return
        event = obj.get("event") if isinstance(obj.get("event"), str) else obj.get("type")
        STORE.note_relay_ws("byEvent", event if isinstance(event, str) else "(none)")
        if obj.get("event") == "request.status.updated":
            STORE.note_relay_ws("statusUpdated")
            d = obj.get("data") if isinstance(obj.get("data"), dict) else {}
            status = d.get("status")
            STORE.note_relay_ws("byStatus", status.lower() if isinstance(status, str) else "(none)")
        if not any(_fomo_ws_ids(payload).get(k) is not None for k in _IDENTITY_KEYS):
            STORE.note_relay_ws("noIdentity")

    def _ws_units(self, platform, payload):
        """入站帧 → 处理单元列表 [{ids, success, side}…]。规则带
        ws_entries（okx/gmgn）时逐 entry 产出（success = 同 entry 状态判定，side = 同 entry 方向）；
        否则整帧一单元（success=None——采纳时再以 ws_success(payload, 锚视图) 判定）。
        无身份键（orderId/clientOrderId/txHash）的单元不路由（行情
        噪声静默跳过）。返回 None = 整帧拒收（ws_ids 的归一不一致语义）。"""
        rule = RULES[platform]
        entries_fn = rule.get("ws_entries")
        if entries_fn:
            units = []
            for e in entries_fn(payload) or []:
                ids = e.get("ids") or {}
                if any(ids.get(k) is not None for k in _IDENTITY_KEYS):
                    units.append({"ids": ids, "success": bool(e.get("success")), "side": e.get("side")})
            return units
        ids = rule.get("ws_ids", lambda p: {})(payload)
        if ids is None:
            return None
        if not any(ids.get(k) is not None for k in _IDENTITY_KEYS):
            return []
        return [{"ids": ids, "success": None}]

    def _adopt_ws_unit(
        self,
        platform,
        host,
        payload,
        ids,
        success_flag,
        t_obs,
        tw_obs,
        allow_buffer=True,
        rebuffered=False,
        side=None,
    ):
        """单单元（整帧或单 entry）路由+采纳。零命中且本开窗该平台
        还有无锚腿（响应未到、锚待定）→ 缓冲（保留单调源时间/窗口 epoch/方向），
        锚建立后由 _drain_ws_buffer 重审——与实时帧同一管线同一门（新鲜度/锚正向/
        冲突/跨腿去重全保留）；关窗（freeze 弃缓冲）、重放（首写冻结 +
        id_claimed）、冲突（路由层终态）均不采纳。
        按锚身份路由到目标腿——候选为所有开窗腿（不只平台
        最新腿）；dup 腿命中归到 formal 腿；冲突/否决 → 不归属并由路由层计 diag。"""
        leg, route = STORE.route_ws_frame(platform, ids, defer_nomatch=allow_buffer)
        relay = platform == "fomo"  # v10.23 relayWsFrames（只计数）
        if not leg:
            if route == "no-leg-match" and allow_buffer:
                if not STORE.buffer_ws_unit(
                    platform,
                    host,
                    payload,
                    ids,
                    success_flag,
                    t_obs,
                    tw_obs,
                    count_diag=not rebuffered,
                    side=side,
                ):
                    STORE.note_frame_diag(
                        "wsFrameNoLegMatch"
                    )  # 无锚待定腿/超预算——零命中即终态
                    if relay:
                        STORE.note_relay_ws("noLegMatch")
                elif relay and not rebuffered:
                    STORE.note_relay_ws("buffered")
            elif relay:
                STORE.note_relay_ws("noLegMatch" if route == "no-leg-match" else "routeRejected")
            return
        t_order = leg.get("tOrderOutMs")
        if (
            isinstance(t_order, (int, float))
            and isinstance(t_obs, (int, float))
            and t_obs < t_order
        ):
            # 新鲜性门：信号源时间先于该腿的下单请求 = 不可能是本单的
            # 回应（陈旧/重放疑似——缓冲帧尤其要防「先到帧撞上后建腿的未来锚」）。
            # 不采纳；与零命中同路回缓冲/计数（该腿永不可能成为本帧的合法目标）。
            if relay and not rebuffered:
                STORE.note_relay_ws("staleBeforeOrder", leg=leg)
            if allow_buffer:
                if not STORE.buffer_ws_unit(
                    platform,
                    host,
                    payload,
                    ids,
                    success_flag,
                    t_obs,
                    tw_obs,
                    count_diag=not rebuffered,
                    side=side,
                ):
                    STORE.note_frame_diag("wsFrameNoLegMatch")
            return
        try:
            # 整帧重放甄别（如 padre 的跨批 FILLED 重放）——陈旧帧 ids/成功一概不认
            fresh_fn = RULES[platform].get("ws_frame_fresh")
            if relay:
                STORE.note_relay_ws("routed", leg=leg)
            if fresh_fn and not fresh_fn(payload, leg, ids):
                if relay:
                    STORE.note_relay_ws("successGateFail", _fomo_relay_gate(payload, leg) or "unknown", leg=leg)
                return
            # 强关联门：陈旧/跨批重放帧不得把别轮的 hash 挂到本轮腿，
            # 也不得触发对不存在 tx 的 receipt 轮询假成功：
            # ①帧自带 orderId/clientOrderId/txHash 与腿已知值冲突 → 整帧弃用；
            # ②成功判定与 txHash 采纳只认「请求/响应独立锚」的正向匹配——帧自带 id
            #   先写入腿再自证关联不算数（padre 另有 ws_frame_fresh 前置门：同 DONE
            #   节点合法 hash 与锚正向匹配 + 同节点新鲜源时间，不过则整帧弃用）；
            # ③同 run 内已被其他腿占用的 id/hash 不再挂载（跨腿去重；chain 是属性
            #   不是身份，不参与去重）。
            conflict = any(
                leg.get(k)
                and ids.get(k)
                and _ident_norm(k, ids[k]) != _ident_norm(k, leg[k])
                for k in _IDENTITY_KEYS
            )
            if conflict:
                with STORE.lock:
                    STORE.diag["wsFrameLegConflict"] += 1
                    if leg.get("runId"):
                        STORE.run_diag[leg["runId"]]["wsFrameLegConflict"] += 1
                return
            anchor = leg.get("_anchor") or {}
            # 正向匹配 = 独立锚任一身份键相等（含响应 hash 锚——OKX/GMGN 成功
            # 本就接受 txHash 相等；路由到此的腿已由 route_ws_frame 保证正向命中）
            positive = any(
                anchor.get(k)
                and ids.get(k)
                and _ident_norm(k, ids[k]) == _ident_norm(k, anchor[k])
                for k in _IDENTITY_KEYS
            )
            rid_leg = leg.get("runId")
            kv = {}
            for k, v in ids.items():
                if (
                    k not in ("txHash", "orderId", "clientOrderId", "chain")
                    or v is None
                ):
                    continue
                if k == "txHash" and not positive:
                    continue
                if (
                    k in ("txHash", "orderId", "clientOrderId")
                    and rid_leg
                    and STORE.id_claimed(rid_leg, k, v, except_leg=leg)
                ):
                    continue
                kv[k] = v
            if kv:
                STORE.update_leg(leg, kv)
            # HTTP/WS 入口共用闩锁——每腿至多一个 poller，轮询腿锁定 hash
            h = STORE.claim_receipt_poll(leg)
            if h:
                threading.Thread(
                    target=_poll_receipt,
                    args=(leg.get("runId"), leg, leg.get("chain"), h, _jsonrpc),
                    daemon=True,
                ).start()
        except Exception:
            pass
        with STORE.lock:
            # First adopted success stays frozen, except v10.26: a `fomo-status-http` adoption
            # yields to this Relay WS success when it carries the leg's own fill hash.
            if leg.get("windowClosed") or (
                leg.get("tSuccessPushMs") is not None
                and not _fomo_status_success_replaceable(platform, leg, ids)
            ):
                return
        try:
            # 逐 entry 平台（ws_entries）的成功 = 同 entry 状态（路由已保证锚
            # 正向）；整帧平台沿用 ws_success(payload, 锚视图) 判定
            ok = (
                success_flag
                if success_flag is not None
                else RULES[platform]["ws_success"](payload, _AnchorView(leg))
            )
        except Exception:
            ok = False
        if not ok:
            return
        with STORE.lock:
            replaces_status = leg.get("tSuccessPushMs") is not None
            if (
                (replaces_status and not _fomo_status_success_replaceable(platform, leg, ids))
                or leg.get("windowClosed")
                or leg.get("_anchorVeto")
            ):
                # 被否决腿不写成功（route_ws_frame 已排除——此为纵深守卫）
                return
            if replaces_status:
                # v10.26: the status poll stays counted (fomoStatusAdopted); the replacement is
                # visible in the same per-leg/run counter map.
                STORE._fomo_status_diag_locked(leg.get("runId"), "fomoStatusReplacedByWs", leg)
            leg["tSuccessPushMs"] = t_obs
            leg["wsSha"] = hashlib.sha256(
                payload if isinstance(payload, bytes) else str(payload).encode()
            ).hexdigest()[:16]
            # Bounded, replayable success witness. Never retain the business frame.
            obj = _decode_ws(payload)
            tx = _transaction_id_value(ids.get("txHash"))
            digest = hashlib.sha256((tx.lower() if tx and tx.startswith("0x") else tx or "").encode()).hexdigest()
            channel = ((obj.get("arg") or {}).get("channel") if platform == "okx" else obj.get("channel")) if isinstance(obj, dict) else None
            if platform in ("okx", "gmgn") and tx:
                leg["successEvidence"] = {
                    "version": 1, "platform": platform, "channel": channel,
                    "status": "1" if platform == "okx" else "successful",
                    "txHash": tx, "txDigest": "-".join(digest[i:i+16] for i in range(0, 64, 16)),
                    "observedAtMs": t_obs, "frameSha": leg["wsSha"],
                    # v10.29: same-entry order side (GMGN si); OKX dexData has no side field → null.
                    "side": side if side in ("buy", "sell") else None,
                }
            elif platform == "fomo" and tx:
                leg["successEvidence"] = {
                    "version": 1, "platform": "fomo", "channel": "request.status.updated",
                    "status": "success", "txHash": tx,
                    "txDigest": "-".join(digest[i:i+16] for i in range(0, 64, 16)),
                    "observedAtMs": t_obs, "frameSha": leg["wsSha"],
                }
            # 记录成功帧正向命中的锚键（evidence.successAnchorKeys——关联依据可审计）
            anchor_now = leg.get("_anchor") or {}
            leg["successAnchorKeys"] = [
                k
                for k in _IDENTITY_KEYS
                if anchor_now.get(k) is not None
                and ids.get(k) is not None
                and _ident_norm(k, ids[k]) == _ident_norm(k, anchor_now[k])
            ]
            if leg.get("successEvidence"):
                leg["successEvidence"]["matchedKeys"] = list(leg["successAnchorKeys"])
            # FOMO execution transport created an order with unknown destination chain.
            # A fully gated RH Relay success proves that chain; bind its pending slot now.
            if (
                platform == "fomo"
                and leg.get("orderRequestSource") == "fomo-solana-execution"
                and leg.get("pendingBind")
                and leg.get("chain") == "robinhood"
            ):
                leg["pendingBind"] = False
                STORE._promote_leg_locked(leg)
            # preview/sign（padre sign_raw_payload，同 DONE 节点合法 hash+独立锚正向匹配）腿
            # 被成功帧正向匹配 = 执行证据——原子晋升 order 并补授权槽绑定；
            # FOMO /swaps/v3 preview 永不进入此晋升路径
            if leg.get("anchorRole") in ("preview", "sign"):
                STORE._promote_leg_locked(leg)
        if platform == "fomo":
            STORE.note_relay_ws("successAdopted", leg=leg)
        # 事件记进腿自己的 run（不 open_run_ids()[0] 取最旧窗）
        STORE.add_event(
            leg["runId"],
            {
                "t": t_obs,
                "tw": tw_obs,
                "kind": "ws_success",
                "platform": platform,
                "host": host,
                "sha": leg["wsSha"],
            },
        )

    def _drain_ws_buffer(self, rid, platform):
        """响应/subscribe 建立锚后，重审本 run 该平台的早到缓冲
        单元——与实时帧同一管线（freshness/anchor/conflict/dedup 全过），成功时刻
        用缓冲时的单调源时间；仍零命中且锚待定的回缓冲等下一锚源，关窗即弃
        （freeze 按零命中计数）。每单元最多每锚源事件重审一次（单批取出——
        回缓冲的单元不在本轮重复取）。"""
        if not rid:
            return
        for ent in STORE.take_ws_buffer(rid, platform):
            try:
                self._adopt_ws_unit(
                    ent["platform"],
                    ent["host"],
                    ent["payload"],
                    ent["ids"],
                    ent.get("success"),
                    ent["t"],
                    ent["tw"],
                    rebuffered=True,
                    side=ent.get("side"),
                )
            except Exception:
                pass

    def done(self):
        """mitmproxy 热重载/退出生命周期——本实例的控制面随 done 关停
        （shutdown+join），不留旧控制线程占控制面端口（默认 8072）。"""
        with HEAD_CONTROL_LOCK:
            HEADS.close()
        _stop_ctrl_if_owner()


ADDON = SpeedexHkTiming()
addons = [ADDON]

# ── 控制面（loopback only）──


class _Ctrl(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        try:
            self.send_response(code)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            # 只吞「明确断连」（EPIPE/ECONNRESET——EU 侧经 SSH 隧道拉取时超时/断开，
            # 响应注定送达不到）：默认 socketserver handle_error 会把完整 traceback
            # 打进 journal（诊断最小化纪律——旧版 _send 的 BrokenPipeError traceback
            # 即此源）。其余异常照常传播（fail loud，不吞）。
            return

    def _body(self):
        try:
            n = int(self.headers.get("content-length") or 0)
            return json.loads(self.rfile.read(min(n, 65536)) or b"{}")
        except Exception:
            return {}

    def do_POST(self):
        if self.path == "/mark":
            b = self._body()
            rid = str(b.get("runId") or "").strip()
            if not rid:
                return self._send(400, {"error": "runId required"})
            # 可选 manifest（{"rounds": n} 或 {"legs": [{platform, chain, rounds}…]}）——
            # 授权轮次登记；无 manifest 行为同今（向后兼容）
            manifest = (
                b.get("manifest") if isinstance(b.get("manifest"), dict) else None
            )
            with HEAD_CONTROL_LOCK:
                STORE.mark_open(rid, str(b.get("note") or "")[:200], manifest)
                _start_heads(rid, manifest)
            _publish_known_runs()  # 跨实例注册表交接清单
            return self._send(200, {"ok": True, "runId": rid})
        if self.path == "/mark/close":
            b = self._body()
            rid = str(b.get("runId") or "").strip()
            with HEAD_CONTROL_LOCK:
                STORE.mark_close(rid)
                if HEADS.run_id == rid:
                    HEADS.close()
            _publish_known_runs()  # 同律
            return self._send(200, {"ok": True})
        if self.path == "/market-tap":
            b = self._body()
            if bool(b.get("enabled")):
                MARKET_TAP.reset(True)  # 开启即清零——窗口边界明确
            else:
                MARKET_TAP.set_enabled(False)  # 停止后数据仍可 GET
            return self._send(200, {"ok": True, "enabled": MARKET_TAP.enabled, "since": MARKET_TAP.since})
        self._send(404, {"error": "not found"})

    def do_GET(self):
        if self.path == "/health":
            reg = _ctrl_registry()
            with STORE.lock:
                n_marks = len(STORE.marks)
                n_legs = sum(len(v) for v in STORE.legs.values())
                diag = dict(STORE.diag)
            body = {
                "ok": True,
                "marks": n_marks,
                "legs": n_legs,
                "seenReq": SpeedexHkTiming.seen_req,
                "at": _wall_iso(),
                "diag": {
                    **_fold_relay_ws(diag, always=True, global_scope=True),
                    "headPoll": HEADS.diag_snapshot(),
                    "headWs": HEADS.ws_diag_snapshot(),
                },  # 关窗后拒绝的下单请求计数等诊断 + 链头轮询可观测（head-v4）
                # build manifest
                "addonVersion": ADDON_VERSION,
                "instanceId": INSTANCE_ID,
                "pythonVersion": platform.python_version(),
                "mitmproxyVersion": _mitmproxy_version(),
                # 采集/解密身份（实际生效 allow_hosts 预览 + 全量摘要 + 来源 + 控制面
                # 端口）——与 timeline 的 _collection_identity().captureIdentity 同源
                "captureIdentity": _capture_identity(),
                # v10.42 数据面 RTT 回声（EU 逐轮 R 探测；计数见 diag.rttPingServed）
                "rttPing": {"host": RTT_PING_HOST, "path": RTT_PING_PATH, "marker": RTT_PING_MARKER},
            }
            # 接管自旧实例且其已知 run 未交接——如实暴露丢弃事实
            tk = reg.get("takeover")
            if isinstance(tk, dict) and tk.get("droppedRuns"):
                body["takeover"] = {
                    "fromInstanceId": tk.get("fromInstanceId"),
                    "droppedRuns": len(tk["droppedRuns"]),
                    "runIds": list(tk["droppedRuns"])[:50],
                    "at": tk.get("at"),
                }
            # 热重载分裂如实报错——bind 失败 / 控制面非当前采集实例时不
            # 假装 200（旧控制面+新采集面 = mark 更新旧 Store、采集为零）
            if reg.get("bindError"):
                body["ok"] = False
                body["error"] = f"ctrl reload bind failed: {reg['bindError']}"
                return self._send(503, body)
            if (reg.get("instanceId") and reg["instanceId"] != INSTANCE_ID) or (
                reg.get("loadedInstanceId") and reg["loadedInstanceId"] != INSTANCE_ID
            ):
                body["ok"] = False
                body["error"] = "control/collection split: 热重载后旧控制面仍在服务"
                return self._send(503, body)
            return self._send(200, body)
        if self.path in ("/market-tap", "/market-tap?light=1"):
            # v10.7/v10.48：附进程 CPU / 节点 steal（区间均值）；light=1 不带 addrFirst 与 okxSendToProxy（O(1) 负载轮询）
            light = self.path.endswith("light=1")
            snap = MARKET_TAP.snapshot(include_summary=not light, include_addrs=not light)
            snap["sniff"] = dict(_WS_SNIFF_STATS)
            return self._send(200, {"ok": True, "marketTap": snap, "proc": PROC_SAMPLER.sample()})
        if self.path == "/egress":
            return self._send(200, {"ok": True, "egress": get_egress()})
        if self.path == "/latency":
            return self._send(200, {"ok": True, "latency": get_latency()})
        if self.path.startswith("/timeline/"):
            rest = self.path[len("/timeline/") :]
            rid, _, qs = rest.partition("?")
            rid = rid.strip("/")
            if not rid:
                return self._send(400, {"error": "runId required"})
            full = "full=1" in qs
            return self._send(200, STORE.timeline(rid, full=full))
        self._send(404, {"error": "not found"})


def _mitmproxy_version():
    try:
        return importlib.metadata.version("mitmproxy")
    except Exception:
        return None


# 跨模块实例共享的控制面注册表（进程内热重载时新旧模块都可见）——
# mitmproxy 重载 -s 脚本会新建模块对象，旧模块对象仍在；registry 挂 sys.modules
# 固定键下，接管/分裂检测都经它。
_CTRL_REG_KEY = "_speedex_hk_timing_ctrl_registry"


def _ctrl_registry():
    reg = sys.modules.get(_CTRL_REG_KEY)
    if reg is None:
        # knownRuns：当前服务实例已知的 runId 清单（/mark、/mark/close 时发布）；
        # takeover：本实例接管时捕获的「旧实例已知 run 丢弃」事实
        reg = {
            "server": None,
            "thread": None,
            "serving": False,
            "instanceId": None,
            "loadedInstanceId": None,
            "bindError": None,
            "knownRuns": None,
            "takeover": None,
        }
        sys.modules[_CTRL_REG_KEY] = reg
    return reg


def _publish_known_runs():
    """控制面事件时把本实例已知 runId 清单发布到跨实例注册表——热重载后新
    实例据此区分「旧实例曾存在但本地没有」的 run（timeline 标 droppedInReload）
    与「从未见过」的 run（空 timeline）。"""
    try:
        reg = _ctrl_registry()
        with STORE.lock:
            runs = sorted(STORE.marks.keys())
        reg["knownRuns"] = {
            "instanceId": INSTANCE_ID,
            "runs": runs[-GONE_IDS_MAX:],
            "at": _wall_iso(),
        }
    except Exception:
        pass


def _dropped_run_ids():
    """本实例接管时旧实例遗留的已知 runId 集合（本地 Store 无数据的 dropped）。"""
    reg = sys.modules.get(_CTRL_REG_KEY)
    tk = (reg or {}).get("takeover") if isinstance(reg, dict) else None
    if isinstance(tk, dict):
        return set(tk.get("droppedRuns") or [])
    return set()


def _stop_ctrl_if_owner():
    """关停本实例的控制面（done hook / 接管前置）。只动自己 bind 的 server。"""
    reg = _ctrl_registry()
    if reg.get("instanceId") != INSTANCE_ID:
        return False
    srv = reg.get("server")
    reg["server"] = None
    reg["instanceId"] = None
    if srv is not None and reg.get("serving"):
        reg["serving"] = False
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:
            pass
        th = reg.get("thread")
        if th:
            th.join(timeout=5)
    reg["thread"] = None
    return True


def _start_ctrl():
    # 热重载接管——mitmproxy 在 -s 脚本变更时进程内热重载，旧 ctrl 线程仍持
    # 控制面端口（默认 8072，SPEEDEX_HK_CTRL_PORT 可覆盖）；软绑定失败仅记录 =
    # 旧控制面+新采集面分裂（mark 更新旧 Store、采集为零但 health 200 的静默失能）。
    # 故：先停旧实例控制面（shutdown/join）再 bind；bind 失败记 registry，
    # /health 如实 503。
    reg = _ctrl_registry()
    reg["loadedInstanceId"] = INSTANCE_ID
    old = reg.get("server")
    if old is not None:
        # 接管事实留存——旧实例已知 run 对新实例 Store 而言全部丢失（Store
        # 不随重载交接）；timeline 对这些 runId 标 droppedInReload，/health 暴露计数
        prev = reg.get("knownRuns")
        if (
            isinstance(prev, dict)
            and prev.get("instanceId")
            and prev["instanceId"] != INSTANCE_ID
            and prev.get("runs")
        ):
            reg["takeover"] = {
                "fromInstanceId": prev["instanceId"],
                "droppedRuns": list(prev["runs"]),
                "at": _wall_iso(),
            }
        if reg.get("serving"):
            reg["serving"] = False
            try:
                old.shutdown()
                old.server_close()
            except Exception:
                pass
            th = reg.get("thread")
            if th:
                th.join(timeout=5)
        reg["server"] = None
        reg["thread"] = None
        reg["instanceId"] = None
    try:
        srv = ThreadingHTTPServer(("127.0.0.1", _ctrl_port()), _Ctrl)
    except OSError as e:
        reg["bindError"] = f"{type(e).__name__}: {e}"
        print(
            f"[speedex_hk_timing] ctrl bind :{_ctrl_port()} failed（/health 将如实报错）: {e}",
            file=sys.stderr,
        )
        return
    reg.update(server=srv, instanceId=INSTANCE_ID, bindError=None, serving=True)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    reg["thread"] = th
    th.start()


_start_ctrl()
