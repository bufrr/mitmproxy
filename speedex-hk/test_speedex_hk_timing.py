"""speedex_hk_timing addon 离线单测——无需 mitmproxy/网络（flow 用合成桩，
_jsonrpc 轮询打桩）。帧形状全部来自仓库夹具/文档（tests/classify-ws.test.mjs、
fomo-runner.test.mjs、binance-ws.test.mjs、runner-core.mjs 引用的生产样本）。
运行：python3 deploy/hk-proxy/test_speedex_hk_timing.py（或 verify 的 node 包装）。"""

# Socket-boundary fixture: never bind or contact host production/tunnel ports.
# Keep requested port semantics (8072/18072) for resolver/rebind assertions,
# while each real test HTTP server binds an OS-assigned port. Reloaded addon
# modules see the same fixture; all servers are owned by this test process.
import atexit
import datetime
import hashlib
import http.server
import json
import zlib
import os
import re
import sys
import time
import threading
import types
import unittest
import urllib.parse
import urllib.request
from pathlib import Path
from unittest.mock import patch

_REAL_HTTP_SERVER = http.server.ThreadingHTTPServer
_TEST_SERVERS = {}
_ALL_TEST_SERVERS = []


class IsolatedHTTPServer(_REAL_HTTP_SERVER):
    def __init__(self, address, handler, *args, **kwargs):
        host, requested_port = address
        if host != "127.0.0.1":
            raise AssertionError("test control server must remain loopback")
        super().__init__((host, 0), handler, *args, **kwargs)
        _TEST_SERVERS[requested_port] = self
        _ALL_TEST_SERVERS.append(self)


def _close_test_servers():
    for server in _ALL_TEST_SERVERS:
        server.server_close()
    http.server.ThreadingHTTPServer = _REAL_HTTP_SERVER


http.server.ThreadingHTTPServer = IsolatedHTTPServer
atexit.register(_close_test_servers)

sys.path.insert(0, str(Path(__file__).parent))
import speedex_hk_timing as A  # noqa: E402

# Control-plane tests never start live head transports. Collector is exercised below.
A._start_heads = lambda *_: None


class FakeWSMsg:
    def __init__(self, content, from_client=False):
        self.content = content
        self.from_client = from_client


class FakeHeaders:
    """Case-insensitive test headers; values stay inside the synthetic flow."""
    def __init__(self, values=None):
        self._values = {str(k).lower(): v for k, v in (values or {}).items()}

    def __delitem__(self, key):
        del self._values[str(key).lower()]

    def __contains__(self, key):
        return str(key).lower() in self._values

    def get(self, key, default=None):
        return self._values.get(str(key).lower(), default)


class FakeReq:
    def __init__(self, host, path, method="POST", body="", headers=None):
        self.pretty_host = host
        self.path = path
        self.method = method
        self._body = body
        self.headers = FakeHeaders(headers)

    def get_text(self):
        return self._body


class FakeResp:
    def __init__(self, body="", status_code=200):
        self._body = body
        self.status_code = status_code

    def get_text(self):
        return self._body


class FakeFlow:
    def __init__(self, host, path, method="POST", req_body="", resp_body="", headers=None, status_code=200):
        self.request = FakeReq(host, path, method, req_body, headers)
        self.response = FakeResp(resp_body, status_code)
        self.metadata = {}
        self.id = "flow-" + str(abs(hash((host, path, time.monotonic_ns()))) % 10**8)
        self.websocket = None


def ws_frame(host, payload, from_client=False):
    f = FakeFlow(host, "/ws")
    f.websocket = types.SimpleNamespace(messages=[FakeWSMsg(payload, from_client)])
    return f


def fresh():
    A.STORE = A.Store()
    return A.STORE


FOMO_TEST_UUID = "00000000-0000-4000-8000-000000000001"
FOMO_TEST_MINT = "FxMint" + "6" * 38
FOMO_TEST_SIG = "5" * 88


def fomo_preview(relay=None, source=None, respond=True, mobula_dest=4663):
    """Current /swaps/v3 response variants; all transaction/intent values are synthetic."""
    if relay is not None:
        source = "relay"
    source = source or ("relay" if relay else "solana")
    ro = {"source": source, "originChainType": "SOLANA", "tradeInfo": {"provider": "SYNTHETIC"}}
    if source == "relay":
        ro["v2Swap"] = {
            "relaySwapId": relay,
            "destinationChainId": 4663,
            "relayTransaction": {"type": "SOLANA", "tx": "c3ludGhldGljLXR4"},
        }
    elif source == "mobula":
        ro["mobulaSwap"] = {
            "intentId": "synthetic-intent-not-a-relay-id",
            "originNetworkId": 1399811149,
            "destinationNetworkId": mobula_dest,
            "deposit": {"type": "SOLANA", "tx": "c3ludGhldGljLXR4"},
        }
    else:
        ro["v1Swap"] = {
            "swapTransaction": "c3ludGhldGljLXR4",
            "feePayerSignature": "c3ludGhldGljLXNpZw",
            "feePayerAddress": "FxFee" + "4" * 38,
        }
    f = FakeFlow(
        "prod-api.fomo.family",
        "/swaps/v3",
        "POST",
        resp_body=json.dumps({"success": True, "statusCode": 200, "responseObject": ro}),
    )
    A.addons[0].request(f)
    if respond:
        A.addons[0].response(f)
    return f


FOMO_TEST_PRIVY_WALLET = "synthetic-privy-wallet-id-0001"


def fomo_sign(wallet=FOMO_TEST_PRIVY_WALLET, body="synthetic-share-body-not-retained", headers=None):
    """Current in-page Privy signing start; id segment/body/header values are synthetic."""
    f = FakeFlow("privy.fomo.family", f"/api/v1/embedded_wallets/{wallet}/share", "POST",
                 req_body=body, resp_body="{}", headers=headers)
    A.addons[0].request(f)
    return f


def fomo_execution(host="mainnet.hudson.jito.wtf", path="/api/v1/sendTransactionWeb", body="{}", response=True):
    f = FakeFlow(host, path, "POST", req_body=body, resp_body="{}")
    A.addons[0].request(f)
    if response:
        A.addons[0].response(f)
    return f


def fomo_subscribe(rid):
    A.addons[0].websocket_message(
        ws_frame(
            "ws.relay.link",
            json.dumps({"type": "subscribe", "event": "request.status.updated", "filters": {"id": rid}}),
            from_client=True,
        )
    )


def fomo_status(rid, status="success", txh=None, published_at=None, destination=4663):
    data = {"status": status, "requestId": rid, "destinationChainId": destination}
    if txh:
        data["txHashes"] = [txh]
    payload = {
        "event": "request.status.updated",
        "data": data,
        "publishedAt": int(time.time() * 1000) if published_at is None else published_at,
    }
    A.addons[0].websocket_message(ws_frame("ws.relay.link", json.dumps(payload)))


def fomo_swaps(rows, token=FOMO_TEST_MINT, user=FOMO_TEST_UUID, headers=None, status_code=200, raw_body=None):
    body = json.dumps({"success": True, "statusCode": 200, "responseObject": {"swaps": rows}}) if raw_body is None else raw_body
    query = f"?tokenAddress={token}" if token is not None else ""
    f = FakeFlow(
        "prod-api.fomo.family",
        f"/v2/users/{user}/swaps{query}",
        "GET",
        resp_body=body,
        headers=headers,
        status_code=status_code,
    )
    A.addons[0].request(f)
    A.addons[0].response(f)
    return f


def fomo_swap_row(over=None):
    row = {
        "id": "new-swap-0000-0000-0000-000000000002",
        "signature": FOMO_TEST_SIG,
        "outTokenAddress": FOMO_TEST_MINT,
        "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "inNetworkId": 1399811149,
        "outNetworkId": 1399811149,
        "provider": "SYNTHETIC",
    }
    row.update(over or {})
    return row


# r8（PX-01）：Turnkey `POST /public/v1/submit/sign_raw_payload` 的**真实响应形状**——
# ActivityResponse 信封（docs.turnkey.com api-reference sign-raw-payload；全部值合成）：
# activity.id 是签名活动 UUID（不是订单号）、intent.payload 是签名摘要（不是 tx hash）、
# result.signRawPayloadResult 只有 r/s/v 签名分量——**没有任何订单/交易身份键**。
TURNKEY_ACTIVITY_ID = "3f1c9e2a-7b4d-4c0e-9a11-0000000000d1"


def turnkey_sign_response(now_ms=None):
    now_ms = now_ms or int(time.time() * 1000)
    return json.dumps(
        {
            "activity": {
                "id": TURNKEY_ACTIVITY_ID,
                "organizationId": "9b2d7c1e-1111-4222-8333-0000000000d2",
                "status": "ACTIVITY_STATUS_COMPLETED",
                "type": "ACTIVITY_TYPE_SIGN_RAW_PAYLOAD_V2",
                "timestampMs": str(now_ms),
                "intent": {
                    "signRawPayloadIntentV2": {
                        "signWith": "0x" + "ab" * 20,
                        "payload": "d1" * 32,  # 签名摘要（64 hex），不是交易 hash
                        "encoding": "PAYLOAD_ENCODING_HEXADECIMAL",
                        "hashFunction": "HASH_FUNCTION_NO_OP",
                    }
                },
                "result": {
                    "signRawPayloadResult": {"r": "1a" * 32, "s": "2b" * 32, "v": "01"}
                },
                "votes": [],
                "fingerprint": "sha256:" + "00" * 8,
                "canApprove": False,
                "canReject": False,
                "createdAt": {"seconds": str(now_ms // 1000), "nanos": "0"},
                "updatedAt": {"seconds": str(now_ms // 1000), "nanos": "0"},
            }
        }
    )


def padre_sign_leg(run, anchor_hash=None, req_body="{}", manifest=None):
    """Turnkey sign 请求 + **真实形状**响应建 sign 腿（生产路径：响应不提供任何锚）。
    anchor_hash 非空时**直接注入**独立锚（A.STORE.update_anchor）——模拟未来 Padre 自有
    下单通道（client→_multiplex 请求帧）提供的锚源，生产今日**不存在**；只为保住
    DONE/新鲜度/同节点/锚门（k2x54 重放等事故边界）的覆盖，不代表 Padre 今日可观测。"""
    if manifest is not None:
        A.STORE.mark_open(run, manifest=manifest)
    else:
        A.STORE.mark_open(run)
    f = FakeFlow(
        "api.turnkey.com",
        "/public/v1/submit/sign_raw_payload",
        "POST",
        req_body,
        resp_body=turnkey_sign_response(),
    )
    A.addons[0].request(f)
    A.addons[0].response(f)
    leg = A.STORE.legs[run][-1]
    if anchor_hash:
        A.STORE.update_anchor(leg, {"txHash": anchor_hash})
    return leg


class TestHkTiming(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_mark_shape(self):
        A.STORE.mark_open("r1", "t")
        self.assertTrue(A.STORE.any_open())
        A.STORE.mark_close("r1")
        self.assertFalse(A.STORE.any_open())

    def test_okx_full_leg(self):
        """OKX：broadcast 响应结构化抽 hash/orderId（键白名单，r8）；dex-swap-order-info status "1" 成功帧。"""
        A.STORE.mark_open("run-okx")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": "0x" + "ab" * 32,
        }
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
                resp_body=json.dumps(
                    {
                        "code": "0",
                        "data": {
                            "transactionHash": "0x" + "ab" * 32,
                            "orderId": "ord1",
                        },
                    }
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            time.sleep(0.05)
            # 创建帧不算成功
            A.addons[0].websocket_message(
                ws_frame(
                    "wsdexpri.okx.com",
                    json.dumps(
                        {
                            "arg": {"channel": "dex-swap-order-info"},
                            "data": {"dexData": {"status": "0", "orderId": "ord1"}},
                        }
                    ),
                )
            )
            self.assertIsNone(A.STORE.timeline("run-okx")["legs"][0]["hkL1aMs"])
            # 成功帧
            A.addons[0].websocket_message(
                ws_frame(
                    "wsdexpri.okx.com",
                    json.dumps(
                        {
                            "arg": {"channel": "dex-swap-order-info"},
                            "data": {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "ord1",
                                    "transactionHash": "0x" + "ab" * 32,
                                }
                            },
                        }
                    ),
                )
            )
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        leg = A.STORE.timeline("run-okx")["legs"][0]
        self.assertEqual(leg["chain"], "bsc")
        self.assertIsNotNone(leg["hkL1aMs"])
        self.assertIsNotNone(leg["hkL3Ms"])
        self.assertEqual(leg["txHash"], "0xabababab…ababab")
        self.assertIsNone(leg["incomplete"])
        # R24：receipt 证据存块身份
        rc = leg["evidence"]["receipt"]
        self.assertEqual(rc["blockHash"], "0x" + "99" * 32)
        self.assertEqual(rc["blockNumber"], "0x1")

    def test_gmgn_processed_order_info(self):
        """GMGN：swap_batch_order 下单；tg_processed_order_info st=successful si=buy。"""
        A.STORE.mark_open("run-g")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "value": [
                {"confirmationStatus": "confirmed", "err": None, "slot": 287654321}
            ]
        }
        sig = "5" * 88
        try:
            f = FakeFlow(
                "gmgn.ai",
                "/tapi/v1/swap_batch_order",
                "POST",
                resp_body=json.dumps({"data": {"hash": sig, "orderId": "g1"}}),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            A.addons[0].websocket_message(
                ws_frame(
                    "ws.gmgn.ai",
                    json.dumps(
                        {
                            "channel": "tg_processed_order_info",
                            "data": [
                                {
                                    "h": sig,
                                    "oi": "g1",
                                    "st": "successful",
                                    "si": "buy",
                                    "ch": "sol",
                                }
                            ],
                        }
                    ),
                )
            )
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        leg = A.STORE.timeline("run-g")["legs"][0]
        self.assertIsNotNone(leg["hkL1aMs"])
        self.assertIsNotNone(leg["hkL3Ms"], "base58 sig → solana 轮询")
        self.assertEqual(
            leg["evidence"]["receipt"]["slot"], 287654321, "R24：Sol receipt 存 slot"
        )
        self.assertEqual(leg["evidence"]["success"]["side"], "buy")
        # v10.29：卖单出推送（新开窗口前先关旧窗口——单批纪律与生产一致）
        A.STORE.mark_close("run-g")
        A.STORE.mark_open("run-g2")
        f = FakeFlow(
            "gmgn.ai",
            "/tapi/v1/swap_batch_order",
            "POST",
            resp_body=json.dumps({"data": {"hash": sig, "orderId": "g2"}}),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        A.addons[0].websocket_message(
            ws_frame(
                "ws.gmgn.ai",
                json.dumps(
                    {
                        "channel": "tg_processed_order_info",
                        "data": [
                            {"h": sig, "oi": "g2", "st": "successful", "si": "sell"}
                        ],
                    }
                ),
            )
        )
        sell = A.STORE.timeline("run-g2")["legs"][0]
        self.assertIsNotNone(sell["hkL1aMs"])
        self.assertEqual(sell["evidence"]["success"]["side"], "sell")
        # 其它 si（非 buy/sell）不算成功
        A.STORE.mark_close("run-g2")
        A.STORE.mark_open("run-g3")
        f = FakeFlow(
            "gmgn.ai",
            "/tapi/v1/swap_batch_order",
            "POST",
            resp_body=json.dumps({"data": {"hash": sig, "orderId": "g3"}}),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        A.addons[0].websocket_message(
            ws_frame(
                "ws.gmgn.ai",
                json.dumps(
                    {
                        "channel": "tg_processed_order_info",
                        "data": [
                            {"h": sig, "oi": "g3", "st": "successful", "si": "transfer"}
                        ],
                    }
                ),
            )
        )
        self.assertIsNone(A.STORE.timeline("run-g3")["legs"][0]["hkL1aMs"])

    def test_padre_msgpack_done(self):
        """PX-01（r8，案例 D）：Padre 出站锚只有 Turnkey sign_raw_payload——其**真实**响应
        是 ActivityResponse（activity.id 签名活动 UUID / intent.payload 签名摘要 /
        result.signRawPayloadResult r,s,v），**没有任何订单/交易身份键** → 腿无独立锚 →
        任何 DONE 帧（无 orderId / 回显活动 UUID 作 orderId / 他单 orderId）都不得正向
        匹配：不产 L1a′、不挂 hash、不起 receipt 轮询；关窗后 sign 腿如实
        no-execution-proof，授权槽占位 no-order-observed，counts attempted=observed=0。
        旧夹具 `{"transactionHash": …}` 是捏造的 Turnkey 响应（真实响应无此键），旧正则
        曾把 activity.id 写成 orderId（evidence.anchor.legacyRegexDiverged 如实为 true）。
        DONE 门本身的正向覆盖见 test_padre_stale_replay_rejected（注入锚）。"""
        import msgpack

        polled = []
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: polled.append(a)
        try:
            leg_int = padre_sign_leg(
                "run-p",
                manifest={
                    "version": 1,
                    "runId": "run-p",
                    "rounds": 1,
                    "legs": [{"platform": "padre", "chain": "bsc", "rounds": 1}],
                },
            )
            self.assertEqual(
                leg_int["_anchor"],
                {},
                "真实 Turnkey 响应不得建立任何锚（activity.id 不是订单号）",
            )
            h = "0x" + "dd" * 32
            now_ms = int(time.time() * 1000)
            for node in (
                {"txnStatus": "DONE", "txnHash": h, "creationTime": now_ms},
                {
                    "txnStatus": "DONE",
                    "txnHash": h,
                    "orderId": TURNKEY_ACTIVITY_ID,
                    "creationTime": now_ms,
                },
                {
                    "txnStatus": "DONE",
                    "txnHash": h,
                    "orderId": "padre-order-77",
                    "creationTime": now_ms,
                },
            ):
                A.addons[0].websocket_message(
                    ws_frame("backend3.padre.gg", msgpack.packb([373, 200, node]))
                )
            open_leg = A.STORE.timeline("run-p")["legs"][0]
            self.assertIsNone(
                open_leg["hkL1aMs"],
                "无独立锚 → DONE 不得算成功（含回显活动 UUID 的帧）",
            )
            self.assertIsNone(open_leg["txHash"], "无锚帧 hash 不得挂载")
            self.assertEqual(open_leg["anchorRole"], "sign", "不得晋升 order")
            self.assertEqual(polled, [], "无锚帧不得触发 receipt 轮询")
            A.STORE.mark_close("run-p")
        finally:
            A._poll_receipt = orig
        tl = A.STORE.timeline("run-p")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0}
        )
        sign, ph = tl["legs"]
        self.assertEqual(
            (sign["anchorRole"], sign["incomplete"]), ("sign", "no-execution-proof")
        )
        self.assertEqual(
            sign["evidence"]["anchor"]["keys"], [], "锚键为空——缺失原因在输出可见"
        )
        self.assertTrue(
            sign["evidence"]["anchor"]["legacyRegexDiverged"],
            "旧正则会把 activity.id 当 orderId——分歧如实记录",
        )
        self.assertEqual(ph["incomplete"], "no-order-observed", "授权槽占位保留")
        self.assertEqual(
            A.STORE.diag.get("wsFrameNoLegMatch"),
            3,
            "三帧带身份却无腿可归属——计诊断，不静默",
        )
        self.assertEqual(
            tl["diag"].get("wsFrameNoLegMatch"), 3, "per-run diag 同步透出"
        )

    def test_padre_stale_replay_rejected(self):
        """k2x54 实证：padre 会重放上一批的 FILLED 帧——带旧 creationTime 的帧整帧弃用。
        R07 加严后分两道门各自验证：①锚匹配但源时间陈旧 → 拒（纯新鲜性门）；
        ②新鲜但 hash 与锚不匹配 → 拒（纯关联门）；③锚匹配+新鲜 → 采纳。
        r8：锚由测试直接注入（生产今日无 Padre 锚源，见 padre_sign_leg）。"""
        import msgpack

        h_anchor = "0x" + "88" * 32
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": h_anchor,
        }
        try:
            padre_sign_leg("run-ps", anchor_hash=h_anchor)
            old_ms = int((time.time() - 3600) * 1000)  # 1 小时前的重放帧
            # ①锚匹配但陈旧：纯新鲜性门拒收（不得凭锚匹配绕过陈旧门）
            stale = msgpack.packb(
                [
                    373,
                    200,
                    {"txnStatus": "DONE", "txnHash": h_anchor, "creationTime": old_ms},
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", stale))
            leg0 = A.STORE.timeline("run-ps")["legs"][0]
            self.assertIsNone(leg0["hkL1aMs"], "陈旧重放 DONE 不得算成功")
            # ②新鲜但锚不匹配：纯关联门拒收（锚 hash 不得被覆盖）
            mismatched = msgpack.packb(
                [
                    373,
                    200,
                    {
                        "txnStatus": "DONE",
                        "txnHash": "0x" + "77" * 32,
                        "creationTime": int(time.time() * 1000),
                    },
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", mismatched))
            leg1 = A.STORE.timeline("run-ps")["legs"][0]
            self.assertIsNone(leg1["hkL1aMs"], "锚不匹配的新鲜 DONE 不得算成功")
            self.assertEqual(
                leg1["txHash"], "0x88888888…888888", "冲突帧不得覆盖锚 hash"
            )
            # ③锚匹配 + 新鲜（creationTime=now）正常采纳
            fresh = msgpack.packb(
                [
                    373,
                    200,
                    {
                        "txnStatus": "DONE",
                        "txnHash": h_anchor,
                        "creationTime": int(time.time() * 1000),
                    },
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", fresh))
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        leg = A.STORE.timeline("run-ps")["legs"][0]
        self.assertIsNotNone(leg["hkL1aMs"], "锚匹配的新鲜 DONE 帧正常算成功")
        self.assertEqual(leg["txHash"], "0x88888888…888888")

    def test_binance_pending_then_finished(self):
        """Binance：place-order 响应只有 orderId；PENDING 帧先见 hash；FINISHED 成功。"""
        A.STORE.mark_open("run-b")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": "0x" + "ef" * 32,
        }
        try:
            f = FakeFlow(
                "web3.binance.com",
                "/bapi/defi/v2/private/wallet-direct/web-dex/place-order",
                "POST",
                req_body=json.dumps({"clientOrderId": "cid-1", "chain": "BSC"}),
                resp_body=json.dumps(
                    {
                        "code": "000000",
                        "success": True,
                        "data": {"orderId": "oid-1", "clientOrderId": "cid-1"},
                    }
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            # PENDING：取 hash 不当成功
            A.addons[0].websocket_message(
                ws_frame(
                    "web3-stream.binance.com",
                    json.dumps(
                        {
                            "stream": "w3pc:x",
                            "data": {
                                "bizKey": "DEX_ALL_ORDER",
                                "content": {
                                    "orderId": "oid-1",
                                    "clientOrderId": "cid-1",
                                    "status": "PENDING",
                                    "orderTxId": "0x" + "ef" * 32,
                                },
                            },
                        }
                    ),
                )
            )
            leg0 = A.STORE.timeline("run-b")["legs"][0]
            self.assertIsNone(leg0["hkL1aMs"], "PENDING 不是成功")
            self.assertEqual(
                leg0["txHash"], "0xefefefef…efefef", "PENDING 帧 hash 已收"
            )
            # 别的订单的 FINISHED 不串单
            A.addons[0].websocket_message(
                ws_frame(
                    "web3-stream.binance.com",
                    json.dumps(
                        {
                            "stream": "w3pc:x",
                            "data": {
                                "bizKey": "DEX_ALL_ORDER",
                                "content": {
                                    "orderId": "oid-OTHER",
                                    "status": "FINISHED",
                                },
                            },
                        }
                    ),
                )
            )
            self.assertIsNone(
                A.STORE.timeline("run-b")["legs"][0]["hkL1aMs"],
                "orderId 不匹配不得采纳",
            )
            A.addons[0].websocket_message(
                ws_frame(
                    "web3-stream.binance.com",
                    json.dumps(
                        {
                            "stream": "w3pc:x",
                            "data": {
                                "bizKey": "DEX_ALL_ORDER",
                                "content": {
                                    "orderId": "oid-1",
                                    "clientOrderId": "cid-1",
                                    "status": "FINISHED",
                                    "orderTxId": "0x" + "ef" * 32,
                                },
                            },
                        }
                    ),
                )
            )
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        leg = A.STORE.timeline("run-b")["legs"][0]
        self.assertEqual(leg["chain"], "bsc", "请求体 chain:'BSC' 应映射 bsc")
        self.assertIsNotNone(leg["hkL1aMs"])
        self.assertIsNotNone(leg["hkL3Ms"], "PENDING 帧已见 hash → 轮询已启动")

    def test_fomo_relay_three_way(self):
        """v3 Relay candidate + execution transport + subscribe + success 四段绑定。"""
        A.STORE.mark_open("run-f")
        rid = "0x" + "9a" * 32
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        try:
            fomo_preview(relay=rid)
            fomo_sign()
            fomo_execution()
            fomo_subscribe(rid)
            fomo_status(rid, "pending")  # pending 且缺 fill hash——不算成功
            legs = A.STORE.timeline("run-f")["legs"]
            self.assertEqual(legs[0]["anchorRole"], "preview")
            self.assertIsNone(legs[0]["hkL1aMs"])
            self.assertIsNone(legs[1]["hkL1aMs"])
            fomo_status(rid, "success", "0x" + "12" * 32)
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        legs = A.STORE.timeline("run-f")["legs"]
        self.assertEqual(legs[0]["anchorRole"], "preview", "preview 永不被 Relay 成功晋升")
        leg = legs[1]
        self.assertEqual(leg["anchorRole"], "order")
        self.assertEqual(leg["orderRequestSource"], "fomo-privy-sign")
        self.assertIsNotNone(leg["tExecutionTransportMs"])
        self.assertEqual(leg["chain"], "robinhood")
        self.assertIsNotNone(leg["hkL1aMs"])
        self.assertIsNotNone(leg["hkL3Ms"], "success 帧 txHashes[0] → EVM 轮询")
        self.assertEqual(leg["evidence"]["success"]["channel"], "request.status.updated")

    def test_rounds_occurrence_and_no_mark(self):
        """无窗口不记录；同平台多次下单记到达序 observationIndex（r7：授权轮 round
        不再按出现序填写——恒 None，唯一关联由 EU 侧 authorizedRound 回配）。"""
        f = FakeFlow(
            "web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}"
        )
        A.addons[0].request(f)
        self.assertEqual(A.STORE.timeline("nope")["legs"], [])
        A.STORE.mark_open("run-n")
        for _ in range(3):
            fx = FakeFlow("prod-api.fomo.family", "/swaps/v3", "POST", "", "{}")
            A.addons[0].request(fx)
            A.addons[0].response(fx)
        legs = A.STORE.timeline("run-n")["legs"]
        self.assertEqual(
            [x["observationIndex"] for x in legs], [1, 2, 3], "到达序连续编号"
        )
        self.assertEqual(
            [x["round"] for x in legs], [None, None, None], "r7：到达序不冒充授权轮"
        )

    def test_stale_replay_no_pollution(self):
        """v5hh3 复盘回归：陈旧/跨批重放帧不得把旧 hash 挂到新腿；缺 id 的 FINISHED 不算成功；
        同 hash 不得挂两条腿。"""
        A.STORE.mark_open("run-sr")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        h1 = "0x" + "aa" * 32
        h2 = "0x" + "bb" * 32
        po = "/bapi/defi/v2/private/wallet-direct/web-dex/place-order"

        def fin(oid, cid, h, **kw):
            c = {"status": "FINISHED", "orderTxId": h}
            if oid:
                c["orderId"] = oid
            if cid:
                c["clientOrderId"] = cid
            c.update(kw)
            return ws_frame(
                "web3-stream.binance.com",
                json.dumps(
                    {
                        "stream": "w3pc:x",
                        "data": {"bizKey": "DEX_ALL_ORDER", "content": c},
                    }
                ),
            )

        try:
            # r1 正常成交 oid-A/h1
            f1 = FakeFlow(
                "web3.binance.com",
                po,
                "POST",
                req_body=json.dumps({"clientOrderId": "c1", "chain": "BSC"}),
                resp_body=json.dumps(
                    {
                        "code": "000000",
                        "data": {"orderId": "oid-A", "clientOrderId": "c1"},
                    }
                ),
            )
            A.addons[0].request(f1)
            A.addons[0].response(f1)
            A.addons[0].websocket_message(fin("oid-A", "c1", h1))
            time.sleep(0.3)
            # r2 新腿 oid-B；重放 r1 的 FINISHED → 不得污染
            f2 = FakeFlow(
                "web3.binance.com",
                po,
                "POST",
                req_body=json.dumps({"clientOrderId": "c2", "chain": "BSC"}),
                resp_body=json.dumps(
                    {
                        "code": "000000",
                        "data": {"orderId": "oid-B", "clientOrderId": "c2"},
                    }
                ),
            )
            A.addons[0].request(f2)
            A.addons[0].response(f2)
            A.addons[0].websocket_message(fin("oid-A", "c1", h1))
            leg2 = A.STORE.timeline("run-sr")["legs"][1]
            self.assertIsNone(leg2["txHash"], "重放帧 hash 不得挂到新腿")
            self.assertIsNone(leg2["hkL1aMs"], "重放 FINISHED 不得算新腿成功")
            # 缺 id 的 FINISHED 也不算成功、hash 也不采纳
            A.addons[0].websocket_message(fin(None, None, h2))
            leg2 = A.STORE.timeline("run-sr")["legs"][1]
            self.assertIsNone(leg2["txHash"])
            self.assertIsNone(leg2["hkL1aMs"])
            # r2 自己的正向匹配 FINISHED → 采纳
            A.addons[0].websocket_message(fin("oid-B", "c2", h2))
            time.sleep(0.3)
        finally:
            A._jsonrpc = orig
        legs = A.STORE.timeline("run-sr")["legs"]
        self.assertEqual(len(legs), 2)
        self.assertIsNotNone(legs[0]["hkL1aMs"])
        self.assertIsNotNone(legs[1]["hkL1aMs"])
        self.assertIsNotNone(legs[1]["hkL3Ms"])
        self.assertNotEqual(
            legs[0]["txHash"], legs[1]["txHash"], "同 hash 不得挂两条腿"
        )

    def test_incomplete_no_fabrication(self):
        """关联不上 = null + incomplete，绝不发明数字。"""
        A.STORE.mark_open("run-z")
        f = FakeFlow(
            "web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}", "{}"
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        leg = A.STORE.timeline("run-z")["legs"][0]
        self.assertIsNone(leg["hkL1aMs"])
        self.assertIsNone(leg["hkL3Ms"])

    def test_ws_messages_trimmed(self):
        """长连行情流内存有界：每条消息后 messages 只剩最新一条（开窗/关窗都裁剪）。"""
        # 关窗（无任何 mark）：未分类主机关窗流也要裁
        f = FakeFlow("nbstream.binance.com", "/ws")
        f.websocket = types.SimpleNamespace(
            messages=[FakeWSMsg("{}") for _ in range(50)]
        )
        for _ in range(3):
            f.websocket.messages.append(FakeWSMsg("{}"))
            A.addons[0].websocket_message(f)
            self.assertEqual(len(f.websocket.messages), 1)
        # 开窗 + 平台主机：处理后同样只剩 1 条，且最新条保持可读
        A.STORE.mark_open("run-t")
        f2 = ws_frame("ws.gmgn.ai", json.dumps({"channel": "tick"}))
        f2.websocket.messages = [
            FakeWSMsg("{}") for _ in range(20)
        ] + f2.websocket.messages
        A.addons[0].websocket_message(f2)
        self.assertEqual(len(f2.websocket.messages), 1)
        self.assertIn("tick", f2.websocket.messages[-1].content)

    def test_leg_fields_are_milliseconds(self):
        """单位回归：腿时间戳与 hkL1aMs 必须是毫秒（曾存 monotonic 秒，UI 把 0.6s 显示成 1ms）。"""
        A.STORE.mark_open("run-ms")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
                resp_body=json.dumps(
                    {
                        "code": "0",
                        "data": {"transactionHash": "0x" + "cd" * 32, "orderId": "o1"},
                    }
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            time.sleep(0.25)
            A.addons[0].websocket_message(
                ws_frame(
                    "wsdexpri.okx.com",
                    json.dumps(
                        {
                            "arg": {"channel": "dex-swap-order-info"},
                            "data": {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "o1",
                                    "transactionHash": "0x" + "cd" * 32,
                                }
                            },
                        }
                    ),
                )
            )
            time.sleep(0.2)
        finally:
            A._jsonrpc = orig
        leg = A.STORE.timeline("run-ms")["legs"][0]
        self.assertGreaterEqual(
            leg["hkL1aMs"], 200, "0.25s 睡眠后 hkL1aMs 应 ≥200ms（秒 bug 会给 0.2）"
        )
        self.assertLess(leg["hkL1aMs"], 5000)
        for k in ("tOrderOutMs", "tFirstRespMs", "tSuccessPushMs"):
            self.assertGreater(
                leg[k], 10**6, f"{k} 应是毫秒级绝对值（秒域 uptime 需 >11 天才到 1e6）"
            )


# ── R07：成功判定缺正向关联 ──


class TestR07PositiveCorrelation(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_fomo_success_requires_anchor(self):
        """R07：执行腿无 subscribe 锚或成功帧缺 requestId 都不得出 L1a'。"""
        A.STORE.mark_open("run-fx")
        rid = "0x" + "9a" * 32
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        try:
            fomo_execution()
            fomo_status(rid, "success", "0x" + "12" * 32)
            leg = A.STORE.legs["run-fx"][0]
            self.assertIsNone(leg.get("tSuccessPushMs"), "无执行订阅锚 → 成功帧不得采纳")
            self.assertIsNone(leg.get("txHash"))

            fresh()
            A.STORE.mark_open("run-fx2")
            fomo_execution()
            leg = A.STORE.legs["run-fx2"][0]
            fomo_preview(relay=rid)
            fomo_subscribe(rid)
            # 帧缺 requestId：即使有执行锚和 fill hash 也不得凭时间窗充数。
            A.addons[0].websocket_message(
                ws_frame("ws.relay.link", json.dumps({
                    "event": "request.status.updated",
                    "publishedAt": int(time.time() * 1000),
                    "data": {"status": "success", "txHashes": ["0x" + "34" * 32], "destinationChainId": 4663},
                }))
            )
            self.assertIsNone(leg.get("tSuccessPushMs"))
            fomo_status(rid, "success", "0x" + "34" * 32)
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        self.assertIsNotNone(leg.get("tSuccessPushMs"), "candidate+subscribe+requestId 正向匹配")
        self.assertIsNotNone(leg.get("tReceiptMs"))

    def test_binance_frame_cannot_self_certify(self):
        """R07：腿的 orderId 不得由待判成功帧自己先写入再自证关联——锚只能来自
        请求/响应。腿无锚时 FINISHED 帧（哪怕带 orderId+hash）不算成功。"""
        A.STORE.mark_open("run-sc")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        try:
            # 响应体无 orderId（提取失败）且请求体无 clientOrderId → 腿无锚
            f = FakeFlow(
                "web3.binance.com",
                "/bapi/defi/v2/private/wallet-direct/web-dex/place-order",
                "POST",
                req_body=json.dumps({"chain": "BSC"}),
                resp_body="{}",
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            A.addons[0].websocket_message(
                ws_frame(
                    "web3-stream.binance.com",
                    json.dumps(
                        {
                            "stream": "w3pc:x",
                            "data": {
                                "bizKey": "DEX_ALL_ORDER",
                                "content": {
                                    "orderId": "oid-X",
                                    "status": "FINISHED",
                                    "orderTxId": "0x" + "ef" * 32,
                                },
                            },
                        }
                    ),
                )
            )
            leg = A.STORE.timeline("run-sc")["legs"][0]
            self.assertIsNone(
                leg["hkL1aMs"], "帧自带 orderId 先写入腿再自证 → 不得算成功"
            )
            self.assertIsNone(leg["txHash"], "无正向锚匹配 → hash 不得挂载")
        finally:
            A._jsonrpc = orig

    def test_padre_done_needs_same_node_hash_and_fresh_ts(self):
        """R07：padre DONE ①必须同节点带合法 hash；②时间新鲜性只在同一 DONE 节点子树
        内校验——根节点新 timestamp 不得给旧子交易背书；③DONE hash 必须与请求/响应
        独立锚正向匹配。各负例用锚匹配的 hash 隔离被测门（除无 hash 反例）。"""
        import msgpack

        h_anchor = "0x" + "88" * 32
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        now_ms = int(time.time() * 1000)
        old_ms = now_ms - 3600_000
        try:
            padre_sign_leg(
                "run-pd", anchor_hash=h_anchor
            )  # r8：锚注入（生产无 Padre 锚源）
            # ①DONE 无 hash（有时间戳）→ 整帧拒收，不算成功
            A.addons[0].websocket_message(
                ws_frame(
                    "backend3.padre.gg",
                    msgpack.packb(
                        [373, 200, {"txnStatus": "DONE", "creationTime": now_ms}]
                    ),
                )
            )
            leg = A.STORE.timeline("run-pd")["legs"][0]
            self.assertIsNone(leg["hkL1aMs"], "DONE 无同节点 hash → 不算成功")
            # ②跨 entry 拼接：根节点新 timestamp + 子 DONE（锚匹配 hash）旧 creationTime → 拒
            stitched = msgpack.packb(
                [
                    373,
                    200,
                    {
                        "timestamp": now_ms,
                        "sub": {
                            "txnStatus": "DONE",
                            "txnHash": h_anchor,
                            "creationTime": old_ms,
                        },
                    },
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", stitched))
            leg = A.STORE.timeline("run-pd")["legs"][0]
            self.assertIsNone(leg["hkL1aMs"], "根新 timestamp 不得给旧子 DONE 背书")
            # ②b DONE 节点无时间戳 → 缺源时间不新鲜
            A.addons[0].websocket_message(
                ws_frame(
                    "backend3.padre.gg",
                    msgpack.packb(
                        [373, 200, {"txnStatus": "DONE", "txnHash": h_anchor}]
                    ),
                )
            )
            leg = A.STORE.timeline("run-pd")["legs"][0]
            self.assertIsNone(leg["hkL1aMs"], "DONE 节点缺时间戳 → 不算成功")
            # 正向控制：同节点锚匹配 hash + 新鲜 creationTime → 采纳
            good = msgpack.packb(
                [
                    373,
                    200,
                    {"txnStatus": "DONE", "txnHash": h_anchor, "creationTime": now_ms},
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", good))
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        leg = A.STORE.timeline("run-pd")["legs"][0]
        self.assertIsNotNone(leg["hkL1aMs"], "同节点锚匹配 hash+新鲜时间戳正常采纳")
        self.assertEqual(leg["txHash"], "0x88888888…888888")
        self.assertIsNotNone(leg["hkL3Ms"])


# ── R08：receipt 单 poller + 首次时刻只写一次 ──


class TestR08ReceiptPoller(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_single_receipt_poller_latch(self):
        """R08：run+chain+hash 原子闩锁——每腿至多一个 poller，轮询用腿锁定 hash；
        冲突 hash 整帧拒收（不得起第二个 poller、不得覆盖腿 hash）。"""
        A.STORE.mark_open("run-pl")
        h1 = "0x" + "ab" * 32
        h2 = "0x" + "cd" * 32
        starts = []
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: starts.append(a)
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                resp_body=json.dumps(
                    {"code": "0", "data": {"transactionHash": h1, "orderId": "o1"}}
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            time.sleep(0.05)
            self.assertEqual(len(starts), 1, "响应见 hash → 恰好一个 poller")
            # 同 hash 成功帧 → 不得再起 poller
            A.addons[0].websocket_message(
                ws_frame(
                    "wsdexpri.okx.com",
                    json.dumps(
                        {
                            "arg": {"channel": "dex-swap-order-info"},
                            "data": {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "o1",
                                    "transactionHash": h1,
                                }
                            },
                        }
                    ),
                )
            )
            time.sleep(0.05)
            # 冲突 hash 帧 → 整帧拒收
            A.addons[0].websocket_message(
                ws_frame(
                    "wsdexpri.okx.com",
                    json.dumps(
                        {
                            "arg": {"channel": "dex-swap-order-info"},
                            "data": {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "o1",
                                    "transactionHash": h2,
                                }
                            },
                        }
                    ),
                )
            )
            time.sleep(0.05)
        finally:
            A._poll_receipt = orig
        self.assertEqual(len(starts), 1, "同腿不得起第二个 poller")
        self.assertEqual(starts[0][3], h1, "poller 必须轮询腿锁定的 hash")
        leg = A.STORE.timeline("run-pl")["legs"][0]
        self.assertEqual(leg["txHash"], "0xabababab…ababab", "冲突帧不得覆盖腿 hash")

    def test_settle_receipt_first_write_wins(self):
        """R08：首次成功时刻只写一次——_settle_receipt 已有值不再覆盖。"""
        leg = A.STORE.new_leg("run-x", "okx", "bsc", {"t": 1.0, "tw": "x"})
        A._settle_receipt(leg, {"status": 1, "blockNumber": "0x1"})
        t1 = leg["tReceiptMs"]
        r1 = dict(leg["receipt"])
        time.sleep(0.02)
        A._settle_receipt(leg, {"status": 1, "blockNumber": "0x2"})
        self.assertEqual(leg["tReceiptMs"], t1, "tReceiptMs 不得被第二次 settle 覆盖")
        self.assertEqual(leg["receipt"], r1, "receipt 证据不得被覆盖")


# ── R09：跨批窗口隔离 ──


class TestR09WindowIsolation(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_window_close_freezes_legs(self):
        """R09：A 批关闭后其腿冻结——迟到 WS 帧不得更新 A 的腿，事件不得记进 B。"""
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        h1 = "0x" + "ab" * 32
        try:
            A.STORE.mark_open("run-A")
            f1 = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                resp_body=json.dumps(
                    {"code": "0", "data": {"transactionHash": h1, "orderId": "oA"}}
                ),
            )
            A.addons[0].request(f1)
            A.addons[0].response(f1)
            A.STORE.mark_close("run-A")
            A.STORE.mark_open("run-B")
            # 属于 A 腿的迟到成功帧
            A.addons[0].websocket_message(
                ws_frame(
                    "wsdexpri.okx.com",
                    json.dumps(
                        {
                            "arg": {"channel": "dex-swap-order-info"},
                            "data": {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "oA",
                                    "transactionHash": h1,
                                }
                            },
                        }
                    ),
                )
            )
            leg_a = A.STORE.timeline("run-A")["legs"][0]
            self.assertIsNone(leg_a["hkL1aMs"], "关窗后帧不得更新 A 的腿")
            self.assertEqual(
                A.STORE.timeline("run-B")["legs"], [], "B 不得收到 A 腿的腿记录"
            )
            self.assertEqual(
                list(A.STORE.events.get("run-B", [])), [], "A 腿的事件不得记进 B"
            )
        finally:
            A._jsonrpc = orig

    def test_mark_open_closes_other_windows(self):
        """R09：拒绝多窗并存——新开窗显式关闭旧窗（保留其 incomplete 状态）。"""
        A.STORE.mark_open("run-old")
        f = FakeFlow(
            "web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}", "{}"
        )
        A.addons[0].request(f)
        A.STORE.mark_open("run-new")
        self.assertIsNotNone(
            A.STORE.marks["run-old"]["closed"], "新窗开启须显式关闭旧窗"
        )
        self.assertEqual(A.STORE.open_run_ids(), ["run-new"], "open_run_ids 只含最新窗")
        leg = A.STORE.timeline("run-old")["legs"][0]
        self.assertIsNone(leg["hkL1aMs"], "旧窗腿保留未成功状态，不得被新窗流量更新")

    def test_receipt_writeback_requires_open_window(self):
        """R09：receipt 线程回写前核验腿未被冻结——关窗后的回写丢弃。"""
        A.STORE.mark_open("run-fz")
        f = FakeFlow(
            "web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}", "{}"
        )
        A.addons[0].request(f)
        leg = A.STORE.legs["run-fz"][0]
        A.STORE.mark_close("run-fz")
        A._settle_receipt(leg, {"status": 1, "blockNumber": "0x1"})
        self.assertIsNone(leg["tReceiptMs"], "关窗后的 receipt 回写必须丢弃")
        A._settle_incomplete(leg, "receipt poll timeout")
        self.assertIsNone(leg["incomplete"], "关窗后的 incomplete 回写同样丢弃")


# ── R18/R29：热重载控制面/采集面分裂 + build manifest ──


def _http_json(method, url, obj=None):
    parsed = urllib.parse.urlsplit(url)
    if parsed.hostname != "127.0.0.1" or parsed.port not in _TEST_SERVERS:
        raise AssertionError("request has no owned test server")
    server = _TEST_SERVERS[parsed.port]
    if server.socket.fileno() < 0:
        raise urllib.error.URLError("owned test server is closed")
    url = urllib.parse.urlunsplit(
        parsed._replace(netloc=f"127.0.0.1:{server.server_address[1]}")
    )
    data = json.dumps(obj).encode() if obj is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"content-type": "application/json"} if data else {},
    )
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
        req, timeout=5
    ) as r:
        return r.status, json.loads(r.read().decode())


class TestR18R29ControlPlane(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_health_build_manifest(self):
        """R29：/health 带 build manifest（addon 版本/运行环境/实例 id）。"""
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual(code, 200)
        self.assertTrue(body["ok"])
        self.assertEqual(body["addonVersion"], A.ADDON_VERSION)
        self.assertEqual(body["instanceId"], A.INSTANCE_ID)
        import platform as _pf

        self.assertEqual(body["pythonVersion"], _pf.python_version())
        self.assertIn("mitmproxyVersion", body, "键必须存在（离线环境值可为 null）")

    def test_ctrl_takeover_and_split_reporting(self):
        """R18：重载接管（旧 server shutdown/join 后 rebing 成功，health 仍 200）；
        bind 失败/分裂时 health 如实 503 而非假装正常；done() 关停控制面。"""
        # 模拟进程内热重载：再次 _start_ctrl —— 先停旧 server 再绑新 server
        A._start_ctrl()
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual(
            (code, body["ok"], body["instanceId"]), (200, True, A.INSTANCE_ID)
        )
        # 模拟新实例 bind 失败留下的分裂标记 → health 如实报错
        reg = A._ctrl_registry()
        reg["bindError"] = "injected-test"
        try:
            _http_json("GET", "http://127.0.0.1:8072/health")
            self.fail("bindError 时 /health 必须非 2xx")
        except urllib.error.HTTPError as e:
            self.assertEqual(e.code, 503)
            body = json.loads(e.read().decode())
            self.assertFalse(body["ok"])
            self.assertIn("bind", body["error"])
        reg["bindError"] = None
        # 模拟 loadedInstanceId 与 serving instanceId 分裂
        reg["loadedInstanceId"] = "other-instance"
        try:
            _http_json("GET", "http://127.0.0.1:8072/health")
            self.fail("实例分裂时 /health 必须非 2xx")
        except urllib.error.HTTPError as e:
            self.assertEqual(e.code, 503)
        reg["loadedInstanceId"] = A.INSTANCE_ID
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual(code, 200)
        # done()：本实例控制面关停 → 连接被拒；再次 _start_ctrl 恢复
        A.addons[0].done()
        with self.assertRaises(urllib.error.URLError):
            _http_json("GET", "http://127.0.0.1:8072/health")
        A._start_ctrl()
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual((code, body["ok"]), (200, True))


# ── v10.42：/rtt-ping 数据面回声（EU 逐轮代理 RTT 探测 R）──


def _mitmproxy_http():
    try:
        from mitmproxy import http as mhttp  # noqa: F401

        return mhttp
    except Exception:
        return None


class TestRttPing(unittest.TestCase):
    """Exact GET http://rtt-ping.speedex.invalid/rtt-ping is answered in requestheaders; nothing else changes."""

    def setUp(self):
        fresh()
        self._orig = A._rtt_ping_response
        self.made = []

        def make():
            r = types.SimpleNamespace(status_code=200, marker=A.RTT_PING_MARKER)
            self.made.append(r)
            return r

        A._rtt_ping_response = make

    def tearDown(self):
        A._rtt_ping_response = self._orig

    def _ping(self, host=None, path=None, method="GET", headers=None, scheme="http", authority=None):
        f = FakeFlow(host or A.RTT_PING_HOST, path or A.RTT_PING_PATH, method, headers=headers)
        f.response = None  # mitmproxy: no response at requestheaders unless proxyauth/another addon set one
        f.request.scheme = scheme
        f.request.host = authority or A.RTT_PING_HOST
        return f

    def test_exact_ping_answered_without_collection(self):
        addon = A.SpeedexHkTiming()
        seen = A.SpeedexHkTiming.seen_req
        # an open capture window must not catch the ping either
        code, _ = _http_json("POST", "http://127.0.0.1:8072/mark", {"runId": "rtt-run"})
        self.assertEqual(code, 200)
        self.assertIsNotNone(A.STORE.capture_window(A._mono_ms()), "window open")
        count = lambda d: sum(len(v) for v in d.values())  # noqa: E731
        marks, legs, events = len(A.STORE.marks), count(A.STORE.legs), count(A.STORE.events)
        diag0 = {k: v for k, v in A.STORE.diag.items() if v}
        f = self._ping()
        addon.requestheaders(f)
        self.assertIs(f.response, self.made[0])
        self.assertIs(f.metadata[A._RTT_PING_FLAG], True)
        # mitmproxy still runs request/response for a script-set response: both return before any collection
        addon.request(f)
        addon.response(f)
        self.assertEqual(A.SpeedexHkTiming.seen_req, seen, "seenReq not counted")
        self.assertEqual((len(A.STORE.marks), count(A.STORE.legs), count(A.STORE.events)), (marks, legs, events))
        self.assertEqual({k: v for k, v in A.STORE.diag.items() if v}, {**diag0, "rttPingServed": 1})
        addon.requestheaders(self._ping())
        self.assertEqual((len(self.made), A.STORE.diag["rttPingServed"]), (2, 2))

    def test_everything_else_untouched(self):
        addon = A.SpeedexHkTiming()
        cases = {
            "post": self._ping(method="POST"),
            "head": self._ping(method="HEAD"),
            "https": self._ping(scheme="https"),
            "other-host": self._ping(host="example.com", authority="example.com"),
            "authority-mismatch": self._ping(authority="example.com"),
            "host-header-mismatch": self._ping(host="example.com"),
            "query": self._ping(path=A.RTT_PING_PATH + "?x=1"),
            "prefix": self._ping(path=A.RTT_PING_PATH + "x"),
            "root": self._ping(path="/"),
            "body": self._ping(headers={"content-length": "5"}),
            "chunked": self._ping(headers={"transfer-encoding": "chunked"}),
        }
        ws = self._ping()
        ws.websocket = types.SimpleNamespace(messages=[])
        cases["websocket"] = ws
        proxyauth = self._ping()
        sentinel = object()
        proxyauth.response = sentinel  # proxyauth answered 407 first
        cases["response-already-set"] = proxyauth
        for name, f in cases.items():
            before = f.response
            addon.requestheaders(f)
            self.assertIs(f.response, before, name)
            self.assertNotIn(A._RTT_PING_FLAG, f.metadata, name)
        self.assertEqual((self.made, A.STORE.diag["rttPingServed"]), ([], 0))
        self.assertIs(proxyauth.response, sentinel)

    def test_response_build_failure_passes_through(self):
        def boom():
            raise RuntimeError("no mitmproxy")

        A._rtt_ping_response = boom
        f = self._ping()
        A.SpeedexHkTiming().requestheaders(f)
        self.assertIsNone(f.response)
        self.assertNotIn(A._RTT_PING_FLAG, f.metadata)
        self.assertEqual(A.STORE.diag["rttPingServed"], 0)

    def test_health_advertises_and_counts(self):
        A.SpeedexHkTiming().requestheaders(self._ping())
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual(code, 200)
        self.assertEqual(body["rttPing"], {"host": "rtt-ping.speedex.invalid", "path": "/rtt-ping", "marker": "v1"})
        self.assertEqual(body["diag"]["rttPingServed"], 1)
        self.assertTrue(body["addonVersion"].endswith("-v10.54"))

    @unittest.skipUnless(_mitmproxy_http(), "mitmproxy not importable offline")
    def test_real_response_shape(self):
        A._rtt_ping_response = self._orig
        r = A._rtt_ping_response()
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.headers.get("x-speedex-rtt"), "v1")
        self.assertEqual(r.headers.get("content-length"), "0")
        self.assertEqual(r.content, b"")


# ── 控制面 _send 断连纪律（NR-16：journal 诊断最小化）──


class _FakeWfile:
    """_Ctrl._send 的 wfile 桩：可注入写异常；成功路径记录全部写入字节。"""

    def __init__(self, error=None):
        self.error = error
        self.writes = []

    def write(self, b):
        if self.error is not None:
            raise self.error
        self.writes.append(bytes(b))


def _bare_ctrl(wfile):
    """绕过 BaseHTTPRequestHandler.__init__（不开 socket）构造裸 _Ctrl 实例。"""
    h = A._Ctrl.__new__(A._Ctrl)
    h.requestline = "GET /health HTTP/1.1"
    h.request_version = "HTTP/1.1"
    h.wfile = wfile
    return h


class TestCtrlSendDisconnect(unittest.TestCase):
    """_send 只吞「明确断连」（BrokenPipeError/ConnectionResetError——客户端经 SSH
    隧道中途断开，响应注定送达不到；默认 handle_error 会把完整 traceback 打进
    journal）。其余异常必须照常传播（fail loud，不吞）。纯离线：裸实例 + wfile 桩，
    不占用任何端口。"""

    def setUp(self):
        fresh()

    def test_broken_pipe_swallowed(self):
        for err in (BrokenPipeError("EPIPE"), ConnectionResetError("ECONNRESET")):
            h = _bare_ctrl(_FakeWfile(error=err))
            h._send(200, {"ok": True})  # 不抛即通过

    def test_other_errors_propagate(self):
        import errno

        for err in (
            OSError(
                errno.EAGAIN, "buffer full"
            ),  # 非断连 OSError（BlockingIOError）不吞
            ValueError("boom"),
            RuntimeError("boom"),
        ):
            h = _bare_ctrl(_FakeWfile(error=err))
            with self.assertRaises(type(err)):
                h._send(200, {"ok": True})

    def test_normal_send_writes_headers_and_body(self):
        w = _FakeWfile()
        _bare_ctrl(w)._send(200, {"ok": True, "n": 1})
        blob = b"".join(w.writes)
        self.assertIn(b"200 OK", blob)  # 默认 protocol_version=HTTP/1.0
        self.assertIn(b"content-type: application/json", blob.lower())
        # 响应体原样完整送达（最后一次 write 即 body）
        self.assertEqual(w.writes[-1], json.dumps({"ok": True, "n": 1}).encode())


# ── R20：/latency 探针口径 ──


class _FakeWsConn:
    """websockets.sync.client.connect 桩：__enter__ 模拟握手耗时；ping 立即回。"""

    def __init__(self, enter_delay):
        self.enter_delay = enter_delay
        self.sent = None

    def __enter__(self):
        time.sleep(self.enter_delay)
        return self

    def __exit__(self, *a):
        return False

    def send(self, data):
        self.sent = data

    def recv(self, timeout=None):
        m = re.match(r"^ping\|([0-9a-f]{32})\|", str(self.sent))
        if m:
            return f"pong|{m.group(1)}"
        import msgpack

        v = msgpack.unpackb(
            self.sent if isinstance(self.sent, bytes) else bytes(self.sent), raw=False
        )
        return msgpack.packb([9, v[1], "pong"])


class TestR20LatencyProbes(unittest.TestCase):
    def test_ws_ping_excludes_handshake(self):
        """R20：okx/padre ws-ping 不得把握手计入 ping——先连上再计时。"""
        orig = A.ws_connect
        A.ws_connect = lambda url, **kw: _FakeWsConn(0.4)
        try:
            r = A._probe_okx_ws()
            self.assertIsNotNone(r)
            self.assertEqual(r["method"], "ws-ping")
            self.assertLess(r["ms"], 150, "握手 0.4s 若计入 ping 则 ≥200ms")
            r2 = A._probe_padre_ws()
            self.assertIsNotNone(r2)
            self.assertLess(r2["ms"], 150, "padre 同律：握手不计入")
        finally:
            A.ws_connect = orig

    def test_http_ping_reuses_connection(self):
        """R20：http-ping 预热+3 热样本必须复用同一 keep-alive 连接。"""

        class FakeConn:
            instances = 0

            def __init__(self, host, timeout=None):
                FakeConn.instances += 1
                self.requests = 0

            def request(self, method, path, headers=None):
                self.requests += 1

            def getresponse(self):
                return types.SimpleNamespace(read=lambda *a: b"{}")

            def close(self):
                pass

        FakeConn.instances = 0
        holder = {}

        def factory(host, timeout=None):
            c = FakeConn(host, timeout=timeout)
            holder["conn"] = c
            return c

        r = A._probe_http_ping("api.binance.com", "/api/v3/ping", conn_cls=factory)
        self.assertIsNotNone(r)
        self.assertEqual(r["method"], "http-ping")
        self.assertEqual(FakeConn.instances, 1, "预热+样本须在同一连接上")
        self.assertEqual(holder["conn"].requests, 4, "1 预热 + 3 热样本")


# ── R21：时间戳在 hook 入口冻结 ──


class TestR21FrozenTimestamps(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_request_ts_frozen_at_entry(self):
        """R21：tOrderOut 是 request-observed——hook 入口冻结，解析耗时不计入。"""
        A.STORE.mark_open("run-fr")
        orig_extract = A.RULES["okx"]["extract_chain"]
        A.RULES["okx"]["extract_chain"] = lambda b: (time.sleep(0.6), "bsc")[1]
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
            )
            t_before = A._mono_ms()
            A.addons[0].request(f)
        finally:
            A.RULES["okx"]["extract_chain"] = orig_extract
        leg = A.STORE.timeline("run-fr")["legs"][0]
        self.assertLess(
            leg["tOrderOutMs"], t_before + 400, "解析 0.6s 之后采样 = 入口未冻结"
        )
        self.assertEqual(leg["chain"], "bsc")

    def test_ws_success_ts_frozen_at_entry(self):
        """R21：tSuccessPush 在 WS 钩子入口冻结——decode/判定耗时不计入。
        r10：okx 改逐 entry 解析（ws_entries 取代 ws_success/ws_ids）——同一边界
        改在 ws_entries 上打桩（解析耗时不得污染入口冻结时刻）。"""
        A.STORE.mark_open("run-fw")
        orig_rpc = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        orig_entries = A.RULES["okx"]["ws_entries"]
        slow = lambda p: (
            time.sleep(0.6),
            [{"ids": {"orderId": "o1", "txHash": "0x" + "ab" * 32}, "success": True}],
        )[1]
        A.RULES["okx"]["ws_entries"] = slow
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                resp_body=json.dumps(
                    {
                        "code": "0",
                        "data": {"transactionHash": "0x" + "ab" * 32, "orderId": "o1"},
                    }
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            t_before = A._mono_ms()
            A.addons[0].websocket_message(
                ws_frame(
                    "wsdexpri.okx.com",
                    json.dumps(
                        {
                            "arg": {"channel": "dex-swap-order-info"},
                            "data": {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "o1",
                                    "transactionHash": "0x" + "ab" * 32,
                                }
                            },
                        }
                    ),
                )
            )
        finally:
            A._jsonrpc = orig_rpc
            A.RULES["okx"]["ws_entries"] = orig_entries
        leg = A.STORE.timeline("run-fw")["legs"][0]
        self.assertIsNotNone(leg["tSuccessPushMs"])
        self.assertLess(
            leg["tSuccessPushMs"], t_before + 400, "多次 decode 后才采样 = 入口未冻结"
        )


# ── R22：mark manifest 轮次登记 ──


class TestR22Manifest(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_mark_manifest_counts_and_placeholders(self):
        """R22：/mark 接受 manifest（rounds 数）；timeline 输出 requested/attempted/
        observed 计数 + 缺失腿占位（incomplete=no-order-observed）。attempted 只计
        anchorRole=order 腿——fomo 预览语义见 TestR22PreviewRoleAndBudgets。"""
        code, _ = _http_json(
            "POST",
            "http://127.0.0.1:8072/mark",
            {"runId": "run-mf", "manifest": {"rounds": 3}},
        )
        self.assertEqual(code, 200)
        f = FakeFlow(
            "web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}", "{}"
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        code, tl = _http_json("GET", "http://127.0.0.1:8072/timeline/run-mf")
        self.assertEqual(code, 200)
        self.assertEqual(
            tl["counts"], {"requested": 3, "attempted": 1, "observed": 0, "unbound": 0}
        )
        self.assertEqual(len(tl["legs"]), 3, "缺失轮次须有占位腿")
        ph = tl["legs"][1:]
        for x in ph:
            self.assertEqual(x["incomplete"], "no-order-observed")
            self.assertIsNone(x["hkL1aMs"])

    def test_manifest_detail_matching_and_backward_compat(self):
        """R22：明细 manifest 按 platform/chain 配对；无 manifest 时行为同今
        （无占位，counts.requested=null）。"""
        A.STORE.mark_open(
            "run-md",
            manifest={
                "legs": [
                    {"platform": "okx", "chain": "bsc"},
                    {"platform": "okx", "chain": "bsc"},
                ]
            },
        )
        f = FakeFlow(
            "web3.okx.com",
            "/priapi/v6/dx/trade/multi/broadcast",
            "POST",
            req_body=json.dumps({"data": {"chainId": "56"}}),
        )
        A.addons[0].request(f)
        tl = A.STORE.timeline("run-md")
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 1, "observed": 0, "unbound": 0}
        )
        self.assertEqual(len(tl["legs"]), 2)
        self.assertEqual(tl["legs"][1]["incomplete"], "no-order-observed")
        self.assertEqual(tl["legs"][1]["platform"], "okx")
        # 向后兼容：无 manifest
        A.STORE.mark_open("run-bc")
        A.addons[0].request(
            FakeFlow(
                "web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}"
            )
        )
        tl2 = A.STORE.timeline("run-bc")
        self.assertIsNone(tl2["counts"]["requested"])
        self.assertEqual(tl2["counts"]["attempted"], 1)
        self.assertEqual(len(tl2["legs"]), 1, "无 manifest 不得生成占位腿")

    def test_manifest_per_leg_rounds_denominator(self):
        """R22 二轮：client manifest 真实形状 {version,runId,rounds,legs:[{platform,
        chain,rounds}]}——requested=Σ legs[i].rounds（3 链×4 平台 N=3 → 36，而非
        明细腿数 12）；缺失轮次按 spec 的 rounds 逐个占位。"""
        legs_spec = [
            {"platform": p, "chain": c, "rounds": 3}
            for c in ("bsc", "robinhood", "solana")
            for p in ("gmgn", "okx", "padre", "binance")
        ]
        A.STORE.mark_open(
            "run-mr",
            manifest={"version": 1, "runId": "run-mr", "rounds": 3, "legs": legs_spec},
        )
        # 实际只观察到 okx/bsc × 2 个下单请求
        for _ in range(2):
            A.addons[0].request(
                FakeFlow(
                    "web3.okx.com",
                    "/priapi/v6/dx/trade/multi/broadcast",
                    "POST",
                    req_body=json.dumps({"data": {"chainId": "56"}}),
                )
            )
        tl = A.STORE.timeline("run-mr")
        self.assertEqual(
            tl["counts"],
            {"requested": 36, "attempted": 2, "observed": 0, "unbound": 0},
            "requested=Σ per-leg rounds（12 腿×3 轮）",
        )
        self.assertEqual(len(tl["legs"]), 36, "2 真实腿 + 34 占位腿")
        ph = tl["legs"][2:]
        self.assertTrue(
            all(
                x["incomplete"] == "no-order-observed" and x["hkL1aMs"] is None
                for x in ph
            )
        )
        okx_bsc_ph = [x for x in ph if x["platform"] == "okx" and x["chain"] == "bsc"]
        self.assertEqual(len(okx_bsc_ph), 1, "okx/bsc 授权 3 轮实到 2 → 恰好 1 个占位")

    def test_manifest_per_leg_rounds_preview_not_consumed(self):
        """per-leg rounds manifest 下 fomo v3 preview 不计 attempted、不消费授权轮次；
        独立 execution transport + subscribe + Relay success 才消费 1 个占位。"""
        rid = "0x" + "9a" * 32
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        try:
            A.STORE.mark_open(
                "run-mp",
                manifest={
                    "version": 1,
                    "runId": "run-mp",
                    "rounds": 2,
                    "legs": [{"platform": "fomo", "chain": "robinhood", "rounds": 2}],
                },
            )
            fomo_preview(relay=rid)
            tl = A.STORE.timeline("run-mp")
            self.assertEqual(
                tl["counts"],
                {"requested": 2, "attempted": 0, "observed": 0, "unbound": 0},
                "预览腿不计 attempted",
            )
            self.assertEqual(
                len(tl["legs"]), 3, "1 预览腿 + 2 占位（预览不消费授权轮次）"
            )
            fomo_execution()
            fomo_subscribe(rid)
            fomo_status(rid, "success", "0x" + "12" * 32)
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        tl = A.STORE.timeline("run-mp")
        self.assertEqual(tl["counts"]["attempted"], 1, "晋升 order 后计 1 次下单")
        self.assertEqual(tl["counts"]["observed"], 1)
        self.assertEqual(
            len(tl["legs"]), 3, "preview + execution order + 1 占位（execution 消费 1 槽）"
        )


# ── R23：chain 不参与跨腿去重 ──


class TestR23ChainNotDeduped(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_chain_not_deduped_across_legs(self):
        """R23：同 run 前腿已登记 chain=bsc，后腿 WS 帧补录 chain=bsc 不得被丢弃
        （去重只针对 txHash/orderId/clientOrderId）。"""
        A.STORE.mark_open("run-ch")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        try:
            for i, oid in enumerate(("o1", "o2")):
                h = "0x" + ("ab" if i == 0 else "cd") * 32
                f = FakeFlow(
                    "web3.okx.com",
                    "/priapi/v6/dx/trade/multi/broadcast",
                    "POST",
                    resp_body=json.dumps(
                        {"code": "0", "data": {"transactionHash": h, "orderId": oid}}
                    ),
                )
                A.addons[0].request(f)
                A.addons[0].response(f)
                A.addons[0].websocket_message(
                    ws_frame(
                        "wsdexpri.okx.com",
                        json.dumps(
                            {
                                "arg": {"channel": "dex-swap-order-info"},
                                "data": {
                                    "dexData": {
                                        "status": "1",
                                        "orderId": oid,
                                        "transactionHash": h,
                                        "chainId": "56",
                                    }
                                },
                            }
                        ),
                    )
                )
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        legs = A.STORE.timeline("run-ch")["legs"]
        self.assertEqual(legs[0]["chain"], "bsc")
        self.assertEqual(legs[1]["chain"], "bsc", "后腿 chain=bsc 不得被跨腿去重丢弃")
        self.assertIsNotNone(legs[1]["hkL1aMs"])


# ── R24：receipt 证据核对交易/块身份 ──


class TestReceiptRpcFallback(unittest.TestCase):
    """2026-10-06：公共 RPC 出错即换端点 + 退避；连续未见也换端点；超时文案不变。"""

    def setUp(self):
        fresh()

    def _run(self, rpc_fn, run_id, timeout=0.8):
        import urllib.error

        A.STORE.mark_open(run_id)
        orig = A._jsonrpc
        saved = (A.RECEIPT_POLL_TIMEOUT_S, A.RECEIPT_POLL_INTERVAL_S, A.RECEIPT_POLL_BACKOFF_MAX_S, A.RECEIPT_ROTATE_AFTER_MISSES)
        A.RECEIPT_POLL_TIMEOUT_S, A.RECEIPT_POLL_INTERVAL_S, A.RECEIPT_POLL_BACKOFF_MAX_S, A.RECEIPT_ROTATE_AFTER_MISSES = timeout, 0.02, 0.05, 3
        A._jsonrpc = rpc_fn
        try:
            f = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST",
                         resp_body=json.dumps({"code": "0", "data": {"transactionHash": "0x" + "ab" * 32, "orderId": "o1"}}))
            A.addons[0].request(f)
            A.addons[0].response(f)
            time.sleep(timeout + 0.4)
        finally:
            A._jsonrpc = orig
            A.RECEIPT_POLL_TIMEOUT_S, A.RECEIPT_POLL_INTERVAL_S, A.RECEIPT_POLL_BACKOFF_MAX_S, A.RECEIPT_ROTATE_AFTER_MISSES = saved
        return A.STORE.timeline(run_id)["legs"][0], urllib.error

    def _ok(self):
        return {"status": "0x1", "blockNumber": "0x10", "blockHash": "0x" + "cd" * 32, "transactionHash": "0x" + "ab" * 32}

    def test_primary_error_rotates_to_fallback(self):
        import urllib.error

        calls = []

        def rpc(url, m, p, timeout=10):
            calls.append(url)
            if url == A.CHAINS["bsc"]["rpc"]:
                raise urllib.error.HTTPError(url, 429, "Too Many Requests", None, None)
            return self._ok() if url == A.CHAINS["bsc"]["rpcFallbacks"][0] else None

        leg, _ = self._run(rpc, "run-fb1")
        self.assertIsNotNone(leg["hkL3Ms"], "备用端点拿到的回执必须落定")
        self.assertIn(A.CHAINS["bsc"]["rpcFallbacks"][0], calls)
        self.assertEqual(leg["evidence"]["receipt"]["rpc"], A.CHAINS["bsc"]["rpcFallbacks"][0], "回执记录实际端点")

    def test_primary_misses_rotate_after_n(self):
        calls = []

        def rpc(url, m, p, timeout=10):
            calls.append(url)
            return self._ok() if url == A.CHAINS["bsc"]["rpcFallbacks"][0] else None

        leg, _ = self._run(rpc, "run-fb2")
        self.assertIsNotNone(leg["hkL3Ms"])
        bsc = [u for u in calls if u in A._receipt_rpcs(A.CHAINS["bsc"])]
        self.assertEqual(bsc[:3], [A.CHAINS["bsc"]["rpc"]] * 3, "连续 N 次未见后才换端点")
        self.assertEqual(bsc[3], A.CHAINS["bsc"]["rpcFallbacks"][0])

    def test_all_endpoints_fail_keeps_timeout_reason(self):
        import io, contextlib, urllib.error

        def rpc(url, m, p, timeout=10):
            raise urllib.error.URLError("down")

        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            leg, _ = self._run(rpc, "run-fb3", timeout=0.4)
        self.assertIsNone(leg["hkL3Ms"])
        self.assertEqual(leg["incomplete"], "receipt poll timeout")
        self.assertIn("errors=", err.getvalue())


class TestR24ReceiptIdentity(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_evm_receipt_transaction_hash_checked(self):
        """R24：EVM receipt 必须 transactionHash≡本腿 hash 才采纳——不核身份的回执
        不得 settle（轮询至超时 → incomplete）。"""
        A.STORE.mark_open("run-ri")
        orig = A._jsonrpc
        to, iv = A.RECEIPT_POLL_TIMEOUT_S, A.RECEIPT_POLL_INTERVAL_S
        A.RECEIPT_POLL_TIMEOUT_S = 0.5
        A.RECEIPT_POLL_INTERVAL_S = 0.1
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "transactionHash": "0x" + "00" * 32,
        }
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                resp_body=json.dumps(
                    {
                        "code": "0",
                        "data": {"transactionHash": "0x" + "ab" * 32, "orderId": "o1"},
                    }
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            time.sleep(0.9)
        finally:
            A._jsonrpc = orig
            A.RECEIPT_POLL_TIMEOUT_S, A.RECEIPT_POLL_INTERVAL_S = to, iv
        leg = A.STORE.timeline("run-ri")["legs"][0]
        self.assertIsNone(leg["hkL3Ms"], "transactionHash 不匹配的回执不得 settle")
        self.assertEqual(leg["incomplete"], "receipt poll timeout")


# ── R25：Store 有界 retention ──


class TestR25BoundedStore(unittest.TestCase):
    def setUp(self):
        fresh()

    def _mk_run(self, rid):
        A.STORE.mark_open(rid)
        A.addons[0].request(
            FakeFlow(
                "web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}"
            )
        )
        A.STORE.mark_close(rid)

    def test_bounded_retention_with_gone_marker(self):
        """R25：marks/legs/events 有界——超 retention 的已完成 run 回收，timeline
        返回明确 gone 标记而非空完整 timeline。"""
        orig_n = A.RETENTION_RUNS
        A.RETENTION_RUNS = 3
        try:
            for i in range(6):
                self._mk_run(f"run-rr{i}")
            # 保留最近 3 个已完成 run（rr3/rr4/rr5）；rr0/rr1/rr2 依序回收
            # （prune 在 mark_open 触发，rr2 在最后一次 open 时恰好仍是倒数第 4 个——
            # 保留窗为 rr3..rr5，故 gone 的是 rr0..rr2 中最老两个 + 再开一个触发）
            self._mk_run("run-rr6")
            self.assertTrue(
                A.STORE.timeline("run-rr0").get("gone"), "最老 run 须标 gone"
            )
            self.assertTrue(A.STORE.timeline("run-rr2").get("gone"))
            self.assertIsNone(A.STORE.timeline("run-rr6").get("gone"))
            self.assertEqual(
                len(A.STORE.timeline("run-rr6")["legs"]), 1, "最近 run 数据完整"
            )
            # 未见过的 run：保持空 timeline 形状（向后兼容），不标 gone
            tl = A.STORE.timeline("run-never")
            self.assertIsNone(tl.get("gone"))
            self.assertEqual(tl["legs"], [])
        finally:
            A.RETENTION_RUNS = orig_n

    def test_retention_pins_active_poller(self):
        """R25：有活动 poller 的腿 pin 住不回收；poller 结束后可被回收。"""
        orig_n = A.RETENTION_RUNS
        A.RETENTION_RUNS = 1
        try:
            A.STORE.mark_open("run-pin")
            leg = A.STORE.new_leg("run-pin", "okx", "bsc", {"t": 1.0, "tw": "x"})
            leg["receiptPolling"] = True  # 模拟 inflight poller
            A.STORE.mark_close("run-pin")
            for i in range(3):
                self._mk_run(f"run-q{i}")
            self.assertIsNone(
                A.STORE.timeline("run-pin").get("gone"), "活动 poller 腿须 pin 住"
            )
            leg["receiptPolling"] = False  # poller 结束
            self._mk_run("run-q3")
            self.assertTrue(
                A.STORE.timeline("run-pin").get("gone"), "poller 结束后可回收"
            )
        finally:
            A.RETENTION_RUNS = orig_n


# ── R07①：padre 成功/hash/id 必须同一 DONE 节点（跨节点拼接拒收）──


class TestR07SameEntryPadre(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_padre_hash_from_done_node_not_sibling(self):
        """合成帧 done:{DONE,txnHash=B,creationTime=now} + 兄弟 other:{txnHash=A}：
        成功判定节点的 hash 是 B——腿 hash 与 poller 目标都必须是 B（bug：ws_ids 整帧
        深度遍历先撞见兄弟节点的 A 并挂载，成功节点却是 B → 跨交易拼接出 L1a'）。
        R07 加严：B 还须正向匹配请求/响应建立的独立锚（响应抽取 txnHash=B）。"""
        import msgpack

        hb = "0x" + "cd" * 32
        ha = "0x" + "ef" * 32
        polled = []
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: polled.append(a)
        try:
            padre_sign_leg("run-p7", anchor_hash=hb)  # r8：锚注入（生产无 Padre 锚源）
            frame = msgpack.packb(
                [
                    373,
                    200,
                    {
                        "done": {
                            "txnStatus": "DONE",
                            "txnHash": hb,
                            "creationTime": int(time.time() * 1000),
                        },
                        "other": {"txnHash": ha},
                    },
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", frame))
            time.sleep(0.1)
        finally:
            A._poll_receipt = orig
        leg = A.STORE.timeline("run-p7")["legs"][0]
        self.assertIsNotNone(
            leg["hkL1aMs"], "DONE 节点同节点锚匹配 hash+新鲜时间戳 → 成功"
        )
        self.assertEqual(
            leg["txHash"],
            "0xcdcdcdcd…cdcdcd",
            "hash 必须取自 DONE 节点本身，不得跨节点拼接",
        )
        self.assertEqual(len(polled), 1)
        self.assertEqual(polled[0][3], hb, "receipt poller 必须轮询 DONE 节点的 hash")

    def test_padre_no_done_node_no_ids(self):
        """无 DONE 节点的帧不提供任何 id/hash（含同层 orderId/hash）——非 DONE 帧
        的 hash 不得挂载、不得触发 receipt 轮询。"""
        import msgpack

        padre_sign_leg("run-p7b")
        frame = msgpack.packb(
            [
                373,
                200,
                {
                    "txnStatus": "FILLED",
                    "txnHash": "0x" + "55" * 32,
                    "orderId": "po-1",
                    "creationTime": int(time.time() * 1000),
                },
            ]
        )
        self.assertEqual(
            A._padre_ws_ids(frame),
            {},
            "非 DONE 帧不提供任何 id/hash（含同层 orderId/hash）",
        )
        A.addons[0].websocket_message(ws_frame("backend3.padre.gg", frame))
        leg = A.STORE.timeline("run-p7b")["legs"][0]
        self.assertIsNone(leg["hkL1aMs"])
        self.assertIsNone(leg["txHash"], "非 DONE 帧的 hash 不得挂载")

    def test_padre_done_without_anchor_rejected(self):
        """R07 加严负例：腿无独立锚（响应未抽取到 id）——哪怕 DONE 帧同节点带合法
        hash + 新鲜时间戳也不得产 L1a'、不得挂载 hash、不得起 receipt 轮询
        （帧自带 id 先写腿再自证不算数；缺锚 → 缺失 HK 成功/hash 证据）。"""
        import msgpack

        polled = []
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: polled.append(a)
        try:
            padre_sign_leg("run-p7c")  # 真实 Turnkey 响应 = 无锚（生产路径）
            frame = msgpack.packb(
                [
                    373,
                    200,
                    {
                        "txnStatus": "DONE",
                        "txnHash": "0x" + "ab" * 32,
                        "creationTime": int(time.time() * 1000),
                    },
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", frame))
            time.sleep(0.1)
        finally:
            A._poll_receipt = orig
        leg = A.STORE.timeline("run-p7c")["legs"][0]
        self.assertIsNone(leg["hkL1aMs"], "无锚 DONE 不得算成功")
        self.assertIsNone(leg["txHash"], "无锚帧 hash 不得挂载")
        self.assertEqual(polled, [], "无锚帧不得触发 receipt 轮询")

    def test_padre_done_anchor_mismatch_rejected(self):
        """R07 加严负例：锚=H1 的腿收到 H2 的新鲜 DONE——关联门拒收：不得算成功、
        不得覆盖锚 hash；poller 始终只轮询锚锁定的 H1。"""
        import msgpack

        h1 = "0x" + "ab" * 32
        h2 = "0x" + "cd" * 32
        polled = []
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: polled.append(a)
        try:
            leg_int = padre_sign_leg(
                "run-p7d", anchor_hash=h1
            )  # r8：锚注入（生产无 Padre 锚源）
            # 锚注入不经 response() 的闩锁——按 R08 由 HTTP 入口同款闩锁起 poller（轮询锚 hash）
            ph = A.STORE.claim_receipt_poll(leg_int)
            if ph:
                A._poll_receipt(
                    "run-p7d", leg_int, leg_int.get("chain"), ph, A._jsonrpc
                )
            frame = msgpack.packb(
                [
                    373,
                    200,
                    {
                        "txnStatus": "DONE",
                        "txnHash": h2,
                        "creationTime": int(time.time() * 1000),
                    },
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", frame))
            time.sleep(0.1)
        finally:
            A._poll_receipt = orig
        leg = A.STORE.timeline("run-p7d")["legs"][0]
        self.assertIsNone(leg["hkL1aMs"], "锚不匹配的新鲜 DONE 不得算成功")
        self.assertEqual(leg["txHash"], "0xabababab…ababab", "冲突帧不得覆盖锚 hash")
        self.assertEqual(len(polled), 1)
        self.assertEqual(polled[0][3], h1, "poller 只轮询锚锁定的 hash")


# ── R07②：binance 同 entry 多 hash 字段归一不一致 → 整帧拒收 ──


class TestR07BinanceHashConsistency(unittest.TestCase):
    PO = "/bapi/defi/v2/private/wallet-direct/web-dex/place-order"

    def setUp(self):
        fresh()

    def _fin(self, oid, cid, **content_kw):
        c = {"status": "FINISHED", "orderId": oid, "clientOrderId": cid}
        c.update(content_kw)
        return ws_frame(
            "web3-stream.binance.com",
            json.dumps(
                {"stream": "w3pc:x", "data": {"bizKey": "DEX_ALL_ORDER", "content": c}}
            ),
        )

    def test_same_entry_hash_mismatch_rejects_whole_frame(self):
        """同一 content entry orderTxId=A/txHash=B 归一不一致 → 整帧拒收（hash 不挂载、
        FINISHED 不算成功、不起 receipt 轮询）——与 scripts/lib/binance-ws.mjs
        anchorMatchVerdict/extractOrderHistoryHash 的同节点归一 fail-closed 同律。"""
        A.STORE.mark_open("run-b7")
        rpc_calls = []
        orig = A._jsonrpc
        A._jsonrpc = lambda *a, **k: rpc_calls.append(a) and None
        try:
            f = FakeFlow(
                "web3.binance.com",
                self.PO,
                "POST",
                req_body=json.dumps({"clientOrderId": "c7", "chain": "BSC"}),
                resp_body=json.dumps(
                    {
                        "code": "000000",
                        "data": {"orderId": "oid-7", "clientOrderId": "c7"},
                    }
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            A.addons[0].websocket_message(
                self._fin(
                    "oid-7", "c7", orderTxId="0x" + "aa" * 32, txHash="0x" + "bb" * 32
                )
            )
            time.sleep(0.3)
            leg = A.STORE.timeline("run-b7")["legs"][0]
            self.assertIsNone(
                leg["txHash"], "归一不一致帧的 hash 不得挂载（bug：先选 orderTxId=A）"
            )
            self.assertIsNone(leg["hkL1aMs"], "归一不一致帧不得算成功")
            self.assertEqual(rpc_calls, [], "整帧拒收——不得起 receipt 轮询")
            # 正向控制：同 entry 多 hash 字段归一一致（大小写变体同值）→ 采纳+成功+轮询
            A._jsonrpc = lambda url, m, p, timeout=10: {
                "status": "0x1",
                "blockNumber": "0x1",
                "blockHash": "0x" + "99" * 32,
                "transactionHash": p[0],
            }
            A.addons[0].websocket_message(
                self._fin(
                    "oid-7",
                    "c7",
                    orderTxId="0x" + "cc" * 32,
                    txHash="0x" + "cC" * 16 + "cc" * 16,
                )
            )
            time.sleep(0.3)
        finally:
            A._jsonrpc = orig
        leg = A.STORE.timeline("run-b7")["legs"][0]
        self.assertIsNotNone(leg["hkL1aMs"], "归一一致帧正常采纳")
        self.assertIsNotNone(leg["hkL3Ms"], "归一一致帧 hash → receipt 轮询")


# ── R09：建腿原子临界区（rid 选取+开窗复验+建腿同锁）──


class TestR09AtomicLegCreation(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_leg_creation_rejected_after_close(self):
        """hook 解析期间窗口被关（模拟控制线程 interleave）——关窗后到达的下单请求
        一律拒绝：不得给已关窗 run 建新腿，并计诊断计数。"""
        A.STORE.mark_open("run-r9")
        orig = A.RULES["okx"]["extract_chain"]

        def closing_extract(b):
            A.STORE.mark_close("run-r9")  # 控制线程在 get_text/解析期间关窗
            return "bsc"

        A.RULES["okx"]["extract_chain"] = closing_extract
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
            )
            A.addons[0].request(f)
        finally:
            A.RULES["okx"]["extract_chain"] = orig
        self.assertEqual(A.STORE.timeline("run-r9")["legs"], [], "关窗后不得创建新腿")
        self.assertEqual(A.STORE.diag.get("orderReqNoWindow"), 1, "拒绝须计诊断计数")

    def test_inflight_request_rejected_when_window_replaced(self):
        """R09 二轮（r4）：hook 入口捕获不可变窗口身份（runId+epoch），解析后只复验——
        解析期间旧窗被新窗顶掉 → 该请求一律拒绝（绝不重新选窗、不得借新窗建腿）；
        新窗只接纳其后到达的请求。"""
        A.STORE.mark_open("run-r9a")
        orig = A.RULES["okx"]["extract_chain"]

        def swapping_extract(b):
            A.STORE.mark_open("run-r9b")  # 新窗顶旧窗（旧窗关闭+冻结）
            return "bsc"

        A.RULES["okx"]["extract_chain"] = swapping_extract
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
            )
            A.addons[0].request(f)
        finally:
            A.RULES["okx"]["extract_chain"] = orig
        self.assertEqual(
            A.STORE.timeline("run-r9a")["legs"], [], "旧窗（已关）不得接新腿"
        )
        self.assertEqual(
            A.STORE.timeline("run-r9b")["legs"], [], "失效请求不得借新窗建腿"
        )
        self.assertEqual(A.STORE.diag.get("orderReqNoWindow"), 1, "拒绝须计诊断计数")
        # 新窗开后到达的请求正常入窗
        A.addons[0].request(
            FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
            )
        )
        self.assertEqual(
            len(A.STORE.timeline("run-r9b")["legs"]), 1, "新窗只接纳其后到达的请求"
        )

    def test_same_runid_reopen_invalidates_inflight_request(self):
        """R09 二轮（r4）：同 runId 关窗重开 → window_epoch+1——旧窗身份捕获的
        在飞请求解析后复验 epoch 失败，不得向重开后的窗建腿；重开后的新请求正常。"""
        A.STORE.mark_open("run-r9c")
        orig = A.RULES["okx"]["extract_chain"]

        def reopen_extract(b):
            A.STORE.mark_close("run-r9c")
            A.STORE.mark_open("run-r9c")  # 同 runId 重开 → epoch 递增
            return "bsc"

        A.RULES["okx"]["extract_chain"] = reopen_extract
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
            )
            A.addons[0].request(f)
        finally:
            A.RULES["okx"]["extract_chain"] = orig
        self.assertEqual(
            A.STORE.timeline("run-r9c")["legs"],
            [],
            "旧 epoch 捕获的请求不得借重开窗建腿",
        )
        self.assertEqual(
            A.STORE.diag.get("orderReqNoWindow"), 1, "epoch 失效拒绝须计诊断计数"
        )
        A.addons[0].request(
            FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
            )
        )
        self.assertEqual(
            len(A.STORE.timeline("run-r9c")["legs"]), 1, "重开后到达的请求正常入窗"
        )


# ── R18：热重载跨实例 Store 交接（dropped 标记 + health 暴露）──


class TestR18StoreHandover(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_takeover_marks_dropped_runs(self):
        """旧实例活动 run 不随热重载交接——新实例对「曾存在但本地没有」的 run 须标
        gone+droppedInReload（区别于 retention 回收与从未见过）；/health 暴露接管事实。"""
        code, _ = _http_json("POST", "http://127.0.0.1:8072/mark", {"runId": "run-ho1"})
        self.assertEqual(code, 200)
        A.addons[0].request(
            FakeFlow(
                "web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}"
            )
        )
        self.assertEqual(len(A.STORE.timeline("run-ho1")["legs"]), 1)
        # 模拟热重载：注册表留下旧实例（不同 instanceId）的 knownRuns；新实例 = 空 Store
        reg = A._ctrl_registry()
        reg["knownRuns"] = {
            "instanceId": "old-instance-x",
            "runs": ["run-ho1"],
            "at": "t",
        }
        fresh()
        A._start_ctrl()  # 接管：停旧控制面 + rebind + 捕获 droppedRuns
        try:
            tl = A.STORE.timeline("run-ho1")
            self.assertTrue(tl.get("gone"), "旧实例 run 应标 gone")
            self.assertTrue(
                tl.get("droppedInReload"),
                "须区分 dropped（重载丢失）与从未见过/retention 回收",
            )
            self.assertIsNone(
                A.STORE.timeline("run-never").get("droppedInReload"),
                "从未见过的 run 不标 dropped",
            )
            code, body = _http_json("GET", "http://127.0.0.1:8072/health")
            self.assertEqual(code, 200)
            tk = body.get("takeover")
            self.assertTrue(
                tk and tk.get("droppedRuns") >= 1,
                "/health 须暴露「接管自旧实例，N 个 run 被丢弃」",
            )
            self.assertIn("run-ho1", tk.get("runIds") or [])
        finally:
            reg["takeover"] = None  # 不污染后续测试


# ── R20：gmgn https-warm 须真 keep-alive 热样本（与 EU httpsWarmRtt 同口径）──


class TestR20GmgnWarmProbe(unittest.TestCase):
    def test_https_warm_keepalive_second_request_not_halved(self):
        """同一 keep-alive 连接预热 1 次 + 第 2 次热请求整 RTT（ms=rttMs 不减半）——
        此前 urllib 单次冷连接请求冒充 https-warm，名不副实。"""
        import time as _t

        class FakeConn:
            instances = 0

            def __init__(self, host, timeout=None):
                FakeConn.instances += 1
                self.requests = 0

            def request(self, method, path, headers=None):
                self.requests += 1
                _t.sleep(0.1)

            def getresponse(self):
                return types.SimpleNamespace(read=lambda *a: b"{}")

            def close(self):
                pass

        FakeConn.instances = 0
        holder = {}

        def factory(host, timeout=None):
            c = FakeConn(host, timeout=timeout)
            holder["conn"] = c
            return c

        r = A._probe_https_warm(
            "gmgn.ai", "/defi/quotation/v1/chains", conn_cls=factory
        )
        self.assertIsNotNone(r)
        self.assertEqual(r["method"], "https-warm")
        self.assertEqual(FakeConn.instances, 1, "预热+热样本须同一连接")
        self.assertEqual(
            holder["conn"].requests, 2, "1 预热 + 1 热样本（EU httpsWarmRtt 同口径）"
        )
        self.assertEqual(r["ms"], r["rttMs"], "https-warm 整 RTT 不减半")
        self.assertGreaterEqual(
            r["rttMs"], 80, "单次 0.1s → 热样本 ~100ms；减半/冷样本口径给不出"
        )


# ── R21/R29：timeline 方法版本 + 采集环境身份（vantage 推导）──


class TestR21R29TimelineIdentity(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_timeline_method_and_identity(self):
        """timeline 自带 method=hook-observed@v2 + 五件采集环境身份（vantage/
        instanceId/addonVersion/mitmproxyVersion/pythonVersion——client
        hkTimingEnvironment 取 timeline 优先）；vantage 由 /egress 实测 countryCode
        推导，未知不发明（unknown-proxy），timeline 拉取路径不得为打标签发网。"""
        import platform as _pf

        orig_get = A.get_egress
        A.get_egress = lambda: (_ for _ in ()).throw(
            AssertionError("timeline 不得为 vantage 发网")
        )
        try:
            A.STORE.mark_open("run-id1")
            tl = A.STORE.timeline("run-id1")
            self.assertEqual(tl["method"], "hook-observed@v2")
            self.assertEqual(tl["instanceId"], A.INSTANCE_ID)
            self.assertEqual(tl["addonVersion"], A.ADDON_VERSION)
            self.assertEqual(
                tl["pythonVersion"],
                _pf.python_version(),
                "与 /health build manifest 同源",
            )
            self.assertEqual(
                tl["mitmproxyVersion"],
                A._mitmproxy_version(),
                "键必须存在（离线环境值可为 null）",
            )
            self.assertEqual(
                tl["vantage"], "unknown-proxy", "无实测 egress → unknown-proxy"
            )
            A._EGRESS_CACHE["data"] = {"countryCode": "SG", "label": "Singapore"}
            A._EGRESS_CACHE["at"] = time.monotonic()
            self.assertEqual(
                A.STORE.timeline("run-id1")["vantage"],
                "sg-proxy",
                "实测 countryCode → 小写-proxy",
            )
            # gone 响应同样带身份字段
            A.STORE.gone.append("run-gone1")
            gl = A.STORE.timeline("run-gone1")
            self.assertEqual(gl["method"], "hook-observed@v2")
            self.assertEqual(gl["vantage"], "sg-proxy")
            self.assertEqual(gl["pythonVersion"], _pf.python_version())
            self.assertIn("mitmproxyVersion", gl)
        finally:
            A.get_egress = orig_get
            A._EGRESS_CACHE["data"] = None
            A._EGRESS_CACHE["at"] = 0

    def test_latency_vantage_derived_from_egress(self):
        """/latency vantage 不再硬编码 hk-local——由 /egress countryCode 推导。"""
        orig_get = A.get_egress
        saved = {}
        for fn in (
            "_probe_https_warm",
            "_probe_okx_ws",
            "_probe_padre_ws",
            "_probe_http_ping",
            "_probe_fomo_ws",
        ):
            saved[fn] = getattr(A, fn)
            setattr(A, fn, lambda *a, **k: None)
        try:
            A.get_egress = lambda: {"countryCode": "HK", "label": "Hong Kong"}
            self.assertEqual(A._collect_latency()["vantage"], "hk-proxy")
            A.get_egress = lambda: None
            self.assertEqual(A._collect_latency()["vantage"], "unknown-proxy")
        finally:
            A.get_egress = orig_get
            for fn, v in saved.items():
                setattr(A, fn, v)

    def test_egress_country_code_cached(self):
        """get_egress 必须缓存 countryCode（vantage 推导源；文档保留网段地址）。"""

        class R:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps(
                    {
                        "status": "success",
                        "query": "203.0.113.7",
                        "country": "Hong Kong",
                        "countryCode": "HK",
                        "regionName": "HK",
                        "city": "HK",
                        "isp": "doc-test-net",
                    }
                ).encode()

        orig = A.urllib.request.urlopen
        A.urllib.request.urlopen = lambda *a, **k: R()
        A._EGRESS_CACHE["data"] = None
        A._EGRESS_CACHE["at"] = 0
        try:
            eg = A.get_egress()
            self.assertEqual(eg["countryCode"], "HK")
            self.assertEqual(A._vantage(), "hk-proxy")
        finally:
            A.urllib.request.urlopen = orig
            A._EGRESS_CACHE["data"] = None
            A._EGRESS_CACHE["at"] = 0


class TestV1040EgressRefreshInsideTtl(unittest.TestCase):
    """v10.40：后台续期必须在缓存 TTL 内落地（2026-11-30 同进程 SG 出口不变却两次
    unknown-proxy——旧循环每 TTL 一次、失败后整轮过期）。假时钟 + 注入 sleep + urlopen 桩，
    不发网、不真睡、不改全局 time。"""

    SG = {
        "status": "success",
        "query": "203.0.113.9",
        "country": "Singapore",
        "countryCode": "SG",
        "regionName": "Central",
        "city": "Singapore",
        "isp": "doc-test-net",
    }

    def setUp(self):
        self.clock = [1000.0]
        self.fetches = []  # 每次 urlopen 的假时钟时刻
        self.outcomes = []  # 依次消费：True=success / "fail"=status 非 success / 其它=抛超时
        self.sleeps = []
        test = self

        class R:
            def __init__(self, body):
                self.body = body

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps(self.body).encode()

        def fake_urlopen(*a, **k):
            # Only the egress lookup is this test's: stray daemon receipt pollers left by earlier tests also reach
            # urlopen through _jsonrpc and must not count as fetches (they made this test flaky).
            req = a[0] if a else k.get("url")
            if "ip-api.com" not in str(getattr(req, "full_url", req)):
                raise OSError("network disabled in test")
            test.fetches.append(test.clock[0])
            outcome = test.outcomes.pop(0) if test.outcomes else True
            if outcome is True:
                return R(test.SG)
            if outcome == "fail":
                return R({"status": "fail", "message": "quota"})
            raise OSError("timeout")

        for p in (
            patch.object(A, "_egress_now", lambda: self.clock[0]),
            patch.object(A.urllib.request, "urlopen", fake_urlopen),
        ):
            p.start()
            self.addCleanup(p.stop)
        saved = (dict(A._EGRESS_CACHE), A._EGRESS_REFRESH_EPOCH)
        A._EGRESS_CACHE["data"] = None
        A._EGRESS_CACHE["at"] = 0

        def restore():
            A._EGRESS_CACHE.clear()
            A._EGRESS_CACHE.update(saved[0])
            A._EGRESS_REFRESH_EPOCH = saved[1]

        self.addCleanup(restore)
        self.vantage_at = {}  # sleep 途中按假时钟采样的 timeline vantage

    def run_loop(self, sleeps, probe=()):
        """跑 refresh 循环直到 sleeps 次 sleep；每次 sleep 推进假时钟，并在途中探 vantage。"""
        A._EGRESS_REFRESH_EPOCH += 1
        epoch = A._EGRESS_REFRESH_EPOCH
        test = self

        def fake_sleep(seconds):
            start = test.clock[0]
            test.sleeps.append(seconds)
            for t in probe:
                if start <= t < start + seconds:
                    test.clock[0] = t
                    test.vantage_at[t] = A._vantage()
            test.clock[0] = start + seconds
            if len(test.sleeps) >= sleeps:
                A._EGRESS_REFRESH_EPOCH += 1  # 换代 → 循环退出

        A._egress_refresh_loop(epoch, sleep=fake_sleep)

    def test_success_schedules_next_refresh_before_expiry(self):
        self.run_loop(3)
        self.assertEqual(self.sleeps, [A._EGRESS_REFRESH_S] * 3)
        self.assertLess(A._EGRESS_REFRESH_S, A._EGRESS_TTL_S, "续期周期必须短于 TTL")
        self.assertEqual(self.fetches, [1000.0, 1300.0, 1600.0], "每 TTL/2 真实发网（不被新鲜缓存短路）")
        self.assertEqual(A._EGRESS_CACHE["at"], 1600.0)

    def test_vantage_fresh_across_old_cycle_boundary(self):
        # 旧缺口：t0+600..t0+600+取数耗时 缓存已过期。新周期下边界前后 vantage 都由新鲜缓存推导。
        probe = (1000.0, 1299.0, 1599.0, 1600.0, 1601.0, 1899.0, 2199.0)
        self.run_loop(4, probe=probe)
        self.assertEqual(self.vantage_at, {t: "sg-proxy" for t in probe})

    def test_failure_retries_short_and_recovers(self):
        self.outcomes = [True, "timeout", "fail", True]
        self.run_loop(4, probe=(1599.0, 1650.0))
        self.assertEqual(
            self.sleeps,
            [A._EGRESS_REFRESH_S, A._EGRESS_RETRY_S, A._EGRESS_RETRY_S, A._EGRESS_REFRESH_S],
        )
        self.assertEqual(self.fetches, [1000.0, 1300.0, 1330.0, 1360.0])
        self.assertEqual(A._EGRESS_CACHE["at"], 1360.0, "恢复后 at 前移")
        self.assertGreater(A._EGRESS_RETRY_S, 0, "无忙等")
        self.assertEqual(self.vantage_at, {1599.0: "sg-proxy", 1650.0: "sg-proxy"})

    def test_persistent_failure_still_expires_to_unknown(self):
        self.outcomes = [True] + ["timeout"] * 30
        probe = (1599.0, 1600.0, 1700.0)
        self.run_loop(25, probe=probe)
        self.assertTrue(all(s == A._EGRESS_RETRY_S for s in self.sleeps[1:]))
        self.assertEqual(
            self.vantage_at,
            {1599.0: "sg-proxy", 1600.0: "unknown-proxy", 1700.0: "unknown-proxy"},
            "读侧不放宽：超过 TTL 不沿用旧值",
        )

    def test_empty_cache_unknown_and_timeline_never_fetches(self):
        def boom(*a, **k):
            raise AssertionError("timeline 不得为 vantage 发网")

        with patch.object(A, "_refresh_egress", boom), patch.object(A, "get_egress", boom):
            self.assertEqual(A._vantage(), "unknown-proxy", "空缓存（c9tar）→ unknown-proxy")
            self.assertEqual(A._collection_identity()["vantage"], "unknown-proxy")
            A._EGRESS_CACHE["data"] = {"countryCode": "SG"}
            A._EGRESS_CACHE["at"] = self.clock[0]
            self.assertEqual(A._collection_identity()["vantage"], "sg-proxy")
        self.assertEqual(self.fetches, [])


# ── R22：fomo 预览腿 anchorRole + attempted 口径 + 单窗预算 ──


class TestR22PreviewRoleAndBudgets(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_fomo_preview_leg_not_attempted_until_executed(self):
        """v3 preview 永不计单；首个 execution transport 是锚，近端 fanout 不重复计单。"""
        A.STORE.mark_open("run-fp", manifest={"rounds": 1})
        rid = "0x" + "9a" * 32
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        try:
            for _ in range(2):
                fomo_preview(relay=rid)
            tl = A.STORE.timeline("run-fp")
            self.assertEqual(tl["counts"]["attempted"], 0)
            previews = [x for x in tl["legs"] if x["platform"] == "fomo"]
            self.assertTrue(previews and all(x.get("anchorRole") == "preview" for x in previews))
            self.assertEqual(len(tl["legs"]), 3, "2 preview + 1 manifest 占位")
            fomo_sign()
            fomo_execution()
            fomo_execution("sender.helius-rpc.com", "/fast?api-key=synthetic-not-retained")
            self.assertEqual(len(A.STORE.legs["run-fp"]), 3, "Jito+Helius = 同一执行观察")
            fomo_subscribe(rid)
            fomo_status(rid, "success", "0x" + "12" * 32)
            time.sleep(0.3)
        finally:
            A._jsonrpc = orig
        tl = A.STORE.timeline("run-fp")
        self.assertEqual(tl["counts"]["attempted"], 1)
        self.assertEqual(tl["counts"]["observed"], 1)
        exec_legs = [x for x in tl["legs"] if x.get("anchorRole") == "order"]
        self.assertEqual(len(exec_legs), 1)
        self.assertEqual(exec_legs[0]["orderRequestSource"], "fomo-privy-sign")
        self.assertIsNotNone(exec_legs[0]["hkL1aMs"])
        self.assertEqual(len(tl["legs"]), 3, "2 preview + 1 execution；占位被消费")

    def test_production_leg_budget_is_400(self):
        """v10.52: the production budget keeps exactly 400 legs and counts the 401st as dropped."""
        A.STORE.mark_open("run-full")
        for _ in range(401):
            A.addons[0].request(FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST", "{}"))
        tl = A.STORE.timeline("run-full")
        self.assertEqual(len(tl["legs"]), 400)
        self.assertEqual((tl.get("overflow") or {}).get("legs"), 1)

    def test_window_budgets_legs_and_events(self):
        """单 run 腿/事件预算——超限截断并标 overflow（内存有界；防预览风暴）。"""
        orig_l, orig_e = A.MAX_LEGS_PER_RUN, A.MAX_EVENTS_PER_RUN
        try:
            A.MAX_LEGS_PER_RUN, A.MAX_EVENTS_PER_RUN = 3, 100
            A.STORE.mark_open("run-bud")
            for _ in range(5):
                A.addons[0].request(
                    FakeFlow(
                        "web3.okx.com",
                        "/priapi/v6/dx/trade/multi/broadcast",
                        "POST",
                        "{}",
                    )
                )
            tl = A.STORE.timeline("run-bud")
            self.assertEqual(len(tl["legs"]), 3, "腿按预算截断")
            self.assertEqual(
                (tl.get("overflow") or {}).get("legs"), 2, "超出腿数如实标 overflow"
            )
            A.MAX_LEGS_PER_RUN, A.MAX_EVENTS_PER_RUN = 100, 2
            A.STORE.mark_open("run-bud2")
            for _ in range(4):
                A.addons[0].request(
                    FakeFlow(
                        "web3.okx.com",
                        "/priapi/v6/dx/trade/multi/broadcast",
                        "POST",
                        "{}",
                    )
                )
            tl2 = A.STORE.timeline("run-bud2")
            self.assertEqual(
                (tl2.get("overflow") or {}).get("events"),
                2,
                "超出事件数如实标 overflow",
            )
        finally:
            A.MAX_LEGS_PER_RUN, A.MAX_EVENTS_PER_RUN = orig_l, orig_e


# ── R22 三轮：授权槽绑定 / unbound 诊断 / padre sign 角色 / 关窗缺失补写 ──


class TestR22SlotBinding(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_duplicate_same_order_request_merges_into_slot(self):
        """B/R22 复现：Binance/BSC 授权 1 槽、同订单两次 place-order 请求。
        旧→新断言映射（R22 四轮①，r6）：r5 时同单第二次请求落 unbound=1；r6 起
        正向同单（clientOrderId/orderId 匹配已绑槽腿）归入同一授权槽——重复请求标
        dup 诊断（round=None，不占新槽、不新增 attempted、不计 unbound），
        diag.orderReqDuplicate 计数。「身份缺失/冲突的重复保持 unbound 不猜」由
        TestR22OrderIdentityDedup 保留。安全性质不变：attempted 恒为 1。"""
        po = "/bapi/defi/v2/private/wallet-direct/web-dex/place-order"
        A.STORE.mark_open(
            "run-dup",
            manifest={
                "version": 1,
                "runId": "run-dup",
                "rounds": 1,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 1}],
            },
        )
        for _ in range(2):  # 同订单两次请求（产品重试/重复派发）
            f = FakeFlow(
                "web3.binance.com",
                po,
                "POST",
                req_body=json.dumps({"clientOrderId": "cid-dup", "chain": "BSC"}),
                resp_body=json.dumps(
                    {
                        "code": "000000",
                        "data": {"orderId": "oid-dup", "clientOrderId": "cid-dup"},
                    }
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
        tl = A.STORE.timeline("run-dup")
        self.assertEqual(
            tl["counts"],
            {"requested": 1, "attempted": 1, "observed": 0, "unbound": 0},
            "同单重复请求归入同一授权槽——不冒充第二次授权尝试（更早旧 bug：attempted=2）",
        )
        real = [x for x in tl["legs"] if x["anchorRole"] is not None]
        self.assertEqual(len(real), 2, "两条请求腿都留作证据")
        bound = [x for x in real if not x["dup"]]
        dup = [x for x in real if x["dup"]]
        self.assertEqual(len(bound), 1)
        self.assertEqual(
            bound[0]["round"],
            None,
            "r7：绑定只证明槽容量——授权轮号不由槽位序推导（null=未知）",
        )
        self.assertIsNotNone(bound[0]["observationIndex"], "到达序照常记录")
        self.assertIsNone(dup[0]["round"], "重复腿无授权轮次（不占新槽）")
        self.assertFalse(dup[0]["unbound"], "正向同单不是 unbound——是 dup 诊断")
        self.assertEqual(
            len([x for x in tl["legs"] if x["incomplete"] == "no-order-observed"]),
            0,
            "槽已被首请求消费——不再有缺失占位",
        )
        self.assertEqual(
            A.STORE.diag.get("orderReqDuplicate", 0), 1, "同单重复须留诊断计数"
        )
        self.assertEqual(
            A.STORE.diag.get("orderReqUnbound", 0), 0, "正向同单不再误记 unbound 诊断"
        )

    def test_unknown_chain_request_cannot_claim_chain_slot(self):
        """B/R22：chain 未知的请求不得吞掉某链的缺失占位（旧贪心配对会把 chain=None
        的腿配给任一 chain spec）。binance 授权 bsc/solana 各 1 槽，只来 1 个 chain
        不可解析的请求 → unbound 诊断，两个授权槽均保留缺失占位。"""
        po = "/bapi/defi/v2/private/wallet-direct/web-dex/place-order"
        A.STORE.mark_open(
            "run-uc",
            manifest={
                "version": 1,
                "runId": "run-uc",
                "rounds": 1,
                "legs": [
                    {"platform": "binance", "chain": "bsc", "rounds": 1},
                    {"platform": "binance", "chain": "solana", "rounds": 1},
                ],
            },
        )
        f = FakeFlow(
            "web3.binance.com",
            po,
            "POST",
            req_body=json.dumps({"clientOrderId": "cid-x"}),  # 无 chain 字段
            resp_body=json.dumps(
                {
                    "code": "000000",
                    "data": {"orderId": "oid-x", "clientOrderId": "cid-x"},
                }
            ),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        self.assertTrue(A.STORE.legs["run-uc"][0]["pendingBind"])
        A.STORE.mark_close("run-uc")
        tl = A.STORE.timeline("run-uc")
        self.assertEqual(
            tl["counts"],
            {"requested": 2, "attempted": 0, "observed": 0, "unbound": 1},
            "chain 未证明——不计任何链槽的 attempted",
        )
        ph = [x for x in tl["legs"] if x["incomplete"] == "no-order-observed"]
        self.assertEqual(len(ph), 2, "chain 未知的请求不得吞占位——两槽均如实缺失")
        self.assertEqual({x["chain"] for x in ph}, {"bsc", "solana"})

    def test_padre_sign_role_not_attempted_until_done(self):
        """B/R22：Padre sign_raw_payload 未证明与 order 一一对应——腿先标
        anchorRole=sign（不计 attempted、不占授权槽）；同 DONE 节点合法 hash +
        独立锚正向匹配 + 新鲜源时间 = 执行证据 → 原子晋升 order 并绑槽。"""
        import msgpack

        h = "0x" + "cd" * 32
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: (
            None
        )  # 本例不验 receipt——成功推送即 observed
        try:
            # r8：锚注入（生产今日无 Padre 锚源——真实 Turnkey 响应无身份，见 test_padre_msgpack_done）
            padre_sign_leg(
                "run-sign",
                anchor_hash=h,
                req_body=json.dumps({"data": {"chainId": "56"}}),
                manifest={
                    "version": 1,
                    "runId": "run-sign",
                    "rounds": 1,
                    "legs": [{"platform": "padre", "chain": "bsc", "rounds": 1}],
                },
            )
            tl0 = A.STORE.timeline("run-sign")
            self.assertEqual(
                tl0["legs"][0]["anchorRole"],
                "sign",
                "签名调用先标 sign（未证明一一对应 order）",
            )
            self.assertEqual(
                tl0["counts"],
                {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0},
                "sign 腿不计 attempted",
            )
            self.assertEqual(len(tl0["legs"]), 2, "sign 腿不消费槽位——缺失占位保留")
            frame = msgpack.packb(
                [
                    373,
                    200,
                    {
                        "txnStatus": "DONE",
                        "txnHash": h,
                        "creationTime": int(time.time() * 1000),
                    },
                ]
            )
            A.addons[0].websocket_message(ws_frame("backend3.padre.gg", frame))
        finally:
            A._jsonrpc = orig
        tl = A.STORE.timeline("run-sign")
        self.assertEqual(
            tl["counts"],
            {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0},
            "DONE 执行证据落地后计 1 次下单",
        )
        leg = [x for x in tl["legs"] if x["anchorRole"] == "order"][0]
        self.assertEqual(
            leg["round"],
            None,
            "r7：晋升绑槽不写授权轮号（到达序≠授权轮；唯一关联由 EU 侧回配 authorizedRound）",
        )
        self.assertFalse(leg["unbound"])
        self.assertEqual(len(tl["legs"]), 1, "晋升消费槽位——占位归零")
        self.assertIsNotNone(leg["hkL1aMs"])

    def test_padre_sign_without_done_gets_no_execution_proof(self):
        """sign 腿始终无 DONE 执行证据 → 关窗后 incomplete=no-execution-proof，
        授权槽占位保留（no-order-observed），attempted 恒 0。"""
        padre_sign_leg(
            "run-sx",
            manifest={
                "version": 1,
                "runId": "run-sx",
                "rounds": 1,
                "legs": [{"platform": "padre", "chain": "bsc", "rounds": 1}],
            },
        )
        A.STORE.mark_close("run-sx")
        tl = A.STORE.timeline("run-sx")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0}
        )
        sign_leg = tl["legs"][0]
        self.assertEqual(sign_leg["anchorRole"], "sign")
        self.assertEqual(
            sign_leg["incomplete"],
            "no-execution-proof",
            "无执行证据的 sign 腿关窗后须如实标注（旧 bug：incomplete=null）",
        )
        self.assertEqual(
            tl["legs"][1]["incomplete"], "no-order-observed", "授权槽占位仍在"
        )

    def test_window_close_backfills_missing_states(self):
        """B/R22 复现②：关窗不补缺失状态（无结果腿 L1a/L3=null 而 incomplete=null）。
        现：关窗后 order 腿无成功观察 → no-success-observed；有成功无 receipt →
        no-receipt-observed；未晋升 preview 腿 → no-execution-proof。开窗中不补
        （仍在采集——incomplete=null 是正确的进行态）。"""
        A.STORE.mark_open(
            "run-ms",
            manifest={
                "version": 1,
                "runId": "run-ms",
                "rounds": 2,
                "legs": [{"platform": "okx", "chain": "bsc", "rounds": 2}],
            },
        )
        h1 = "0x" + "ab" * 32
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: None  # 无 receipt——poller 落空
        try:
            # 腿1：无任何结果
            A.addons[0].request(
                FakeFlow(
                    "web3.okx.com",
                    "/priapi/v6/dx/trade/multi/broadcast",
                    "POST",
                    req_body=json.dumps({"data": {"chainId": "56"}}),
                    resp_body="{}",
                )
            )
            # 腿2：有成功无 receipt
            f2 = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                req_body=json.dumps({"data": {"chainId": "56"}}),
                resp_body=json.dumps(
                    {"code": "0", "data": {"transactionHash": h1, "orderId": "o2"}}
                ),
            )
            A.addons[0].request(f2)
            A.addons[0].response(f2)
            A.addons[0].websocket_message(
                ws_frame(
                    "wsdexpri.okx.com",
                    json.dumps(
                        {
                            "arg": {"channel": "dex-swap-order-info"},
                            "data": {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "o2",
                                    "transactionHash": h1,
                                }
                            },
                        }
                    ),
                )
            )
            open_tl = A.STORE.timeline("run-ms")
            self.assertIsNone(
                open_tl["legs"][0]["incomplete"], "开窗中仍在采集——不补缺失状态"
            )
            A.STORE.mark_close("run-ms")
        finally:
            A._jsonrpc = orig
        tl = A.STORE.timeline("run-ms")
        self.assertEqual(
            tl["legs"][0]["incomplete"],
            "no-success-observed",
            "关窗后无结果腿须补 no-success",
        )
        self.assertEqual(
            tl["legs"][1]["incomplete"],
            "no-receipt-observed",
            "有成功无 receipt 须补 no-receipt",
        )
        self.assertIsNotNone(tl["legs"][1]["hkL1aMs"], "成功观察不受影响")
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 2, "observed": 1, "unbound": 0}
        )

    def test_unpromoted_preview_close_marked_no_execution_proof(self):
        """fomo 预览腿未获 Relay 执行证据 → 关窗后 no-execution-proof（含 F-SOL
        同链腿 known limitation 的如实出口）；预览仍不消费授权槽。"""
        A.STORE.mark_open(
            "run-pv",
            manifest={
                "version": 1,
                "runId": "run-pv",
                "rounds": 1,
                "legs": [{"platform": "fomo", "chain": "robinhood", "rounds": 1}],
            },
        )
        A.addons[0].request(
            FakeFlow("prod-api.fomo.family", "/swaps/v3", "POST", "", "{}")
        )
        A.STORE.mark_close("run-pv")
        tl = A.STORE.timeline("run-pv")
        self.assertEqual(tl["legs"][0]["anchorRole"], "preview")
        self.assertEqual(tl["legs"][0]["incomplete"], "no-execution-proof")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0}
        )
        self.assertEqual(
            tl["legs"][1]["incomplete"], "no-order-observed", "预览不占槽——占位保留"
        )

    def test_freeze_backfill_is_terminal(self):
        """关窗补写在输出层确定性成立：重复拉取一致；已有 incomplete（poll 失败写入）
        不被补写覆盖；内部腿态不被 timeline 修改（R25 pin 语义不受影响）。"""
        A.STORE.mark_open("run-tm", manifest={"rounds": 1})
        A.addons[0].request(
            FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                "{}",
                "{}",
            )
        )
        leg = A.STORE.legs["run-tm"][0]
        A._settle_incomplete(leg, "receipt poll timeout")  # 先写入的 poll 失败原因
        A.STORE.mark_close("run-tm")
        tl1 = A.STORE.timeline("run-tm")
        tl2 = A.STORE.timeline("run-tm")
        self.assertEqual(
            tl1["legs"][0]["incomplete"],
            "receipt poll timeout",
            "已有 incomplete 不被补写覆盖",
        )
        self.assertEqual(
            tl1["legs"][0]["incomplete"],
            tl2["legs"][0]["incomplete"],
            "重复拉取补写一致",
        )
        self.assertEqual(leg.get("incomplete"), "receipt poll timeout")
        # 对照：无既有 incomplete 的冻结腿补写在输出层，内部态不变
        A.STORE.mark_open("run-tm2")
        A.addons[0].request(
            FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                "{}",
                "{}",
            )
        )
        leg2 = A.STORE.legs["run-tm2"][0]
        A.STORE.mark_close("run-tm2")
        self.assertEqual(
            A.STORE.timeline("run-tm2")["legs"][0]["incomplete"], "no-success-observed"
        )
        self.assertIsNone(leg2.get("incomplete"), "输出层补写不改内部腿态")


# ── R24：块身份证据门（缺 blockHash/blockNumber/slot → L3 null + incomplete）──


class TestR24BlockIdentityGate(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_evm_receipt_missing_block_identity_incomplete(self):
        """EVM：status=1 + transactionHash 匹配但缺 blockHash/blockNumber = 证据不足
        ——L3 留 null + incomplete='receipt-missing-block-identity'（不猜）。"""
        A.STORE.mark_open("run-r24")
        orig = A._jsonrpc
        to, iv = A.RECEIPT_POLL_TIMEOUT_S, A.RECEIPT_POLL_INTERVAL_S
        A.RECEIPT_POLL_TIMEOUT_S = 1.0
        A.RECEIPT_POLL_INTERVAL_S = 0.1
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "transactionHash": p[0],
        }  # 无块身份
        try:
            f = FakeFlow(
                "web3.okx.com",
                "/priapi/v6/dx/trade/multi/broadcast",
                "POST",
                resp_body=json.dumps(
                    {
                        "code": "0",
                        "data": {"transactionHash": "0x" + "ab" * 32, "orderId": "o1"},
                    }
                ),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            time.sleep(0.6)
        finally:
            A._jsonrpc = orig
            A.RECEIPT_POLL_TIMEOUT_S, A.RECEIPT_POLL_INTERVAL_S = to, iv
        leg = A.STORE.timeline("run-r24")["legs"][0]
        self.assertIsNone(leg["hkL3Ms"], "缺块身份的 receipt 不得 settle L3")
        self.assertEqual(leg["incomplete"], "receipt-missing-block-identity")

    def test_sol_status_missing_slot_incomplete(self):
        """Sol：confirmed+err=null 但缺 slot = 缺块身份——同门。"""
        A.STORE.mark_open("run-r24s")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "value": [{"confirmationStatus": "confirmed", "err": None}]
        }  # 无 slot
        sig = "5" * 88
        try:
            f = FakeFlow(
                "gmgn.ai",
                "/tapi/v1/swap_batch_order",
                "POST",
                resp_body=json.dumps({"data": {"hash": sig, "orderId": "g1"}}),
            )
            A.addons[0].request(f)
            A.addons[0].response(f)
            time.sleep(0.6)
        finally:
            A._jsonrpc = orig
        leg = A.STORE.timeline("run-r24s")["legs"][0]
        self.assertIsNone(leg["hkL3Ms"], "缺 slot 的 Sol 状态不得 settle L3")
        self.assertEqual(leg["incomplete"], "receipt-missing-block-identity")


# ── P3 清理：padre 死分支 / _classify_ws 点边界 ──


class TestP3Cleanup(unittest.TestCase):
    def setUp(self):
        fresh()

    def test_padre_done_node_strict_only(self):
        """宽松终态词表（_PADRE_DONE_EQ/filled/completed/…）无生产调用且会让非 DONE
        帧冒充成功——已删除；_padre_done_node 只剩严格 txnStatus=='DONE'。"""
        node = A._padre_done_node({"txnStatus": "DONE", "txnHash": "0x" + "ab" * 32})
        self.assertIsNotNone(node)
        self.assertIsNone(
            A._padre_done_node({"orderStatus": "filled"}),
            "宽松词表反例：filled 不得当 DONE",
        )
        self.assertFalse(hasattr(A, "_PADRE_DONE_EQ"), "死词表已删除")
        with self.assertRaises(TypeError):
            A._padre_done_node({}, strict=False)  # 宽松分支参数已随死代码删除

    def test_classify_ws_dot_boundary(self):
        """_classify_ws = exact host 或 '.'+host 后缀边界——裸 endswith 会把
        notnbstream.binance.com 这类同后缀异主机误分类进 binance。"""
        self.assertIsNone(A._classify_ws("notnbstream.binance.com"), "无点边界误分类")
        self.assertIsNone(A._classify_ws("evilwsdexpri.okx.com"))
        self.assertEqual(A._classify_ws("nbstream.binance.com"), "binance")
        self.assertEqual(A._classify_ws("x.wsdexpri.okx.com"), "okx", "合法子域仍命中")


# ── §7.3：Padre fresh DONE 脱敏真实帧夹具（两路径区分 + 父/子时间字段 DONE 子树边界）──


class TestP3PadreFreshDoneFixture(unittest.TestCase):
    """§7.3 证据补足：按文档化的真实帧形状做脱敏离线夹具——msgpack _multiplex
    信封 [373, 200, payload]，payload[2] 即直接交易节点（runner-core.mjs 帧形状注释、
    docs/hk-proxy-timing.md「准确性硬门」）；重放帧时间字段 creationTime/firstUserClickMs
    见 k2x54 复盘。两道门各自独立、缺一不可：①请求/响应独立锚的 ID 正相关；
    ②同一 DONE 节点子树内的新鲜源时间。「时间兜底」路径不存在——无锚帧仅凭新鲜
    时间不得自证关联。父/子时间字段只在同一 DONE 节点子树内生效（根/父节点的
    新鲜 timestamp 不给 DONE 子树背书）。hash 全合成，无真实批数据。
    N=1 实批属另行授权采集，本夹具不覆盖。"""

    def setUp(self):
        fresh()
        self.polled = []
        self._orig_poll = A._poll_receipt
        A._poll_receipt = lambda *a, **k: self.polled.append(a)

    def tearDown(self):
        A._poll_receipt = self._orig_poll

    @staticmethod
    def _frame(payload):
        import msgpack

        return ws_frame("backend3.padre.gg", msgpack.packb([373, 200, payload]))

    @staticmethod
    def _open_leg(run, anchor_hash):
        """Turnkey sign 请求 + 真实形状响应（无锚）；anchor_hash 非空时直接注入独立锚
        （r8：生产今日无 Padre 锚源，注入只为覆盖 DONE 门边界）；None = 生产现状（无锚）。"""
        padre_sign_leg(run, anchor_hash=anchor_hash)

    def test_first_user_click_ms_fresh_accept_stale_reject(self):
        """k2x54 重放帧字段 firstUserClickMs 与 creationTime 同为新鲜源时间：
        锚正相关 + 新鲜 firstUserClickMs → 采纳；锚正相关 + 6.7h 前（fszyx 重放量级）
        → 拒（正相关不绕过陈旧门，两路径都过时间门）。"""
        h = "0x" + "ab" * 32
        now_ms = int(time.time() * 1000)
        # 锚正相关 + 陈旧 firstUserClickMs → 拒
        self._open_leg("run-f1", h)
        A.addons[0].websocket_message(
            self._frame(
                {
                    "txnStatus": "DONE",
                    "txnHash": h,
                    "firstUserClickMs": now_ms - 6.7 * 3600_000,
                }
            )
        )
        self.assertIsNone(
            A.STORE.timeline("run-f1")["legs"][0]["hkL1aMs"],
            "陈旧 firstUserClickMs 重放不得算成功",
        )
        A.STORE.mark_close("run-f1")
        # 锚正相关 + 新鲜 firstUserClickMs → 采纳
        self._open_leg("run-f2", h)
        A.addons[0].websocket_message(
            self._frame({"txnStatus": "DONE", "txnHash": h, "firstUserClickMs": now_ms})
        )
        leg = A.STORE.timeline("run-f2")["legs"][0]
        self.assertIsNotNone(leg["hkL1aMs"], "锚正相关+新鲜 firstUserClickMs 正常采纳")
        self.assertEqual(leg["txHash"], "0xabababab…ababab")

    def test_no_time_fallback_without_anchor(self):
        """「时间兜底」路径不存在的钉死：腿无独立锚（响应未抽取 id）——DONE 帧同节点
        合法 hash + 新鲜 firstUserClickMs 也整帧拒收；新鲜时间永不自证关联。"""
        self._open_leg("run-f3", None)
        now_ms = int(time.time() * 1000)
        A.addons[0].websocket_message(
            self._frame(
                {
                    "txnStatus": "DONE",
                    "txnHash": "0x" + "cd" * 32,
                    "firstUserClickMs": now_ms,
                }
            )
        )
        leg = A.STORE.timeline("run-f3")["legs"][0]
        self.assertIsNone(leg["hkL1aMs"], "无锚：新鲜时间兜底不得充关联")
        self.assertIsNone(leg["txHash"])
        self.assertEqual(self.polled, [], "无锚帧不得触发 receipt 轮询")

    def test_time_fields_scoped_to_done_subtree(self):
        """父/子时间字段只在同一 DONE 节点子树内生效：
        ①子生效——新鲜 creationTime 在 DONE 节点的嵌套子节点内 → 采纳；
        ②父不生效——DONE 子树无时间字段、仅根/父节点带新鲜 timestamp → 拒
        （根新 timestamp 不得给无源时间的 DONE 子树背书）。"""
        h = "0x" + "88" * 32
        now_ms = int(time.time() * 1000)
        # ①DONE 节点自身无时间字段、嵌套子节点 exec.creationTime 新鲜 → 采纳
        self._open_leg("run-f4", h)
        A.addons[0].websocket_message(
            self._frame(
                {"txnStatus": "DONE", "txnHash": h, "exec": {"creationTime": now_ms}}
            )
        )
        leg = A.STORE.timeline("run-f4")["legs"][0]
        self.assertIsNotNone(leg["hkL1aMs"], "DONE 子树内嵌套子节点的新鲜时间字段生效")
        A.STORE.mark_close("run-f4")
        # ②根节点新鲜 timestamp + DONE 子树全无时间字段 → 拒
        self._open_leg("run-f5", h)
        A.addons[0].websocket_message(
            self._frame(
                {"timestamp": now_ms, "sub": {"txnStatus": "DONE", "txnHash": h}}
            )
        )
        leg = A.STORE.timeline("run-f5")["legs"][0]
        self.assertIsNone(
            leg["hkL1aMs"], "DONE 子树外（根/父）的新鲜 timestamp 不得背书"
        )
        # 腿 txHash 是响应锚合法写入，不能据此区分帧挂载——「拒收帧不挂 hash」由
        # test_no_time_fallback_without_anchor（无锚腿）钉死

    def test_creation_time_seconds_epoch_converted(self):
        """creationTime 秒级 epoch（>1e9 且 <1e12）按 ×1000 归一——新鲜秒级帧正常采纳。"""
        h = "0x" + "99" * 32
        self._open_leg("run-f6", h)
        A.addons[0].websocket_message(
            self._frame(
                {"txnStatus": "DONE", "txnHash": h, "creationTime": int(time.time())}
            )
        )
        leg = A.STORE.timeline("run-f6")["legs"][0]
        self.assertIsNotNone(
            leg["hkL1aMs"], "秒级 epoch creationTime ×1000 后判新鲜 → 采纳"
        )


# ── R22 四轮（2026-09-07 r6）①：N>1 订单身份去重 ──


class TestR22OrderIdentityDedup(unittest.TestCase):
    """槽绑定先做订单身份去重：同 run 内与已绑槽腿 orderId/clientOrderId 正向匹配
    （至少一个共同身份键且全部共同键相等）的请求归入同一授权槽——dup 诊断，不占新槽、
    不新增 attempted、不计 unbound；不同订单各占其槽；身份缺失/冲突不猜（保持容量
    判定与 unbound 旧律）。旧→新映射：r5「同单重复 → unbound」→ r6「同单重复 → dup」
    （见 TestR22SlotBinding.test_duplicate_same_order_request_merges_into_slot）。"""

    PO = "/bapi/defi/v2/private/wallet-direct/web-dex/place-order"

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: None  # 不验 receipt——只考去重与槽位语义
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def _binance(self, cid=None, oid=None, chain="BSC"):
        req = {"chain": chain}
        if cid:
            req["clientOrderId"] = cid
        data = {}
        if oid:
            data["orderId"] = oid
        if cid:
            data["clientOrderId"] = cid
        f = FakeFlow(
            "web3.binance.com",
            self.PO,
            "POST",
            req_body=json.dumps(req),
            resp_body=json.dumps({"code": "000000", "data": data}) if data else "{}",
        )
        A.addons[0].request(f)
        A.addons[0].response(f)

    def _okx(self, oid, h):
        f = FakeFlow(
            "web3.okx.com",
            "/priapi/v6/dx/trade/multi/broadcast",
            "POST",
            req_body=json.dumps({"data": {"chainId": "56"}}),
            resp_body=json.dumps(
                {"code": "0", "data": {"transactionHash": h, "orderId": oid}}
            ),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)

    def test_n2_same_order_repeat_merges(self):
        """N=2 同订单请求两次：第二请求归入同一授权槽——attempted=1/unbound=0，
        第二槽保留为缺失占位（旧 bug：两请求占 round 1/2 两槽、attempted=2）。"""
        A.STORE.mark_open(
            "run-d2",
            manifest={
                "version": 1,
                "runId": "run-d2",
                "rounds": 2,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 2}],
            },
        )
        self._binance("cid-A", "oid-A")
        self._binance("cid-A", "oid-A")
        tl = A.STORE.timeline("run-d2")
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 1, "observed": 0, "unbound": 0}
        )
        internal = A.STORE.legs["run-d2"]
        self.assertEqual((internal[0]["slot"], internal[0]["round"]), (0, None))
        self.assertIsNone(internal[1]["slot"])
        self.assertTrue(internal[1]["dup"])
        self.assertEqual([x["round"] for x in tl["legs"][:2]], [None, None])
        self.assertTrue(tl["legs"][1]["dup"])
        self.assertFalse(tl["legs"][1]["unbound"])
        ph = [x for x in tl["legs"] if x["incomplete"] == "no-order-observed"]
        self.assertEqual(len(ph), 1, "重复请求不消费第二槽——该槽仍为缺失占位")
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate"), 1)
        self.assertEqual(A.STORE.diag.get("orderReqUnbound", 0), 0)

    def test_n2_two_distinct_orders_take_own_slots(self):
        """N=2 两不同订单：各占其槽——attempted=2/unbound=0，无占位。"""
        A.STORE.mark_open(
            "run-dd",
            manifest={
                "version": 1,
                "runId": "run-dd",
                "rounds": 2,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 2}],
            },
        )
        self._binance("cid-A", "oid-A")
        self._binance("cid-B", "oid-B")
        tl = A.STORE.timeline("run-dd")
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 2, "observed": 0, "unbound": 0}
        )
        self.assertEqual(
            [x["round"] for x in tl["legs"]],
            [None, None],
            "r7：各占其槽（容量绑定），授权轮号不由到达序推导",
        )
        self.assertEqual(
            [x["observationIndex"] for x in tl["legs"]], [1, 2], "到达序连续"
        )
        self.assertFalse(any(x["dup"] for x in tl["legs"]))
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate", 0), 0)

    def test_n2_repeat_then_distinct_binds_released_slot(self):
        """重复+不同混合（okx——身份在响应才建立）：第二请求建腿时身份未知先占槽，
        响应揭示同单 → 释放槽位并改记 dup；随后真正的第二订单绑上释放出的槽。
        attempted=2/unbound=0（旧 bug：attempted=2 全是同单、第三请求反而 unbound）。"""
        A.STORE.mark_open(
            "run-dm",
            manifest={
                "version": 1,
                "runId": "run-dm",
                "rounds": 2,
                "legs": [{"platform": "okx", "chain": "bsc", "rounds": 2}],
            },
        )
        h1, h2 = "0x" + "ab" * 32, "0x" + "cd" * 32
        self._okx("ord-A1", h1)
        self._okx("ord-A1", h1)  # 同单重复：响应 orderId=ord-A1 正向匹配已绑槽腿
        internal = A.STORE.legs["run-dm"]
        self.assertIsNone(internal[1]["slot"], "响应去重后重复腿须释放占用槽")
        self.assertTrue(internal[1]["dup"])
        self._okx("ord-B1", h2)  # 真正的第二订单
        tl = A.STORE.timeline("run-dm")
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 2, "observed": 0, "unbound": 0}
        )
        self.assertEqual(
            [x["round"] for x in tl["legs"]],
            [None, None, None],
            "去重释放的槽归真正的第二订单（容量绑定）；r7 起轮号不由到达序推导",
        )
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate"), 1)
        self.assertEqual(A.STORE.diag.get("orderReqUnbound", 0), 0)

    def test_identity_from_response_converts_unbound_to_dup(self):
        """N=1 okx 同单两次：第二请求建腿时容量已满先标 unbound；响应身份正向同单 →
        改判 dup（unbound 计数与诊断同步改记，不留假 unbound）。"""
        A.STORE.mark_open(
            "run-dc",
            manifest={
                "version": 1,
                "runId": "run-dc",
                "rounds": 1,
                "legs": [{"platform": "okx", "chain": "bsc", "rounds": 1}],
            },
        )
        h1 = "0x" + "ab" * 32
        self._okx("ord-A1", h1)
        self._okx("ord-A1", h1)
        tl = A.STORE.timeline("run-dc")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 1, "observed": 0, "unbound": 0}
        )
        internal = A.STORE.legs["run-dc"]
        self.assertTrue(internal[1]["dup"])
        self.assertFalse(internal[1]["unbound"])
        self.assertEqual(
            A.STORE.diag.get("orderReqUnbound", 0), 0, "改判 dup 后不留假 unbound 诊断"
        )
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate"), 1)

    def test_repeat_without_identity_stays_unbound(self):
        """身份缺失不猜：N=1、两次请求都无 clientOrderId/orderId —— 无法证明同单，
        第二请求保持容量判定的 unbound 诊断（r5 安全性质保留）。"""
        A.STORE.mark_open(
            "run-dn",
            manifest={
                "version": 1,
                "runId": "run-dn",
                "rounds": 1,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 1}],
            },
        )
        self._binance()  # 无 clientOrderId，响应无 id
        self._binance()
        tl = A.STORE.timeline("run-dn")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 1, "observed": 0, "unbound": 1}
        )
        internal = A.STORE.legs["run-dn"]
        self.assertFalse(internal[1].get("dup", False), "身份缺失不得猜同单")
        self.assertTrue(internal[1]["unbound"])
        self.assertEqual(A.STORE.diag.get("orderReqUnbound"), 1)
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate", 0), 0)

    def test_conflicting_identity_not_deduped(self):
        """身份冲突不猜：同 orderId 但 clientOrderId 不同 —— 共同键一同一异 =
        无法证明同单，不归并；容量已满 → 保持 unbound 诊断。（r8 起 ack 的 orderId /
        clientOrderId 由 data.* 结构化分键抽取——两键都参与匹配）"""
        A.STORE.mark_open(
            "run-dx",
            manifest={
                "version": 1,
                "runId": "run-dx",
                "rounds": 1,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 1}],
            },
        )
        self._binance("cid-AA", "oid-001")
        self._binance("cid-BB", "oid-001")  # orderId 同、clientOrderId 冲突
        tl = A.STORE.timeline("run-dx")
        self.assertEqual(
            tl["counts"],
            {"requested": 1, "attempted": 1, "observed": 0, "unbound": 1},
            "身份冲突不归并——保持 unbound 诊断，不猜",
        )
        internal = A.STORE.legs["run-dx"]
        self.assertEqual(
            internal[1].get("orderId"), "oid-001", "响应身份已建立——确为冲突而非缺失"
        )
        self.assertFalse(internal[1].get("dup", False))
        self.assertTrue(internal[1]["unbound"])

    def test_fomo_duplicate_execution_not_rebound(self):
        """FOMO 多 transport 与重复 success：首观察冻结，不消费第二个授权槽。"""
        rid = "0x" + "9a" * 32
        A.STORE.mark_open(
            "run-fd",
            manifest={
                "version": 1,
                "runId": "run-fd",
                "rounds": 1,
                "legs": [{"platform": "fomo", "chain": "robinhood", "rounds": 1}],
            },
        )
        fomo_preview(relay=rid)
        fomo_execution()
        fomo_execution("sender.helius-rpc.com", "/fast")
        fomo_subscribe(rid)
        fomo_status(rid, "success", "0x" + "12" * 32)
        first = A.STORE.legs["run-fd"][1]["tSuccessPushMs"]
        fomo_status(rid, "success", "0x" + "12" * 32)
        tl = A.STORE.timeline("run-fd")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0}
        )
        internal = A.STORE.legs["run-fd"]
        self.assertEqual(len(internal), 2, "preview + 一个逻辑 execution")
        self.assertEqual((internal[1]["slot"], internal[1]["round"]), (0, None))
        self.assertEqual(internal[1]["tSuccessPushMs"], first, "重复 success 不覆盖首观察")
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate", 0), 0)


# ── R22 四轮（2026-09-07 r6）②：Padre DONE·receipt 乱序补绑 ──


class TestR22DoneReceiptOutOfOrder(unittest.TestCase):
    """请求链未知、响应带独立 hash 的 padre 腿：新鲜 DONE 与有效 RH receipt 到齐时，
    两种事件顺序必须产出相同计数与相同腿身份。receipt 实证链（R24 门已过的轮询
    胜出候选）回写时回填 leg.chain 并按 manifest 槽补绑；DONE 先到 → pendingBind
    等 receipt；不猜链（receipt 实证链是唯一合法来源）；既有关联/新鲜度门不变。"""

    RH_RECEIPT = {
        "rpc": "https://rpc.mainnet.chain.robinhood.com",
        "chain": "robinhood",
        "pollIntervalMs": 800,
        "status": 1,
        "blockHash": "0x" + "99" * 32,
        "blockNumber": "0x1",
    }

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: (
            None
        )  # receipt 由测试手动 settle——事件顺序确定性
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def _padre_sign_leg(self, run, manifest_chain, h):
        """chain 未知的 sign 腿（body "{}"）+ 注入独立 hash 锚（r8：生产无 Padre 锚源）。"""
        return padre_sign_leg(
            run,
            anchor_hash=h,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 1,
                "legs": [{"platform": "padre", "chain": manifest_chain, "rounds": 1}],
            },
        )

    @staticmethod
    def _done(h):
        import msgpack

        return ws_frame(
            "backend3.padre.gg",
            msgpack.packb(
                [
                    373,
                    200,
                    {
                        "txnStatus": "DONE",
                        "txnHash": h,
                        "creationTime": int(time.time() * 1000),
                    },
                ]
            ),
        )

    def _assert_final(self, tl):
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0}
        )
        self.assertEqual(len(tl["legs"]), 1, "授权槽被补绑消费——无占位")
        leg = tl["legs"][0]
        self.assertEqual(
            (leg["chain"], leg["anchorRole"], leg["round"], leg["unbound"]),
            ("robinhood", "order", None, False),
        )
        self.assertFalse(leg["pendingBind"])
        self.assertIsNotNone(leg["hkL1aMs"])
        self.assertIsNotNone(leg["hkL3Ms"])

    def test_okx_unknown_chain_waits_for_receipt_before_manifest_binding(self):
        run = "okx-unknown-chain"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 1,
                "legs": [{"platform": "okx", "chain": "solana", "rounds": 1}],
            },
        )
        with A.STORE.lock:
            leg = A.STORE._new_leg_locked(
                run, "okx", None, {"t": time.monotonic() * 1000, "tw": "synthetic"}
            )
        self.assertTrue(leg["pendingBind"])
        self.assertFalse(leg["unbound"])
        A._settle_receipt(leg, {"chain": "solana", "status": 1, "slot": 123})
        self.assertEqual(leg["chain"], "solana")
        self.assertIsNotNone(leg["slot"])
        self.assertFalse(leg["pendingBind"])
        self.assertFalse(leg["unbound"])
        # Capacity is still enforced for another independent order.
        with A.STORE.lock:
            extra = A.STORE._new_leg_locked(
                run, "okx", None, {"t": time.monotonic() * 1000, "tw": "synthetic"}
            )
        A._settle_receipt(extra, {"chain": "solana", "status": 1, "slot": 124})
        self.assertTrue(extra["unbound"])
        self.assertIsNone(extra["slot"])

    def test_done_then_receipt_and_reverse_same_outcome(self):
        """DONE→receipt 与 receipt→DONE 产出相同计数与相同腿身份（旧 bug：前者
        1/0/0/1、后者 1/1/1/0 且 leg.chain=null——相同证据不同统计）。"""
        h1, h2 = "0x" + "ab" * 32, "0x" + "cd" * 32
        # 顺序 1：DONE 先到——链未实证 → pendingBind（不即判 unbound），receipt 补绑
        leg1 = self._padre_sign_leg("run-o1", "robinhood", h1)
        A.addons[0].websocket_message(self._done(h1))
        self.assertTrue(
            leg1.get("pendingBind"),
            "链未实证——等 receipt 实证链补绑（旧 bug：直接 unbound）",
        )
        mid = A.STORE.timeline("run-o1")
        self.assertEqual(
            mid["counts"],
            {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0},
            "pendingBind 腿开窗中暂不计 attempted/unbound",
        )
        self.assertTrue(mid["legs"][0]["pendingBind"])
        A._settle_receipt(leg1, dict(self.RH_RECEIPT))
        A.STORE.mark_close("run-o1")
        tl1 = A.STORE.timeline("run-o1")
        # 顺序 2：receipt 先到——实证链立即回填；DONE 后补晋升+绑槽
        leg2 = self._padre_sign_leg("run-o2", "robinhood", h2)
        A._settle_receipt(leg2, dict(self.RH_RECEIPT))
        self.assertEqual(
            leg2.get("chain"),
            "robinhood",
            "receipt 实证链立即回填（旧 bug：leg.chain 恒 null）",
        )
        mid2 = A.STORE.timeline("run-o2")
        self.assertEqual(
            mid2["counts"]["observed"], 0, "sign 腿 receipt 不单独计 observed（③门槛）"
        )
        A.addons[0].websocket_message(self._done(h2))
        A.STORE.mark_close("run-o2")
        tl2 = A.STORE.timeline("run-o2")
        self._assert_final(tl1)
        self._assert_final(tl2)

    def test_done_without_receipt_settles_unbound_at_close(self):
        """DONE 先到但 receipt 始终未实证链：开窗中 pendingBind 不猜链；关窗落定
        unbound（计 diag.orderReqUnbound），授权槽占位保留。"""
        h = "0x" + "ef" * 32
        leg = self._padre_sign_leg("run-o3", "robinhood", h)
        A.addons[0].websocket_message(self._done(h))
        self.assertTrue(leg.get("pendingBind"))
        self.assertEqual(
            A.STORE.diag.get("orderReqUnbound", 0), 0, "开窗中不提前判 unbound"
        )
        A.STORE.mark_close("run-o3")
        tl = A.STORE.timeline("run-o3")
        self.assertEqual(
            tl["counts"],
            {"requested": 1, "attempted": 0, "observed": 0, "unbound": 1},
            "关窗仍无实证链——执行观察按 unbound 落定（不猜链）",
        )
        lego = tl["legs"][0]
        self.assertIsNone(lego["chain"])
        self.assertTrue(lego["unbound"])
        self.assertFalse(lego["pendingBind"])
        self.assertEqual(lego["incomplete"], "no-receipt-observed")
        self.assertEqual(A.STORE.diag.get("orderReqUnbound"), 1)
        self.assertEqual(
            tl["legs"][1]["incomplete"], "no-order-observed", "授权槽未被消费——占位保留"
        )

    def test_receipt_chain_without_manifest_slot_not_bound(self):
        """receipt 实证链无对应 manifest 槽（授权 bsc、实证 robinhood）——不猜不占
        别的链槽：回填 chain 如实记录，补绑失败落定 unbound。"""
        h = "0x" + "77" * 32
        leg = self._padre_sign_leg("run-o4", "bsc", h)
        A.addons[0].websocket_message(self._done(h))
        self.assertTrue(leg.get("pendingBind"))
        A._settle_receipt(leg, dict(self.RH_RECEIPT))
        tl = A.STORE.timeline("run-o4")
        self.assertEqual(
            tl["counts"],
            {"requested": 1, "attempted": 0, "observed": 0, "unbound": 1},
            "实证链无授权槽——不得吞掉 bsc 槽",
        )
        lego = tl["legs"][0]
        self.assertEqual(lego["chain"], "robinhood", "实证链如实回填")
        self.assertTrue(lego["unbound"])
        self.assertEqual(tl["legs"][1]["chain"], "bsc")
        self.assertEqual(
            tl["legs"][1]["incomplete"],
            "no-order-observed",
            "bsc 授权槽不被实证 robinhood 的腿消费",
        )


# ── R22 四轮（2026-09-07 r6）③：observed 只计绑槽 order 腿 ──


class TestR22ObservedBoundOrderGate(unittest.TestCase):
    """observed ⊆ attempted（绑槽 order 腿）：sign/preview 腿的 receipt 只作诊断与
    晋升依据，晋升失败不单独计入 observed；绑槽 order 腿的 receipt 仍计 observed。"""

    RH_RECEIPT = TestR22DoneReceiptOutOfOrder.RH_RECEIPT

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: None
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def test_sign_leg_receipt_alone_not_observed(self):
        """只有有效 receipt、没有 DONE 的 sign 腿：关窗 counts.requested=1/
        attempted=0/observed=0（旧 bug：observed=1——observed 未要求 order+绑槽）。
        receipt 证据保留在腿上（诊断/晋升依据），incomplete=no-execution-proof。"""
        h = "0x" + "ab" * 32
        leg = padre_sign_leg(
            "run-ob",
            anchor_hash=h,
            manifest={
                "version": 1,
                "runId": "run-ob",
                "rounds": 1,
                "legs": [{"platform": "padre", "chain": "robinhood", "rounds": 1}],
            },
        )
        A._settle_receipt(leg, dict(self.RH_RECEIPT))
        A.STORE.mark_close("run-ob")
        tl = A.STORE.timeline("run-ob")
        self.assertEqual(
            tl["counts"],
            {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0},
            "未晋升 sign 腿的 receipt 不单独计 observed（旧 bug：observed=1）",
        )
        lego = tl["legs"][0]
        self.assertEqual(lego["anchorRole"], "sign")
        self.assertEqual(lego["chain"], "robinhood", "receipt 实证链如实回填（诊断）")
        self.assertIsNotNone(lego["hkL3Ms"], "receipt 证据保留在腿上")
        self.assertEqual(lego["incomplete"], "no-execution-proof")
        self.assertEqual(
            tl["legs"][1]["incomplete"], "no-order-observed", "授权槽占位保留"
        )

    def test_preview_leg_receipt_alone_not_observed(self):
        """fomo preview 腿同律：只有 receipt 没有 Relay success → observed=0。"""
        rid = "0x" + "9a" * 32
        A.STORE.mark_open(
            "run-op",
            manifest={
                "version": 1,
                "runId": "run-op",
                "rounds": 1,
                "legs": [{"platform": "fomo", "chain": "robinhood", "rounds": 1}],
            },
        )
        fomo_preview(relay=rid)
        leg = A.STORE.legs["run-op"][0]
        A._settle_receipt(leg, dict(self.RH_RECEIPT))
        A.STORE.mark_close("run-op")
        tl = A.STORE.timeline("run-op")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0}
        )
        self.assertEqual(tl["legs"][0]["anchorRole"], "preview")
        self.assertEqual(tl["legs"][0]["incomplete"], "no-execution-proof")

    def test_bound_order_leg_receipt_counts_observed(self):
        """超集语义的另一端：绑槽 order 腿只有 receipt（无成功推送）仍计 observed
        ——observed = 绑槽 order 腿中有成功推送或 receipt 观察的子集。"""
        h = "0x" + "ab" * 32
        A.STORE.mark_open(
            "run-oo",
            manifest={
                "version": 1,
                "runId": "run-oo",
                "rounds": 1,
                "legs": [{"platform": "okx", "chain": "bsc", "rounds": 1}],
            },
        )
        f = FakeFlow(
            "web3.okx.com",
            "/priapi/v6/dx/trade/multi/broadcast",
            "POST",
            req_body=json.dumps({"data": {"chainId": "56"}}),
            resp_body=json.dumps(
                {"code": "0", "data": {"transactionHash": h, "orderId": "o1"}}
            ),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        leg = A.STORE.legs["run-oo"][0]
        A._settle_receipt(
            leg,
            {
                "rpc": "https://bsc-dataseed1.binance.org",
                "chain": "bsc",
                "pollIntervalMs": 800,
                "status": 1,
                "blockHash": "0x" + "99" * 32,
                "blockNumber": "0x1",
            },
        )
        A.STORE.mark_close("run-oo")
        tl = A.STORE.timeline("run-oo")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0}
        )
        self.assertEqual(tl["legs"][0]["incomplete"], "no-success-observed")


# ── r7（RH-T04，2026-09-07）：观测序号 vs 授权轮号；padre WS 新 host 分类 ──


class TestR7ObservationVsAuthorizedRound(unittest.TestCase):
    """round=授权轮号只在唯一关联时写——manifest 只带 platform×chain×rounds 数量、
    请求不带轮号，addon 无法从请求得知授权轮次（ji2fj：首轮未广播时 r6 按到达序
    写的 round 1-4 实为授权第 2-5 轮）。r7：腿 round 恒 null，到达序记
    observationIndex；授权轮由 EU 侧精确 tx/订单身份唯一回配 authorizedRound。"""

    PO = "/bapi/defi/v2/private/wallet-direct/web-dex/place-order"

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: None  # 不验 receipt——只考轮号/序号语义
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def _binance(self, cid, chain="Robinhood"):
        f = FakeFlow(
            "web3.binance.com",
            self.PO,
            "POST",
            req_body=json.dumps({"clientOrderId": cid, "chain": chain}),
            resp_body=json.dumps(
                {
                    "code": "000000",
                    "data": {"orderId": "oid-" + cid, "clientOrderId": cid},
                }
            ),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)

    def test_first_round_missing_no_round_impersonation(self):
        """ji2fj 复现：授权 5 轮、首轮未广播，观察到 4 腿——r6 按到达序写
        round 1-4（冒充授权轮，实为第 2-5 轮）；r7 起 round 全 null、
        observationIndex 1-4 连续，counts/占位口径不变。"""
        A.STORE.mark_open(
            "run-r7",
            manifest={
                "version": 1,
                "runId": "run-r7",
                "rounds": 5,
                "legs": [{"platform": "binance", "chain": "robinhood", "rounds": 5}],
            },
        )
        for cid in ("cid-r2", "cid-r3", "cid-r4", "cid-r5"):  # 授权 r1 未广播
            self._binance(cid)
        tl = A.STORE.timeline("run-r7")
        real = [x for x in tl["legs"] if x["anchorRole"] is not None]
        self.assertEqual(
            [x["round"] for x in real], [None] * 4, "授权轮未知——不按到达序冒充"
        )
        self.assertEqual(
            [x["observationIndex"] for x in real],
            [1, 2, 3, 4],
            "到达序连续编号（纯观察事实）",
        )
        self.assertEqual(
            tl["counts"],
            {"requested": 5, "attempted": 4, "observed": 0, "unbound": 0},
            "槽绑定/计数口径不变",
        )
        ph = [x for x in tl["legs"] if x["incomplete"] == "no-order-observed"]
        self.assertEqual(len(ph), 1, "未观测轮次仍出占位")
        self.assertIsNone(ph[0]["observationIndex"], "占位腿无到达观察")

    def test_observation_index_covers_dup_and_unbound(self):
        """到达序是纯观察事实：dup 重复腿与 unbound 诊断腿同样按到达编号。"""
        A.STORE.mark_open(
            "run-oi",
            manifest={
                "version": 1,
                "runId": "run-oi",
                "rounds": 1,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 1}],
            },
        )
        for cid in (
            "cid-a",
            "cid-a",
            "cid-b",
        ):  # 第二次同单 → dup；第三次容量已满 → unbound
            self._binance(cid, chain="BSC")
        legs = A.STORE.timeline("run-oi")["legs"]
        self.assertEqual([x["observationIndex"] for x in legs], [1, 2, 3])
        self.assertEqual([bool(x["dup"]) for x in legs], [False, True, False])
        self.assertEqual([bool(x["unbound"]) for x in legs], [False, False, True])
        self.assertEqual([x["round"] for x in legs], [None] * 3)

    def test_full_mode_exposes_anchor_identity(self):
        """full=1（loopback 证据恢复）暴露请求/响应建立的锚身份（EU 侧
        authorizedRound 唯一关联用）；缺省不暴露。"""
        A.STORE.mark_open("run-fid", manifest={"rounds": 1})
        self._binance("cid-idc")
        short = A.STORE.timeline("run-fid", full=False)["legs"][0]
        full = A.STORE.timeline("run-fid", full=True)["legs"][0]
        self.assertIsNone(short["orderId"])
        self.assertIsNone(short["clientOrderId"])
        self.assertEqual(full["orderId"], "oid-cid-idc")
        self.assertEqual(full["clientOrderId"], "cid-idc")

    def test_padre_done_new_hosts_classified(self):
        """RH-T04②：backend2.padre.gg / txn-service.padre.gg 纳入 padre WS 分类
        （生产实证出现）；DONE 严格门/新鲜度/锚纪律不变，只扩 host 匹配。"""
        import msgpack

        for host in ("backend2.padre.gg", "txn-service.padre.gg"):
            self.assertEqual(A._classify_ws(host), "padre")
        self.assertIsNone(
            A._classify_ws("nottxn-service.padre.gg"), "点边界——同后缀异主机不误分类"
        )
        # 端到端：新 host 的 DONE 帧走同一份锚+新鲜度门 → 晋升 order 成功
        # （r8：锚注入——生产今日无 Padre 锚源，见 test_padre_msgpack_done）
        h = "0x" + "cd" * 32
        padre_sign_leg(
            "run-b2",
            anchor_hash=h,
            req_body=json.dumps({"data": {"chainId": "56"}}),
            manifest={
                "version": 1,
                "runId": "run-b2",
                "rounds": 1,
                "legs": [{"platform": "padre", "chain": "bsc", "rounds": 1}],
            },
        )
        frame = msgpack.packb(
            [
                373,
                200,
                {
                    "txnStatus": "DONE",
                    "txnHash": h,
                    "creationTime": int(time.time() * 1000),
                },
            ]
        )
        A.addons[0].websocket_message(ws_frame("txn-service.padre.gg", frame))
        leg = A.STORE.timeline("run-b2")["legs"][0]
        self.assertEqual(
            leg["anchorRole"], "order", "新 host DONE 正向匹配 = 执行证据 → 晋升 order"
        )
        self.assertIsNotNone(leg["hkL1aMs"])


# ── r8（2026-09-07 复审 PX-02 + B/R22 同根因）：结构化锚抽取 + WS 帧按身份路由 ──


class TestR8StructuredAnchors(unittest.TestCase):
    """响应锚只从 schema-known 字段结构化抽取；旧整-body 正则仅诊断。单元级覆盖各平台
    extract_ids（binance 分键/数字 id/嵌套 id 不取/歧义 fail-closed；okx/gmgn 键白名单；
    padre Turnkey 恒无锚；fomo 结构化路径）。"""

    def test_binance_resp_ids_separate_keys_key_order_numeric_nested_id(self):
        """PX-02 案例 B/C/E：clientOrderId 先于 orderId、orderId 无引号数字、嵌套 "id"
        ——结构化抽取给出 orderId/clientOrderId **分键**且值正确；失败 ack 无 data.orderId
        → 不提供身份（请求体 clientOrderId 仍是锚）。"""
        cid = "c0ffee00-0000-4000-8000-0000000000b1"
        body_b = (
            '{"code":"000000","success":true,"data":{"clientOrderId":"%s","orderId":"oid-B-0001","message":"Waiting for Signing"}}'
            % cid
        )
        self.assertEqual(
            A._binance_resp_ids(body_b), {"orderId": "oid-B-0001", "clientOrderId": cid}
        )
        body_c = (
            '{"code":"000000","success":true,"data":{"orderId":1234567890123456789,"clientOrderId":"%s"}}'
            % cid
        )
        self.assertEqual(
            A._binance_resp_ids(body_c),
            {"orderId": "1234567890123456789", "clientOrderId": cid},
            "数字 orderId 归一为字串（旧正则要求引号 → 漏配 → clientOrderId 值冒充 orderId）",
        )
        body_e = (
            '{"code":"000000","success":true,"data":{"wallet":{"id":"wallet-000001"},"orderId":"oid-E-0001","clientOrderId":"%s"}}'
            % cid
        )
        self.assertEqual(
            A._binance_resp_ids(body_e)["orderId"], "oid-E-0001", '嵌套 "id" 不是订单号'
        )
        self.assertEqual(
            A._binance_resp_ids('{"code":"100001005","success":false,"message":"x"}'),
            {},
            "失败 ack 无身份",
        )
        self.assertEqual(
            A._binance_resp_ids('{"code":"000000","data":{"orderId":true}}'),
            {},
            "bool 不是身份",
        )
        self.assertEqual(A._binance_resp_ids("not json"), {})
        # 旧正则对同一 body 的分歧（诊断口径）：案例 B 把 clientOrderId 值写成 orderId
        self.assertEqual(A._legacy_regex_ids_diag(body_b).get("orderId"), cid)

    def test_binance_resp_ids_same_node_hash_normalized_or_ambiguous(self):
        """data 同节点 schema hash 字段（orderTxId/txHash/signature/txId）归一一致 → 取唯一 hash；
        >1 个不同值 → 不取 hash（_ambiguous 记 txHash，fail-closed）。Sol data.signature 亦取。"""
        h = "0x" + "ab" * 32
        out = A._binance_resp_ids(
            json.dumps(
                {
                    "code": "000000",
                    "data": {
                        "orderId": "o1",
                        "orderTxId": h,
                        "txHash": h.upper().replace("0X", "0x"),
                    },
                }
            )
        )
        self.assertEqual(out["txHash"], h, "大小写变体同值 → 归一后取 hash")
        amb = A._binance_resp_ids(
            json.dumps(
                {
                    "code": "000000",
                    "data": {
                        "orderId": "o1",
                        "orderTxId": h,
                        "txHash": "0x" + "cd" * 32,
                    },
                }
            )
        )
        self.assertNotIn("txHash", amb)
        self.assertEqual(amb["_ambiguous"], ["txHash"])
        sig = "5" * 88
        self.assertEqual(
            A._binance_resp_ids(
                json.dumps(
                    {"code": "000000", "data": {"orderId": "o2", "signature": sig}}
                )
            )["txHash"],
            sig,
        )

    def test_okx_gmgn_resp_ids_whitelist_and_ambiguity(self):
        """OKX：键白名单 orderId / transactionHash|txHash（docs/okx.md §2.1），忽略 id /
        clientOrderId；同键多个不同值 → 歧义不取。GMGN：oi/orderId/order_id + hash/tx_hash/
        signature… 白名单，hash 须合法形状。"""
        h = "0x" + "ab" * 32
        okx = A._okx_resp_ids(
            json.dumps(
                {
                    "code": "0",
                    "data": {
                        "id": "row-000001",
                        "clientOrderId": "not-okx",
                        "orderId": "ord-1",
                        "transactionHash": h,
                        "isSuccess": True,
                    },
                }
            )
        )
        self.assertEqual(okx, {"orderId": "ord-1", "txHash": h})
        okx_amb = A._okx_resp_ids(
            json.dumps({"data": [{"orderId": "ord-1"}, {"orderId": "ord-2"}]})
        )
        self.assertNotIn("orderId", okx_amb)
        self.assertEqual(okx_amb["_ambiguous"], ["orderId"])
        self.assertEqual(
            A._okx_resp_ids(json.dumps({"data": {"id": "row-000001"}})),
            {},
            "id 不是订单号",
        )
        sig = "5" * 88
        gm = A._gmgn_resp_ids(
            json.dumps({"code": 0, "data": {"hash": sig, "orderId": "g1"}})
        )
        self.assertEqual(gm, {"orderId": "g1", "txHash": sig})
        self.assertEqual(
            A._gmgn_resp_ids(json.dumps({"data": {"hash": "0xshort", "oi": "g2"}})),
            {"orderId": "g2"},
            "非法 hash 形状不取",
        )

    def test_padre_turnkey_response_has_no_anchor_legacy_regex_diverged(self):
        """PX-01：真实 Turnkey ActivityResponse → 结构化抽取恒 {}（activity.id 非订单号、
        intent.payload 非 tx hash、r/s/v 非身份）；旧正则会把 activity.id 当 orderId（分歧）。"""
        body = turnkey_sign_response()
        self.assertEqual(A._padre_resp_ids(body), {})
        self.assertEqual(
            A._legacy_regex_ids_diag(body),
            {"orderId": TURNKEY_ACTIVITY_ID},
            "旧正则误锚：activity.id → orderId",
        )

    def test_fomo_resp_ids_structured_path(self):
        rid = "0x" + "9a" * 32
        relay = json.dumps({
            "success": True,
            "responseObject": {
                "source": "relay",
                "v2Swap": {"relaySwapId": rid, "destinationChainId": 4663, "relayTransaction": {"type": "SOLANA"}},
            },
        })
        out = A._fomo_resp_ids(relay)
        self.assertEqual(out, {"chain": "robinhood", "_previewSource": "relay", "_previewRelayId": rid, "_previewDestChainId": 4663})
        self.assertNotIn("orderId", out, "v3 preview candidate 不是执行锚")
        self.assertEqual(
            A._fomo_resp_ids(json.dumps({
                "success": True,
                "responseObject": {"source": "solana", "v1Swap": {"swapTransaction": "synthetic"}},
            })),
            {"chain": "solana", "_previewSource": "solana"},
        )
        mobula = A._fomo_resp_ids(json.dumps({
            "success": True,
            "responseObject": {"source": "mobula", "mobulaSwap": {"intentId": rid, "destinationNetworkId": 4663, "deposit": {"tx": "synthetic"}}},
        }))
        self.assertEqual(mobula, {"chain": "robinhood", "_previewSource": "mobula"})
        self.assertNotIn("_previewRelayId", mobula, "Mobula intentId 永不进入 Relay 锚")
        bsc = A._fomo_resp_ids(json.dumps({
            "success": True,
            "responseObject": {"source": "mobula", "mobulaSwap": {"intentId": "97f974f-65a9cb8-ee3", "originNetworkId": 1399811149, "destinationNetworkId": 56, "deposit": {"tx": "synthetic"}}},
        }))
        # v10.27: a schema-shaped intentId is the Mobula status binding candidate (never a Relay id);
        # the 0x-shaped id above is not the Mobula schema and yields no candidate.
        self.assertEqual(bsc, {"chain": "bsc", "_previewSource": "mobula", "_previewIntentId": "97f974f-65a9cb8-ee3"})
        self.assertNotIn("_previewRelayId", bsc)
        for dest in (None, 999, "bad", True):
            unknown = A._fomo_resp_ids(json.dumps({
                "success": True,
                "responseObject": {"source": "mobula", "mobulaSwap": {"intentId": "97f974f-65a9cb8-ee3", "destinationNetworkId": dest, "deposit": {"tx": "synthetic"}}},
            }))
            self.assertEqual(unknown, {"chain": None, "_previewSource": "mobula", "_previewIntentId": "97f974f-65a9cb8-ee3"})
        self.assertEqual(A._fomo_resp_ids(json.dumps({"responseObject": {"source": "relay", "v2Swap": {"relaySwapId": "nope"}}})), {})


class TestR8IdentityRouting(unittest.TestCase):
    """入站 WS 帧按锚身份路由到所有开窗腿（不只平台最新腿）；dup 腿命中归 formal 腿；
    成功永不留在 dup 腿；无腿可归属/锚冲突计 diag（缺失可见）。"""

    PO = "/bapi/defi/v2/private/wallet-direct/web-dex/place-order"

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: None  # 不验 receipt——只考路由/归属/计数
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def _manifest(self, run, rounds=1, platform="binance", chain="bsc"):
        return {
            "version": 1,
            "runId": run,
            "rounds": rounds,
            "legs": [{"platform": platform, "chain": chain, "rounds": rounds}],
        }

    def _place(self, cid, resp_body, chain="BSC"):
        f = FakeFlow(
            "web3.binance.com",
            self.PO,
            "POST",
            req_body=json.dumps({"clientOrderId": cid, "chain": chain}),
            resp_body=resp_body,
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        return f

    @staticmethod
    def _fin(oid, cid, h=None, status="FINISHED"):
        c = {"status": status}
        if oid is not None:
            c["orderId"] = oid
        if cid is not None:
            c["clientOrderId"] = cid
        if h:
            c["orderTxId"] = h
        return ws_frame(
            "web3-stream.binance.com",
            json.dumps(
                {"stream": "w3pc:x", "data": {"bizKey": "DEX_ALL_ORDER", "content": c}}
            ),
        )

    def test_key_order_finished_attributed(self):
        """案例 B：ack 里 clientOrderId 先于 orderId——旧正则把 cid 值写成 orderId → FINISHED
        「冲突」整帧丢弃（hkL1aMs=None 静默）。r8：分键锚 → observed=1，L1a′ 落腿，
        evidence.anchor 键名/旧正则分歧/成功命中键可审计。"""
        run = "run-r8b"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        cid = "c0ffee00-0000-4000-8000-000000000b01"
        self._place(
            cid,
            '{"code":"000000","success":true,"data":{"clientOrderId":"%s","orderId":"oid-B-0001"}}'
            % cid,
        )
        A.addons[0].websocket_message(self._fin("oid-B-0001", cid, "0x" + "b1" * 32))
        tl = A.STORE.timeline(run, full=True)
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0}
        )
        leg = tl["legs"][0]
        self.assertIsNotNone(leg["hkL1aMs"])
        self.assertEqual(
            (leg["orderId"], leg["clientOrderId"]), ("oid-B-0001", cid), "分键锚"
        )
        self.assertEqual(
            leg["evidence"]["anchor"]["keys"],
            ["clientOrderId", "orderId"],
            "WS 学得的 hash 不是锚（腿字段有、锚键无）",
        )
        self.assertEqual(
            leg["txHash"], "0x" + "b1" * 32, "正向匹配帧的 hash 挂载为腿字段"
        )
        self.assertTrue(
            leg["evidence"]["anchor"]["legacyRegexDiverged"],
            "旧正则在此 body 上会误锚——分歧如实记录",
        )
        self.assertEqual(
            leg["evidence"]["successAnchorKeys"], ["orderId", "clientOrderId"]
        )
        self.assertEqual(tl["diag"], {}, "无静默丢弃")

    def test_numeric_order_id_finished_attributed(self):
        """案例 C：ack orderId 为无引号数字（帧里可为数字或字串）——旧正则漏配 → cid 值冒充
        orderId → 冲突丢帧。r8：数字/字串同值比较 → observed=1。"""
        run = "run-r8c"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        cid = "c0ffee00-0000-4000-8000-000000000c01"
        self._place(
            cid,
            '{"code":"000000","success":true,"data":{"orderId":1234567890123456789,"clientOrderId":"%s"}}'
            % cid,
        )
        # 帧 orderId 为数字
        A.addons[0].websocket_message(
            self._fin(1234567890123456789, cid, "0x" + "c1" * 32)
        )
        tl = A.STORE.timeline(run, full=True)
        self.assertEqual(tl["counts"]["observed"], 1)
        self.assertEqual(tl["legs"][0]["orderId"], "1234567890123456789")
        # 第二腿：帧 orderId 为字串 —— 同值
        A.STORE.mark_open("run-r8c2", manifest=self._manifest("run-r8c2"))
        self._place(
            cid + "-2",
            '{"code":"000000","success":true,"data":{"orderId":987654321,"clientOrderId":"%s-2"}}'
            % cid,
        )
        A.addons[0].websocket_message(
            self._fin("987654321", cid + "-2", "0x" + "c2" * 32)
        )
        self.assertEqual(A.STORE.timeline("run-r8c2")["counts"]["observed"], 1)

    def test_platform_resend_success_lands_on_formal_leg(self):
        """案例 A（docs/binance.md §90：平台自身 ~2.2s 后重发 place-order，首 ack 100001005
        → 次 ack 000000）：同 clientOrderId 两请求 + FINISHED。旧：成功落最新腿（dup），
        formal 腿 no-success-observed、observed=0。r8：dup 的 ack 身份并入 formal 锚，
        FINISHED 按身份归 formal → observed=1，L1a′ 以**首次**下单请求为起点（EU
        order_http_out 同义，含平台重试）；dup 腿无成功、关窗标 duplicate-of-bound-leg
        并指向 formal（evidence.mergedIntoFlowId）。"""
        run = "run-r8a"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        cid = "c0ffee00-0000-4000-8000-000000000a01"
        f1 = self._place(cid, '{"code":"100001005","success":false,"message":"err"}')
        f2 = self._place(
            cid,
            '{"code":"000000","success":true,"data":{"orderId":"oid-A-0001","clientOrderId":"%s"}}'
            % cid,
        )
        internal = A.STORE.legs[run]
        self.assertEqual(
            (internal[0]["slot"], internal[0]["dup"]),
            (0, False),
            "首请求 = formal（绑槽）",
        )
        self.assertTrue(internal[1]["dup"])
        self.assertIs(internal[1]["_dupOf"], internal[0])
        self.assertEqual(
            internal[0]["_anchor"].get("orderId"),
            "oid-A-0001",
            "dup 腿 ack 的 orderId 并入 formal 锚（独立锚，非 WS 学得）",
        )
        A.addons[0].websocket_message(self._fin("oid-A-0001", cid, "0x" + "a1" * 32))
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run, full=True)
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0}
        )
        formal, dup = tl["legs"][0], tl["legs"][1]
        self.assertFalse(formal["dup"])
        self.assertIsNotNone(formal["hkL1aMs"], "L1a′ 落 formal 腿")
        self.assertEqual(
            formal["tOrderOutMs"], internal[0]["tOrderOutMs"], "起点 = 首次下单请求"
        )
        self.assertEqual(formal["txHash"], "0x" + "a1" * 32, "hash 挂 formal")
        self.assertEqual(formal["incomplete"], "no-receipt-observed")
        self.assertEqual(
            formal["evidence"]["successAnchorKeys"], ["orderId", "clientOrderId"]
        )
        self.assertTrue(dup["dup"])
        self.assertIsNone(dup["hkL1aMs"], "成功永不留在 dup 腿")
        self.assertEqual(
            dup["incomplete"],
            "duplicate-of-bound-leg",
            "dup 腿关窗如实标注（非 no-success-observed）",
        )
        self.assertEqual(
            dup["evidence"]["mergedIntoFlowId"], formal["evidence"]["orderFlowId"]
        )
        self.assertEqual(dup["evidence"]["mergedIntoFlowId"], f1.id)
        self.assertEqual(dup["evidence"]["orderFlowId"], f2.id)
        self.assertEqual(
            len([x for x in tl["legs"] if x["incomplete"] == "no-order-observed"]), 0
        )
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate"), 1)

    def test_nested_id_key_not_order_anchor(self):
        """案例 E：data 内嵌套对象的 "id" 先于 orderId——旧正则把它当 orderId。r8：observed=1。"""
        run = "run-r8e"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        cid = "c0ffee00-0000-4000-8000-000000000e01"
        self._place(
            cid,
            '{"code":"000000","success":true,"data":{"wallet":{"id":"wallet-000001"},"orderId":"oid-E-0001","clientOrderId":"%s"}}'
            % cid,
        )
        A.addons[0].websocket_message(self._fin("oid-E-0001", cid, "0x" + "e1" * 32))
        tl = A.STORE.timeline(run, full=True)
        self.assertEqual(tl["counts"]["observed"], 1)
        self.assertEqual(tl["legs"][0]["orderId"], "oid-E-0001")

    def test_dup_with_conflicting_order_id_not_attributed(self):
        """多订单疑似：同 clientOrderId 两次成功 ack 但 orderId 不同（docs/binance.md：
        一轮 >1 distinct orderId = multiOrderSuspect）。旧→新映射（r9，RHF-10③）：
        r8 时 dup 腿身份与 formal 冲突仍永久扣在 dup 上——FINISHED(oid-2) 命中 dup 但
        formal 冲突 → 整帧拒收（wsFrameAnchorConflict），第二订单的执行证据被吞；
        r9 起同单证明被响应身份推翻 → dup 腿重开为独立候选（计 orderDupReopened；
        rounds=1 无空槽 → unbound 诊断如实），FINISHED(oid-2) 落该腿（unbound 有执行
        观察但不计 attempted/observed），FINISHED(oid-1) 落 formal。"""
        run = "run-r8f"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        cid = "c0ffee00-0000-4000-8000-000000000f01"
        self._place(
            cid,
            '{"code":"000000","success":true,"data":{"orderId":"oid-F-0001","clientOrderId":"%s"}}'
            % cid,
        )
        self._place(
            cid,
            '{"code":"000000","success":true,"data":{"orderId":"oid-F-0002","clientOrderId":"%s"}}'
            % cid,
        )
        internal = A.STORE.legs[run]
        self.assertFalse(
            internal[1].get("dup"), "r9：冲突身份推翻 dup 判定——重开为独立候选"
        )
        self.assertIsNone(internal[1].get("_dupOf"))
        self.assertTrue(
            internal[1].get("unbound"), "无空槽——重开后按容量判定落 unbound（计数如实）"
        )
        self.assertTrue(
            internal[1].get("_multiOrderSuspect"), "multi-order-suspect 内部审计标记"
        )
        self.assertEqual(
            A.STORE.diag.get("orderReqDuplicate", 0), 0, "重开后 dup 计数同步改记"
        )
        self.assertEqual(A.STORE.diag.get("orderDupReopened"), 1)
        A.addons[0].websocket_message(self._fin("oid-F-0002", cid, "0x" + "f2" * 32))
        A.addons[0].websocket_message(self._fin("oid-F-0001", cid, "0x" + "f1" * 32))
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run, full=True)
        self.assertEqual(
            tl["counts"],
            {"requested": 1, "attempted": 1, "observed": 1, "unbound": 1},
            "formal 计 attempted/observed；重开腿 unbound 诊断不计",
        )
        self.assertIsNotNone(
            tl["legs"][1]["hkL1aMs"], "第二订单的执行证据落重开腿（旧码：整帧吞掉）"
        )
        self.assertIsNotNone(tl["legs"][0]["hkL1aMs"])
        self.assertEqual(
            tl["legs"][0]["orderId"],
            "oid-F-0001",
            "formal 锚不被 dup 的冲突 orderId 覆盖",
        )
        self.assertIn("orderId", tl["legs"][1]["evidence"]["anchor"]["conflicts"])
        self.assertGreaterEqual(tl["diag"].get("anchorConflict", 0), 1)
        self.assertEqual(
            tl["diag"].get("orderDupReopened"), 1, "重开如实可见（multi-order-suspect）"
        )
        self.assertNotIn("wsFrameAnchorConflict", tl["diag"], "两帧各归其腿——无拒收")

    def test_late_success_for_previous_round_routed_by_identity(self):
        """N=2 两不同订单：r1 的 FINISHED 迟到——在 r2 下单请求之后才抵达。旧：只看平台最新腿
        （r2）→ orderId 冲突 → 整帧静默丢弃 → r1 no-success-observed。r8：按身份路由到 r1 腿。"""
        run = "run-r8g"
        A.STORE.mark_open(run, manifest=self._manifest(run, rounds=2))
        self._place(
            "cid-g1",
            '{"code":"000000","success":true,"data":{"orderId":"oid-G-0001","clientOrderId":"cid-g1"}}',
        )
        self._place(
            "cid-g2",
            '{"code":"000000","success":true,"data":{"orderId":"oid-G-0002","clientOrderId":"cid-g2"}}',
        )
        A.addons[0].websocket_message(
            self._fin("oid-G-0001", "cid-g1", "0x" + "91" * 32)
        )  # r1 迟到成功
        mid = A.STORE.timeline(run)
        self.assertIsNotNone(
            mid["legs"][0]["hkL1aMs"], "迟到成功帧按身份落 r1 腿（旧 bug：整帧丢弃）"
        )
        self.assertIsNone(mid["legs"][1]["hkL1aMs"])
        A.addons[0].websocket_message(
            self._fin("oid-G-0002", "cid-g2", "0x" + "92" * 32)
        )
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 2, "observed": 2, "unbound": 0}
        )
        self.assertEqual(tl["diag"], {})

    def test_ws_frame_without_leg_match_is_counted_not_silent(self):
        """带身份却无腿可归属的成功帧不归属任何腿，但计入 timeline.diag 与 /health diag
        ——缺失可见；无身份键的帧（行情噪声）不计。词汇与 binance-ws.mjs anchorMatchVerdict
        同：共同键**全不等** = 他单 miss（wsFrameNoLegMatch）；一等一不等 = 同单身份自相
        矛盾 conflict（wsFrameAnchorConflict）。"""
        run = "run-r8n"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        self._place(
            "cid-n1",
            '{"code":"000000","success":true,"data":{"orderId":"oid-N-0001","clientOrderId":"cid-n1"}}',
        )
        A.addons[0].websocket_message(
            self._fin("oid-OTHER", "cid-other", "0x" + "77" * 32)
        )  # 他单：全不等
        A.addons[0].websocket_message(
            ws_frame(
                "web3-stream.binance.com",
                json.dumps(
                    {
                        "stream": "w3pc:x",
                        "data": {"bizKey": "ticker", "content": {"p": "1.0"}},
                    }
                ),
            )
        )
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["observed"], 0)
        self.assertEqual(tl["diag"], {"wsFrameNoLegMatch": 1})
        self.assertEqual(A.STORE.diag.get("wsFrameNoLegMatch"), 1)
        self.assertIsNone(tl["legs"][0]["txHash"], "他单 hash 不得挂载")
        A.addons[0].websocket_message(
            self._fin("oid-OTHER", "cid-n1", "0x" + "78" * 32)
        )  # 一等一不等：冲突
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["diag"], {"wsFrameNoLegMatch": 1, "wsFrameAnchorConflict": 1}
        )
        self.assertIsNone(tl["legs"][0]["hkL1aMs"])
        self.assertIsNone(tl["legs"][0]["txHash"])

    def test_no_manifest_resend_earliest_order_leg_wins(self):
        """无 manifest（无槽、不做 dup 归并）下同身份两腿：成功归**最早**出站的 order 腿
        （首次下单请求 = formal 语义），不再取最新腿。"""
        run = "run-r8nm"
        A.STORE.mark_open(run)
        cid = "c0ffee00-0000-4000-8000-0000000000aa"
        self._place(cid, '{"code":"100001005","success":false}')
        self._place(
            cid,
            '{"code":"000000","success":true,"data":{"orderId":"oid-NM-1","clientOrderId":"%s"}}'
            % cid,
        )
        A.addons[0].websocket_message(self._fin("oid-NM-1", cid, "0x" + "aa" * 32))
        legs = A.STORE.timeline(run)["legs"]
        self.assertIsNotNone(legs[0]["hkL1aMs"], "最早腿（首请求）得成功")
        self.assertIsNone(legs[1]["hkL1aMs"])

    def test_fomo_success_never_lands_on_latest_preview(self):
        """同 relayId 多个 v3 preview 也只是候选；success 只落 execution transport 腿。"""
        rid = "0x" + "9a" * 32
        A.STORE.mark_open(
            "run-r8fo",
            manifest=self._manifest("run-r8fo", platform="fomo", chain="robinhood"),
        )
        for _ in range(2):
            fomo_preview(relay=rid)
        fomo_execution()
        fomo_subscribe(rid)
        fomo_status(rid, "success", "0x" + "12" * 32)
        internal = A.STORE.legs["run-r8fo"]
        self.assertIsNone(internal[0]["tSuccessPushMs"])
        self.assertIsNone(internal[1]["tSuccessPushMs"])
        self.assertEqual(internal[0]["anchorRole"], "preview")
        self.assertEqual(internal[1]["anchorRole"], "preview")
        self.assertEqual(internal[2]["anchorRole"], "order")
        self.assertIsNotNone(internal[2]["tSuccessPushMs"])
        self.assertEqual(
            A.STORE.timeline("run-r8fo")["counts"],
            {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0},
        )

    def test_timeline_schema_additions_backward_compatible(self):
        """r8 输出只做**新增**：顶层 diag（dict）、evidence.anchor/successAnchorKeys/
        mergedIntoFlowId；既有键与占位腿形状不变；缺省模式不暴露身份值。"""
        run = "run-r8s"
        A.STORE.mark_open(run, manifest=self._manifest(run, rounds=2))
        self._place(
            "cid-s1",
            '{"code":"000000","success":true,"data":{"orderId":"oid-S-0001","clientOrderId":"cid-s1"}}',
        )
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["schemaVersion"], 2)
        self.assertIsInstance(tl["diag"], dict)
        leg, ph = tl["legs"]
        for k in (
            "chain",
            "platform",
            "round",
            "observationIndex",
            "anchorRole",
            "unbound",
            "dup",
            "pendingBind",
            "tOrderOutMs",
            "tFirstRespMs",
            "tSuccessPushMs",
            "tReceiptMs",
            "hkL1aMs",
            "hkL3Ms",
            "txHash",
            "orderId",
            "clientOrderId",
            "evidence",
            "incomplete",
            "atWall",
        ):
            self.assertIn(k, leg)
        self.assertEqual(
            set(leg["evidence"]),
            {
                "orderFlowId",
                "wsFrameSha",
                "success",
                "receipt",
                "anchor",
                "successAnchorKeys",
                "mergedIntoFlowId",
            },
        )
        self.assertEqual(
            set(leg["evidence"]["anchor"]),
            {"keys", "legacyRegexDiverged", "conflicts", "ambiguous"},
        )
        self.assertIsNone(leg["orderId"], "缺省模式不暴露身份值")
        self.assertNotIn(
            "oid-S-0001", json.dumps(leg["evidence"]), "evidence 不含身份值"
        )
        self.assertEqual(ph["evidence"]["anchor"], None)
        self.assertEqual(ph["incomplete"], "no-order-observed")
        self.assertNotIn("_dupOf", leg)
        self.assertNotIn("_anchor", leg)


# ── r9（2026-09-08）：RHF-09 锚身份冲突否决 / RHF-10 去重边界 ──


class TestR9AnchorConflictVeto(unittest.TestCase):
    """Current FOMO execution-anchor conflicts.

    Old preview-self-anchor cases map to: first subscribe freeze, a different second
    execution subscribe veto, late v3 preview non-conflict, missing candidate fail-closed,
    and cancel/non-success ordering. Preview responses never overwrite an execution anchor.
    """

    RELAY_A = "0x" + "a1" * 32
    RELAY_B = "0x" + "b2" * 32

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        self.polls = []
        A._poll_receipt = lambda *a, **k: self.polls.append(a)
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def _manifest(self, run, rounds=2):
        return {
            "version": 1,
            "runId": run,
            "rounds": rounds,
            "legs": [{"platform": "fomo", "chain": "robinhood", "rounds": rounds}],
        }

    def test_cross_order_second_subscribe_vetoes_late_preview_does_not(self):
        run = "run-r9ab"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        fomo_preview(relay=self.RELAY_A)
        fomo_execution()
        fomo_subscribe(self.RELAY_A)
        exec_a = A.STORE.legs[run][1]
        exec_a["_fomoLastTransportMs"] -= A.FOMO_EXECUTION_FANOUT_MS + 1

        fomo_preview(relay=self.RELAY_B)
        fomo_execution()
        exec_b = A.STORE.legs[run][3]
        # A late candidate can make the cross-order subscribe shape-match; the first
        # execution anchor still freezes. A later different preview is only stale.
        fomo_preview(relay=self.RELAY_A)
        fomo_subscribe(self.RELAY_A)
        self.assertEqual((exec_b.get("_anchor") or {}).get("orderId"), self.RELAY_A)
        late = fomo_preview(relay=self.RELAY_B, respond=False)
        late.response = FakeResp(json.dumps({
            "success": True,
            "responseObject": {
                "source": "relay",
                "v2Swap": {"relaySwapId": self.RELAY_B, "relayTransaction": {"type": "SOLANA"}},
            },
        }))
        A.addons[0].response(late)
        self.assertFalse(exec_b.get("_anchorVeto", False), "late v3 preview 不否决执行锚")
        fomo_subscribe(self.RELAY_B)
        self.assertTrue(exec_b.get("_anchorVeto"), "第二个不同执行 subscribe = 锚冲突")
        self.assertEqual((exec_b.get("_anchor") or {}).get("orderId"), self.RELAY_A)

        fomo_status(self.RELAY_A, "success", "0x" + "12" * 32)
        self.assertIsNotNone(exec_a.get("tSuccessPushMs"))
        self.assertIsNone(exec_b.get("tSuccessPushMs"))
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"], {"requested": 2, "attempted": 1, "observed": 1, "unbound": 1})
        self.assertEqual([p[3] for p in self.polls], ["0x" + "12" * 32])

    def test_subscribe_before_any_valid_candidate_stays_incomplete(self):
        run = "run-r9sf"
        A.STORE.mark_open(run, manifest=self._manifest(run, rounds=1))
        pending = fomo_preview(relay=self.RELAY_A, respond=False)
        fomo_execution()
        fomo_subscribe(self.RELAY_A)
        leg = A.STORE.legs[run][1]
        self.assertEqual(leg.get("incomplete"), "relay-preview-missing")
        pending.response = FakeResp(json.dumps({
            "success": True,
            "responseObject": {
                "source": "relay",
                "v2Swap": {"relaySwapId": self.RELAY_A, "relayTransaction": {"type": "SOLANA"}},
            },
        }))
        A.addons[0].response(pending)
        fomo_status(self.RELAY_A, "success", "0x" + "12" * 32)
        self.assertIsNone(leg.get("tSuccessPushMs"), "迟到 candidate 不能补救已拒 subscribe")
        self.assertEqual(self.polls, [])

    def test_late_preview_after_freeze_no_veto(self):
        run = "run-r9ct"
        A.STORE.mark_open(run, manifest=self._manifest(run, rounds=1))
        fomo_preview(relay=self.RELAY_A)
        fomo_execution()
        fomo_subscribe(self.RELAY_A)
        leg = A.STORE.legs[run][1]
        late = fomo_preview(relay=self.RELAY_B)
        self.assertIsNotNone(late)
        self.assertFalse(leg.get("_anchorVeto", False))
        self.assertEqual((leg.get("_anchor") or {}).get("orderId"), self.RELAY_A)
        fomo_status(self.RELAY_A, "success", "0x" + "12" * 32)
        self.assertIsNotNone(leg.get("tSuccessPushMs"))

    def test_cancel_repeat_success_ordering(self):
        run = "run-r9cr"
        rid = self.RELAY_A
        A.STORE.mark_open(run, manifest=self._manifest(run, rounds=1))
        fomo_preview(relay=rid)
        fomo_execution()
        fomo_subscribe(rid)
        fomo_status(rid, "canceled")
        leg = A.STORE.legs[run][1]
        self.assertIsNone(leg.get("tSuccessPushMs"))
        fomo_status(rid, "success", "0x" + "12" * 32)
        first = leg.get("tSuccessPushMs")
        self.assertIsNotNone(first)
        fomo_status(rid, "success", "0x" + "12" * 32)
        self.assertEqual(leg.get("tSuccessPushMs"), first, "重复 success 不覆盖首观察")
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})
        self.assertEqual(tl["legs"][0]["incomplete"], "no-execution-proof")

    def test_vetoed_leg_only_match_counted_visible(self):
        run = "run-r9vo"
        A.STORE.mark_open(run, manifest=self._manifest(run, rounds=1))
        fomo_preview(relay=self.RELAY_A)
        fomo_execution()
        fomo_subscribe(self.RELAY_A)
        fomo_subscribe(self.RELAY_B)
        leg = A.STORE.legs[run][1]
        self.assertTrue(leg.get("_anchorVeto"))
        fomo_status(self.RELAY_A, "success", "0x" + "12" * 32)
        self.assertIsNone(leg.get("tSuccessPushMs"))
        self.assertEqual(A.STORE.diag.get("wsFrameAnchorVeto"), 1)
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 0, "observed": 0, "unbound": 1})
        self.assertEqual(tl["diag"].get("wsFrameAnchorVeto"), 1)
        self.assertEqual(tl["legs"][1]["incomplete"], "anchor-conflict")
        self.assertEqual(self.polls, [])


class TestR9OrderIdentityBoundaries(unittest.TestCase):
    """RHF-10：同单去重边界。①请求无身份、身份由响应揭示时，后请求先响应不再独占
    formal——formal 资格归最早请求（成功时刻按最早请求）；②同单查找加 platform
    维度——同 orderId 跨平台不合并；③dup 腿收到冲突身份（或 formal 被否决）→
    重开为独立候选（计 orderDupReopened，multi-order-suspect 如实可见），不再永久
    扣在 dup 上吞掉后续帧。"""

    PO = "/bapi/defi/v2/private/wallet-direct/web-dex/place-order"

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: None  # 不验 receipt——只考归属/槽位/计数
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def _req(self, cid=None, chain="BSC"):
        req = {"chain": chain}
        if cid:
            req["clientOrderId"] = cid
        f = FakeFlow("web3.binance.com", self.PO, "POST", req_body=json.dumps(req))
        A.addons[0].request(f)
        return f

    def _resp(self, f, oid, cid, h=None):
        data = {"orderId": oid, "clientOrderId": cid}
        if h:
            data["txHash"] = h
        f.response = FakeResp(json.dumps({"code": "000000", "data": data}))
        A.addons[0].response(f)

    @staticmethod
    def _receipt_ok():
        return {
            "rpc": "https://rpc.invalid",
            "chain": "bsc",
            "pollIntervalMs": 800,
            "status": 1,
            "blockHash": "0x" + "11" * 32,
            "blockNumber": 7,
        }

    @staticmethod
    def _fin(oid, cid, h):
        return ws_frame(
            "web3-stream.binance.com",
            json.dumps(
                {
                    "stream": "w3pc:x",
                    "data": {
                        "bizKey": "DEX_ALL_ORDER",
                        "content": {
                            "orderId": oid,
                            "clientOrderId": cid,
                            "status": "FINISHED",
                            "orderTxId": h,
                        },
                    },
                }
            ),
        )

    def test_response_identity_earliest_request_becomes_formal(self):
        """①X 先请求、Y 后请求（请求均无 clientOrderId）；Y 先响应揭示身份成 formal；
        X 后响应揭示同身份 → formal 资格归 X（最早请求），Y 改判 dup 归并。
        旧码（r8）：X 变 dup、成功起点按 Y（后请求先响应者），L1a′ 不含前段重试。"""
        run = "run-r9e"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 2,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 2}],
            },
        )
        fx = self._req()
        time.sleep(0.02)
        fy = self._req()
        self._resp(fy, "oid-E1", "cid-E1")  # 后请求先响应——旧码在此独占 formal
        self._resp(fx, "oid-E1", "cid-E1")  # 最早请求身份揭示 → 接管 formal
        lx, ly = A.STORE.legs[run]
        self.assertEqual(lx.get("slot"), 0, "最早请求 = formal（保住自己的槽）")
        self.assertFalse(lx.get("dup"))
        self.assertTrue(ly.get("dup"), "后请求改判 dup 归并")
        self.assertIs(ly.get("_dupOf"), lx)
        self.assertIsNone(ly.get("slot"))
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate"), 1)
        A.addons[0].websocket_message(self._fin("oid-E1", "cid-E1", "0x" + "e1" * 32))
        self.assertIsNotNone(lx.get("tSuccessPushMs"))
        self.assertIsNone(ly.get("tSuccessPushMs"), "成功永不留在 dup 腿")
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 1, "observed": 1, "unbound": 0}
        )
        self.assertLess(lx["tOrderOutMs"], ly["tOrderOutMs"])
        self.assertEqual(
            tl["legs"][0]["hkL1aMs"],
            round(lx["tSuccessPushMs"] - lx["tOrderOutMs"], 1),
            "成功时刻按最早请求（平台重发含在 L1a′ 内，docs/binance.md §90 同口径）",
        )
        self.assertEqual(tl["legs"][1]["incomplete"], "duplicate-of-bound-leg")
        self.assertEqual(
            tl["legs"][1]["evidence"]["mergedIntoFlowId"],
            fx.id,
            "后请求 mergedIntoFlowId 指向最早腿",
        )
        self.assertEqual(tl["legs"][0]["evidence"]["orderFlowId"], fx.id)

    def test_transfer_moves_settled_success_to_earliest_leg(self):
        """①乱序残余：成功帧先到（落 Y）再揭示 X 的同身份——已落地成功随 formal 资格
        移交 X（时长按最早请求），Y 清空成功改判 dup；成功时刻本身不变。"""
        run = "run-r9t"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 2,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 2}],
            },
        )
        fx = self._req()
        time.sleep(0.02)
        fy = self._req()
        self._resp(fy, "oid-T1", "cid-T1")
        A.addons[0].websocket_message(
            self._fin("oid-T1", "cid-T1", "0x" + "71" * 32)
        )  # 成功先落 Y
        ly = A.STORE.legs[run][1]
        self.assertIsNotNone(ly.get("tSuccessPushMs"))
        self._resp(fx, "oid-T1", "cid-T1")  # X 身份揭示 → 移交
        lx, ly = A.STORE.legs[run]
        self.assertIsNotNone(
            lx.get("tSuccessPushMs"), "已落地成功随 formal 资格移交最早请求"
        )
        self.assertIsNotNone(lx.get("wsSha"))
        self.assertIsNone(ly.get("tSuccessPushMs"), "成功永不留在 dup 腿（移交同律）")
        self.assertIsNone(ly.get("wsSha"))
        self.assertTrue(ly.get("dup"))
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 1, "observed": 1, "unbound": 0}
        )
        self.assertEqual(
            tl["legs"][0]["hkL1aMs"], round(lx["tSuccessPushMs"] - lx["tOrderOutMs"], 1)
        )
        self.assertGreater(
            tl["legs"][0]["hkL1aMs"], 15.0, "起点前移到最早请求——时长含 X→Y 间隔"
        )

    def test_cross_platform_same_order_id_not_merged(self):
        """②同 orderId 跨平台不合并：binance 与 okx 腿同 orderId 各占其槽、各自成功；
        旧码（r8）去重查找无 platform 范围——后到的 okx 腿被误判 dup（attempted 少计 1）。"""
        run = "run-r9x"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 2,
                "legs": [
                    {"platform": "binance", "chain": "bsc", "rounds": 1},
                    {"platform": "okx", "chain": "bsc", "rounds": 1},
                ],
            },
        )
        fb = self._req("cid-X1")
        self._resp(fb, "SAME-1", "cid-X1")
        fo = FakeFlow(
            "web3.okx.com",
            "/priapi/v6/dx/trade/multi/broadcast",
            "POST",
            req_body=json.dumps({"data": {"chainId": "56"}}),
            resp_body=json.dumps(
                {
                    "code": "0",
                    "data": {"transactionHash": "0x" + "ab" * 32, "orderId": "SAME-1"},
                }
            ),
        )
        A.addons[0].request(fo)
        A.addons[0].response(fo)
        lb, lo = A.STORE.legs[run]
        self.assertFalse(lo.get("dup"), "跨平台同 orderId 不合并")
        self.assertEqual((lb.get("slot"), lo.get("slot")), (0, 1), "各占其平台槽")
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate", 0), 0)
        A.addons[0].websocket_message(self._fin("SAME-1", "cid-X1", "0x" + "b1" * 32))
        A.addons[0].websocket_message(
            ws_frame(
                "wsdexpri.okx.com",
                json.dumps(
                    {
                        "arg": {"channel": "dex-swap-order-info"},
                        "data": {
                            "dexData": {
                                "status": "1",
                                "orderId": "SAME-1",
                                "transactionHash": "0x" + "ab" * 32,
                            }
                        },
                    }
                ),
            )
        )
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["counts"],
            {"requested": 2, "attempted": 2, "observed": 2, "unbound": 0},
            "两平台各自 attempted/observed——互不吞并",
        )
        self.assertIsNotNone(tl["legs"][0]["hkL1aMs"])
        self.assertIsNotNone(tl["legs"][1]["hkL1aMs"])

    def test_dup_leg_conflicting_order_id_reopens_independent(self):
        """③同 clientOrderId 两次成功 ack 但 orderId 不同（docs/binance.md：一轮 >1
        distinct orderId = multiOrderSuspect）——dup 判定被响应身份推翻：重开为独立
        候选、按自身身份重新绑槽（无空槽 → unbound 诊断如实），后续帧各归其腿。
        旧码（r8）：永久 dup + FINISHED(oid-2) 整帧拒收——第二订单执行证据被吞。
        （本用例与 TestR8IdentityRouting.test_dup_with_conflicting_order_id_not_attributed
        互补：那边考帧归属/计数，这边考重开机制本身——含 formal 被否决时子腿重开）。"""
        run = "run-r9m"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 2,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 2}],
            },
        )
        f1 = self._req("cid-M1")
        self._resp(f1, "oid-M1", "cid-M1")
        f2 = self._req("cid-M1")  # 建腿时 dup（请求侧 cid 正向同单）
        lz = A.STORE.legs[run][1]
        self.assertTrue(lz.get("dup"))
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate"), 1)
        self._resp(f2, "oid-M2", "cid-M1")  # 冲突身份 → 同单证明被推翻 → 重开
        self.assertFalse(lz.get("dup"), "冲突身份到达后重开为独立候选")
        self.assertIsNone(lz.get("_dupOf"))
        self.assertTrue(
            lz.get("_multiOrderSuspect"), "multi-order-suspect 内部审计标记"
        )
        self.assertEqual(lz.get("slot"), 0, "有空槽——按自身身份重新绑槽")
        self.assertEqual(
            A.STORE.diag.get("orderReqDuplicate", 0), 0, "重开改记 dup 计数"
        )
        self.assertEqual(A.STORE.diag.get("orderDupReopened"), 1)
        A.addons[0].websocket_message(self._fin("oid-M2", "cid-M1", "0x" + "2d" * 32))
        A.addons[0].websocket_message(self._fin("oid-M1", "cid-M1", "0x" + "1d" * 32))
        lf = A.STORE.legs[run][0]
        self.assertIsNotNone(lz.get("tSuccessPushMs"), "重开腿收自己的成功帧")
        self.assertIsNotNone(lf.get("tSuccessPushMs"))
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["counts"],
            {"requested": 2, "attempted": 2, "observed": 2, "unbound": 0},
            "两个 distinct order 各占其槽、各自 observed——计数如实",
        )
        self.assertEqual(tl["diag"].get("orderDupReopened"), 1, "per-run diag 透出重开")

    def test_formal_veto_reopens_dup_children(self):
        """③二态：dup 腿的 orderId 先并入 formal 锚（首写）；formal 自己的响应揭示
        另一 orderId → formal 锚自相矛盾被否决 → 其 dup 子腿同单证明同失效，重开为
        独立候选。formal 降级 anchor-conflict、observed 不增加；重开腿收自己的成功帧。"""
        run = "run-r9v"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 2,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 2}],
            },
        )
        f1 = self._req("cid-V1")  # formal（请求侧锚只有 cid）
        f2 = self._req("cid-V1")  # 建腿时 dup
        self._resp(f2, "oid-V2", "cid-V1")  # dup 腿 orderId 并入 formal 锚（首写）
        self._resp(f1, "oid-V1", "cid-V1")  # formal 自身响应冲突 → 否决 → 子腿重开
        lf, lz = A.STORE.legs[run]
        self.assertTrue(
            lf.get("_anchorVeto"), "formal 锚（含 dup 并入值）与自身响应冲突 → 否决"
        )
        self.assertEqual(lf.get("incomplete"), "anchor-conflict")
        self.assertEqual(
            (lf.get("_anchor") or {}).get("orderId"),
            "oid-V2",
            "锚首写冻结——冲突值不覆盖",
        )
        self.assertFalse(lz.get("dup"), "formal 被否决 → dup 子腿重开为独立候选")
        self.assertTrue(lz.get("_multiOrderSuspect"))
        self.assertEqual(lz.get("slot"), 0, "重开后按容量补绑")
        self.assertEqual(A.STORE.diag.get("orderDupReopened"), 1)
        self.assertEqual(A.STORE.diag.get("orderReqDuplicate", 0), 0)
        A.addons[0].websocket_message(self._fin("oid-V2", "cid-V1", "0x" + "2v" * 32))
        self.assertIsNotNone(lz.get("tSuccessPushMs"), "重开腿收 oid-V2 成功帧")
        self.assertIsNone(lf.get("tSuccessPushMs"), "被否决 formal 不写成功")
        A.addons[0].websocket_message(self._fin("oid-V1", "cid-V1", "0x" + "1v" * 32))
        self.assertIsNone(
            lf.get("tSuccessPushMs"), "oid-V1 帧与两腿均冲突——不归属（不猜）"
        )
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["counts"],
            {"requested": 2, "attempted": 2, "observed": 1, "unbound": 0},
            "被否决 formal 占 attempted（槽已消费）但不计 observed",
        )
        self.assertEqual(
            tl["diag"].get("wsFrameAnchorConflict"), 1, "oid-V1 帧拒收可见"
        )
        self.assertEqual(tl["diag"].get("orderDupReopened"), 1)

    def test_transfer_inflight_poller_receipt_redirects_to_new_formal(self):
        """①闩锁残余（成功路径）：Y 先响应带 hash 成 formal 并起 poller；X 身份揭示
        触发移交后，Y 的在飞 poller 成功回写必须经 dup→formal 重定向落 X，且闩锁是
        **移交**不是复制——Y 闩锁释放，否则关窗后 run 被 R25 pin 死永不回收。"""
        run = "run-r9p"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 2,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 2}],
            },
        )
        h = "0x" + "ab" * 32
        fx = self._req()
        time.sleep(0.02)
        fy = self._req()
        self._resp(fy, "oid-P1", "cid-P1", h)  # Y formal + txHash → 闩锁+poller（桩）
        ly = A.STORE.legs[run][1]
        self.assertTrue(ly.get("receiptPolling"))
        self._resp(fx, "oid-P1", "cid-P1", h)  # X 身份揭示 → formal 资格移交
        lx = A.STORE.legs[run][0]
        self.assertTrue(lx.get("receiptPolling"), "闩锁随 formal 资格移交 X")
        self.assertFalse(ly.get("receiptPolling"), "移交而非复制——Y 闩锁释放")
        A._settle_receipt(ly, self._receipt_ok())  # Y 的在飞 poller 成功回写
        self.assertIsNotNone(
            lx.get("tReceiptMs"), "receipt 经 dup→formal 重定向落新 formal"
        )
        self.assertIsNone(ly.get("tReceiptMs"), "receipt 同成功一样永不留在 dup 腿")
        A.STORE.mark_close(run)
        with A.STORE.lock:
            self.assertFalse(
                A.STORE._run_pinned_locked(run), "无遗留闩锁——run 可正常回收（R25）"
            )
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 1, "observed": 1, "unbound": 0}
        )
        self.assertEqual(
            tl["legs"][0]["hkL3Ms"],
            round(lx["tReceiptMs"] - lx["tOrderOutMs"], 1),
            "L3′ 起点同样按最早请求",
        )

    def test_transfer_inflight_poller_timeout_redirects_to_new_formal(self):
        """①闩锁残余（失败路径）：移交后 Y 的在飞 poller 超时——incomplete 同样重定向
        到 X（receipt 路径归新 formal），Y 闩锁释放。旧码：超时记在 dup 腿 Y 上、
        X 闩锁永挂（无 receipt 无 incomplete）→ run 被 R25 pin 死。"""
        run = "run-r9pt"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 2,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 2}],
            },
        )
        h = "0x" + "ab" * 32
        fx = self._req()
        time.sleep(0.02)
        fy = self._req()
        self._resp(fy, "oid-PT1", "cid-PT1", h)
        self._resp(fx, "oid-PT1", "cid-PT1", h)  # 移交
        lx, ly = A.STORE.legs[run]
        A._settle_incomplete(ly, "receipt poll timeout")  # Y 的在飞 poller 超时回写
        self.assertEqual(
            lx.get("incomplete"),
            "receipt poll timeout",
            "失败回写同样重定向到新 formal",
        )
        self.assertIsNone(ly.get("incomplete"))
        self.assertFalse(ly.get("receiptPolling"))
        A.STORE.mark_close(run)
        with A.STORE.lock:
            self.assertFalse(
                A.STORE._run_pinned_locked(run),
                "闩锁+incomplete/receipt 必居其一——不 pin 死",
            )
        tl = A.STORE.timeline(run)
        self.assertEqual(
            tl["counts"], {"requested": 2, "attempted": 1, "observed": 0, "unbound": 0}
        )
        self.assertEqual(tl["legs"][0]["incomplete"], "receipt poll timeout")
        self.assertEqual(tl["legs"][1]["incomplete"], "duplicate-of-bound-leg")

    def test_veto_after_receipt_excluded_from_observed(self):
        """RHF-09 残余防线：receipt 先于否决落定的腿，observed 仍不增加（counts 层
        排除）——腿级时间戳保留作诊断，incomplete=anchor-conflict 首写落盘。"""
        run = "run-r9rv"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 1,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 1}],
            },
        )
        h = "0x" + "cd" * 32
        f = self._req("cid-R1")
        self._resp(f, "oid-R1", "cid-R1", h)  # 锚 + hash → 闩锁+poller（桩）
        leg = A.STORE.legs[run][0]
        A._settle_receipt(leg, self._receipt_ok())  # receipt 先落定
        self.assertIsNotNone(leg.get("tReceiptMs"))
        A.STORE.update_anchor(leg, {"orderId": "oid-R9"})  # 冲突身份后到 → 否决
        self.assertTrue(leg.get("_anchorVeto"))
        self.assertEqual(leg.get("incomplete"), "anchor-conflict")
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["attempted"], 1)
        self.assertEqual(
            tl["counts"]["observed"],
            0,
            "receipt 先于否决落定 → counts 层排除（observed 不增加）",
        )
        self.assertEqual(tl["legs"][0]["incomplete"], "anchor-conflict")


# ── r10（2026-09-08）：RHF-09 残余 late veto 撤销 / RHF-17 休眠 parser 逐 entry + 早到帧缓冲 ──


class TestR10LateVetoRevocation(unittest.TestCase):
    """RHF-09 残余（r10）：success/promotion/receipt 先于否决落定的 late-veto 路径——
    合格指标在 timeline 序列化层统一撤销（hkL1aMs/hkL3Ms → null，撤销值入
    hkL1aMsVetoed/hkL3MsVetoed 诊断键，腿带 anchorVeto:true），内部腿的原始事件
    时间保留（证据不删）；observed 不增加。当前 FOMO 形状：execution→subscribe A→success A
    →第二个不同执行 subscribe B；迟到 v3 preview B 本身不再是否决源。"""

    RELAY_A = "0x" + "a1" * 32
    RELAY_B = "0x" + "b2" * 32

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        self.polls = []
        A._poll_receipt = lambda *a, **k: self.polls.append(a)
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def test_success_then_conflict_revokes_qualified_metrics(self):
        """success 后第二个不同执行 subscribe 否决；合格时长撤销、原始证据保留。"""
        run = "run-r10lv"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 2,
                "legs": [{"platform": "fomo", "chain": "robinhood", "rounds": 2}],
            },
        )
        fomo_preview(relay=self.RELAY_A)
        fomo_sign()
        fomo_execution()
        fomo_subscribe(self.RELAY_A)
        fomo_status(self.RELAY_A, "success", "0x" + "12" * 32)
        leg = A.STORE.legs[run][1]
        self.assertIsNotNone(leg.get("tSuccessPushMs"), "成功先于否决落定")
        self.assertEqual(leg.get("anchorRole"), "order")
        recorded = round(leg["tSuccessPushMs"] - leg["_fomoSign"]["t"], 1)
        fomo_subscribe(self.RELAY_B)
        self.assertTrue(leg.get("_anchorVeto"))
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        out = tl["legs"][1]
        self.assertEqual(out["anchorVeto"], True)
        self.assertIsNone(out["hkL1aMs"], "合格 L1a′ 撤销")
        self.assertEqual(out["hkL1aMsVetoed"], recorded, "被撤销值保留在诊断键")
        self.assertIsNone(out["hkL3Ms"])
        self.assertIsNone(out["hkL3MsVetoed"])
        self.assertEqual(out["incomplete"], "anchor-conflict")
        self.assertIsNotNone(out["tSuccessPushMs"], "原始事件时间仍在私有 raw")
        self.assertIsNotNone(out["evidence"]["wsFrameSha"])
        self.assertEqual(
            tl["counts"],
            {"requested": 2, "attempted": 1, "observed": 0, "unbound": 0},
            "槽已消费仍占 attempted；observed 不增加",
        )
        ph = tl["legs"][2]
        self.assertEqual(
            (ph["anchorVeto"], ph["hkL1aMsVetoed"], ph["hkL3MsVetoed"]),
            (False, None, None),
            "占位腿形状齐整",
        )

    def test_receipt_then_conflict_revokes_l3(self):
        """receipt-already-latched-then-conflict：receipt 先落定（hkL3 有值），冲突身份
        后到 → 否决 → hkL3Ms 撤销为 null、撤销值入 hkL3MsVetoed；observed 不增加。"""
        run = "run-r10rv"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 1,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 1}],
            },
        )
        h = "0x" + "cd" * 32
        f = FakeFlow(
            "web3.binance.com",
            "/bapi/defi/v2/private/wallet-direct/web-dex/place-order",
            "POST",
            req_body=json.dumps({"clientOrderId": "cid-R1", "chain": "BSC"}),
            resp_body=json.dumps(
                {
                    "code": "000000",
                    "data": {
                        "orderId": "oid-R1",
                        "clientOrderId": "cid-R1",
                        "txHash": h,
                    },
                }
            ),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        leg = A.STORE.legs[run][0]
        A._settle_receipt(
            leg,
            {
                "rpc": "https://rpc.invalid",
                "chain": "bsc",
                "pollIntervalMs": 800,
                "status": 1,
                "blockHash": "0x" + "11" * 32,
                "blockNumber": 7,
            },
        )
        self.assertIsNotNone(leg.get("tReceiptMs"))
        recorded_l3 = round(leg["tReceiptMs"] - leg["tOrderOutMs"], 1)
        A.STORE.update_anchor(leg, {"orderId": "oid-R9"})  # 冲突身份后到 → 否决
        self.assertTrue(leg.get("_anchorVeto"))
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        out = tl["legs"][0]
        self.assertIsNone(out["hkL3Ms"], "合格 L3′ 撤销")
        self.assertEqual(out["hkL3MsVetoed"], recorded_l3, "被撤销 L3′ 值保留在诊断键")
        self.assertIsNotNone(out["tReceiptMs"], "原始 receipt 观察时间保留（诊断）")
        self.assertIsNotNone(out["evidence"]["receipt"], "receipt 证据本体保留（诊断）")
        self.assertEqual(tl["counts"]["observed"], 0)

    def test_clean_leg_serialization_shape(self):
        """非否决腿：anchorVeto=False、*Vetoed 键恒 null（新增键只增不改，形状稳定）。"""
        run = "run-r10ok"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 1,
                "legs": [{"platform": "binance", "chain": "bsc", "rounds": 1}],
            },
        )
        f = FakeFlow(
            "web3.binance.com",
            "/bapi/defi/v2/private/wallet-direct/web-dex/place-order",
            "POST",
            req_body=json.dumps({"clientOrderId": "cid-OK", "chain": "BSC"}),
            resp_body=json.dumps(
                {
                    "code": "000000",
                    "data": {"orderId": "oid-OK", "clientOrderId": "cid-OK"},
                }
            ),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        A.addons[0].websocket_message(
            ws_frame(
                "web3-stream.binance.com",
                json.dumps(
                    {
                        "stream": "w3pc:x",
                        "data": {
                            "bizKey": "DEX_ALL_ORDER",
                            "content": {
                                "orderId": "oid-OK",
                                "clientOrderId": "cid-OK",
                                "status": "FINISHED",
                                "orderTxId": "0x" + "0a" * 32,
                            },
                        },
                    }
                ),
            )
        )
        out = A.STORE.timeline(run)["legs"][0]
        self.assertEqual(out["anchorVeto"], False)
        self.assertIsNone(out["hkL1aMsVetoed"])
        self.assertIsNone(out["hkL3MsVetoed"])
        self.assertIsNotNone(out["hkL1aMs"], "非否决腿合格指标不受影响")


class TestR10GmgnOkxPerEntry(unittest.TestCase):
    """RHF-17a/b（r10）：GMGN/OKX 休眠 parser 逐 entry 化。①HTTP 响应：同一 entry 的
    身份/hash 才可组合——跨 entry 拼接曾制造假锚（entry1 的 oi + entry2 的 hash），
    真实成功帧随即「冲突」被拒/误否决（跨 entry 假冲突）；②WS 帧：data 列表逐
    entry 独立路由/判定——目标在第二 entry 不再漏关联（旧码 data[0]-only）。"""

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: None
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    SIG_A = "5" * 88
    SIG_B = "4" * 88

    def _gmgn_order(self, run, resp_body):
        f = FakeFlow(
            "gmgn.ai",
            "/tapi/v1/swap_batch_order",
            "POST",
            req_body=json.dumps({"chain": "sol"}),
            resp_body=resp_body,
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        return f

    def test_gmgn_cross_entry_no_manufactured_conflict(self):
        """响应 data=[{"oi": ordA}, {"hash": hB}]（不同 entry 的 disjoint 字段）：
        旧码整 body 归并 → 锚 {orderId: ordA, txHash: hB}——ordA 的真实成功帧（hA）
        随即与锚「冲突」被拒（假冲突）。r10：跨 entry 不拼接 → 锚 fail-closed 为空
        + ambiguous 可见；成功帧零命中如实计数；腿不否决、不冲突。"""
        body = json.dumps({"code": 0, "data": [{"oi": "ordA"}, {"hash": self.SIG_B}]})
        ids = A._gmgn_resp_ids(body)
        self.assertNotIn(
            "orderId", ids, "跨 entry 不拼接身份（旧码：oi(ordA)+hash(hB) 拼成同一锚）"
        )
        self.assertNotIn("txHash", ids)
        self.assertEqual(
            ids.get("_ambiguous"),
            ["orderId", "txHash"],
            "无法证明同单 → fail-closed + 歧义可见",
        )
        run = "run-r10xa"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 1,
                "legs": [{"platform": "gmgn", "chain": "solana", "rounds": 1}],
            },
        )
        self._gmgn_order(run, body)
        leg = A.STORE.legs[run][0]
        self.assertEqual(
            leg.get("_anchor") or {}, {}, "无锚——成功帧结构上不可能正向关联"
        )
        A.addons[0].websocket_message(
            ws_frame(
                "ws.gmgn.ai",
                json.dumps(
                    {
                        "channel": "tg_processed_order_info",
                        "data": [
                            {
                                "h": "3" * 88,
                                "oi": "ordA",
                                "st": "successful",
                                "si": "buy",
                                "ch": "sol",
                            }
                        ],
                    }
                ),
            )
        )
        self.assertFalse(leg.get("_anchorVeto", False), "不制造假冲突/误否决")
        self.assertIsNone(leg.get("tSuccessPushMs"))
        A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        self.assertNotIn(
            "anchorConflict",
            tl["diag"],
            "无跨 entry 拼接 → 无锚冲突计数（旧码 wsFrameAnchorConflict）",
        )
        self.assertNotIn("wsFrameAnchorConflict", tl["diag"])
        self.assertEqual(
            tl["diag"].get("wsFrameNoLegMatch"), 1, "无锚腿的成功帧零命中——如实计数不吞"
        )
        self.assertEqual(tl["legs"][0]["incomplete"], "no-success-observed")
        self.assertEqual(
            tl["legs"][0]["evidence"]["anchor"]["ambiguous"], ["orderId", "txHash"]
        )
        self.assertEqual(tl["counts"]["observed"], 0)

    def test_gmgn_second_entry_identity_associated(self):
        """目标在第二 entry（RHF-17b）：响应 data=[{噪声}, {oi, hash}]——身份在第二
        entry 也照常建锚（deferred binding，不再首-entry-only）；WS 帧目标条目在
        data[1] 也照常路由/采纳（旧码 ids 只取 data[0] → 整帧漏关联）。"""
        run = "run-r10x2"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 1,
                "legs": [{"platform": "gmgn", "chain": "solana", "rounds": 1}],
            },
        )
        self._gmgn_order(
            run,
            json.dumps(
                {
                    "code": 0,
                    "data": [{"note": "noise-entry"}, {"oi": "g1", "hash": self.SIG_A}],
                }
            ),
        )
        leg = A.STORE.legs[run][0]
        self.assertEqual(
            (leg.get("_anchor") or {}).get("orderId"),
            "g1",
            "第二 entry 的身份照常建立锚",
        )
        A.addons[0].websocket_message(
            ws_frame(
                "ws.gmgn.ai",
                json.dumps(
                    {
                        "channel": "tg_order_info",
                        "data": [
                            {
                                "h": self.SIG_B,
                                "oi": "gOther",
                                "st": "successful",
                                "si": "buy",
                                "ch": "sol",
                            },  # 他单成功（entry 0）
                            {
                                "h": self.SIG_A,
                                "oi": "g1",
                                "st": "successful",
                                "si": "buy",
                                "ch": "sol",
                            },
                        ],
                    }
                ),
            )
        )  # 本单成功（entry 1）
        self.assertIsNotNone(
            leg.get("tSuccessPushMs"),
            "目标在第二 entry 照常采纳（旧码：data[0]-only 漏报）",
        )
        self.assertEqual(
            leg.get("txHash"), self.SIG_A, "hash 取本单 entry——不取 entry 0 的他单 hash"
        )
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["observed"], 1)
        self.assertEqual(
            tl["diag"].get("wsFrameNoLegMatch"), 1, "他单 entry 零命中如实计数"
        )
        self.assertEqual(
            tl["legs"][0]["evidence"]["successAnchorKeys"], ["orderId", "txHash"]
        )

    def test_okx_second_entry_associated(self):
        """OKX 同律：data 列表逐 dexData entry——目标在第二 entry 照常关联；
        HTTP 侧 batchBroadcast 的 data 列表同样逐 entry（身份/hash 同 entry 才组合）。"""
        h1, h2 = "0x" + "ab" * 32, "0x" + "cd" * 32
        # 单元级：跨 entry disjoint 字段不拼接
        amb = A._okx_resp_ids(
            json.dumps(
                {"code": "0", "data": [{"orderId": "ord-1"}, {"transactionHash": h1}]}
            )
        )
        self.assertNotIn("orderId", amb)
        self.assertEqual(amb.get("_ambiguous"), ["orderId", "txHash"])
        # 单元级：正向一致的多个 entry 并集（同单证据分散在多 entry 仍可关联）
        same = A._okx_resp_ids(
            json.dumps(
                {
                    "code": "0",
                    "data": [
                        {"orderId": "ord-1", "transactionHash": h1},
                        {"orderId": "ord-1"},
                    ],
                }
            )
        )
        self.assertEqual(
            same, {"orderId": "ord-1", "txHash": h1}, "共同键全等的 entry 可并集"
        )
        run = "run-r10o2"
        A.STORE.mark_open(
            run,
            manifest={
                "version": 1,
                "runId": run,
                "rounds": 1,
                "legs": [{"platform": "okx", "chain": "bsc", "rounds": 1}],
            },
        )
        f = FakeFlow(
            "web3.okx.com",
            "/priapi/v6/dx/trade/multi/batchBroadcast",
            "POST",
            req_body=json.dumps({"data": {"chainId": "56"}}),
            resp_body=json.dumps(
                {"code": "0", "data": [{"orderId": "ord1", "transactionHash": h1}]}
            ),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        A.addons[0].websocket_message(
            ws_frame(
                "wsdexpri.okx.com",
                json.dumps(
                    {
                        "arg": {"channel": "dex-across-order-info"},
                        "data": [
                            {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "ordOther",
                                    "transactionHash": h2,
                                    "chainId": "56",
                                }
                            },
                            {
                                "dexData": {
                                    "status": "1",
                                    "orderId": "ord1",
                                    "transactionHash": h1,
                                    "chainId": "56",
                                }
                            },
                        ],
                    }
                ),
            )
        )
        leg = A.STORE.legs[run][0]
        self.assertIsNotNone(leg.get("tSuccessPushMs"), "目标在第二 entry 照常采纳")
        self.assertEqual(leg.get("txHash"), h1, "hash 取本单 entry")
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["observed"], 1)
        self.assertEqual(
            tl["diag"].get("wsFrameNoLegMatch"), 1, "他单 entry 零命中如实计数"
        )


class TestR10EarlyWsBuffer(unittest.TestCase):
    """RHF-17c（r10）：WS 成功帧先于其 HTTP 响应到达（docs/okx.md §2.4：Sol 的
    /broadcast 常晚于 WS 确认）——缓冲保留单调源时间/窗口 epoch/方向，响应建立锚
    后按实时帧同一管线重审采纳（成功时刻用源时间）；关窗/重放/冲突不采纳。"""

    H1 = "0x" + "ab" * 32

    def setUp(self):
        fresh()
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "status": "0x1",
            "blockNumber": "0x1",
            "blockHash": "0x" + "99" * 32,
            "transactionHash": p[0],
        }
        self.addCleanup(setattr, A, "_jsonrpc", orig)

    def _manifest(self, run):
        return {
            "version": 1,
            "runId": run,
            "rounds": 1,
            "legs": [{"platform": "okx", "chain": "bsc", "rounds": 1}],
        }

    def _okx_req(self, resp_oid="ord1", resp_h=H1):
        return FakeFlow(
            "web3.okx.com",
            "/priapi/v6/dx/trade/multi/broadcast",
            "POST",
            req_body=json.dumps({"data": {"chainId": "56"}}),
            resp_body=json.dumps(
                {"code": "0", "data": {"transactionHash": resp_h, "orderId": resp_oid}}
            ),
        )

    def _okx_success(self, oid="ord1", h=H1):
        return ws_frame(
            "wsdexpri.okx.com",
            json.dumps(
                {
                    "arg": {"channel": "dex-swap-order-info"},
                    "data": {
                        "dexData": {
                            "status": "1",
                            "orderId": oid,
                            "transactionHash": h,
                            "chainId": "56",
                        }
                    },
                }
            ),
        )

    def test_success_before_http_response_adopted_with_source_time(self):
        """核心形状：请求 →（响应未到）WS 成功帧 → 缓冲（无成功、计 wsFrameBuffered）
        → 响应建立锚 → 重审采纳，成功时刻 = 帧源时间（非重审时刻）。"""
        run = "run-r10eb"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        f = self._okx_req()
        A.addons[0].request(f)
        time.sleep(0.05)
        A.addons[0].websocket_message(self._okx_success())  # 成功帧先于响应
        leg = A.STORE.legs[run][0]
        self.assertIsNone(
            leg.get("tSuccessPushMs"), "锚未建立——早到帧不得直接采纳（缓冲待定）"
        )
        self.assertEqual(A.STORE.diag.get("wsFrameBuffered"), 1)
        self.assertNotIn("wsFrameNoLegMatch", A.STORE.diag, "锚待定 → 零命中推迟计数")
        time.sleep(0.05)
        A.addons[0].response(f)  # 响应建立锚 → 重审
        self.assertIsNotNone(leg.get("tSuccessPushMs"), "响应落地后早到帧被采纳")
        self.assertLess(
            leg["tSuccessPushMs"],
            leg["tFirstRespMs"],
            "成功时刻 = 帧源时间（先于响应）",
        )
        time.sleep(0.25)
        tl = A.STORE.timeline(run)
        out = tl["legs"][0]
        self.assertEqual(
            out["hkL1aMs"], round(leg["tSuccessPushMs"] - leg["tOrderOutMs"], 1)
        )
        self.assertGreaterEqual(
            out["hkL1aMs"], 40.0, "L1a′ 含请求→成功帧真实间隔（不从响应起算）"
        )
        self.assertIsNotNone(out["hkL3Ms"], "hash 来自响应锚/帧一致 → receipt 轮询正常")
        self.assertEqual(
            tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0}
        )
        self.assertNotIn("wsFrameNoLegMatch", tl["diag"])

    def test_early_frame_window_closed_not_adopted(self):
        """关窗不采纳：缓冲后未等响应即关窗 → freeze 弃缓冲并按零命中终态计数；
        迟到的响应（腿已冻结）不再建锚、不再重审。"""
        run = "run-r10ec"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        f = self._okx_req()
        A.addons[0].request(f)
        A.addons[0].websocket_message(self._okx_success())
        self.assertEqual(A.STORE.diag.get("wsFrameBuffered"), 1)
        A.STORE.mark_close(run)  # 关窗 → 弃缓冲
        self.assertEqual(
            A.STORE.diag.get("wsFrameNoLegMatch"),
            1,
            "缓冲单元零命中终态——如实计数不静默",
        )
        A.addons[0].response(f)  # 迟到响应不得复活
        leg = A.STORE.legs[run][0]
        self.assertIsNone(leg.get("tSuccessPushMs"))
        self.assertEqual((leg.get("_anchor") or {}), {}, "冻结腿不再建锚")
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["observed"], 0)
        self.assertEqual(tl["legs"][0]["incomplete"], "no-success-observed")

    def test_early_frame_conflict_not_adopted(self):
        """冲突不采纳：缓冲帧 {orderId: ord1, txHash: hWrong}；响应锚 {ord1, hRight}
        → 重审路由判冲突（同单一等一不等）→ 终态拒收，不缓冲、不采纳、hash 不被覆盖。"""
        orig_poll = A._poll_receipt
        A._poll_receipt = lambda *a, **k: None  # 隔离 receipt 路径——只考冲突门
        self.addCleanup(setattr, A, "_poll_receipt", orig_poll)
        run = "run-r10ecf"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        f = self._okx_req()
        A.addons[0].request(f)
        h_wrong = "0x" + "77" * 32
        A.addons[0].websocket_message(self._okx_success(h=h_wrong))
        self.assertEqual(A.STORE.diag.get("wsFrameBuffered"), 1)
        A.addons[0].response(f)
        leg = A.STORE.legs[run][0]
        self.assertIsNone(leg.get("tSuccessPushMs"), "与响应锚冲突的缓冲帧不得采纳")
        self.assertEqual(leg.get("txHash"), self.H1, "锚 hash 不被冲突帧覆盖")
        self.assertEqual(
            A.STORE.diag.get("wsFrameAnchorConflict"), 1, "冲突终态如实计数"
        )
        self.assertEqual(A.STORE.ws_buffer.get(run) or [], [], "冲突是终态——不回缓冲")
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["observed"], 0)

    def test_early_frame_replay_not_double_adopted(self):
        """重放不采纳第二份：两份相同成功帧先于响应到达 → 都缓冲 → 重审时第一份
        采纳、第二份首写冻结拦截；采纳后实时重放同样不写。成功时刻 = 首帧源时间。"""
        run = "run-r10er"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        f = self._okx_req()
        A.addons[0].request(f)
        time.sleep(0.03)
        A.addons[0].websocket_message(self._okx_success())  # 首帧
        time.sleep(0.03)
        A.addons[0].websocket_message(self._okx_success())  # 重放副本（同缓冲）
        A.addons[0].response(f)
        leg = A.STORE.legs[run][0]
        t_first = leg.get("tSuccessPushMs")
        witness = dict(leg["successEvidence"])
        self.assertEqual(witness["status"], "1")
        self.assertEqual(witness["observedAtMs"], t_first)
        self.assertEqual(witness["txHash"], self.H1)
        self.assertEqual(witness["frameSha"], leg["wsSha"])
        self.assertIn("txHash", witness["matchedKeys"])
        self.assertIsNotNone(t_first)
        evs = [e for e in A.STORE.events[run] if e.get("kind") == "ws_success"]
        self.assertEqual(len(evs), 1, "重放副本不产生第二次成功事件")
        A.addons[0].websocket_message(self._okx_success())  # 采纳后实时重放
        self.assertEqual(leg.get("tSuccessPushMs"), t_first, "首写冻结——重放不覆盖")
        self.assertEqual(leg["successEvidence"], witness)
        self.assertEqual(A.STORE.timeline(run, full=True)["legs"][0]["evidence"]["success"], witness)
        self.assertNotEqual(A.STORE.timeline(run)["legs"][0]["evidence"]["success"]["txHash"], self.H1)
        time.sleep(0.25)
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["observed"], 1)

    def test_buffer_gate_requires_anchorless_leg(self):
        """缓冲门：该平台开窗腿均已有锚（响应已到）→ 零命中即终态，不缓冲——
        他单/陈旧帧不占用预算（与 r8/r9 实时帧计数口径一致）。"""
        run = "run-r10eg"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        f = self._okx_req()
        A.addons[0].request(f)
        A.addons[0].response(f)  # 锚已建立
        A.addons[0].websocket_message(
            self._okx_success(oid="ord-OTHER", h="0x" + "55" * 32)
        )
        self.assertNotIn("wsFrameBuffered", A.STORE.diag, "无锚待定腿 → 不缓冲")
        self.assertEqual(
            A.STORE.diag.get("wsFrameNoLegMatch"), 1, "零命中即终态计数（不推迟）"
        )
        self.assertEqual(A.STORE.ws_buffer.get(run) or [], [])


# ── r10 续：控制面端口 env 覆盖 / 采集身份 captureIdentity 持久化 ──


class _EnvGuard:
    """具名 env 变量的保存/恢复（绝不 dump/打印 environ 内容）。"""

    def __init__(self, test, *names):
        self._saved = {n: os.environ.get(n) for n in names}
        test.addCleanup(self.restore)

    def restore(self):
        for n, v in self._saved.items():
            if v is None:
                os.environ.pop(n, None)
            else:
                os.environ[n] = v


class TestR10CtrlPortEnv(unittest.TestCase):
    """r10：SPEEDEX_HK_CTRL_PORT 覆盖控制面监听端口（隔离实验 unit 与生产同机并存，
    speedex-mitm-exp.service 设 18072）——缺省/非法一律 8072，绝不因坏 env 崩溃。"""

    def setUp(self):
        fresh()
        self._env = _EnvGuard(self, "SPEEDEX_HK_CTRL_PORT")

    def test_port_resolver_default_and_valid(self):
        os.environ.pop("SPEEDEX_HK_CTRL_PORT", None)
        self.assertEqual(A._ctrl_port(), 8072, "未设置 → 缺省 8072（逐字节旧行为）")
        os.environ["SPEEDEX_HK_CTRL_PORT"] = "18072"
        self.assertEqual(A._ctrl_port(), 18072)
        os.environ["SPEEDEX_HK_CTRL_PORT"] = " 18072 "
        self.assertEqual(A._ctrl_port(), 18072, "空白容忍")
        os.environ["SPEEDEX_HK_CTRL_PORT"] = "1"
        self.assertEqual(A._ctrl_port(), 1, "下界合法")
        os.environ["SPEEDEX_HK_CTRL_PORT"] = "65535"
        self.assertEqual(A._ctrl_port(), 65535, "上界合法")

    def test_port_resolver_invalid_falls_back(self):
        for bad in (
            "",
            "   ",
            "abc",
            "18072.5",
            "0x46A8",
            "-1",
            "0",
            "65536",
            "99999",
            "True",
            "1e4",
        ):
            os.environ["SPEEDEX_HK_CTRL_PORT"] = bad
            self.assertEqual(
                A._ctrl_port(), 8072, f"非法值 {bad!r} → 回退 8072（不崩溃）"
            )

    def test_listener_follows_env_port(self):
        """集成：env=18072 → 重绑后控制面在 18072 服务且 8072 不再监听；恢复 env
        后回到 8072。takeover/bindError 注册表不残留污染。"""
        os.environ["SPEEDEX_HK_CTRL_PORT"] = "18072"
        A._start_ctrl()

        def restore_8072():
            os.environ.pop("SPEEDEX_HK_CTRL_PORT", None)
            A._start_ctrl()

        self.addCleanup(restore_8072)
        code, body = _http_json("GET", "http://127.0.0.1:18072/health")
        self.assertEqual((code, body["ok"]), (200, True))
        self.assertEqual(
            body["captureIdentity"]["ctrlPort"], 18072, "health 自报实际监听端口"
        )
        with self.assertRaises(urllib.error.URLError):
            _http_json("GET", "http://127.0.0.1:8072/health")
        reg = A._ctrl_registry()
        self.assertIsNone(reg.get("bindError"))
        self.assertFalse(reg.get("takeover"), "空 Store 重绑不制造 takeover 记录")


class TestR10CaptureIdentity(unittest.TestCase):
    """r10（RHF-15 持久化）：每批采集/解密身份 captureIdentity——实际生效的
    allow_hosts 宿主模式集（mitmproxy ctx.options 真实生效值优先于 env 声明；
    不可观测 → unavailable 不猜）+ 控制面端口；timeline 与 /health 同源。
    只含 host 正则配置事实：有界（≤16 条、每条 ≤512 字符），不落凭据/env dump。"""

    PAT = r"^(.*\.)?(turnkey\.com|padre\.gg|binance\.com|fomo\.family|relay\.link)(:\d+)?$"

    def setUp(self):
        fresh()
        self._env = _EnvGuard(self, "SPEEDEX_HK_ALLOW_HOSTS", "SPEEDEX_HK_CTRL_PORT")
        os.environ.pop("SPEEDEX_HK_ALLOW_HOSTS", None)
        os.environ.pop("SPEEDEX_HK_CTRL_PORT", None)
        # Explicitly model a missing dependency even on a deployment host with
        # mitmproxy installed. Other tests may already have imported its ctx.
        from unittest.mock import patch
        guard = patch.dict(sys.modules, {"mitmproxy": None, "mitmproxy.ctx": None})
        guard.start()
        self.addCleanup(guard.stop)

    def _fake_mitmproxy(self, allow_hosts):
        """注入假 mitmproxy 模块（ctx.options.allow_hosts）——离线验证真实生效值路径。"""
        mod = types.ModuleType("mitmproxy")
        mod.ctx = types.SimpleNamespace(
            options=types.SimpleNamespace(allow_hosts=allow_hosts)
        )
        sys.modules["mitmproxy"] = mod
        self.addCleanup(sys.modules.pop, "mitmproxy", None)

    def test_unavailable_when_unobservable(self):
        ci = A._collection_identity()["captureIdentity"]
        self.assertEqual(
            ci,
            {"allowHosts": None, "allowHostsSource": "unavailable", "allowHostsSha256": None,
             "allowHostsCount": None, "allowHostsChars": None, "ctrlPort": 8072},
            "无法自观测且无 env 声明 → 未知不猜（预览与 v10.44 全量摘要皆 null，不按当前矩阵反填）",
        )

    def test_env_fallback_declared_source(self):
        os.environ["SPEEDEX_HK_ALLOW_HOSTS"] = self.PAT
        ci = A._collection_identity()["captureIdentity"]
        self.assertEqual(ci["allowHosts"], [self.PAT])
        self.assertEqual(ci["allowHostsSource"], "env", "unit 声明值来源如实标注")
        self.assertEqual(ci["ctrlPort"], 8072)

    def test_mitmproxy_options_preferred_over_env(self):
        os.environ["SPEEDEX_HK_ALLOW_HOSTS"] = "^env-claim$"
        pats = [self.PAT, r"^example\.com$"]
        self._fake_mitmproxy(pats)
        ci = A._collection_identity()["captureIdentity"]
        self.assertEqual(ci["allowHosts"], pats, "真实生效值优先于 env 声明")
        self.assertEqual(ci["allowHostsSource"], "mitmproxy-options")
        # 空列表 = 未设白名单（全量拦截）——是真实生效值，不回退 env
        ci2 = A._capture_identity()
        self.assertEqual(ci2["allowHosts"], pats)
        sys.modules.pop("mitmproxy")
        self._fake_mitmproxy([])
        self.assertEqual(
            A._capture_identity()["allowHosts"],
            [],
            "空 allow_hosts 如实报告（全量拦截事实）",
        )
        self.assertEqual(A._capture_identity()["allowHostsSource"], "mitmproxy-options")

    def test_patterns_bounded(self):
        self._fake_mitmproxy([f"^h{i}\\.example$" for i in range(20)] + ["x" * 600])
        hosts, source = A._effective_allow_hosts()
        self.assertEqual(source, "mitmproxy-options")
        self.assertEqual(len(hosts), 16, "模式集有界 ≤16")
        self.assertTrue(all(len(h) <= 512 for h in hosts), "每条 ≤512 字符")

    def test_identity_in_timeline_and_health(self):
        os.environ["SPEEDEX_HK_ALLOW_HOSTS"] = self.PAT
        tl = A.STORE.timeline("run-ci-none")
        self.assertEqual(
            tl["captureIdentity"]["allowHosts"],
            [self.PAT],
            "timeline 自带采集身份（每批持久化）",
        )
        self.assertEqual(tl["captureIdentity"]["allowHostsSource"], "env")
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual(code, 200)
        self.assertEqual(
            body["captureIdentity"], tl["captureIdentity"], "/health 与 timeline 同源"
        )
        blob = json.dumps(body["captureIdentity"])
        self.assertNotIn("SPEEDEX_", blob, "只含配置事实——不含 env 名/值 dump")


class TestCaptureScopeDigestV1044(unittest.TestCase):
    """v10.44: captureIdentity names the full effective allow_hosts, not only its bounded preview. The preview keeps its
    bound (≤ 16 patterns, each ≤ 512 chars); allowHostsSha256 / allowHostsCount / allowHostsChars identify the whole
    value from the same read. The production unit's single ~1000-char alternation was widened by v10.43 after char 512,
    so the preview alone could not tell the two scopes apart."""

    V1043_ALT = r"[a-z0-9]+(?:-[a-z0-9]+)*\.(?:bsc|robinhood-mainnet)\.quiknode\.pro|"

    def setUp(self):
        fresh()
        self._env = _EnvGuard(self, "SPEEDEX_HK_ALLOW_HOSTS", "SPEEDEX_HK_CTRL_PORT")
        os.environ.pop("SPEEDEX_HK_ALLOW_HOSTS", None)
        os.environ.pop("SPEEDEX_HK_CTRL_PORT", None)
        guard = patch.dict(sys.modules, {"mitmproxy": None, "mitmproxy.ctx": None})
        guard.start()
        self.addCleanup(guard.stop)

    def _fake_mitmproxy(self, allow_hosts):
        mod = types.ModuleType("mitmproxy")
        mod.ctx = types.SimpleNamespace(options=types.SimpleNamespace(allow_hosts=allow_hosts))
        sys.modules["mitmproxy"] = mod
        self.addCleanup(sys.modules.pop, "mitmproxy", None)

    @staticmethod
    def _unit_allow_hosts(name):
        """The logical allow_hosts value mitmdump receives from a unit (systemd unescapes a doubled backslash in "…")."""
        txt = (Path(__file__).parent / name).read_text(encoding="utf-8")
        m = re.search(r'--set "allow_hosts=([^"]+)"', txt)
        assert m, name
        return m.group(1).replace("\\\\", "\\")

    def _identity_under_env(self, value):
        os.environ["SPEEDEX_HK_ALLOW_HOSTS"] = value
        return A._capture_identity()

    def test_v1043_widening_changes_the_digest_not_the_preview(self):
        widened = self._unit_allow_hosts("speedex-mitm.service")
        self.assertIn(self.V1043_ALT, widened)
        self.assertGreater(widened.index(self.V1043_ALT), 512, "the v10.43 alternative sits beyond the preview bound")
        before = widened.replace(self.V1043_ALT, "", 1)
        old, new = self._identity_under_env(before), self._identity_under_env(widened)
        self.assertEqual(old["allowHosts"], new["allowHosts"], "the bounded preview cannot tell the scopes apart")
        self.assertEqual(len(new["allowHosts"][0]), 512)
        self.assertNotEqual(old["allowHostsSha256"], new["allowHostsSha256"], "the full-value digest does")
        self.assertEqual([old["allowHostsCount"], new["allowHostsCount"]], [1, 1])
        self.assertEqual([old["allowHostsChars"], new["allowHostsChars"]], [len(before), len(widened)])
        self.assertEqual(new["allowHostsChars"] - old["allowHostsChars"], len(self.V1043_ALT))
        # the local unit is byte-equal to production, so it reads the same scope identity
        self.assertEqual(self._identity_under_env(self._unit_allow_hosts("speedex-mitm-local.service"))["allowHostsSha256"],
                         new["allowHostsSha256"])

    def test_canonical_form_and_source_independence(self):
        pats = [r"^a\.example$", r"^b\.example(:\d+)?$"]
        canon = b'["^a\\\\.example$","^b\\\\.example(:\\\\d+)?$"]'
        self._fake_mitmproxy(pats)
        ci = A._capture_identity()
        self.assertEqual(ci["allowHostsSource"], "mitmproxy-options")
        self.assertEqual(ci["allowHostsSha256"], hashlib.sha256(canon).hexdigest(), "sha256 of the compact JSON array")
        self.assertEqual([ci["allowHostsCount"], ci["allowHostsChars"]], [2, len(pats[0]) + len(pats[1])])
        # the same single value reads the same digest whether it comes from mitmproxy options or the env declaration
        sys.modules.pop("mitmproxy")
        value = self._unit_allow_hosts("speedex-mitm.service")
        from_env = self._identity_under_env(value)
        self._fake_mitmproxy([value])
        from_opts = A._capture_identity()
        self.assertEqual([from_env["allowHostsSource"], from_opts["allowHostsSource"]], ["env", "mitmproxy-options"])
        self.assertEqual(from_env["allowHostsSha256"], from_opts["allowHostsSha256"])
        self.assertEqual(from_opts["allowHostsSha256"],
                         hashlib.sha256(json.dumps([value], ensure_ascii=False, separators=(",", ":")).encode()).hexdigest())

    def test_empty_list_and_unavailable(self):
        self._fake_mitmproxy([])
        ci = A._capture_identity()
        self.assertEqual([ci["allowHosts"], ci["allowHostsSha256"], ci["allowHostsCount"], ci["allowHostsChars"]],
                         [[], "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945", 0, 0],
                         "no allowlist (intercept everything) is a known scope: sha256 of []")
        sys.modules.pop("mitmproxy")
        ci = A._capture_identity()
        self.assertEqual([ci["allowHostsSource"], ci["allowHosts"], ci["allowHostsSha256"], ci["allowHostsCount"],
                          ci["allowHostsChars"]], ["unavailable", None, None, None, None], "unknown is not guessed")

    def test_digest_covers_what_the_preview_drops(self):
        pats = [f"^h{i}\\.example$" for i in range(20)] + ["x" * 600]
        self._fake_mitmproxy(pats)
        a = A._capture_identity()
        self.assertEqual(a["allowHosts"], pats[:16], "the preview holds the first 16 patterns")
        self.assertEqual([a["allowHostsCount"], a["allowHostsChars"]], [21, sum(len(p) for p in pats)])
        sys.modules.pop("mitmproxy")
        self._fake_mitmproxy(pats[:20] + ["x" * 599 + "y"])  # differs only past pattern 16 and past char 512
        b = A._capture_identity()
        self.assertEqual(a["allowHosts"], b["allowHosts"])
        self.assertNotEqual(a["allowHostsSha256"], b["allowHostsSha256"])
        hosts, source = A._effective_allow_hosts()
        self.assertEqual([len(hosts), source], [16, "mitmproxy-options"], "the preview keeps its bound")

    def test_health_equals_timeline_and_holds_only_scope_facts(self):
        os.environ["SPEEDEX_HK_ALLOW_HOSTS"] = self._unit_allow_hosts("speedex-mitm.service")
        tl = A.STORE.timeline("run-ci-v1044")
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual(code, 200)
        self.assertEqual(body["captureIdentity"], tl["captureIdentity"], "/health and the timeline read the same identity")
        # ≤ 8 flat keys: the EU sanitizer (batch-egress CAP_ID_ENTRY_MAX) keeps at most 8 scalar/array entries
        self.assertEqual(list(tl["captureIdentity"]),
                         ["allowHosts", "allowHostsSource", "allowHostsSha256", "allowHostsCount", "allowHostsChars", "ctrlPort"])
        self.assertRegex(tl["captureIdentity"]["allowHostsSha256"], r"^[0-9a-f]{64}$")
        self.assertNotIn("SPEEDEX_", json.dumps(body["captureIdentity"]))


class ChainHeadTests(unittest.TestCase):
    def test_pre_anchor_stale_null_and_closed_window(self):
        now = [1000]
        c = A.ChainHeadWindow(clock=lambda: now[0])
        c.run_id = "head-window"
        from collections import deque

        c.samples = {"solana": deque(maxlen=512), "robinhood": deque(maxlen=512)}
        for value in [None, True, "42", {}]:
            c.add("solana", value, "rpc-poll")
        self.assertEqual(
            c.snapshot("head-window", 1100)["solana"]["status"], "no-pre-anchor-head"
        )
        c.add("solana", 100, "ws-head")
        now[0] = 1200
        c.add("solana", 101, "ws-head")
        self.assertEqual(c.snapshot("head-window", 1100)["solana"]["height"], 100)
        self.assertEqual(
            c.snapshot("head-window", 4000)["solana"]["status"], "stale-head"
        )
        self.assertEqual(c.snapshot("wrong", 1300), {})
        c.close()
        c.add("solana", 200, "ws-head")
        self.assertEqual(c.snapshot("head-window", 1300), {})

    def test_hook_freezes_same_window_head_without_network(self):
        from collections import deque

        original = A.HEADS
        c = A.ChainHeadWindow(clock=lambda: 1000)
        c.run_id = "head-window"
        c.samples = {"robinhood": deque(maxlen=512)}
        c.add("robinhood", {"number": "0x64", "hash": "0x" + "aa" * 32}, "ws-head")
        A.HEADS = c
        try:
            store = A.Store()
            store.mark_open("head-window")
            with store.lock:
                leg = store._new_leg_locked(
                    "head-window", "okx", "robinhood", {"t": 1100, "tw": "synthetic"}
                )
            captured = leg["_headSnapshots"]["robinhood"]
            self.assertEqual(captured["height"], 100)
            self.assertEqual(captured["anchorTs"], 1100)
            self.assertEqual(captured["vantage"], "hk")
            c.add("robinhood", {"number": "0x65", "hash": "0x" + "bb" * 32}, "ws-head")
            self.assertEqual(captured["height"], 100)
            self.assertEqual(
                store.timeline("head-window")["legs"][0]["chainHead"]["height"], 100
            )
        finally:
            c.close()
            A.HEADS = original


class TestChainHeadSolForkContinuity(unittest.TestCase):
    """Solana 链头在 processed 承诺下无 hash——slotSubscribe 的 parent 槽位是唯一
    分叉连续性证据：同高不同 parent = 分叉、高度回退——清空重锚（与 EVM hash/parentHash
    冲突清空同律），分叉前的缓冲头不得给后续 hook 出值。v10.14（speedex AG-2 同步）：
    更高 slot 的 parent 不是上一头（漏通知，或 Alpenglow 候选 slot 开始后被跳过）= 跳过，
    不清缓冲——slot 号单调，旧头仍是有效 slot 刻度。getSlot 轮询是裸整数（无 parent）——
    无连续性证据即不判冲突。"""

    @staticmethod
    def _window(now):
        from collections import deque

        c = A.ChainHeadWindow(clock=lambda: now[0])
        c.run_id = "sol-heads"
        c.samples = {"solana": deque(maxlen=512)}
        return c

    def test_sol_parent_continuity_and_fork_reanchor(self):
        now = [1000]
        c = self._window(now)
        try:
            c.add("solana", {"parent": 99, "slot": 100, "root": 98}, "ws-head")
            now[0] = 1100
            c.add("solana", {"parent": 100, "slot": 101, "root": 100}, "ws-head")
            snap = c.snapshot("sol-heads", 1150)["solana"]
            self.assertEqual(snap["status"], "ok")
            self.assertEqual(
                (snap["height"], snap["parent"]), (101, 100), "parent 槽位随样本保留"
            )
            self.assertIsNone(snap["hash"], "processed 头仍无区块 hash")
            # 同高不同 parent = 分叉——清空重锚；分叉前的头不得出值
            now[0] = 1200
            c.add("solana", {"parent": 99, "slot": 101, "root": 98}, "ws-head")
            self.assertEqual(
                c.snapshot("sol-heads", 1150)["solana"]["status"], "no-pre-anchor-head"
            )
            snap = c.snapshot("sol-heads", 1250)["solana"]
            self.assertEqual((snap["status"], snap["parent"]), ("ok", 99))
            # v10.14：更高 slot 的 parent 跳号（漏通知 102/103）= 跳过，不清——旧头仍可给更早锚出值
            now[0] = 1300
            c.add("solana", {"parent": 102, "slot": 104, "root": 101}, "ws-head")
            snap = c.snapshot("sol-heads", 1250)["solana"]
            self.assertEqual((snap["status"], snap["height"]), ("ok", 101))
            self.assertEqual(c.snapshot("sol-heads", 1350)["solana"]["height"], 104)
            # Alpenglow 候选 slot 104 被跳过，105 建在 102 上：前进 + 更老 parent = 跳过，不清
            now[0] = 1400
            c.add("solana", {"parent": 102, "slot": 105, "root": 102}, "ws-head")
            snap = c.snapshot("sol-heads", 1350)["solana"]
            self.assertEqual((snap["status"], snap["height"]), ("ok", 104))
            snap = c.snapshot("sol-heads", 1450)["solana"]
            self.assertEqual(
                (snap["status"], snap["height"], snap["parent"]), ("ok", 105, 102)
            )
            # v10.15（AG-3 B）：更低的 ws slot = 落后源，丢弃计数，不清缓冲（头仍 105）
            now[0] = 1500
            c.add("solana", {"parent": 101, "slot": 102, "root": 101}, "ws-head")
            self.assertEqual(c.snapshot("sol-heads", 1450)["solana"]["height"], 105)
            self.assertEqual(c.snapshot("sol-heads", 1550)["solana"]["height"], 105)
            self.assertEqual(c.diag_snapshot()["wsBehind"], {"solana": 1})
        finally:
            c.close()

    def test_sol_multisource_highest_slot_wins_v10_15(self):
        """v10.15 AG-3 B：多源 Solana——落后源低 slot 丢弃、同 slot 重复首到为准、记 wsOrigin 与 diag。"""
        now = [1000]
        c = self._window(now)
        try:
            c.add("solana", {"parent": 499, "slot": 500, "root": 498}, "ws-head", origin="solana.publicnode.com")
            now[0] = 1050
            c.add("solana", {"parent": 475, "slot": 476, "root": 474}, "ws-head", origin="api.mainnet-beta.solana.com")
            now[0] = 1100
            c.add("solana", {"parent": 499, "slot": 500, "root": 498}, "ws-head", origin="api.mainnet-beta.solana.com")
            snap = c.snapshot("sol-heads", 1150)["solana"]
            self.assertEqual(
                (snap["status"], snap["height"], snap["observedTs"], snap["wsOrigin"]),
                ("ok", 500, 1000, "solana.publicnode.com"),
            )
            now[0] = 1200
            c.add("solana", {"parent": 500, "slot": 501, "root": 499}, "ws-head", origin="api.mainnet-beta.solana.com")
            snap = c.snapshot("sol-heads", 1250)["solana"]
            self.assertEqual((snap["height"], snap["wsOrigin"]), (501, "api.mainnet-beta.solana.com"))
            d = c.diag_snapshot()
            self.assertEqual(d["wsBehind"], {"solana": 2})
            self.assertEqual(
                d["wsLead"],
                {"solana|solana.publicnode.com": 1, "solana|api.mainnet-beta.solana.com": 1},
            )
            # 同 slot 异 proven parent 仍是分叉——清空重锚
            now[0] = 1300
            c.add("solana", {"parent": 499, "slot": 501, "root": 498}, "ws-head", origin="solana.publicnode.com")
            self.assertEqual(c.snapshot("sol-heads", 1250)["solana"]["status"], "no-pre-anchor-head")
        finally:
            c.close()

    def test_sol_one_source_ending_keeps_other_sources_heads_v10_15(self):
        """Kimi review（v10.15）：多源时单个 Solana ws 会话结束不得清掉他源仍在推的头；最后一个源结束才清。"""
        import json as _json

        def fake_connect(slot):
            msgs = [_json.dumps({"jsonrpc": "2.0", "id": 1, "result": 7}),
                    _json.dumps({"jsonrpc": "2.0", "method": "slotNotification",
                                 "params": {"subscription": 7, "result": {"slot": slot, "parent": slot - 1, "root": slot - 2}}})]

            class FakeWS:
                def __enter__(self):
                    return self

                def __exit__(self, *a):
                    return False

                def send(self, _):
                    pass

                def recv(self, timeout=None):
                    if msgs:
                        return msgs.pop(0)
                    raise RuntimeError("closed")

            return lambda url, **k: FakeWS()

        now = [1000]
        c = self._window(now)
        try:
            c.ws_live["solana"].add("solana.publicnode.com")  # another source still subscribed
            c.connect = fake_connect(500)
            c._ws_session("solana", "wss://api.mainnet-beta.solana.com/", "api.mainnet-beta.solana.com")
            snap = c.snapshot("sol-heads", 1100)["solana"]
            self.assertEqual((snap["status"], snap["height"]), ("ok", 500), "other source live → heads kept")
            self.assertEqual(c.ws_diag_snapshot()["active"]["solana"], "solana.publicnode.com")
            c.ws_live["solana"].discard("solana.publicnode.com")  # last other source gone
            now[0] = 1200
            c.connect = fake_connect(501)
            c._ws_session("solana", "wss://solana-rpc.publicnode.com/", "solana-rpc.publicnode.com")
            self.assertEqual(c.snapshot("sol-heads", 1250)["solana"]["status"], "no-pre-anchor-head",
                             "no subscribed source left → ws heads cleared (old single-source behaviour)")
        finally:
            c.close()

    def test_sol_start_subscribes_every_registered_wss_source_v10_15(self):
        """v10.15：start() 对 Solana 每个 _head_ws_urls 源各起一条常驻订阅；EVM 仍单源轮换。"""
        seen = []

        class FakeWS:
            def __init__(self, url):
                self.url = url

            def __enter__(self):
                seen.append(self.url)
                raise OSError("offline")

            def __exit__(self, *a):
                return False

        c = A.ChainHeadWindow(rpc_call=lambda *a, **k: None, connect=lambda url, **k: FakeWS(url), clock=lambda: 1000)
        try:
            c.start("multi", ["solana", "robinhood"])
            deadline = time.time() + 3
            want = set(A._head_ws_urls("solana"))
            while time.time() < deadline and not want.issubset(set(seen)):
                time.sleep(0.05)
            self.assertTrue(len(want) >= 2, want)
            self.assertTrue(want.issubset(set(seen)), (want, seen))
            ws_threads = [t for t in c.threads if getattr(t, "_target", None) == c._ws_fixed]
            self.assertEqual(len(ws_threads), len(want), "one fixed subscription per Solana source")
            evm = [t for t in c.threads if getattr(t, "_target", None) == c._ws]
            self.assertEqual(len(evm), 1, "EVM keeps a single rotating subscription")
        finally:
            c.close()

    def test_sol_poll_without_parent_interleaves_without_false_conflict(self):
        """getSlot 轮询头（裸整数、无 parent）与 ws 头交错：无 parent 证据不判冲突，
        也不破坏后续 ws 头的 parent 衔接判定（降级回退同今）。"""
        now = [1000]
        c = self._window(now)
        try:
            c.add("solana", {"parent": 99, "slot": 100, "root": 98}, "ws-head")
            now[0] = 1050
            c.add("solana", 101, "rpc-poll")  # 轮询无 parent——照常采纳
            now[0] = 1100
            c.add("solana", {"parent": 101, "slot": 102, "root": 101}, "ws-head")
            snap = c.snapshot("sol-heads", 1150)["solana"]
            self.assertEqual(
                (snap["status"], snap["height"]),
                ("ok", 102),
                "轮询头可被后续 ws 头正向衔接",
            )
            # 同高 ws 头与轮询头（poll 样本无 parent）不制造假冲突
            now[0] = 1200
            c.add("solana", {"parent": 101, "slot": 102, "root": 101}, "ws-head")
            self.assertEqual(c.snapshot("sol-heads", 1250)["solana"]["height"], 102)
        finally:
            c.close()


class TestChainHeadControlPlaneWiring(unittest.TestCase):
    """控制面 /mark→采集窗接线（经 IsolatedHTTPServer——绑 OS 分配端口，绝不占
    生产/隧道端口）：/mark 带 legs 明细开窗即按明细启动链头采集；/mark/close 只在
    runId 匹配时关停采集窗；re-mark 新窗顶掉旧窗，旧窗迟到的头与快照一律拒绝。
    采集器传输打桩（rpc 恒空、无 WS 连接）——控制面接线走真实 HTTP 处理器。"""

    def setUp(self):
        fresh()
        self._orig_start_heads = A._start_heads  # import 时的 no-op——测后复原
        self.addCleanup(self._restore)

    def _restore(self):
        A.HEADS.close()
        A.HEADS = A.ChainHeadWindow()
        A._start_heads = self._orig_start_heads

    @staticmethod
    def _isolated_start_heads(run_id, manifest):
        """与生产 _start_heads 同律但传输打桩（无网络）：rpc 恒空、connect=None。"""
        A.HEADS.close()
        A.HEADS = A.ChainHeadWindow(rpc_call=lambda *a, **k: None, connect=None)
        legs = (manifest or {}).get("legs") or []
        chains = sorted({x.get("chain") for x in legs if x.get("chain") in A.CHAINS})
        A.HEADS.start(run_id, chains or list(A.CHAINS))

    def test_mark_starts_window_close_stops_and_remark_replaces(self):
        A._start_heads = self._isolated_start_heads
        manifest = {
            "version": 1,
            "runId": "run-hw1",
            "rounds": 1,
            "legs": [{"platform": "gmgn", "chain": "solana", "rounds": 1}],
        }
        code, body = _http_json(
            "POST",
            "http://127.0.0.1:8072/mark",
            {"runId": "run-hw1", "manifest": manifest},
        )
        self.assertEqual((code, body["ok"]), (200, True))
        self.assertEqual(A.HEADS.run_id, "run-hw1", "/mark 开窗即启动链头采集")
        self.assertEqual(
            sorted(A.HEADS.samples), ["solana"], "链集合按 legs 明细（非全链默认）"
        )
        # 确定性喂头（不经网络）：开窗后的快照出值
        A.HEADS.add("solana", {"parent": 99, "slot": 100, "root": 98}, "ws-head")
        snap = A.HEADS.snapshot("run-hw1", A.HEADS.clock() + 100)["solana"]
        self.assertEqual(snap["status"], "ok")
        # runId 不匹配的 close 不动采集窗
        code, _ = _http_json(
            "POST", "http://127.0.0.1:8072/mark/close", {"runId": "other"}
        )
        self.assertEqual(code, 200)
        self.assertFalse(A.HEADS.stop.is_set(), "runId 不符不关采集窗")
        # matching runId close → 采集窗关停，快照不再出值
        code, _ = _http_json(
            "POST", "http://127.0.0.1:8072/mark/close", {"runId": "run-hw1"}
        )
        self.assertEqual(code, 200)
        self.assertTrue(A.HEADS.stop.is_set())
        self.assertEqual(
            A.HEADS.snapshot("run-hw1", A.HEADS.clock() + 100), {}, "关窗后快照为空"
        )
        # re-mark → 新窗显式顶掉旧窗；旧窗迟到的头与旧 runId 快照一律拒绝
        old = A.HEADS
        code, _ = _http_json(
            "POST",
            "http://127.0.0.1:8072/mark",
            {"runId": "run-hw2", "manifest": manifest},
        )
        self.assertEqual(code, 200)
        self.assertIsNot(A.HEADS, old)
        self.assertEqual(A.HEADS.run_id, "run-hw2")
        self.assertIsNotNone(
            A.STORE.marks["run-hw1"]["closed"], "新窗显式关闭旧窗（单窗纪律）"
        )
        old.add("solana", {"parent": 100, "slot": 101, "root": 100}, "ws-head")
        self.assertEqual(
            len(old.samples["solana"]), 1, "旧窗已关停——迟到头丢弃，既有样本不删"
        )
        self.assertEqual(old.snapshot("run-hw1", old.clock() + 100), {}, "旧窗快照拒绝")
        self.assertEqual(
            A.HEADS.snapshot("run-hw1", A.HEADS.clock() + 100), {}, "新窗不认旧 runId"
        )


class TestKeepAliveJsonRpc(unittest.TestCase):
    """keep-alive 轮询客户端（head-v4）：复用连接、错误后重建、UA 保持（robinhood
    403 规避）、超时生效、非 200 拒绝、仅 https。全程桩 http.client——零网络。"""

    def test_reuses_connection_and_preserves_ua(self):
        class FakeResp:
            status = 200

            def read(self):
                return json.dumps(
                    {"result": {"number": "0x64", "hash": "0x" + "aa" * 32}}
                ).encode()

        class FakeConn:
            def __init__(self):
                self.calls = 0
                self.ua = None

            def request(self, method, path, body=None, headers=None):
                self.calls += 1
                self.ua = headers.get("User-Agent")

            def getresponse(self):
                return FakeResp()

            def close(self):
                pass

        fake = FakeConn()
        ka = A.KeepAliveJsonRpc("https://rpc.example/v1", timeout=0.7)
        ka._connect = lambda: setattr(ka, "_conn", fake)
        r1 = ka("eth_getBlockByNumber", ["latest", False])
        r2 = ka("eth_getBlockByNumber", ["latest", False])
        self.assertEqual(r1["number"], "0x64")
        self.assertEqual(fake.calls, 2, "两次调用复用同一连接")
        self.assertEqual(
            fake.ua,
            "speedex-hk-timing/1.0",
            "UA 与 _jsonrpc 一致（robinhood 403 规避）",
        )

    def test_error_reconnects_and_non200_raises(self):
        class FakeResp:
            def __init__(self, status):
                self.status = status

            def read(self):
                return b"{}"

        states = {"n": 0}

        class FlakyConn:
            def __init__(self, fail_once):
                self.fail_once = fail_once
                self.calls = 0

            def request(self, *a, **k):
                self.calls += 1
                if self.fail_once and self.calls == 1:
                    raise ConnectionResetError("rst")

            def getresponse(self):
                return FakeResp(200) if not self.fail_once or self.calls > 1 else None

            def close(self):
                pass

        ka = A.KeepAliveJsonRpc("https://rpc.example/")
        built = []
        ka._connect = lambda: (
            built.append(FlakyConn(True)) or setattr(ka, "_conn", built[-1])
        )
        ok_resp = json.dumps(
            {"result": {"number": "0x65", "hash": "0x" + "bb" * 32}}
        ).encode()
        # 第一次连接被 reset → 重建第二次成功
        ka2 = A.KeepAliveJsonRpc("https://rpc.example/")
        seq = []

        class C1:
            def request(self, *a, **k):
                seq.append("c1")
                raise ConnectionResetError("rst")

            def close(self):
                pass

        class C2:
            def request(self, *a, **k):
                seq.append("c2")

            def getresponse(self):
                class R:
                    status = 200

                    def read(self):
                        return ok_resp

                return R()

            def close(self):
                pass

        conns = [C1(), C2()]
        ka2._connect = lambda: setattr(ka2, "_conn", conns.pop(0))
        r = ka2("eth_getBlockByNumber", ["latest", False])
        self.assertEqual(r["number"], "0x65")
        self.assertEqual(seq, ["c1", "c2"], "连接错误后重建再试")
        # 非 200 → raise
        ka3 = A.KeepAliveJsonRpc("https://rpc.example/")

        class C3:
            def request(self, *a, **k):
                pass

            def getresponse(self):
                return FakeResp(403)

            def close(self):
                pass

        ka3._connect = lambda: setattr(ka3, "_conn", C3())
        with self.assertRaises(Exception):
            ka3("eth_getBlockByNumber", ["latest", False])
        # https 以外直接拒
        with self.assertRaises(ValueError):
            A.KeepAliveJsonRpc("http://rpc.example/")("m", [])

    def test_timeout_passed_to_connection(self):
        ka = A.KeepAliveJsonRpc("https://rpc.example/", timeout=0.3)
        seen = {}

        class C:
            def request(self, *a, **k):
                seen["timeout"] = self.timeout

            def getresponse(self):
                class R:
                    status = 200

                    def read(self):
                        return json.dumps({"result": 1}).encode()

                return R()

            def close(self):
                pass

        ka._connect = lambda: setattr(ka, "_conn", C())
        ka._conn = None
        ka("m", [], timeout=0.9)
        self.assertEqual(seen["timeout"], 0.9, "调用级 timeout 覆盖默认值")


class TestChainHeadPollDiagAndKeepaliveRouting(unittest.TestCase):
    """_poll 路由（head-v4）：注入 rpc_call 时尊重注入（不建 keep-alive）；
    默认路径用 keep-alive 客户端；成功/失败计数入 diag（/health.diag.headPoll 透出）。"""

    def test_injected_rpc_call_respected_and_diag_counts(self):
        from collections import deque

        now = [1000]
        calls = []
        chain = {"h": 100, "hash": "0x" + "aa" * 32}

        def fake_rpc(url, method, params, timeout=None):
            calls.append((method, timeout))
            if len(calls) % 3 == 0:
                raise TimeoutError("rpc timeout")
            chain["h"] += 1
            parent = chain["hash"]
            chain["hash"] = "0x" + f"{chain['h']:064x}"[-64:]
            return {
                "number": hex(chain["h"]),
                "hash": chain["hash"],
                "parentHash": parent,
            }

        c = A.ChainHeadWindow(rpc_call=fake_rpc, clock=lambda: now[0])
        c.run_id = "poll-diag"
        c.samples = {"robinhood": deque(maxlen=512)}
        try:
            for _ in range(5):
                sent = c.clock()
                try:
                    result = c._poll_call(
                        "robinhood", "eth_getBlockByNumber", ["latest", False]
                    )
                    c.add("robinhood", result, "rpc-poll", sent)
                    with c.lock:
                        c.diag["pollOk"]["robinhood"] += 1
                except Exception as e:
                    with c.lock:
                        c.diag["pollFail"]["robinhood"] += 1
                        c.diag["lastErr"]["robinhood"] = (
                            f"{type(e).__name__}: {str(e)[:80]}"
                        )
                now[0] += 600
            self.assertEqual(
                len(c.samples["robinhood"]), 4, "第 3 次失败被跳过、其余入缓冲"
            )
            self.assertEqual(c.diag["pollOk"]["robinhood"], 4)
            self.assertEqual(c.diag["pollFail"]["robinhood"], 1)
            self.assertIn("TimeoutError", c.diag["lastErr"]["robinhood"])
            self.assertFalse(c._ka, "注入 rpc_call 时不建 keep-alive 客户端")
            snap = c.diag_snapshot()
            self.assertEqual(snap["pollOk"]["robinhood"], 4)
        finally:
            c.close()

    def test_default_path_builds_keepalive(self):
        c = A.ChainHeadWindow(clock=lambda: 1000)
        self.assertIs(c.rpc_call, A._jsonrpc)
        seen = {}

        class FakeKA:
            def __init__(self, url, timeout=None):
                seen["url"], seen["timeout"] = url, timeout

            def __call__(self, method, params):
                return {"number": "0x64", "hash": "0x" + "aa" * 32}

        original = A.KeepAliveJsonRpc
        A.KeepAliveJsonRpc = FakeKA
        try:
            out = c._poll_call("robinhood", "eth_getBlockByNumber", ["latest", False])
            self.assertEqual(out["number"], "0x64")
            self.assertEqual(seen["url"], A.CHAINS["robinhood"]["rpc"])
            self.assertIsNot(c.rpc_call, None)
        finally:
            A.KeepAliveJsonRpc = original
            c.close()


class TestChainHeadPollBehindDropped(unittest.TestCase):
    """v10.11（9u757 RH r4）：rpc-poll 读数低于已缓冲最新高度 = 节点 latest 滞后，丢弃（不清缓冲、不作链头）；
    v10.17 起 EVM ws-head 回退同样丢弃（流落后，不是分叉）。"""

    def _hdr(self, h, parent=None):
        return {"number": hex(h), "hash": "0x" + f"{h:064x}", "parentHash": "0x" + f"{(parent if parent is not None else h - 1):064x}"}

    def test_lagging_poll_is_dropped_and_head_stays_fresh(self):
        from collections import deque

        now = [1000]
        c = A.ChainHeadWindow(clock=lambda: now[0])
        c.run_id = "lag"
        c.samples = {"robinhood": deque(maxlen=512)}
        try:
            c.add("robinhood", self._hdr(82974628), "ws-head")
            now[0] = 1300
            c.add("robinhood", self._hdr(82974620), "rpc-poll", 1290)  # 公共节点落后 8 块
            snap = c.snapshot("lag", 1310)["robinhood"]
            self.assertEqual((snap["height"], snap["source"]), (82974628, "ws-head"))
            self.assertEqual(c.diag_snapshot()["pollBehind"], {"robinhood": 1})
            now[0] = 1400
            c.add("robinhood", self._hdr(82974629), "rpc-poll", 1390)  # 追上后的轮询照常接受
            self.assertEqual(c.snapshot("lag", 1410)["robinhood"]["height"], 82974629)
            now[0] = 1500
            # v10.17（c0u66）：EVM ws 回退 = 该流落后，丢弃计数 wsBehind，不再清缓冲后采用旧头
            self.assertEqual(c.add("robinhood", self._hdr(82974600), "ws-head"), "behind")
            self.assertEqual(c.snapshot("lag", 1510)["robinhood"]["height"], 82974629)
            self.assertEqual(c.diag_snapshot()["wsBehind"], {"robinhood": 1})
        finally:
            c.close()


class TestChainHeadEvmBlockAgeGateV1017(unittest.TestCase):
    """v10.17（speedex 批 c0u66）：HK BSC newHeads 流落后 ~70 块而到达仍新——按块时间（BSC 含 BEP-520 毫秒）
    丢弃陈旧 EVM 头，连续陈旧帧断开重连；陈旧帧不入缓冲，轮询不再被跳过。"""

    WALL = 1_793_109_713_000  # ms

    def _hdr(self, h, ts_ms, chain="bsc"):
        mix = "0x" + f"{ts_ms % 1000:064x}" if chain == "bsc" else "0x" + "ab" * 32
        return {"number": hex(h), "hash": "0x" + f"{h:064x}", "parentHash": "0x" + f"{h - 1:064x}",
                "timestamp": hex(ts_ms // 1000), "mixHash": mix}

    def _window(self, now, wall):
        from collections import deque

        c = A.ChainHeadWindow(clock=lambda: now[0], wall_clock=lambda: wall[0])
        c.run_id = "age"
        c.samples = {"bsc": deque(maxlen=512), "robinhood": deque(maxlen=512)}
        return c

    def test_block_ts_ms_uses_bep520_mixhash_for_bsc_only(self):
        self.assertEqual(A._evm_block_ts_ms("bsc", self._hdr(1, self.WALL + 600)), self.WALL + 600)
        self.assertEqual(A._evm_block_ts_ms("robinhood", self._hdr(1, self.WALL + 600, "robinhood")), self.WALL)
        self.assertIsNone(A._evm_block_ts_ms("bsc", {"number": "0x1"}))
        odd = self._hdr(1, self.WALL); odd["mixHash"] = "0x" + "ff" * 32  # 非 BEP-520 形状 → 只用整秒
        self.assertEqual(A._evm_block_ts_ms("bsc", odd), self.WALL)

    def test_stale_ws_head_is_dropped_and_fresh_poll_head_stands(self):
        now, wall = [1000], [self.WALL]
        c = self._window(now, wall)
        try:
            self.assertEqual(c.add("bsc", self._hdr(130101877, self.WALL - 300), "rpc-poll", 990), "ok")
            now[0] = 1100
            # c0u66 r1：ws 流送来 ~30s 前的块 130101809
            self.assertEqual(c.add("bsc", self._hdr(130101809, self.WALL - 30_600), "ws-head"), "stale")
            snap = c.snapshot("age", 1150)["bsc"]
            self.assertEqual((snap["height"], snap["source"]), (130101877, "rpc-poll"))
            self.assertEqual(c.diag_snapshot()["headStale"], {"bsc": 1})
            # 门限边界：BSC 1.9s 旧仍接受；RH 整秒时间戳 2.9s 旧接受、3.1s 丢弃
            self.assertEqual(c.add("bsc", self._hdr(130101878, self.WALL - 1900), "ws-head"), "ok")
            self.assertEqual(c.add("robinhood", self._hdr(500, self.WALL - 2900, "robinhood"), "ws-head"), "ok")
            self.assertEqual(c.add("robinhood", self._hdr(501, self.WALL - 4100, "robinhood"), "ws-head"), "stale")
            # 无 timestamp 的头不判（无证据不丢）
            self.assertEqual(c.add("bsc", {"number": hex(130101879), "hash": "0x" + f"{130101879:064x}",
                                           "parentHash": "0x" + f"{130101878:064x}"}, "ws-head"), "ok")
        finally:
            c.close()

    def test_stale_frames_do_not_suppress_polling(self):
        now, wall = [1000], [self.WALL]
        polled = []
        c = self._window(now, wall)
        c.rpc_call = lambda *a, **k: (polled.append(1), self._hdr(130101900, self.WALL - 200))[1]
        try:
            c.add("bsc", self._hdr(130101809, self.WALL - 30_000), "ws-head")  # 陈旧、不入缓冲
            ok, _ = c._poll_once("bsc")
            self.assertEqual((ok, len(polled)), (True, 1), "no fresh ws head buffered → poll runs")
            self.assertEqual(c.snapshot("age", 1001)["bsc"]["height"], 130101900)
        finally:
            c.close()

    def test_consecutive_stale_frames_end_the_ws_session(self):
        import json as _json

        wall = [self.WALL]
        frames = [_json.dumps({"jsonrpc": "2.0", "id": 1, "result": "0xs"})] + [
            _json.dumps({"jsonrpc": "2.0", "method": "eth_subscription",
                         "params": {"subscription": "0xs", "result": self._hdr(100 + i, self.WALL - 30_000 + i * 450)}})
            for i in range(A.HEAD_WS_STALE_RECONNECT + 3)
        ]

        class FakeWS:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def send(self, _):
                pass

            def recv(self, timeout=None):
                if frames:
                    return frames.pop(0)
                raise RuntimeError("closed")

        now = [1000]
        c = self._window(now, wall)
        c.connect = lambda url, **k: FakeWS()
        try:
            got = c._ws_session("bsc", "wss://bsc-rpc.publicnode.com", "bsc-rpc.publicnode.com")
            self.assertFalse(got, "stale-only session is not a served session")
            self.assertEqual(c.ws_diag_snapshot()["lastErr"]["bsc"], "bsc-rpc.publicnode.com: stale-stream")
            self.assertEqual(c.diag_snapshot()["headStale"], {"bsc": A.HEAD_WS_STALE_RECONNECT})
            self.assertEqual(len(frames), 3, "session ends right after the Nth stale frame")
        finally:
            c.close()


class TestChainHeadFreshnessAtAnchors(unittest.TestCase):
    """iyqzt 回归（2026-09-12 head-v4）：锚点节拍 ~15s 下，健康轮询（rtt 远小于
    maxAgeMs）的链头样本在每个锚点必须 ≤2000ms 新鲜——快照恒 ok，绝不出
    stale-head/round-reference-unverified 的整腿失真。"""

    def test_anchors_get_fresh_heads_under_healthy_poll(self):
        from collections import deque

        now = [1000]
        chain = {"h": 61162715, "hash": "0x" + "ab" * 32}

        def fast_rpc(url, method, params, timeout=None):
            chain["h"] += 1
            parent = chain["hash"]
            chain["hash"] = "0x" + f"{chain['h']:064x}"[-64:]
            return {
                "number": hex(chain["h"]),
                "hash": chain["hash"],
                "parentHash": parent,
            }

        c = A.ChainHeadWindow(rpc_call=fast_rpc, clock=lambda: now[0])
        c.run_id = "fresh-rh"
        c.samples = {"robinhood": deque(maxlen=512)}
        try:
            # 模拟轮询循环节拍：每 ~800ms 一次成功调用；锚点 ~15s 节拍穿插其间
            anchors = [now[0] + 1200 + k * 15000 for k in range(5)]
            next_anchor = 0
            for _ in range(100):
                result = c._poll_call(
                    "robinhood", "eth_getBlockByNumber", ["latest", False]
                )
                c.add("robinhood", result, "rpc-poll", now[0])
                now[0] += 800
                while next_anchor < len(anchors) and now[0] >= anchors[next_anchor]:
                    anchor = anchors[next_anchor]
                    snap = c.snapshot("fresh-rh", anchor)["robinhood"]
                    self.assertEqual(
                        snap["status"], "ok", f"anchor {anchor}: 快照必须新鲜"
                    )
                    self.assertLessEqual(snap["sampleAgeMs"], 2000)
                    self.assertEqual(snap["anchorTs"], anchor)
                    next_anchor += 1
            self.assertEqual(next_anchor, 5, "五个锚点全部核验")
        finally:
            c.close()

    def test_stale_and_missing_semantics_preserved(self):
        from collections import deque

        c = A.ChainHeadWindow(clock=lambda: 1000)
        c.run_id = "stale-keep"
        c.samples = {"robinhood": deque(maxlen=512)}
        try:
            c.add("robinhood", {"number": "0x64", "hash": "0x" + "aa" * 32}, "rpc-poll")
            snap = c.snapshot("stale-keep", 4001)["robinhood"]
            self.assertEqual(
                snap["status"], "stale-head", "超龄样本如实 stale-head（不谎报新鲜）"
            )
            self.assertEqual(
                c.snapshot("stale-keep", 4001)["robinhood"]["sampleAgeMs"], 3001
            )
            c2 = A.ChainHeadWindow(clock=lambda: 1000)
            c2.run_id = "stale-keep"
            c2.samples = {"robinhood": deque(maxlen=512)}
            self.assertEqual(
                c2.snapshot("stale-keep", 1300)["robinhood"]["status"],
                "no-pre-anchor-head",
            )
            c2.close()
        finally:
            c.close()


class TestHeadPollCadenceWsFallbackV105(unittest.TestCase):
    """v10.5（2026-10-07，batch 1791324021620-3y0e1 审计）：按链轮询节拍（RH/Arc 200ms、
    BSC 500ms）且快照/health 如实上报 intervalMs；WS newHeads 主端点失败后按序试
    已知 WSS 的 fallback；WS 失败可见（headWs 诊断，无 secret）；429/错误退避。全程零网络。"""

    def _evm_rpc(self):
        chain = {"h": 100, "hash": "0x" + "aa" * 32}

        def rpc(url, method, params, timeout=None):
            chain["h"] += 1
            parent = chain["hash"]
            chain["hash"] = "0x" + f"{chain['h']:064x}"[-64:]
            return {"number": hex(chain["h"]), "hash": chain["hash"], "parentHash": parent}

        return rpc

    def test_per_chain_cadence_and_snapshot_interval_metadata(self):
        from collections import deque

        self.assertEqual(A._head_poll_interval_s("robinhood"), 0.2)
        self.assertEqual(A._head_poll_interval_s("arc"), 0.2)
        self.assertEqual(A._head_poll_interval_s("bsc"), 0.5)
        self.assertEqual(A._head_poll_interval_s("unknown-chain"), 0.5)
        c = A.ChainHeadWindow(rpc_call=self._evm_rpc(), connect=None, clock=lambda: 1000)
        c.run_id = "cadence"
        c.samples = {k: deque(maxlen=512) for k in ("robinhood", "arc", "bsc", "solana")}
        try:
            snap = c.snapshot("cadence", 1100)
            self.assertEqual(snap["robinhood"]["intervalMs"], 200)
            self.assertEqual(snap["arc"]["intervalMs"], 200)
            self.assertEqual(snap["bsc"]["intervalMs"], 500)
            self.assertEqual(snap["solana"]["intervalMs"], 500)
            self.assertEqual(snap["robinhood"]["status"], "no-pre-anchor-head", "其余语义不变")
        finally:
            c.close()

    def test_poll_loop_runs_at_chain_cadence_and_reports_health(self):
        calls = []
        rpc = self._evm_rpc()

        def counting(url, method, params, timeout=None):
            calls.append(time.monotonic())
            return rpc(url, method, params, timeout)

        c = A.ChainHeadWindow(rpc_call=counting, connect=None)
        c.run_id = "loop"
        from collections import deque

        c.samples = {"robinhood": deque(maxlen=512)}
        t = threading.Thread(target=c._poll, args=("robinhood",), daemon=True)
        t.start()
        time.sleep(1.05)
        c.stop.set()
        t.join(timeout=2)
        n = len(calls)
        self.assertGreaterEqual(n, 4, f"200ms 节拍 1s 内应 ≥4 次（实得 {n}）")
        self.assertLessEqual(n, 7, f"不超过 ~5 req/s（实得 {n}）")
        d = c.diag_snapshot()
        self.assertEqual(d["intervalMs"]["robinhood"], 200)
        self.assertEqual(d["backoffMs"]["robinhood"], 0)
        self.assertEqual(d["pollFail"], {})

    def test_backoff_resets_when_poll_skipped_for_fresh_ws(self):
        """Kimi v10.5 审查：失败后若因 WS 头新鲜而跳过轮询（未发请求），退避清零，
        WS 再断时首轮按链节拍而非旧退避。"""
        seq = [(False, 429), (False, 429), (None, None), (None, None)]
        c = A.ChainHeadWindow(rpc_call=lambda *a, **k: None, connect=None)
        c.run_id = "skip"
        seen = []

        def fake_once(chain):
            r = seq.pop(0) if seq else (None, None)
            with c.lock:
                seen.append(c.diag["backoffMs"].get(chain, 0))
            if not seq:
                c.stop.set()
            return r

        c._poll_once = fake_once
        waits = []
        c.stop.wait = lambda w=None: waits.append(w) or c.stop.is_set()
        c._poll("robinhood")
        self.assertGreaterEqual(waits[1], 1.0, "连续 429 时退避")
        self.assertLessEqual(waits[2], 0.2 + 1e-9, "跳过后退避清零，恢复 200ms 节拍")
        self.assertEqual(c.diag_snapshot()["backoffMs"]["robinhood"], 0)

    def test_backoff_on_429_and_errors(self):
        self.assertEqual(A._head_poll_delay_s("robinhood", 0), 0.2)
        self.assertEqual(A._head_poll_delay_s("robinhood", 1), 0.4)
        self.assertEqual(A._head_poll_delay_s("robinhood", 2), 0.8)
        self.assertGreaterEqual(A._head_poll_delay_s("robinhood", 1, 429), 1.0, "429 起步 ≥1s")
        self.assertGreater(
            A._head_poll_delay_s("robinhood", 2, 429), A._head_poll_delay_s("robinhood", 1, 429)
        )
        for n in (6, 20, 100):
            self.assertLessEqual(A._head_poll_delay_s("bsc", n, 429), A.HEAD_POLL_BACKOFF_MAX_S)
        # 轮询一轮：429 计 rateLimited，并给出退避延迟
        from collections import deque

        def limited(url, method, params, timeout=None):
            raise A.RpcHttpError(429)

        c = A.ChainHeadWindow(rpc_call=limited, connect=None, clock=lambda: 1000)
        c.run_id = "rl"
        c.samples = {"arc": deque(maxlen=512)}
        try:
            ok, status = c._poll_once("arc")
            self.assertIs(ok, False)
            self.assertEqual(status, 429)
            d = c.diag_snapshot()
            self.assertEqual(d["rateLimited"]["arc"], 1)
            self.assertEqual(d["pollFail"]["arc"], 1)
            self.assertIn("rpc http 429", d["lastErr"]["arc"], "旧文案保留")
        finally:
            c.close()
        # 真实轮询循环：持续 429 时 1s 内调用次数受退避约束（不打满 5 req/s）
        hits = []

        def limited2(url, method, params, timeout=None):
            hits.append(1)
            raise A.RpcHttpError(429)

        c2 = A.ChainHeadWindow(rpc_call=limited2, connect=None)
        c2.run_id = "rl2"
        c2.samples = {"robinhood": deque(maxlen=512)}
        t = threading.Thread(target=c2._poll, args=("robinhood",), daemon=True)
        t.start()
        time.sleep(1.2)
        snap = c2.diag_snapshot()
        c2.stop.set()
        t.join(timeout=6)
        self.assertLessEqual(len(hits), 2, f"429 退避：1.2s 内 ≤2 次（实得 {len(hits)}）")
        self.assertGreaterEqual(snap["backoffMs"]["robinhood"], 1000)

    def test_keepalive_does_not_retry_http_429(self):
        calls = []

        class C:
            def request(self, *a, **k):
                calls.append(1)

            def getresponse(self):
                class R:
                    status = 429

                    def read(self):
                        return b"{}"

                return R()

            def close(self):
                pass

        ka = A.KeepAliveJsonRpc("https://rpc.example/")
        ka._connect = lambda: setattr(ka, "_conn", C())
        with self.assertRaises(A.RpcHttpError) as cm:
            ka("eth_getBlockByNumber", ["latest", False])
        self.assertEqual(cm.exception.status, 429)
        self.assertEqual(len(calls), 1, "HTTP 拒绝不立即重试（不加倍打限流端点）")

    def test_ws_url_order_primary_first_except_fallback_first_chains(self):
        rh = A._head_ws_urls("robinhood")
        self.assertEqual(
            rh,
            ["wss://robinhood-rpc.publicnode.com", "wss://robinhood.rpc.blxrbdn.com",
             "wss://rpc.mainnet.chain.robinhood.com"],
            "v10.16：RH 主端点拒绝 WSS 升级——publicnode 先试、主端点最后；只派生已知 WSS 提供方，pocket.network 不臆造 wss",
        )
        bsc = A._head_ws_urls("bsc")
        self.assertEqual(bsc, ["wss://bsc-dataseed1.binance.org", "wss://bsc-rpc.publicnode.com"])
        self.assertEqual(A._head_ws_urls("arc"), ["wss://rpc.mainnet.arc.io"], "arc 无已知 WSS fallback")
        for u in rh + bsc:
            self.assertTrue(u.startswith("wss://"))
        # 点边界：同后缀异主机不误判
        orig = A.CHAINS["robinhood"]["rpcFallbacks"]
        try:
            A.CHAINS["robinhood"]["rpcFallbacks"] = ["https://evilpublicnode.com", "https://x.publicnode.com"]
            self.assertEqual(
                A._head_ws_urls("robinhood"),
                ["wss://x.publicnode.com", "wss://rpc.mainnet.chain.robinhood.com"],
            )
        finally:
            A.CHAINS["robinhood"]["rpcFallbacks"] = orig

    def test_ws_failure_diag_and_fallback_attempt_order(self):
        from collections import deque

        tried = []
        head = {"h": 0x64, "hash": "0x" + "aa" * 32}

        class InvalidStatus(Exception):
            def __init__(self, code):
                super().__init__(f"server rejected WebSocket connection: HTTP {code}")

                class Resp:
                    status_code = code

                self.response = Resp()

        class FakeWS:
            def __init__(self, owner):
                self.owner = owner
                self.queue = [json.dumps({"jsonrpc": "2.0", "id": 1, "result": "0xsub"})]
                for i in range(3):
                    head["h"] += 1
                    parent = head["hash"]
                    head["hash"] = "0x" + f"{head['h']:064x}"[-64:]
                    self.queue.append(json.dumps({
                        "jsonrpc": "2.0", "method": "eth_subscription",
                        "params": {"subscription": "0xsub", "result": {
                            "number": hex(head["h"]), "hash": head["hash"], "parentHash": parent}},
                    }))

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def send(self, data):
                sub = json.loads(data)
                assert sub["method"] == "eth_subscribe" and sub["params"] == ["newHeads"]

            def recv(self, timeout=None):
                if self.queue:
                    return self.queue.pop(0)
                self.owner.stop.set()
                raise TimeoutError()

            def close(self):
                pass

        holder = {}

        def connect(url, **kw):
            tried.append(url)
            if "publicnode" in url:
                raise ConnectionRefusedError("refused")
            if "blxrbdn" in url:
                raise InvalidStatus(400)
            return FakeWS(holder["c"])

        c = A.ChainHeadWindow(rpc_call=lambda *a, **k: None, connect=connect)
        holder["c"] = c
        c.run_id = "wsfb"
        c.samples = {"robinhood": deque(maxlen=512)}
        with patch.object(A, "HEAD_WS_RETRY_S", 0.01):
            t = threading.Thread(target=c._ws, args=("robinhood",), daemon=True)
            t.start()
            t.join(timeout=5)
        self.assertFalse(t.is_alive())
        self.assertEqual(
            tried,
            [
                "wss://robinhood-rpc.publicnode.com",
                "wss://robinhood.rpc.blxrbdn.com",
                "wss://rpc.mainnet.chain.robinhood.com",
            ],
            "v10.16：publicnode → blxrbdn → 主端点顺序",
        )
        d = c.ws_diag_snapshot()
        self.assertEqual(d["attempts"]["robinhood"], 3)
        self.assertEqual(d["fail"]["robinhood"], 2, "两次失败均可见（不再静默）")
        self.assertEqual(d["subscribed"]["robinhood"], 1)
        self.assertEqual(d["active"]["robinhood"], "rpc.mainnet.chain.robinhood.com")
        self.assertEqual(
            d["lastErr"]["robinhood"], "robinhood.rpc.blxrbdn.com: InvalidStatus:400"
        )
        blob = json.dumps(d)
        self.assertNotIn("wss://", blob, "诊断只记 host，不记 URL")
        self.assertNotIn("refused", blob, "不记异常消息体")

    def test_ws_primary_403_diag_class_and_status(self):
        from collections import deque

        class InvalidStatus(Exception):
            pass

        e = InvalidStatus("HTTP 403 body token=secret")

        class Resp:
            status_code = 403

        e.response = Resp()
        self.assertEqual(A._ws_err_class(e), "InvalidStatus:403")
        c = A.ChainHeadWindow(rpc_call=lambda *a, **k: None, connect=None)
        c.samples = {"arc": deque(maxlen=512)}
        c._ws_fail("arc", "rpc.mainnet.arc.io", A._ws_err_class(e))
        snap = c.ws_diag_snapshot()
        self.assertEqual(snap["lastErr"]["arc"], "rpc.mainnet.arc.io: InvalidStatus:403")
        self.assertNotIn("secret", json.dumps(snap))
        self.assertIsNone(snap["active"]["arc"])

    def test_ws_subscribe_error_rotates_with_diag(self):
        from collections import deque

        tried = []

        class ErrWS:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def send(self, data):
                pass

            def recv(self, timeout=None):
                return json.dumps({"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "x"}})

            def close(self):
                pass

        holder = {}

        def connect(url, **kw):
            tried.append(url)
            if len(tried) >= 3:
                holder["c"].stop.set()
            return ErrWS()

        c = A.ChainHeadWindow(rpc_call=lambda *a, **k: None, connect=connect)
        holder["c"] = c
        c.samples = {"bsc": deque(maxlen=512)}
        with patch.object(A, "HEAD_WS_RETRY_S", 0.01), patch.object(
            A, "HEAD_WS_CYCLE_BACKOFF_S", (0.01, 0.02)
        ):
            t = threading.Thread(target=c._ws, args=("bsc",), daemon=True)
            t.start()
            t.join(timeout=5)
        self.assertEqual(
            tried[:3],
            ["wss://bsc-dataseed1.binance.org", "wss://bsc-rpc.publicnode.com", "wss://bsc-dataseed1.binance.org"],
            "整轮失败后回到主端点（循环退避）",
        )
        d = c.ws_diag_snapshot()
        self.assertGreaterEqual(d["fail"]["bsc"], 2)
        self.assertIn("subscribe-error:-32601", d["lastErr"]["bsc"])

    def test_health_exposes_head_ws_and_version(self):
        self.assertEqual(A.ADDON_VERSION, "2026.12.25-okx-sol-relay-v10.54")
        src = Path(A.__file__).read_text(encoding="utf-8")
        self.assertIn('"headWs": HEADS.ws_diag_snapshot()', src)


class TestFomoV3CurrentPath(unittest.TestCase):
    """FOMO v3 execution transports and strict Solana/Relay success evidence."""

    def setUp(self):
        fresh()

    @staticmethod
    def _manifest(run, chain="solana", rounds=1):
        return {
            "version": 1,
            "runId": run,
            "rounds": rounds,
            "legs": [{"platform": "fomo", "chain": chain, "rounds": rounds}],
        }

    @staticmethod
    def _old_row():
        return fomo_swap_row({
            "id": "old-swap-0000-0000-0000-000000000001",
            "signature": "4" * 88,
            "createdAt": "2020-01-01T00:00:00.000Z",
        })

    def test_v2_removed_and_v3_preview_is_not_an_order(self):
        run = "run-fomo-v3-preview"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        old = FakeFlow("prod-api.fomo.family", "/swaps/v2/fast-fill", "POST", resp_body="{}")
        A.addons[0].request(old)
        A.addons[0].response(old)
        self.assertEqual(len(A.STORE.legs[run]), 0, "removed /swaps/v2* must not match")
        fomo_preview(source="solana")
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0})
        self.assertEqual(tl["legs"][0]["anchorRole"], "preview")
        self.assertEqual(tl["legs"][0]["orderRequestSource"], "fomo-preview-v3")
        self.assertIsNone(tl["legs"][0]["hkL1aMs"])
        self.assertEqual(tl["legs"][1]["incomplete"], "no-order-observed")

    def test_all_bundle_proven_execution_transports(self):
        cases = [
            ("mainnet.hudson.jito.wtf", "/api/v1/sendTransactionWeb", "{}", "solana-jito-web"),
            ("mainnet.block-engine.jito.wtf", "/api/v1/bundles", json.dumps({"method": "sendBundle", "params": ["synthetic-signed"]}), "solana-jito-bundle"),
            ("sender.helius-rpc.com", "/fast?api-key=synthetic-not-retained", "{}", "solana-helius-submit"),
            ("cashback.circular.fi", "/transactions", "{}", "solana-circular-submit"),
            ("sender.lamport.dev", "/opaque-route-not-retained", "{}", "solana-lamport-submit"),
            ("solana-provider-1.prod-edge.fomo.family", "/?token=synthetic-not-retained", json.dumps({"method": "sendTransaction", "params": ["synthetic-signed"]}), "solana-fomo-rpc-submit"),
            ("solana-provider-2.prod-edge.fomo.family", "/", json.dumps({"method": "sendTransaction"}), "solana-fomo-rpc-submit"),
            ("solana-provider-3.prod-edge.fomo.family", "/", json.dumps([{"method": "sendTransaction"}]), "solana-fomo-rpc-submit"),
        ]
        for host, path, body, kind in cases:
            with self.subTest(kind=kind, host=host):
                parsed = A._fomo_execution_request(host, path.split("?")[0], "POST", body)
                self.assertEqual(parsed["kind"], kind)
                self.assertNotIn("synthetic-signed", repr(parsed))
                self.assertNotIn("synthetic-not-retained", repr(parsed))
        self.assertIsNone(A._fomo_execution_request(
            "mainnet.block-engine.jito.wtf", "/api/v1/bundles", "POST",
            json.dumps({"method": "getSignatureStatuses", "params": ["synthetic-signed"]}),
        ))
        self.assertIsNone(A._fomo_execution_request(
            "solana-provider-1.prod-edge.fomo.family", "/", "POST", "not-json"
        ))

    def test_solana_swap_record_success_exact_tx_receipt_and_no_secret_persistence(self):
        run = "run-fomo-sol-success"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        fomo_swaps([self._old_row()])  # execution 前同 user/mint 基线
        fomo_preview(source="solana")
        fomo_sign()
        fomo_execution(body="synthetic-signed-body-not-retained")
        orig = A._jsonrpc
        A._jsonrpc = lambda url, m, p, timeout=10: {
            "value": [{"confirmationStatus": "finalized", "err": None, "slot": 123}]
        }
        try:
            fomo_swaps([self._old_row(), fomo_swap_row()])
            time.sleep(0.25)
        finally:
            A._jsonrpc = orig
        tl = A.STORE.timeline(run, full=True)
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})
        preview, leg = tl["legs"]
        self.assertEqual(preview["anchorRole"], "preview")
        self.assertEqual(leg["chain"], "solana")
        self.assertEqual(leg["txHash"], FOMO_TEST_SIG)
        self.assertIsNotNone(leg["hkL1aMs"])
        self.assertIsNotNone(leg["hkL3Ms"])
        success = leg["evidence"]["success"]
        self.assertEqual(success["channel"], "fomo-swaps-rest")
        self.assertEqual(success["matchedKeys"], ["executionFlow"])
        self.assertEqual(success["correlation"], "swaps-baseline-diff+outToken+createdAt+unique-execution")
        self.assertEqual(leg["evidence"]["receipt"]["slot"], 123)
        serialized = json.dumps(tl)
        for forbidden in (
            "synthetic-signed-body-not-retained", FOMO_TEST_UUID, FOMO_TEST_MINT,
            "tokenAddress", "c3ludGhldGljLXR4", "c3ludGhldGljLXNpZw",
            FOMO_TEST_PRIVY_WALLET, "synthetic-share-body-not-retained", "embedded_wallets",
        ):
            self.assertNotIn(forbidden, serialized, "request/query/account/mint/body 不得持久化")

    def test_conditional_stripping_only_exact_swaps_get(self):
        def headers():
            return {
                "If-None-Match": "synthetic-etag-value",
                "If-Modified-Since": "synthetic-modified-value",
                "X-Synthetic": "synthetic-header-keep-value",
            }
        cases = [
            ("other-path", "prod-api.fomo.family", f"/v2/users/{FOMO_TEST_UUID}/balances?tokenAddress={FOMO_TEST_MINT}", "GET"),
            ("post", "prod-api.fomo.family", f"/v2/users/{FOMO_TEST_UUID}/swaps?tokenAddress={FOMO_TEST_MINT}", "POST"),
            ("other-host", "example.com", f"/v2/users/{FOMO_TEST_UUID}/swaps?tokenAddress={FOMO_TEST_MINT}", "GET"),
            ("missing-token", "prod-api.fomo.family", f"/v2/users/{FOMO_TEST_UUID}/swaps", "GET"),
            ("multiple-tokens", "prod-api.fomo.family", f"/v2/users/{FOMO_TEST_UUID}/swaps?tokenAddress={FOMO_TEST_MINT}&tokenAddress={FOMO_TEST_MINT}", "GET"),
            ("other-platform", "gmgn.ai", f"/v2/users/{FOMO_TEST_UUID}/swaps?tokenAddress={FOMO_TEST_MINT}", "GET"),
        ]
        for name, host, path, method in cases:
            with self.subTest(name=name):
                fresh()
                A.STORE.mark_open("run-strip-" + name)
                flow = FakeFlow(host, path, method, headers=headers())
                A.addons[0].request(flow)
                self.assertIn("If-None-Match", flow.request.headers)
                self.assertIn("If-Modified-Since", flow.request.headers)
                self.assertIn("X-Synthetic", flow.request.headers)
                self.assertEqual(A.STORE.diag.get("fomoSwapsConditionalStripped", 0), 0)
        fresh()
        A.STORE.mark_open("run-strip-positive")
        fomo_swaps([self._old_row()], headers=headers())
        self.assertEqual(A.STORE.diag.get("fomoSwapsConditionalStripped"), 1)
        self.assertEqual(A.STORE.diag.get("fomoSwapsResp200"), 1)
        serialized = json.dumps({"timeline": A.STORE.timeline("run-strip-positive"), "diag": A.STORE.diag, "events": A.STORE.events})
        for forbidden in ("synthetic-etag-value", "synthetic-modified-value", "synthetic-header-keep-value"):
            self.assertNotIn(forbidden, serialized)

    def test_304_bodiless_and_error_responses_never_create_baseline(self):
        for name, status, expected_counter in [("status304", 304, "fomoSwapsResp304"), ("empty200", 200, "fomoSwapsResp200"), ("error500", 500, "fomoSwapsRespOther")]:
            with self.subTest(name=name), patch.object(A, "_poll_receipt", lambda *a, **k: None):
                fresh()
                run = "run-fomo-no-baseline-" + name
                A.STORE.mark_open(run, manifest=self._manifest(run))
                if name == "empty200":
                    fomo_swaps([], status_code=status, raw_body="")
                else:
                    # Even a synthetic body cannot make a 304/500 authoritative.
                    fomo_swaps([self._old_row()], status_code=status)
                self.assertFalse(A.STORE.fomo_swaps, "无权威 body 不得建立快照")
                self.assertEqual(A.STORE.diag.get(expected_counter), 1)
                fomo_execution()
                fomo_swaps([self._old_row(), fomo_swap_row()])
                leg = A.STORE.legs[run][0]
                self.assertEqual(leg.get("incomplete"), "swaps-baseline-missing")
                self.assertIsNone(leg.get("tSuccessPushMs"))

    def test_conditional_polls_execution_and_first_post_200_binds(self):
        """Owner-verified ordering: full 200 baseline + 304s → execution → first new 200."""
        def headers():
            return {
                "If-None-Match": "synthetic-etag-value",
                "If-Modified-Since": "synthetic-modified-value",
                "X-Synthetic": "synthetic-header-keep-value",
            }
        run = "run-fomo-revalidate-replay"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run))
            old = self._old_row()
            fomo_swaps([old], headers=headers())
            fomo_swaps([old], headers=headers(), status_code=304)  # 不覆盖 200 基线
            fomo_preview(source="solana")
            fomo_preview(source="solana")
            fomo_execution()
            fomo_execution("sender.helius-rpc.com", "/fast")
            fomo_swaps([old, fomo_swap_row()], headers=headers())
            leg = A.STORE.legs[run][-1]
            first_success = leg.get("tSuccessPushMs")
            self.assertIsNotNone(first_success, "首个 post-execution 200 才产生成功")
            fomo_swaps([old, fomo_swap_row()], headers=headers(), status_code=304)
            self.assertEqual(leg.get("tSuccessPushMs"), first_success, "后续 304 不改写首观察")
            tl = A.STORE.timeline(run, full=True)
            self.assertEqual(tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})
            self.assertEqual(len(tl["legs"]), 3, "2 preview + bound execution；无 no-order 占位")
            self.assertEqual(tl["legs"][-1]["chain"], "solana")
            self.assertFalse(tl["legs"][-1]["unbound"])
            self.assertEqual(tl["legs"][-1]["txHash"], FOMO_TEST_SIG)
            self.assertEqual(A.STORE.diag.get("fomoSwapsConditionalStripped"), 4)
            self.assertEqual(A.STORE.diag.get("fomoSwapsResp200"), 2)
            self.assertEqual(A.STORE.diag.get("fomoSwapsResp304"), 2)
            self.assertEqual(A.STORE.diag.get("fomoSwapsRespOther", 0), 0)
            serialized = json.dumps({"timeline": tl, "diag": A.STORE.diag, "events": A.STORE.events})
            for forbidden in ("synthetic-etag-value", "synthetic-modified-value", "synthetic-header-keep-value"):
                self.assertNotIn(forbidden, serialized)

    def test_solana_swap_record_rejections(self):
        cases = []
        old = self._old_row()
        cases.append(("baseline-record", [old], True, "no-success-observed"))
        cases.append(("wrong-mint", [old, fomo_swap_row({"outTokenAddress": "7" * 43})], True, "no-success-observed"))
        cases.append(("before-click", [old, fomo_swap_row({"createdAt": "2020-01-01T00:00:00.000Z"})], True, "no-success-observed"))
        second = fomo_swap_row({
            "id": "new-swap-0000-0000-0000-000000000003",
            "signature": "6" * 88,
        })
        cases.append(("ambiguous", [old, fomo_swap_row(), second], True, "ambiguous-swap-record"))
        cases.append(("missing-baseline", [fomo_swap_row()], False, "swaps-baseline-missing"))
        for name, rows, baseline, expected in cases:
            with self.subTest(name=name), patch.object(A, "_poll_receipt", lambda *a, **k: None):
                fresh()
                run = "run-fomo-reject-" + name
                A.STORE.mark_open(run, manifest=self._manifest(run))
                if baseline:
                    fomo_swaps([old])
                fomo_execution()
                fomo_swaps(rows)
                leg = A.STORE.legs[run][0]
                self.assertIsNone(leg.get("tSuccessPushMs"))
                self.assertIsNone(leg.get("txHash"))
                A.STORE.mark_close(run)
                tl = A.STORE.timeline(run)
                self.assertEqual(tl["legs"][0]["incomplete"], expected)
                self.assertEqual(tl["counts"]["observed"], 0)
                self.assertEqual(tl["counts"]["unbound"], 1)

    def test_multiple_execution_candidates_make_swap_record_ambiguous(self):
        run = "run-fomo-ambiguous-execution"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None), patch.object(A, "FOMO_EXECUTION_FANOUT_MS", 0):
            A.STORE.mark_open(run, manifest=self._manifest(run, rounds=2))
            old = self._old_row()
            fomo_swaps([old])
            fomo_execution()
            fomo_execution("sender.helius-rpc.com", "/fast")
            fomo_swaps([old, fomo_swap_row()])
            legs = A.STORE.legs[run]
            self.assertEqual(len(legs), 2)
            self.assertTrue(all(leg.get("incomplete") == "ambiguous-execution-candidate" for leg in legs))
            self.assertTrue(all(leg.get("tSuccessPushMs") is None for leg in legs))

    def test_mobula_intent_never_becomes_relay_anchor(self):
        run = "run-fomo-mobula"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run, chain="robinhood"))
            fomo_preview(source="mobula")
            fomo_execution()
            rid = "0x" + "9a" * 32
            fomo_subscribe(rid)
            fomo_status(rid, "success", "0x" + "12" * 32)
            leg = A.STORE.legs[run][1]
            self.assertEqual(leg.get("incomplete"), "relay-preview-missing")
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertNotIn("orderId", leg.get("_anchor") or {})
            A.STORE.mark_close(run)
            tl = A.STORE.timeline(run, full=True)
            self.assertEqual(tl["counts"]["observed"], 0)
            self.assertNotIn("synthetic-intent-not-a-relay-id", json.dumps(tl))

    def test_relay_success_requires_fresh_source_rh_chain_and_fill_hash(self):
        run = "run-fomo-relay-gates"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run, chain="robinhood"))
            rid = "0x" + "9a" * 32
            fomo_preview(relay=rid)
            fomo_execution()
            fomo_subscribe(rid)
            leg = A.STORE.legs[run][1]
            fomo_status(rid, "success", "0x" + "12" * 32, published_at=0)
            fomo_status(rid, "success", "0x" + "12" * 32, destination=792703809)
            fomo_status(rid, "success", None)
            A.addons[0].websocket_message(ws_frame("ws.relay.link", json.dumps({
                "event": "request.status.updated",
                "data": {"status": "success", "requestId": rid, "destinationChainId": 4663, "txHashes": ["0x" + "12" * 32]},
            })))
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertIsNone(leg.get("txHash"))
            fomo_status(rid, "success", "0x" + "12" * 32)
            self.assertIsNotNone(leg.get("tSuccessPushMs"))
            self.assertEqual(leg.get("chain"), "robinhood")


class TestFomoPrivySignAnchor(unittest.TestCase):
    """v10.21: FOMO t+N/L1a' start at the unique post-click Privy share request."""

    def setUp(self):
        fresh()

    @staticmethod
    def _manifest(run, chain="solana", rounds=1):
        return {
            "version": 1,
            "runId": run,
            "rounds": rounds,
            "legs": [{"platform": "fomo", "chain": chain, "rounds": rounds}],
        }

    @staticmethod
    def _old_row():
        return fomo_swap_row({
            "id": "old-swap-0000-0000-0000-000000000001",
            "signature": "4" * 88,
            "createdAt": "2020-01-01T00:00:00.000Z",
        })

    def _sol_success(self, run, before_execution):
        A.STORE.mark_open(run, manifest=self._manifest(run))
        fomo_swaps([self._old_row()])
        fomo_preview(source="solana")
        before_execution()
        fomo_execution()
        fomo_execution("cashback.circular.fi", "/transactions")
        fomo_swaps([self._old_row(), fomo_swap_row()])
        A.STORE.mark_close(run)
        return A.STORE.legs[run][-1], A.STORE.timeline(run, full=True)

    def test_classifier_is_exact_host_path_method(self):
        ok = A._fomo_sign_request("privy.fomo.family", "/api/v1/embedded_wallets/abc/share", "POST")
        self.assertEqual(ok, {"method": "POST", "path": "/api/v1/embedded_wallets/<id>/share"})
        for host, path, method in [
            ("privy.fomo.family", "/api/v1/embedded_wallets/abc/share", "GET"),
            ("privy.fomo.family", "/api/v1/analytics_events", "POST"),
            ("privy.fomo.family", "/api/v1/embedded_wallets/abc/share/extra", "POST"),
            ("privy.fomo.family", "/api/v1/embedded_wallets//share", "POST"),
            ("auth.privy.io", "/api/v1/embedded_wallets/abc/share", "POST"),
            ("evilprivy.fomo.family", "/api/v1/embedded_wallets/abc/share", "POST"),
        ]:
            with self.subTest(host=host, path=path, method=method):
                self.assertIsNone(A._fomo_sign_request(host, path, method))

    def test_unique_share_is_order_anchor_and_transport_is_separate_mark(self):
        run = "run-fomo-sign-anchor"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg_box = {}

            def sign():
                fomo_sign(headers={"Authorization": "synthetic-auth-header-value"})
                leg_box["sign"] = A.STORE.fomo_signs[run]["items"][-1]

            leg, tl = self._sol_success(run, sign)
        sign_ev = leg_box["sign"]
        self.assertEqual(leg["orderRequestSource"], "fomo-solana-execution", "内部执行腿身份不变")
        self.assertIs(leg["_fomoSign"], sign_ev)
        self.assertIsNotNone(leg["tSuccessPushMs"], "swaps 成功关联不变")
        out = tl["legs"][-1]
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})
        self.assertEqual(out["orderRequestSource"], "fomo-privy-sign")
        self.assertEqual(out["tOrderOutMs"], sign_ev["t"])
        self.assertEqual(out["tExecutionTransportMs"], leg["tOrderOutMs"], "首个 transport 冻结，fanout 不改写")
        self.assertGreaterEqual(out["tExecutionTransportMs"], out["tOrderOutMs"])
        self.assertEqual(out["atWall"], sign_ev["tw"])
        self.assertIsNone(out["orderAnchorMissing"])
        self.assertEqual(out["hkL1aMs"], round(leg["tSuccessPushMs"] - sign_ev["t"], 1))
        serialized = json.dumps({"timeline": tl, "diag": A.STORE.diag, "events": A.STORE.events})
        for forbidden in (FOMO_TEST_PRIVY_WALLET, "synthetic-share-body-not-retained",
                          "synthetic-auth-header-value", "embedded_wallets"):
            self.assertNotIn(forbidden, serialized, "share 请求只留时刻，不留 id/body/header/path")
        self.assertEqual(A.STORE.diag.get("fomoSignRequests"), 1)

    def test_share_head_snapshot_is_the_chain_head(self):
        run = "run-fomo-sign-head"
        calls = []

        def snapshot(*_a, **_k):
            calls.append(1)
            return {"solana": {"version": 1, "chain": "solana", "height": 99 + len(calls), "status": "ok"}}

        with patch.object(A, "_poll_receipt", lambda *a, **k: None), \
                patch.object(A.HEADS, "snapshot", snapshot):
            leg, tl = self._sol_success(run, fomo_sign)
        out = tl["legs"][-1]
        sign_height = leg["_fomoSign"]["headSnapshots"]["solana"]["height"]
        self.assertNotEqual(sign_height, leg["_headSnapshots"]["solana"]["height"])
        self.assertEqual(out["chainHead"]["height"], sign_height, "链头取 share 请求入口，不取 transport")

    def test_missing_share_withholds_anchor_but_keeps_success_correlation(self):
        run = "run-fomo-sign-missing"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg, tl = self._sol_success(run, lambda: None)
        self.assertIsNotNone(leg["tSuccessPushMs"], "成功关联不依赖 share 锚")
        out = tl["legs"][-1]
        self.assertEqual(tl["counts"]["observed"], 1)
        self.assertEqual(out["orderRequestSource"], "fomo-solana-execution")
        self.assertEqual(out["orderAnchorMissing"], "fomo-sign-request-missing")
        self.assertIsNone(out["hkL1aMs"], "绝不回退 transport 锚")
        self.assertIsNone(out["hkL3Ms"])
        self.assertIsNone(out["chainHead"])
        self.assertIsNone(out["channelArrivals"])
        self.assertEqual(out["tExecutionTransportMs"], out["tOrderOutMs"])
        self.assertEqual(A.STORE.diag.get("fomoSignAnchorMissing"), 1)

    def test_several_shares_before_transport_are_ambiguous(self):
        run = "run-fomo-sign-ambiguous"

        def two():
            fomo_sign()
            fomo_sign()

        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            _, tl = self._sol_success(run, two)
        out = tl["legs"][-1]
        self.assertEqual(out["orderAnchorMissing"], "fomo-sign-request-ambiguous")
        self.assertIsNone(out["hkL1aMs"])
        self.assertIsNone(out["chainHead"])

    def test_share_after_transport_or_outside_window_never_anchors(self):
        fomo_sign()  # no open window: dropped
        self.assertFalse(A.STORE.fomo_signs)
        run = "run-fomo-sign-late"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run))
            fomo_execution()
            fomo_sign()
            A.STORE.mark_close(run)
        out = next(x for x in A.STORE.timeline(run)["legs"] if x.get("tExecutionTransportMs") is not None)
        self.assertEqual(out["orderAnchorMissing"], "fomo-sign-request-missing")
        self.assertNotIn(run, A.STORE.fomo_signs, "关窗即弃 share 状态")

    def test_each_round_takes_the_share_after_previous_execution(self):
        run = "run-fomo-sign-rounds"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None), \
                patch.object(A, "FOMO_EXECUTION_FANOUT_MS", 0):
            A.STORE.mark_open(run, manifest=self._manifest(run, rounds=2))
            fomo_sign()
            fomo_execution()
            fomo_sign()
            fomo_execution()
            A.STORE.mark_close(run)
            signs = [leg["_fomoSign"]["t"] for leg in A.STORE.legs[run]]
        out = [x for x in A.STORE.timeline(run)["legs"] if x.get("anchorRole") == "order"]
        self.assertEqual([x["orderRequestSource"] for x in out], ["fomo-privy-sign", "fomo-privy-sign"])
        self.assertEqual([x["tOrderOutMs"] for x in out], signs)
        self.assertLess(signs[0], signs[1])

    def test_share_budget_overflow_is_explicit(self):
        run = "run-fomo-sign-overflow"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None), patch.object(A, "FOMO_SIGNS_PER_RUN", 1):
            A.STORE.mark_open(run, manifest=self._manifest(run))
            fomo_sign()
            fomo_sign()
            fomo_execution()
            A.STORE.mark_close(run)
        out = next(x for x in A.STORE.timeline(run)["legs"] if x.get("tExecutionTransportMs") is not None)
        self.assertEqual(out["orderAnchorMissing"], "fomo-sign-request-overflow")
        self.assertEqual(A.STORE.diag.get("fomoSignOverflow"), 1)

    def test_share_body_is_never_read(self):
        run = "run-fomo-sign-nobody"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        flow = FakeFlow("privy.fomo.family", "/api/v1/embedded_wallets/x/share", "POST", req_body="secret")

        def boom():
            raise AssertionError("share body must not be read")

        flow.request.get_text = boom
        A.addons[0].request(flow)
        self.assertEqual(len(A.STORE.fomo_signs[run]["items"]), 1)
        self.assertEqual(flow.metadata, {})


class TestArcSupport(unittest.TestCase):
    def test_arc_identity_and_frozen_head(self):
        from collections import deque
        for body in [{"chain":"arc"}, {"chainId":5042}, {"chainId":"0x13b2"}]:
            self.assertEqual(A._chain_from_text(json.dumps(body)), "arc")
        self.assertEqual(A._receipt_candidates("arc", "0x"+"aa"*32), ["arc"])
        self.assertIn("arc", A._receipt_candidates(None, "0x"+"aa"*32))
        now = [1000]
        c = A.ChainHeadWindow(clock=lambda: now[0])
        c.run_id = "arc-synthetic"
        c.samples = {"arc": deque(maxlen=512)}
        c.add("arc", {"number":"0x64", "hash":"0x"+"aa"*32}, "ws-head")
        snap = c.snapshot("arc-synthetic", 1100)["arc"]
        self.assertEqual(snap["height"], 100)
        self.assertEqual(snap["anchor"], "proxy-order-request")
        self.assertEqual(snap["vantage"], "hk")
        now[0] = 1200
        c.add("arc", {"number":"0x65", "hash":"0x"+"bb"*32}, "ws-head")
        self.assertEqual(snap["height"],100)
        self.assertEqual(c.snapshot("other",1300), {})
        c.close()



class TestExactBroadcastAnchors(unittest.TestCase):
    # v8（2026-09-19）：广播请求体数学推导身份（keccak256(raw)/solana 首签名）请求侧入锚。
    # 夹具默认 tx = 夹具请求体的推导 hash（与生产一致——响应 hash 与请求体恒等）；
    # 显式 tx 且不配体 = 刻意冲突场景。solana 夹具体 "A"*128（96 个零字节，sigCount=0）
    # 无请求侧身份 → 保持响应驱动路径覆盖；请求侧 solana 身份由专门测试的 wire 体覆盖。
    EVM_BODY = "0x" + "12" * 100

    def setUp(self):
        fresh()
        self.H = A._evm_raw_tx_hash(self.EVM_BODY)
        self.clock = time.monotonic() * 1000 + 10
        self.head = 40
        from unittest.mock import patch
        for target, replacement in [
            ("_mono_ms", lambda: self.clock),
            ("_poll_receipt", lambda *_: None),
        ]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)
        p = patch.object(A.HEADS, "snapshot", lambda rid, t: {c: {
            "version": 1, "chain": c, "epoch": rid, "height": self.head,
            "anchorTs": t, "observedTs": t - 1, "sampleAgeMs": 1,
        } for c in A.CHAINS}); p.start(); self.addCleanup(p.stop)
        self.run = "broadcast-window"
        A.STORE.mark_open(self.run, manifest={"version": 1, "runId": self.run, "legs": [
            {"platform": "okx", "chain": c, "rounds": 2} for c in A.CHAINS]})
        self.clock += 100

    def raw(self, chain="bsc", tx=None, request_id=1, body=None):
        if chain == "solana":
            tx = tx or "3" * 88
            f = FakeFlow("hongkong.solana.blockrazor.io", "/v2/sendTransaction?auth=synthetic-secret",
                         req_body=body or "A" * 128, resp_body=tx)
        else:
            host = {"bsc": "okx.bscnetwork.blockrazor.io", "arc": "rpc.mainnet.arc.io",
                    "robinhood": "rpc.mainnet.chain.robinhood.com"}[chain]
            body = body or self.EVM_BODY
            tx = tx or A._evm_raw_tx_hash(body)  # 响应 hash 与请求体一致（生产恒等）
            f = FakeFlow(host, "/", req_body=json.dumps({"jsonrpc": "2.0", "id": request_id,
                "method": "eth_sendRawTransaction", "params": [body]}),
                resp_body=json.dumps({"jsonrpc": "2.0", "id": request_id, "result": tx}))
        f.request.headers = {"origin": "https://web3.okx.com"}
        f.response.status_code = 200
        return f

    def platform(self, chain="bsc", tx=None, oid="order-one"):
        cid = {"bsc": 56, "robinhood": 4663, "arc": 5042, "solana": 501}[chain]
        return FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast",
            req_body=json.dumps({"chainId": cid, "signedInfoList": [{"txHash": tx or self.H}], "orderId": oid}),
            resp_body=json.dumps({"code": "0", "data": {"transactionHash": tx or self.H, "orderId": oid}}))

    def success(self, tx=None):
        return ws_frame("wsdexpri.okx.com", json.dumps({"arg": {"channel": "dex-swap-order-info"},
            "data": {"dexData": {"status": "1", "orderId": "order-one", "transactionHash": tx or self.H}}}))

    # v10.13：approve+swap batchBroadcast 夹具——合成签名交易（RLP 编码，签名值为合成常量）
    @staticmethod
    def _rlp(x):
        if isinstance(x, list):
            body = b"".join(TestExactBroadcastAnchors._rlp(i) for i in x)
            return (bytes([0xC0 + len(body)]) if len(body) < 56 else
                    bytes([0xF7 + (len(len(body).to_bytes(8, "big").lstrip(b"\0")))]) + len(body).to_bytes(8, "big").lstrip(b"\0")) + body
        if len(x) == 1 and x[0] < 0x80:
            return x
        return (bytes([0x80 + len(x)]) if len(x) < 56 else
                bytes([0xB7 + len(len(x).to_bytes(8, "big").lstrip(b"\0"))]) + len(x).to_bytes(8, "big").lstrip(b"\0")) + x

    @classmethod
    def signed_tx(cls, data_hex, to="22" * 20, nonce=7, kind=2):
        to_b, data = bytes.fromhex(to), bytes.fromhex(data_hex)
        sig = [b"\x01", b"\x33" * 32, b"\x44" * 32]
        if kind == 2:
            body = [b"\x13\xb2", bytes([nonce]), b"\x01", b"\x02", b"\x52\x08", to_b, b"", data, []] + sig
            return "0x02" + cls._rlp(body).hex()
        if kind == 1:
            body = [b"\x13\xb2", bytes([nonce]), b"\x02", b"\x52\x08", to_b, b"", data, []] + sig
            return "0x01" + cls._rlp(body).hex()
        body = [bytes([nonce]), b"\x02", b"\x52\x08", to_b, b"", data] + sig
        return "0x" + cls._rlp(body).hex()

    APPROVE_DATA = "095ea7b3" + "00" * 12 + "33" * 20 + "ff" * 32
    SWAP_DATA = "0c307f76" + "ab" * 96

    def batch_body(self, rows, simulate=True):
        return json.dumps({"simulate": simulate, "chainId": 5042, "transactions": [
            {"signedTx": r, "transactionHash": A._evm_raw_tx_hash(r), "orderId": f"order-{i}", "callDataOut": {}}
            for i, r in enumerate(rows)]})

    def batch(self, rows):
        # 服务端广播：响应不含 tx hash（live 1792392759676-amyi4 arc/okx r4 形状）
        return FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/batchBroadcast",
            req_body=self.batch_body(rows), resp_body=json.dumps({"code": "0", "data": [{"orderId": "order-1"}]}))

    def test_batch_broadcast_ids_pick_the_single_signed_swap(self):
        approve, swap = self.signed_tx(self.APPROVE_DATA, nonce=7), self.signed_tx(self.SWAP_DATA, nonce=8)
        ids = A._okx_broadcast_request_ids(self.batch_body([approve, swap]))
        self.assertEqual(ids, {"txHash": A._evm_raw_tx_hash(swap), "orderId": "order-1"})
        self.assertEqual(A._okx_broadcast_request_ids(self.batch_body([swap]))["txHash"], A._evm_raw_tx_hash(swap))
        for kind in (0, 1):  # legacy / EIP-2930 envelopes decode too
            sw = self.signed_tx(self.SWAP_DATA, kind=kind)
            self.assertEqual(A._evm_signed_tx_call(sw)["selector"], "0x0c307f76", kind)
            self.assertEqual(A._okx_broadcast_request_ids(self.batch_body([self.signed_tx(self.APPROVE_DATA, kind=kind), sw]))["txHash"],
                             A._evm_raw_tx_hash(sw))

    def test_batch_broadcast_ids_fail_closed(self):
        approve, swap, swap2 = (self.signed_tx(self.APPROVE_DATA), self.signed_tx(self.SWAP_DATA, nonce=8),
                                self.signed_tx(self.SWAP_DATA, nonce=9))
        self.assertEqual(A._okx_broadcast_request_ids(self.batch_body([approve])), {}, "no swap")
        self.assertEqual(A._okx_broadcast_request_ids(self.batch_body([swap, swap2])), {}, "two swaps")
        lying = json.loads(self.batch_body([approve, swap]))
        lying["transactions"][1]["transactionHash"] = "0x" + "9" * 64
        self.assertEqual(A._okx_broadcast_request_ids(json.dumps(lying)), {}, "claimed hash != keccak(signed)")
        bad = json.loads(self.batch_body([approve, swap]))
        bad["transactions"][1]["signedTx"] = "0x02" + "ff" * 40
        bad["transactions"][1]["transactionHash"] = A._evm_raw_tx_hash(bad["transactions"][1]["signedTx"])
        self.assertEqual(A._okx_broadcast_request_ids(json.dumps(bad)), {}, "undecodable signed tx")
        self.assertEqual(A._okx_broadcast_request_ids(json.dumps({"transactions": "x"})), {})

    def test_batch_broadcast_leg_gets_swap_identity_and_success(self):
        approve, swap = self.signed_tx(self.APPROVE_DATA, nonce=7), self.signed_tx(self.SWAP_DATA, nonce=8)
        tx = A._evm_raw_tx_hash(swap)
        f = self.batch([approve, swap]); t0 = self.clock
        A.addons[0].request(f)
        self.clock += 40
        A.addons[0].response(f)
        self.clock += 200
        A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", json.dumps({"arg": {"channel": "dex-swap-order-info"},
            "data": {"dexData": {"status": "1", "orderId": "order-1", "transactionHash": tx}}})))
        formal = [x for x in A.STORE.legs[self.run] if not x["dup"]]
        self.assertEqual(len(formal), 1)
        leg = formal[0]
        self.assertEqual(leg["tOrderOutMs"], t0)
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"])
        self.assertEqual(row["txHash"], tx, "swap tx identity on the leg (EU exact-identity rebind works)")
        self.assertEqual(row["hkL1aMs"], 240)
        self.assertNotIn(swap[4:40], json.dumps(tl), "signed raw never persisted")

    def rpc_batch(self, raws, host="rpc.mainnet.arc.io", ids=None, results=None):
        ids = ids or list(range(1, len(raws) + 1))
        f = FakeFlow(host, "/", req_body=json.dumps([{"jsonrpc": "2.0", "id": i, "method": "eth_sendRawTransaction", "params": [r]}
                                                     for i, r in zip(ids, raws)]),
            resp_body=json.dumps(results if results is not None else
                                 [{"jsonrpc": "2.0", "id": i, "result": A._evm_raw_tx_hash(r)} for i, r in zip(ids, raws)][::-1]))
        f.request.headers = {"origin": "https://web3.okx.com"}
        f.response.status_code = 200
        return f

    def test_rpc_batch_is_the_first_copy_of_an_approve_and_swap(self):
        """approve+swap sent to a node as one JSON-RPC batch: the clock starts there, not at OKX's later batchBroadcast."""
        approve, swap = self.signed_tx(self.APPROVE_DATA, nonce=7), self.signed_tx(self.SWAP_DATA, nonce=8)
        tx, t0 = A._evm_raw_tx_hash(swap), self.clock
        direct = self.rpc_batch([approve, swap])
        A.addons[0].request(direct)
        self.clock += 180
        late = self.batch([approve, swap])
        A.addons[0].request(late)
        self.clock += 40
        A.addons[0].response(direct); A.addons[0].response(late)
        self.clock += 200
        A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", json.dumps({"arg": {"channel": "dex-swap-order-info"},
            "data": {"dexData": {"status": "1", "orderId": "order-1", "transactionHash": tx}}})))
        tl = A.STORE.timeline(self.run, full=True)
        rows = [x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"]]
        self.assertEqual([(x["orderRequestSource"], x["tOrderOutMs"], x["txHash"], x["hkL1aMs"]) for x in rows], [("okx-evm-send", t0, tx, 420)])
        self.assertNotIn(swap[4:40], json.dumps(tl), "signed raw never persisted")

    def fanout(self, nonce=8, copies=4, results=None):
        """`copies` direct batches 3 ms apart, then (not sent yet) OKX's own batchBroadcast of the same swap."""
        raws = [self.signed_tx(self.APPROVE_DATA, nonce=nonce - 1), self.signed_tx(self.SWAP_DATA, nonce=nonce)]
        return raws, A._evm_raw_tx_hash(raws[1]), [self.rpc_batch(raws, results=results) for _ in range(copies)], self.batch(raws)

    def send(self, *flows):
        for f in flows:
            A.addons[0].request(f)
            self.clock += 3

    def orders(self):
        return [(x["orderRequestSource"], x["tOrderOutMs"], x["incomplete"]) for x in A.STORE.timeline(self.run, full=True)["legs"]
                if x["anchorRole"] == "order" and not x["dup"]]

    def refuse(self, flow):
        flow.response = FakeResp(json.dumps({"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "batch"}}), 200)
        A.addons[0].response(flow)

    def test_rpc_batch_unanswered_copies_do_not_block_the_next_round(self):
        for late_first in (False, True):
            with self.subTest(late_first=late_first):
                self.setUp()
                _, _, direct, late = self.fanout()
                t0 = self.clock
                self.send(*([late] + direct if late_first else direct + [late]))
                A.addons[0].response(late)
                A.addons[0].response(direct[0])  # copies 2-4 are never answered
                _, _, again, late2 = self.fanout(nonce=10, copies=1)
                t1 = self.clock
                self.send(*again, late2)
                A.addons[0].response(again[0]); A.addons[0].response(late2)
                self.assertEqual([x[1:] for x in self.orders()], [(t0, None), (t1, None)])

    def test_rpc_batch_already_known_confirms_the_copy(self):
        _, _, (direct,), late = self.fanout(copies=1, results=[{"jsonrpc": "2.0", "id": 2, "error": {"code": -32000, "message": "already known"}}])
        t0 = self.clock
        self.send(direct); A.addons[0].response(direct)
        self.assertEqual(self.orders(), [("okx-evm-send", t0, None)], "before OKX's own copy")
        self.send(late); A.addons[0].response(late)
        self.assertEqual(self.orders(), [("okx-evm-send", t0, None)])

    def test_rpc_batch_refused_after_okx_own_copy_keeps_that_start(self):
        """Known limit: a refusal proves nothing, so the order keeps the start of OKX's own copy."""
        _, _, (direct,), late = self.fanout(copies=1)
        self.send(direct); t_late = self.clock
        self.send(late); A.addons[0].response(late); self.refuse(direct)
        self.assertEqual([x[1:] for x in self.orders()], [(t_late, None)])

    def test_rpc_batch_refused_first_starts_the_order_once_its_receipt_lands(self):
        _, _, (direct,), late = self.fanout(copies=1)
        t0 = self.clock
        self.send(direct); self.refuse(direct)
        self.send(late); A.addons[0].response(late)
        self.assertEqual([x[2] for x in self.orders()], ["broadcast-anchor-unconfirmed"], "known limit until the receipt")
        A._settle_receipt(direct.metadata["speedex_leg"][0], {"chain": "arc", "status": 1, "blockHash": "0x1", "blockNumber": "0x2"})
        self.assertEqual(self.orders(), [("okx-evm-send", t0, None)])

    def test_rpc_batch_fail_closed(self):
        approve, swap, swap2 = (self.signed_tx(self.APPROVE_DATA), self.signed_tx(self.SWAP_DATA, nonce=8),
                                self.signed_tx(self.SWAP_DATA, nonce=9))
        def meta(raws, change=lambda b: b, **kw):
            f = self.rpc_batch(raws, **kw)
            return A._okx_rpc_request(f.request.pretty_host, "/", "POST", f.request.headers, json.dumps(change(json.loads(f.request.get_text()))))
        self.assertEqual(meta([approve, swap], ids=["a", "b"]),
                         {"chain": "arc", "source": "okx-evm-send", "id": "b", "batch": True, "reqTxHash": A._evm_raw_tx_hash(swap)})
        self.assertIsNone(meta([approve]), "no swap")
        self.assertIsNone(meta([swap, swap2]), "two swaps")
        self.assertIsNone(meta([approve, swap], ids=[1, 1]), "a reply could not be told apart")
        self.assertIsNone(meta([approve, "0x02" + "ff" * 40]), "undecodable signed tx")
        self.assertIsNone(meta([approve, swap], lambda b: b + [{"jsonrpc": "2.0", "id": 3, "method": "eth_call", "params": []}]), "another call")
        self.assertIsNone(meta([]), "empty")
        self.assertIsNone(meta([approve] * 4 + [swap]), "over four calls")

    def test_rpc_batch_reply_is_read_by_the_swap_id_only(self):
        approve, swap = self.signed_tx(self.APPROVE_DATA, nonce=7), self.signed_tx(self.SWAP_DATA, nonce=8)
        def reply(results):
            f = self.rpc_batch([approve, swap], results=results)
            return A._okx_rpc_response(A._okx_rpc_request(f.request.pretty_host, "/", "POST", f.request.headers, f.request.get_text()), f.response)
        self.assertEqual(reply([{"jsonrpc": "2.0", "id": 1, "result": "0x" + "9" * 64}]), {"_reject": "id-mismatch"})
        self.assertEqual(reply([]), {"_reject": "id-mismatch"})
        self.assertEqual(reply([{"jsonrpc": "2.0", "id": 2, "result": "0x" + c * 64} for c in "89"]), {"_reject": "id-mismatch"}, "two replies to one id")

    def test_delayed_raw_ack_rehomes_success_and_original_head(self):
        early = self.raw(); t0 = self.clock
        A.addons[0].request(early)
        self.clock += 10
        A.addons[0].websocket_message(self.success())
        success_t = self.clock
        self.clock += 1000; self.head = 50
        late = self.platform(); A.addons[0].request(late); A.addons[0].response(late)
        # v8：请求侧推导身份（keccak(raw)）在请求到达时已入锚——早到成功帧按身份
        # 直接路由到 send 腿（保留源时间），不再等 raw-flow 响应缓冲重审。
        self.assertFalse(A.STORE.ws_buffer.get(self.run), "请求侧身份在场——早到成功帧直接路由，不进缓冲")
        self.clock += 300
        A.addons[0].response(early)
        formal = [x for x in A.STORE.legs[self.run] if not x['dup']]
        self.assertEqual(len(formal), 1)
        leg = formal[0]
        self.assertEqual(leg['tOrderOutMs'], t0)
        self.assertEqual(leg['tSuccessPushMs'], success_t)
        self.assertEqual(leg['_headSnapshots']['bsc']['height'], 40)
        self.assertEqual(leg['_headSnapshots']['bsc']['anchorTs'], t0)
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl['legs'] if x['anchorRole'] == 'order' and not x['dup'])
        self.assertEqual(row['hkL1aMs'], 10)
        self.assertEqual(row['orderRequestSource'], 'okx-evm-send')
        self.assertEqual(tl['counts']['attempted'], 1)
        self.assertNotIn('synthetic-secret', json.dumps(tl))
        self.assertNotIn('121212121212121212121212', json.dumps(tl))

    def test_each_chain_fanout_uses_one_slot_and_ack_is_not_success(self):
        for chain in A.CHAINS:
            # v8：EVM 身份 = 请求体推导（keccak256(raw)）——每链独立体得独立 hash；
            # solana 夹具体无请求侧身份（sigCount=0），走响应驱动路径
            body = None if chain == "solana" else "0x" + {"bsc": "aa", "arc": "bb", "robinhood": "cc"}[chain] * 100
            tx = "3" * 88 if chain == "solana" else A._evm_raw_tx_hash(body)
            for _ in range(4):
                f = self.raw(chain, body=body); A.addons[0].request(f); A.addons[0].response(f); self.clock += 1
            p = self.platform(chain, tx); A.addons[0].request(p); A.addons[0].response(p)
            legs = [x for x in A.STORE.legs[self.run] if x.get('chain') == chain and not x['dup']]
            self.assertEqual(len(legs), 1, chain)
            self.assertIsNone(legs[0]['tSuccessPushMs'], 'RPC acceptance is never platform success')
            self.assertEqual(legs[0]['txHash'], tx)
        self.assertEqual(A.STORE.timeline(self.run)['counts']['attempted'], 4)

    def test_no_origin_wrong_endpoint_response_or_id_cannot_supply_identity(self):
        for change in [lambda f: f.request.headers.clear(), lambda f: setattr(f.request, 'pretty_host', 'okx.bscnetwork.blockrazor.io.evil.invalid'),
                       lambda f: setattr(f.request, 'method', 'OPTIONS'), lambda f: setattr(f.request, 'path', '/credential-path'), lambda f: setattr(f.request, '_body', '{"method":"eth_call"}')]:
            f=self.raw(); change(f); A.addons[0].request(f); self.assertNotIn('speedex_leg', f.metadata)
        derived = A._evm_raw_tx_hash(self.EVM_BODY)
        # v8：请求侧推导身份在窗口内即入锚（合法）——响应侧的拒绝门管的是「晋升」：
        # 非 200 / 响应 id 不配 → 不晋升（传输/流完整性失败 ≠ 受理）；attempted 不变
        for change in [lambda f: setattr(f.response, 'status_code', 500),
                       lambda f: setattr(f.response, '_body', json.dumps({'jsonrpc':'2.0','id':2,'result':derived}))]:
            f=self.raw(); change(f); A.addons[0].request(f); A.addons[0].response(f)
            self.assertEqual(f.metadata['speedex_leg'][0]['_anchor'], {'txHash': derived})
            self.assertEqual(f.metadata['speedex_leg'][0]['anchorRole'], 'send', '拒绝门：不晋升')
        self.assertEqual(A.STORE.timeline(self.run)['counts']['observed'], 0)
        self.assertEqual(A.STORE.timeline(self.run)['counts']['attempted'], 0)

    def test_rpc_error_with_matched_id_still_promotes_request_derived_identity(self):
        """v8 新增：HTTP 200 + JSON-RPC error（already known/nonce too low 等，id 匹配）
        = 端点已处理本请求——请求侧推导身份晋升照常（RH 实证形态：错误响应无 hash）。"""
        f = self.raw()
        f.response._body = json.dumps({'jsonrpc': '2.0', 'id': 1, 'error': {'code': -32000, 'message': 'already known'}})
        A.addons[0].request(f); A.addons[0].response(f)
        leg = f.metadata['speedex_leg'][0]
        self.assertEqual(leg['anchorRole'], 'order')
        self.assertEqual(leg['txHash'], A._evm_raw_tx_hash(self.EVM_BODY))
        self.assertEqual(A.STORE.timeline(self.run)['counts']['attempted'], 1)

    def test_unconfirmed_earlier_broadcast_never_leaves_a_shorter_qualified_timer(self):
        raw = self.raw(); A.addons[0].request(raw)
        self.clock += 1000
        late = self.platform(); A.addons[0].request(late); A.addons[0].response(late)
        self.clock += 10; A.addons[0].websocket_message(self.success())
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl['legs'] if x.get('anchorRole') == 'order' and not x.get('dup'))
        self.assertIsNone(row['hkL1aMs'])
        self.assertEqual(row['incomplete'], 'broadcast-anchor-unconfirmed')
        self.assertEqual(row['chainHead']['status'], 'broadcast-anchor-unconfirmed')
        A.addons[0].response(raw)
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl['legs'] if x.get('anchorRole') == 'order' and not x.get('dup'))
        self.assertEqual(row['hkL1aMs'], 1010)

    def test_many_reverse_ack_transfers_flatten_aliases_and_keep_first_head(self):
        flows = []
        for i in range(12):
            f = self.raw(request_id=i); A.addons[0].request(f); flows.append(f); self.clock += 1
        for f in reversed(flows):
            A.addons[0].response(f)
        first = flows[0].metadata['speedex_leg'][0]
        self.assertTrue(all(x.get('_dupOf') is first for x in A.STORE.legs[self.run] if x is not first))
        self.assertEqual(A.STORE.timeline(self.run)['counts']['attempted'], 1)
        self.assertTrue(first['receiptPolling'])
        self.assertEqual(sum(bool(x['receiptPolling']) for x in A.STORE.legs[self.run]), 1)

    def test_same_hash_conflicting_order_or_chain_is_not_deduplicated(self):
        a=self.platform(oid='order-one'); A.addons[0].request(a)
        b=self.platform(oid='order-two'); A.addons[0].request(b)
        c=self.platform(chain='arc'); A.addons[0].request(c)
        self.assertTrue(all(not x['dup'] for x in A.STORE.legs[self.run]))

    def test_hook_snapshot_precedes_parse_and_closed_window_rejects_ack(self):
        f=self.raw(); original=f.request.get_text
        def slow_parse():
            self.head=70
            return original()
        f.request.get_text=slow_parse
        A.addons[0].request(f)
        leg=f.metadata['speedex_leg'][0]
        self.assertEqual(leg['_headSnapshots']['bsc']['height'],40)
        A.STORE.mark_close(self.run)
        A.STORE.mark_open(self.run)
        A.addons[0].response(f)
        self.assertEqual(leg['_anchor'], {'txHash': A._evm_raw_tx_hash(self.EVM_BODY)},
            '请求侧推导身份在开窗时合法入锚；关窗+重开后的迟到 ack 不再写锚（仍只读）')


class TestRequestSideBroadcastIdentity(unittest.TestCase):
    """v8（2026-09-19）：广播请求体数学推导身份原语钉死——keccak256 公开向量 /
    well-formed EVM raw 夹具（noble 对拍）/ solana wire 首签名夹具（b58 对拍）。
    生产正确性另经真实链上重构验证：BSC legacy 与 Arc EIP-1559 落链 tx 由 RPC 字段
    重建 raw 后 keccak256 == 链上 hash；solana getTransaction(base64) 首签名逐字节回读。"""

    def test_keccak256_vectors(self):
        self.assertEqual(A._keccak256(b"").hex(),
            "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470")
        self.assertEqual(A._keccak256(b"abc").hex(),
            "4e03657aea45a94fc7d47ba826c8d667c0d1e6e33a64a036ec44f58fa12d6c45")
        # 跨 rate 块（512B > 136B）防单块假设
        self.assertEqual(A._keccak256(bytes(range(256)) * 2).hex(),
            "f55ba327291604f0e5be6651752398b7be2331aad65f5763ce067df95cc13be1")

    def test_evm_raw_tx_hash_fixture(self):
        raw = ("0xf8682a8504a817c80182520894ece5ca8bf9220718e5727754026757512212cb3c825f5e80"
               "822788a01111111111111111111111111111111111111111111111111111111111111111"
               "a02222222222222222222222222222222222222222222222222222222222222222")
        self.assertEqual(A._evm_raw_tx_hash(raw),
            "0x832757d7e834f3027de0a40d5fcdfcee575d8510bd72bff7a8f65da0aba68b26")
        for bad in [None, "", "0x", "0xzz", "0x1234", 123]:
            self.assertIsNone(A._evm_raw_tx_hash(bad), bad)

    def test_sol_wire_first_sig_fixture(self):
        b64 = ("AQMKERgfJi00O0JJUFdeZWxzeoGIj5adpKuyucDHztXc4+rx+P8GDRQbIikwNz5FTFNa"
               "YWhvdn2Ei5KZoKeutbyqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqg==")
        self.assertEqual(A._sol_wire_first_sig(b64),
            "4XR92Zct9ZodXzisJ4kov3upmTvMotYVrg65MHP8aoCjSPJwUa7vjaXK5VhDF7ZiiF16v7cY5BPazCLnVqZ3yzb")
        for bad in ["", "!!!", "AAAA", None]:
            self.assertIsNone(A._sol_wire_first_sig(bad), bad)

    # v10.14：v1 交易（首字节 129，签名在消息之后）。跨语言向量 = speedex
    # tests/helpers/sol-tx-v1-wire.mjs 合成字节 + scripts/lib/sol-tx-v1.mjs solTxV1FirstSignature 结果；
    # 实链向量 = 主网 v1 交易 getTransaction(encoding base64) 原样字节，签名 = 链上回读。
    def test_sol_wire_first_sig_v1(self):
        import json as _json
        vec = _json.loads(Path(__file__).with_name("tests").joinpath("fixtures", "sol-tx-v1-vectors.json").read_text())
        for name, v in vec["synthetic"].items():
            self.assertEqual(A._sol_wire_first_sig(v["b64"]), v["sig"], name)
        real = vec["mainnet"]
        self.assertEqual(A._sol_wire_first_sig(real["b64"]), real["sig"], "主网 v1 交易首签名 = 链上回读")
        # 旧实现把 129 当 compact-u16 签名数——实链字节首字节确为 129（v1 分支必经）
        self.assertEqual(__import__("base64").b64decode(real["b64"])[0], 129)

    def test_sol_v1_first_sig_rejects(self):
        import base64 as _b64
        vec = __import__("json").loads(Path(__file__).with_name("tests").joinpath("fixtures", "sol-tx-v1-vectors.json").read_text())
        good = bytearray(_b64.b64decode(vec["synthetic"]["signed"]["b64"]))
        self.assertIsNotNone(A._sol_v1_first_sig(bytes(good)))
        self.assertIsNone(A._sol_v1_first_sig(bytes(good) + b"\x00"), "trailing data")
        self.assertIsNone(A._sol_v1_first_sig(bytes(good[:-64])), "bare message: no signature")
        zero = bytes(good[:-64]) + bytes(64)
        self.assertIsNone(A._sol_v1_first_sig(zero), "all-zero placeholder signature")
        bad_mask = bytearray(good); bad_mask[4] = 0b01  # priority fee bit 0 without bit 1
        self.assertIsNone(A._sol_v1_first_sig(bytes(bad_mask)), "priority fee needs bits 0 and 1")
        no_signer = bytearray(good); no_signer[1] = 0
        self.assertIsNone(A._sol_v1_first_sig(bytes(no_signer)), "no required signature")
        self.assertIsNone(A._sol_v1_first_sig(bytes(good[:20])), "truncated")
        self.assertIsNone(A._sol_v1_first_sig(b"\x81" + bytes(5000)), "over 4096 bytes")
        for k in ("bare", "trailing"):
            self.assertIsNone(A._sol_wire_first_sig(vec["synthetic_reject"][k]), k)

    def test_request_classification_carries_derived_identity(self):
        # EVM：eth_sendRawTransaction 分类结果带 reqTxHash（体推导），不写签名原文
        raw = ("0xf8682a8504a817c80182520894ece5ca8bf9220718e5727754026757512212cb3c825f5e80"
               "822788a01111111111111111111111111111111111111111111111111111111111111111"
               "a02222222222222222222222222222222222222222222222222222222222222222")
        out = A._okx_rpc_request("rpc.mainnet.chain.robinhood.com", "/", "POST",
            {"origin": "https://web3.okx.com"},
            json.dumps({"jsonrpc": "2.0", "id": 7, "method": "eth_sendRawTransaction", "params": [raw]}))
        self.assertEqual(out["reqTxHash"], "0x832757d7e834f3027de0a40d5fcdfcee575d8510bd72bff7a8f65da0aba68b26")
        self.assertEqual(out["chain"], "robinhood")
        # solana：bare base64 体
        out2 = A._okx_rpc_request("hongkong.solana.blockrazor.io", "/v2/sendTransaction", "POST",
            {"origin": "https://web3.okx.com"},
            "AQMKERgfJi00O0JJUFdeZWxzeoGIj5adpKuyucDHztXc4+rx+P8GDRQbIikwNz5FTFNa"
            "YWhvdn2Ei5KZoKeutbyqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqg==")
        self.assertEqual(out2["reqTxHash"],
            "4XR92Zct9ZodXzisJ4kov3upmTvMotYVrg65MHP8aoCjSPJwUa7vjaXK5VhDF7ZiiF16v7cY5BPazCLnVqZ3yzb")


class TestIdentifiedSendNoPoison(unittest.TestCase):
    """v8 回归（RH/SOL 实证事故形）：R1 广播经请求侧身份晋升后，R2 订单不再被
    「更早未识别 send」毒化（broadcast-anchor-unconfirmed 不再批量出现）。"""

    def setUp(self):
        fresh()
        self.clock = time.monotonic() * 1000 + 10
        from unittest.mock import patch
        for target, replacement in [("_mono_ms", lambda: self.clock), ("_poll_receipt", lambda *_: None)]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)
        p = patch.object(A.HEADS, "snapshot", lambda rid, t: {c: {
            "version": 1, "chain": c, "epoch": rid, "height": 40, "anchorTs": t,
            "observedTs": t - 1, "sampleAgeMs": 1} for c in A.CHAINS})
        p.start(); self.addCleanup(p.stop)
        self.run = "no-poison-window"
        A.STORE.mark_open(self.run, manifest={"version": 1, "runId": self.run, "legs": [
            {"platform": "okx", "chain": "robinhood", "rounds": 2}]})
        self.clock += 100

    def test_identified_earlier_send_does_not_poison_later_orders(self):
        body1 = "0x" + "12" * 100
        tx1 = A._evm_raw_tx_hash(body1)
        # R1：send 请求 + 200 error 响应（already known —— RH 实证形态）→ 请求侧身份晋升
        r1 = FakeFlow("rpc.mainnet.chain.robinhood.com", "/",
            req_body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_sendRawTransaction", "params": [body1]}),
            resp_body=json.dumps({"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "already known"}}))
        r1.request.headers = {"origin": "https://web3.okx.com"}
        r1.response.status_code = 200
        A.addons[0].request(r1); A.addons[0].response(r1)
        send_leg = r1.metadata["speedex_leg"][0]
        self.assertEqual(send_leg["anchorRole"], "order", "请求侧身份 + id 匹配的 error 响应 → 晋升")
        self.clock += 1000
        # R2：另一 tx 的平台订单 + 成功帧——不再被 R1 的 send 毒化
        body2 = "0x" + "34" * 100
        tx2 = A._evm_raw_tx_hash(body2)
        p2 = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast",
            req_body=json.dumps({"chainId": 4663, "signedInfoList": [{"txHash": tx2}], "orderId": "order-two"}),
            resp_body=json.dumps({"code": "0", "data": {"transactionHash": tx2, "orderId": "order-two"}}))
        p2.request.headers = {"origin": "https://web3.okx.com"}
        p2.response.status_code = 200
        A.addons[0].request(p2); A.addons[0].response(p2)
        self.clock += 10
        A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", json.dumps(
            {"arg": {"channel": "dex-swap-order-info"},
             "data": {"dexData": {"status": "1", "orderId": "order-two", "transactionHash": tx2}}})))
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl["legs"] if x.get("txHash") == tx2 and not x.get("dup"))
        self.assertIsNone(row["incomplete"], "已晋升的早期 send 不再毒化后续订单")
        self.assertEqual(row["hkL1aMs"], 10)

    def test_responseless_send_promotes_on_receipt_settle(self):
        """v9 回归（cjxmw 实证形）：OKX 页扇出中止 → 响应永不到达（tFirstRespMs
        恒 null）；请求侧身份 + receipt 落定 = 受理证据 → 晋升，后续订单不毒化。"""
        body1 = "0x" + "12" * 100
        tx1 = A._evm_raw_tx_hash(body1)
        r1 = FakeFlow("rpc.mainnet.chain.robinhood.com", "/",
            req_body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_sendRawTransaction", "params": [body1]}),
            resp_body="")
        r1.request.headers = {"origin": "https://web3.okx.com"}
        r1.response.status_code = 200
        A.addons[0].request(r1)
        send_leg = r1.metadata["speedex_leg"][0]
        self.assertEqual(send_leg["anchorRole"], "send")
        self.assertIsNone(send_leg.get("tFirstRespMs"), "响应永不到达（扇出中止形态）")
        # 链上 receipt 落定（桩 _poll_receipt 为空操作——直接调 settle 模拟落定）
        self.clock += 300
        A._settle_receipt(send_leg, {"rpc": "stub", "chain": "robinhood", "pollIntervalMs": 800,
            "status": 1, "blockHash": "0x" + "ab" * 32, "blockNumber": "0x67"})
        self.assertEqual(send_leg["anchorRole"], "order", "receipt 落定 = 受理证据 → 晋升")
        self.assertEqual(send_leg["tReceiptMs"], self.clock)
        # 后续订单不再毒化
        self.clock += 1000
        body2 = "0x" + "34" * 100
        tx2 = A._evm_raw_tx_hash(body2)
        p2 = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast",
            req_body=json.dumps({"chainId": 4663, "signedInfoList": [{"txHash": tx2}], "orderId": "order-two"}),
            resp_body=json.dumps({"code": "0", "data": {"transactionHash": tx2, "orderId": "order-two"}}))
        p2.request.headers = {"origin": "https://web3.okx.com"}
        p2.response.status_code = 200
        A.addons[0].request(p2); A.addons[0].response(p2)
        self.clock += 10
        A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", json.dumps(
            {"arg": {"channel": "dex-swap-order-info"},
             "data": {"dexData": {"status": "1", "orderId": "order-two", "transactionHash": tx2}}})))
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl["legs"] if x.get("txHash") == tx2 and not x.get("dup"))
        self.assertIsNone(row["incomplete"], "已晋升的早期 send 不再毒化后续订单")
        self.assertEqual(row["hkL1aMs"], 10)

    def test_transport_failed_send_still_poisons(self):
        """兜底不放宽：传输层失败（500）的 send 身份不可证 → 后续订单仍如实缺失。"""
        body1 = "0x" + "12" * 100
        r1 = FakeFlow("rpc.mainnet.chain.robinhood.com", "/",
            req_body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_sendRawTransaction", "params": [body1]}),
            resp_body="")
        r1.request.headers = {"origin": "https://web3.okx.com"}
        r1.response.status_code = 500
        A.addons[0].request(r1); A.addons[0].response(r1)
        self.assertEqual(r1.metadata["speedex_leg"][0]["anchorRole"], "send", "500 不晋升")
        self.clock += 1000
        body2 = "0x" + "34" * 100
        tx2 = A._evm_raw_tx_hash(body2)
        p2 = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast",
            req_body=json.dumps({"chainId": 4663, "signedInfoList": [{"txHash": tx2}], "orderId": "order-two"}),
            resp_body=json.dumps({"code": "0", "data": {"transactionHash": tx2, "orderId": "order-two"}}))
        p2.request.headers = {"origin": "https://web3.okx.com"}
        p2.response.status_code = 200
        A.addons[0].request(p2); A.addons[0].response(p2)
        self.clock += 10
        A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", json.dumps(
            {"arg": {"channel": "dex-swap-order-info"},
             "data": {"dexData": {"status": "1", "orderId": "order-two", "transactionHash": tx2}}})))
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl["legs"] if x.get("txHash") == tx2 and not x.get("dup"))
        self.assertEqual(row["incomplete"], "broadcast-anchor-unconfirmed")
        self.assertIsNone(row["hkL1aMs"])


class TestNozomiSolSend(unittest.TestCase):
    def setUp(self):
        fresh()
        self.clock = time.monotonic() * 1000 + 10
        from unittest.mock import patch
        for target, replacement in [("_mono_ms", lambda: self.clock), ("_poll_receipt", lambda *_: None)]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)
        p = patch.object(A.HEADS, "snapshot", lambda rid, t: {c: {
            "version": 1, "chain": c, "epoch": rid, "height": 40, "anchorTs": t,
            "observedTs": t - 1, "sampleAgeMs": 1} for c in A.CHAINS})
        p.start(); self.addCleanup(p.stop)
        self.run = "okx-nozomi-window"
        A.STORE.mark_open(self.run, manifest={"version": 1, "runId": self.run, "legs": [
            {"platform": "okx", "chain": "solana", "rounds": 1}]})
        self.clock += 100
        self.send_at = self.clock

    @staticmethod
    def _wire_body(seed=0x41):
        import base64
        return base64.b64encode(bytes([1]) + bytes([seed]) * 64 + bytes([seed]) * 32).decode()

    def _send(self, host="tyo1.nozomi.temporal.xyz", respond=True, status=204):
        body = self._wire_body()
        tx = A._sol_wire_first_sig(body)
        f = FakeFlow(host, "/api/sendTransaction2?c=synthetic-query-key",
            req_body=body, resp_body="")
        f.request.headers = {"origin": "https://web3.okx.com", "x-synthetic": "synthetic-header-value"}
        f.response.status_code = status
        A.addons[0].request(f)
        if respond:
            A.addons[0].response(f)
        return f, tx, body

    def _platform_order(self, tx, oid="nozomi-order-1"):
        f = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast",
            req_body=json.dumps({"chainId": 501, "signedInfoList": [{"txHash": tx}], "orderId": oid}),
            resp_body=json.dumps({"code": "0", "data": {"transactionHash": tx, "orderId": oid}}))
        f.request.headers = {"origin": "https://web3.okx.com"}
        f.response.status_code = 200
        A.addons[0].request(f); A.addons[0].response(f)
        return f

    def _success(self, tx, oid="nozomi-order-1"):
        A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", json.dumps(
            {"arg": {"channel": "dex-across-order-info"},
             "data": {"dexData": {"status": "1", "orderId": oid, "transactionHash": tx}}})))

    def test_exact_hosts_bare_body_and_lookalikes(self):
        body = self._wire_body()
        tx = A._sol_wire_first_sig(body)
        self.assertEqual(len(A.NOZOMI_SOL_SEND_HOSTS), 20)
        for host in sorted(A.NOZOMI_SOL_SEND_HOSTS):
            meta = A._okx_rpc_request(host, "/api/sendTransaction2", "POST",
                {"origin": "https://web3.okx.com"}, body)
            self.assertIsNotNone(meta, host)
            self.assertEqual(meta["source"], "okx-solana-send")
            self.assertEqual(meta["chain"], "solana")
            self.assertEqual(meta["reqTxHash"], tx)
            self.assertTrue(meta["platformOrderRequired"])
            self.assertEqual(meta["responseKind"], "http-2xx")
        for host in ["tyo1.nozomi.temporal.xyz.evil.invalid", "evil.nozomi.temporal.xyz",
                     "pit3.nozomi.temporal.xyz", "ewr2.nozomi.temporal.xyz", "evil.invalid"]:
            self.assertIsNone(A._okx_rpc_request(host, "/api/sendTransaction2", "POST",
                {"origin": "https://web3.okx.com"}, body), host)
        for path, method, origin, candidate in [
            ("/api/sendTransaction2/extra", "POST", "https://web3.okx.com", body),
            ("/api/sendTransaction2", "GET", "https://web3.okx.com", body),
            ("/api/sendTransaction2", "POST", "https://evil.invalid", body),
            ("/api/sendTransaction2", "POST", "https://web3.okx.com", json.dumps({"transaction": body})),
        ]:
            self.assertIsNone(A._okx_rpc_request("tyo1.nozomi.temporal.xyz", path, method,
                {"origin": origin}, candidate))
        block = A._okx_rpc_request("hongkong.solana.blockrazor.io", "/v2/sendTransaction", "POST",
            {"origin": "https://web3.okx.com"}, body)
        self.assertEqual(block["reqTxHash"], tx)
        self.assertNotIn("platformOrderRequired", block, "BlockRazor promotion behavior is unchanged")
        self.assertNotIn("responseKind", block)

    def test_x8t6j_replay_anchors_okx_push_at_nozomi_send(self):
        click = self.send_at - 206
        f, tx, _ = self._send()
        leg = f.metadata["speedex_leg"][0]
        self.assertEqual(leg["anchorRole"], "send", "2xx alone cannot bind shared transport")
        self.assertIsNone(leg["slot"])
        self.clock = click + 3001
        self._success(tx)
        self.assertEqual(leg["tSuccessPushMs"], self.clock, "early success binds by exact signature")
        self.clock = click + 3396
        self._platform_order(tx)
        self.assertEqual(leg["anchorRole"], "order", "same-signature /multi/broadcast positively merges")
        self.assertIsNotNone(leg["slot"])
        self.assertEqual(leg["tOrderOutMs"], self.send_at, "earliest exact send keeps the anchor")
        self.clock = click + 4000
        A._settle_receipt(leg, {"rpc": "stub", "chain": "solana", "pollIntervalMs": 800,
            "status": 1, "slot": 777})
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        rows = [x for x in tl["legs"] if x.get("anchorRole") == "order" and not x.get("dup")]
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["orderRequestSource"], "okx-solana-send")
        self.assertEqual(row["tOrderOutMs"], self.send_at)
        self.assertEqual(row["hkL1aMs"], 2795, "success +3001 minus Nozomi send +206")
        self.assertEqual(row["hkL3Ms"], 3794, "receipt +4000 minus Nozomi send +206")
        self.assertIsNone(row["incomplete"])
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})

    def test_different_signature_platform_order_does_not_merge(self):
        f, tx, _ = self._send()
        leg = f.metadata["speedex_leg"][0]
        other_tx = A._sol_wire_first_sig(self._wire_body(0x52))
        self.assertNotEqual(tx, other_tx)
        self.clock += 1000
        self._platform_order(other_tx, "different-okx-order")
        self.assertEqual(leg["anchorRole"], "send")
        self.assertIsNone(leg["slot"])
        self.assertFalse(leg["dup"], "different exact signatures never share an OKX slot")
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl["legs"] if x.get("txHash") == tx)
        self.assertEqual(row["anchorRole"], "send")
        self.assertEqual(row["incomplete"], "broadcast-identity-unconfirmed")
        self.assertIsNone(row.get("authorizedRound"))

    def test_orphan_ack_and_receipt_cannot_consume_okx_slot(self):
        f, tx, _ = self._send()
        leg = f.metadata["speedex_leg"][0]
        self.assertEqual(leg["anchorRole"], "send")
        self.assertIsNone(leg["slot"])
        self.clock += 500
        A._settle_receipt(leg, {"rpc": "stub", "chain": "solana", "pollIntervalMs": 800,
            "status": 1, "slot": 777})
        self.assertEqual(leg["tReceiptMs"], self.clock, "receipt evidence is retained")
        self.assertEqual(leg["anchorRole"], "send", "receipt alone cannot prove OKX ownership")
        self.assertIsNone(leg["slot"])
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 0, "observed": 0, "unbound": 0})
        row = next(x for x in tl["legs"] if x.get("txHash") == tx)
        self.assertEqual(row["anchorRole"], "send")
        self.assertEqual(row["incomplete"], "broadcast-identity-unconfirmed")
        self.assertIsNone(row.get("authorizedRound"))

    def _relay(self, body, host="global.rpc.tunneling.trade", **change):
        return FakeFlow(host, "/?api-key=synthetic-query-key", resp_body="any reply", headers={"origin": "https://web3.okx.com"},
            req_body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "sendTransaction", "params": [body, {"encoding": "base64"}], **change}))

    def test_relay_send_starts_the_order_once_okx_own_copy_arrives(self):
        for answered in (True, False):
            with self.subTest(answered=answered):
                self.setUp()
                body = self._wire_body(); tx = A._sol_wire_first_sig(body)
                f = self._relay(body)
                A.addons[0].request(f)
                if answered:
                    A.addons[0].response(f)
                leg = f.metadata["speedex_leg"][0]
                self.assertEqual((leg["anchorRole"], leg["slot"]), ("send", None), "the relay alone proves nothing")
                self.clock += 119; self._platform_order(tx)
                self.clock += 400; self._success(tx)
                tl = A.STORE.timeline(self.run, full=True)
                rows = [x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"]]
                self.assertEqual([(x["orderRequestSource"], x["tOrderOutMs"], x["hkL1aMs"], x["incomplete"]) for x in rows],
                                 [("okx-solana-send", self.send_at, 519, None)])
                self.assertEqual(tl["counts"]["attempted"], 1)
                surfaces = json.dumps([A.STORE.events, tl, f.metadata])
                self.assertNotIn(body, surfaces); self.assertNotIn("synthetic-query-key", surfaces)

    def test_relay_reads_only_a_signed_send_from_okx(self):
        import base64
        body = self._wire_body(); tx = A._sol_wire_first_sig(body)
        def sig(f, path="/", origin="https://web3.okx.com"):
            meta = A._okx_rpc_request(f.request.pretty_host, path, "POST", {"origin": origin}, f.request.get_text())
            return meta and meta["reqTxHash"]
        self.assertEqual(sig(self._relay(body, host="jp.rpc.tunneling.trade")), tx)
        self.assertEqual(sig(self._relay(None, params=[A._b58encode(base64.b64decode(body))])), tx, "base58 is the RPC default")
        for f in (self._relay(body, method="simulateTransaction"), self._relay(body, params=["not a transaction", {"encoding": "base64"}]),
                  self._relay(body, params=[7]), self._relay(base64.b64encode(bytes([1]) + bytes(96)).decode()), self._relay(body, host="us.rpc.tunneling.trade"),
                  self._relay(body, host="jp.rpc.tunneling.trade.evil.invalid")):
            self.assertIsNone(sig(f))
        self.assertIsNone(sig(self._relay(body), path="/other"))
        self.assertIsNone(sig(self._relay(body), origin="https://evil.invalid"))

    def test_relay_hosts_are_in_the_unit_scope(self):
        for unit in ("speedex-mitm.service", "speedex-mitm-local.service"):
            scope = re.compile(TestCaptureScopeDigestV1044._unit_allow_hosts(unit))
            for host in A.OKX_SOL_SEND_HOSTS | set(A.OKX_RPC_HOSTS):
                self.assertTrue(scope.search(host + ":443"), (unit, host))
            for host in ("us.rpc.tunneling.trade", "sub.global.rpc.tunneling.trade", "jp.rpc.tunneling.trade.evil.invalid"):
                self.assertFalse(scope.search(host + ":443"), (unit, host))

    def test_query_headers_and_signed_body_never_reach_surfaces_or_logs(self):
        import contextlib
        import io
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            f, _, body = self._send()
            A.STORE.mark_close(self.run)
            tl = A.STORE.timeline(self.run, full=True)
        surfaces = json.dumps([A.STORE.events, tl, A.STORE.diag, f.metadata, out.getvalue(), err.getvalue()])
        self.assertNotIn("synthetic-query-key", surfaces)
        self.assertNotIn("synthetic-header-value", surfaces)
        self.assertNotIn("c=", surfaces)
        self.assertNotIn(body, surfaces)
        req = next(e for e in A.STORE.events[self.run] if e.get("kind") == "order_req")
        self.assertEqual(req["host"], "tyo1.nozomi.temporal.xyz")
        self.assertEqual(req["path"], "/api/sendTransaction2")


class TestMergedSendNoPoison(unittest.TestCase):
    """fix-send-veto（2026-09-22，批 1g7ms 实证形）：solana 扇出形态每轮产生多条
    okx-solana-send 腿——首条响应晋升绑槽，其余正向同单归并（dup）；页中止的重复
    扇出流永不获响应（dup 腿不起 poller，anchorRole 停留 send）。已归并 dup 腿的
    广播身份由已绑槽 formal 腿承载（成功/receipt 同律归并），不再是未知广播——
    不得再作 broadcast-anchor-unconfirmed 毒化源；未归并（非 dup）的身份未明
    send 的毒化保护不动（juk09/7ngeq 边界）。"""

    def setUp(self):
        fresh()
        self.clock = time.monotonic() * 1000 + 10
        from unittest.mock import patch
        for target, replacement in [("_mono_ms", lambda: self.clock), ("_poll_receipt", lambda *_: None)]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)
        p = patch.object(A.HEADS, "snapshot", lambda rid, t: {c: {
            "version": 1, "chain": c, "epoch": rid, "height": 40, "anchorTs": t,
            "observedTs": t - 1, "sampleAgeMs": 1} for c in A.CHAINS})
        p.start(); self.addCleanup(p.stop)
        self.run = "sol-fanout-window"
        A.STORE.mark_open(self.run, manifest={"version": 1, "runId": self.run, "legs": [
            {"platform": "okx", "chain": "solana", "rounds": 3}]})
        self.clock += 100

    @staticmethod
    def _wire_body(seed):
        import base64
        return base64.b64encode(bytes([1]) + bytes([seed]) * 64 + bytes([seed]) * 32).decode()

    def _sol_send(self, seed, host="hongkong.solana.blockrazor.io", respond=True):
        body = self._wire_body(seed)
        tx = A._sol_wire_first_sig(body)
        f = FakeFlow(host, "/v2/sendTransaction", req_body=body, resp_body=tx)
        f.request.headers = {"origin": "https://web3.okx.com"}
        f.response.status_code = 200
        A.addons[0].request(f)
        if respond:
            A.addons[0].response(f)
        return f, tx

    def _platform_order(self, tx, oid):
        f = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast",
            req_body=json.dumps({"chainId": 501, "signedInfoList": [{"txHash": tx}], "orderId": oid}),
            resp_body=json.dumps({"code": "0", "data": {"transactionHash": tx, "orderId": oid}}))
        f.request.headers = {"origin": "https://web3.okx.com"}
        f.response.status_code = 200
        A.addons[0].request(f); A.addons[0].response(f)
        return f

    def _success(self, tx, oid):
        A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", json.dumps(
            {"arg": {"channel": "dex-across-order-info"},
             "data": {"dexData": {"status": "1", "orderId": oid, "transactionHash": tx}}})))

    def _sol_round(self, seed, oid):
        """一轮 1g7ms 实证形：首条扇出响应晋升绑槽 → 第二条响应确认归并（dup）→
        第三条页中止（响应永不到达，保持 anchorRole=send 的 dup）→ 平台单归并 →
        成功帧 → receipt 落定。"""
        f1, tx = self._sol_send(seed)
        bound = f1.metadata["speedex_leg"][0]
        self.assertEqual(bound["anchorRole"], "order", "首条扇出响应晋升")
        self.clock += 200
        f2, _ = self._sol_send(seed, host="tokyo.solana.blockrazor.io")
        f3, _ = self._sol_send(seed, host="frankfurt.solana.blockrazor.io", respond=False)
        aborted = f3.metadata["speedex_leg"][0]
        self.assertEqual(f2.metadata["speedex_leg"][0]["anchorRole"], "order", "响应确认归并")
        self.assertEqual(aborted["anchorRole"], "send", "页中止流永不获响应——不晋升")
        self.assertTrue(aborted["dup"], "请求侧身份正向同单归并——身份已解决")
        self._platform_order(tx, oid)
        self.clock += 10
        self._success(tx, oid)
        self.clock += 100
        A._settle_receipt(bound, {"rpc": "stub", "chain": "solana",
            "pollIntervalMs": 800, "status": 1, "slot": 777})
        return bound, tx

    def test_merged_dup_sends_do_not_poison_later_rounds(self):
        """1g7ms 回归：R1 合格 + R2/R3 不再被前轮已归并 dup send 毒化。"""
        txs = []
        for i in range(3):
            _, tx = self._sol_round(0x11 + i, "sol-order-%d" % i)
            txs.append(tx)
            self.clock += 1000
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        formal = [x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"]]
        self.assertEqual(len(formal), 3)
        for row in formal:
            self.assertIsNone(row["incomplete"], "已归并 dup send 不毒化后续轮")
            self.assertEqual(row["hkL1aMs"], 210)
            self.assertEqual(row["hkL3Ms"], 310)
        self.assertFalse(any(x["incomplete"] == "broadcast-anchor-unconfirmed"
                             for x in tl["legs"]),
                         "全批不再出现 broadcast-anchor-unconfirmed（含 dup 受害腿）")
        aborted = [x for x in tl["legs"] if x["anchorRole"] == "send"]
        self.assertEqual(len(aborted), 3)
        for row in aborted:
            self.assertTrue(row["dup"])
            self.assertEqual(row["incomplete"], "broadcast-identity-unconfirmed",
                             "页中止扇出流自身如实缺失（身份未确认）——但不作毒化源")
        for row in tl["legs"]:
            if row["dup"] and row["anchorRole"] == "order":
                self.assertEqual(row["incomplete"], "duplicate-of-bound-leg")
        self.assertEqual(tl["counts"]["attempted"], 3)
        self.assertEqual(tl["counts"]["observed"], 3)

    def test_unmerged_unresolved_send_still_poisons(self):
        """负例（juk09/7ngeq 边界不动）：未归并、身份未明的更早同链 send
        （无响应、无 receipt、无同单已绑槽腿可归并）仍毒化后续订单。"""
        orphan_f, orphan_tx = self._sol_send(0x77, respond=False)
        orphan = orphan_f.metadata["speedex_leg"][0]
        self.assertEqual(orphan["anchorRole"], "send")
        self.assertFalse(orphan["dup"], "无同单已绑槽腿——不归并，身份未解决")
        self.clock += 1000
        self._sol_round(0x22, "sol-order-x")
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"])
        self.assertEqual(row["incomplete"], "broadcast-anchor-unconfirmed")
        self.assertIsNone(row["hkL1aMs"])
        self.assertIsNone(row["hkL3Ms"])
        orow = next(x for x in tl["legs"] if x["txHash"] == orphan_tx)
        self.assertEqual(orow["incomplete"], "broadcast-identity-unconfirmed")

    def _nozomi_send(self, seed):
        body = self._wire_body(seed)
        f = FakeFlow("tyo1.nozomi.temporal.xyz", "/api/sendTransaction2", req_body=body, resp_body="")
        f.request.headers = {"origin": "https://web3.okx.com"}
        f.response.status_code = 204
        A.addons[0].request(f); A.addons[0].response(f)
        return f.metadata["speedex_leg"][0], A._sol_wire_first_sig(body)

    def _late_send_round(self, late_seed):
        """v10.31 (batch was1x r4): platform order is pendingBind when two Nozomi sends
        arrive later; its slot binds only at receipt backfill."""
        tx = A._sol_wire_first_sig(self._wire_body(0x31))
        formal = self._platform_order(tx, "o4").metadata["speedex_leg"][0]
        self.assertTrue(formal["pendingBind"])
        self.assertIsNone(formal["slot"])
        self.clock += 600
        sends = [self._nozomi_send(late_seed)[0] for _ in range(2)]
        for s in sends:
            self.assertEqual(s["anchorRole"], "send")
            self.assertFalse(s["dup"], "no bound formal yet")
        self.clock += 250
        self._success(tx, "o4")
        self.clock += 100
        A._settle_receipt(formal, {"rpc": "stub", "chain": "solana",
            "pollIntervalMs": 800, "status": 1, "slot": 777})
        self.assertIsNotNone(formal["slot"])
        return formal, sends, tx

    def test_late_same_tx_sends_merge_when_formal_binds(self):
        formal, sends, tx = self._late_send_round(0x31)
        for s in sends:
            self.assertTrue(s["dup"])
            self.assertIs(s["_dupOf"], formal)
            self.assertIsNone(s["slot"])
        # In-flight send pollers settle onto the formal leg without overwriting it.
        t_receipt = formal["tReceiptMs"]
        self.clock += 50
        A._settle_receipt(sends[0], {"rpc": "stub", "chain": "solana",
            "pollIntervalMs": 800, "status": 1, "slot": 777})
        A._settle_incomplete(sends[1], "receipt poll timeout")
        self.assertEqual(formal["tReceiptMs"], t_receipt)
        self.assertIsNone(formal["incomplete"])
        self.assertFalse(sends[0]["receiptPolling"])
        self.assertFalse(sends[1]["receiptPolling"])
        self.assertIsNone(sends[0]["tReceiptMs"])
        self.clock += 1000
        self._sol_round(0x55, "o5")
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        rows = [x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"]]
        self.assertEqual(len(rows), 2)
        first = next(x for x in rows if x["txHash"] == tx)
        self.assertEqual(first["hkL1aMs"], 850)
        later = next(x for x in rows if x["txHash"] != tx)
        self.assertIsNone(later["incomplete"])
        self.assertEqual(later["hkL1aMs"], 210)
        late = [x for x in tl["legs"] if x.get("orderRequestSource") == "okx-solana-send"
                and x.get("txHash") == tx]
        self.assertEqual(len(late), 2)
        for row in late:
            self.assertTrue(row["dup"])
            self.assertEqual(row["evidence"]["mergedIntoFlowId"], first["evidence"]["orderFlowId"])
        self.assertFalse(any(x["incomplete"] == "broadcast-anchor-unconfirmed" for x in tl["legs"]))
        self.assertEqual(tl["counts"]["attempted"], 2)
        self.assertEqual(tl["counts"]["observed"], 2)

    def test_late_different_tx_send_still_poisons(self):
        formal, sends, tx = self._late_send_round(0x32)
        for s in sends:
            self.assertFalse(s["dup"], "different signature never merges")
        self.clock += 1000
        self._sol_round(0x55, "o5")
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        later = next(x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"]
                     and x["txHash"] != tx)
        self.assertEqual(later["incomplete"], "broadcast-anchor-unconfirmed")
        self.assertIsNone(later["hkL1aMs"])

    def test_late_send_merge_overturned_by_formal_veto_poisons(self):
        formal, sends, _ = self._late_send_round(0x31)
        self.assertTrue(all(s["dup"] for s in sends))
        A.STORE.update_anchor(formal, {"txHash": A._sol_wire_first_sig(self._wire_body(0x33))})
        self.assertTrue(formal["_anchorVeto"])
        for s in sends:
            self.assertFalse(s["dup"], "formal veto reopens the merged sends")
        self.clock += 1000
        self._sol_round(0x55, "o5")
        for s in sends:
            self.assertFalse(s["dup"], "a reopened send is never re-merged")
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        later = next(x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"]
                     and not x["anchorVeto"])
        self.assertEqual(later["incomplete"], "broadcast-anchor-unconfirmed")
        self.assertIsNone(later["hkL1aMs"])

    def test_late_sends_poison_when_formal_never_binds(self):
        tx = A._sol_wire_first_sig(self._wire_body(0x31))
        formal = self._platform_order(tx, "o4").metadata["speedex_leg"][0]
        self.clock += 600
        send, _ = self._nozomi_send(0x31)
        self.clock += 1000
        self._sol_round(0x55, "o5")
        self.assertTrue(formal["pendingBind"])
        self.assertFalse(send["dup"])
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        later = next(x for x in tl["legs"] if x["anchorRole"] == "order" and not x["dup"]
                     and x["txHash"] != tx)
        self.assertEqual(later["incomplete"], "broadcast-anchor-unconfirmed")

    def test_evm_merged_send_does_not_poison_either(self):
        """EVM 同律：已确认扇出 + 页中止 dup send 的轮次不毒化下一轮平台单。"""
        run2 = "evm-fanout-window"
        A.STORE.mark_open(run2, manifest={"version": 1, "runId": run2, "legs": [
            {"platform": "okx", "chain": "bsc", "rounds": 2}]})
        self.clock += 100

        def platform(tx, oid):
            f = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast",
                req_body=json.dumps({"chainId": 56, "signedInfoList": [{"txHash": tx}], "orderId": oid}),
                resp_body=json.dumps({"code": "0", "data": {"transactionHash": tx, "orderId": oid}}))
            f.request.headers = {"origin": "https://web3.okx.com"}
            f.response.status_code = 200
            A.addons[0].request(f); A.addons[0].response(f)
            return f.metadata["speedex_leg"][0]

        def raw(body, host, rid, respond=True):
            tx = A._evm_raw_tx_hash(body)
            f = FakeFlow(host, "/", req_body=json.dumps({"jsonrpc": "2.0", "id": rid,
                "method": "eth_sendRawTransaction", "params": [body]}),
                resp_body=json.dumps({"jsonrpc": "2.0", "id": rid, "result": tx}))
            f.request.headers = {"origin": "https://web3.okx.com"}
            f.response.status_code = 200
            A.addons[0].request(f)
            if respond:
                A.addons[0].response(f)
            return f.metadata["speedex_leg"][0], tx

        def success(tx, oid):
            A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", json.dumps(
                {"arg": {"channel": "dex-swap-order-info"},
                 "data": {"dexData": {"status": "1", "orderId": oid, "transactionHash": tx}}})))

        def settle(leg):
            A._settle_receipt(leg, {"rpc": "stub", "chain": "bsc", "pollIntervalMs": 800,
                "status": 1, "blockHash": "0x" + "ab" * 32, "blockNumber": "0x67"})

        # R1：平台单先绑槽；扇出第一条响应确认归并，第二条页中止（无响应、保持 send）
        body1 = "0x" + "12" * 100
        tx1 = A._evm_raw_tx_hash(body1)
        leg1 = platform(tx1, "evm-o1")
        raw(body1, "okx.bscnetwork.blockrazor.io", 1)
        aborted, _ = raw(body1, "okx.bsc.blockrazor.xyz", 2, respond=False)
        self.assertEqual(aborted["anchorRole"], "send")
        self.assertTrue(aborted["dup"])
        self.clock += 10
        success(tx1, "evm-o1")
        settle(leg1)
        # R2：下一轮平台单不被 R1 的已归并 dup send 毒化
        self.clock += 1000
        body2 = "0x" + "34" * 100
        tx2 = A._evm_raw_tx_hash(body2)
        leg2 = platform(tx2, "evm-o2")
        self.clock += 10
        success(tx2, "evm-o2")
        settle(leg2)
        A.STORE.mark_close(run2)
        tl = A.STORE.timeline(run2, full=True)
        row2 = next(x for x in tl["legs"] if x["txHash"] == tx2 and not x["dup"])
        self.assertIsNone(row2["incomplete"])
        self.assertEqual(row2["hkL1aMs"], 10)
        arow = next(x for x in tl["legs"] if x["anchorRole"] == "send")
        self.assertTrue(arow["dup"])
        self.assertEqual(arow["incomplete"], "broadcast-identity-unconfirmed")
        self.assertFalse(any(x["incomplete"] == "broadcast-anchor-unconfirmed"
                             for x in tl["legs"]))


class TestStrictProductStatus(unittest.TestCase):
    def test_exact_channel_and_status_without_envelope_splicing(self):
        h = "0x" + "ab" * 32
        def frame(status="1", channel="dex-across-order-info", data=None):
            return json.dumps({"arg": {"channel": channel}, "note": "dex-across-order-info", "data": data if data is not None else {"dexData": {"status": status, "orderId": "o1", "txHash": h}}})
        self.assertTrue(A._okx_ws_entries(frame())[0]["success"])
        for status in [1, True, "confirmed", "success", None, "0", "-1"]:
            self.assertFalse(any(x["success"] for x in A._okx_ws_entries(frame(status=status))))
        for channel in ["other", "prefix-dex-across-order-info", "dex-swap-order-info-suffix"]:
            self.assertEqual(A._okx_ws_entries(frame(channel=channel)), [])
        for dd in [None, [], "invalid", {"status": "1"}]:
            units = A._okx_ws_entries(frame(data={"status": "1", "orderId": "o1", "txHash": h, "dexData": dd}))
            self.assertFalse(any(x["success"] and x["ids"].get("txHash") for x in units))


class TestChainChannelArrivals(unittest.TestCase):
    """v10（2026-09-19）：www.okx.com /fullnode|/nodeone 链域通道成功通知到达时刻——
    HK 钟、精确 tx 身份、每通道首到冻结；与成功判定管线完全分离。"""

    def setUp(self):
        fresh()
        self.clock = time.monotonic() * 1000 + 10
        from unittest.mock import patch
        for target, replacement in [("_mono_ms", lambda: self.clock), ("_poll_receipt", lambda *_: None)]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)
        p = patch.object(A.HEADS, "snapshot", lambda rid, t: {c: {
            "version": 1, "chain": c, "epoch": rid, "height": 40, "anchorTs": t,
            "observedTs": t - 1, "sampleAgeMs": 1} for c in A.CHAINS})
        p.start(); self.addCleanup(p.stop)
        self.run = "channel-arrivals-window"
        A.STORE.mark_open(self.run, manifest={"version": 1, "runId": self.run, "legs": [
            {"platform": "okx", "chain": "robinhood", "rounds": 1},
            {"platform": "okx", "chain": "solana", "rounds": 1}]})
        self.clock += 100

    def send_leg(self, chain, body):
        host = "rpc.mainnet.chain.robinhood.com" if chain == "robinhood" else "hongkong.solana.blockrazor.io"
        path = "/" if chain == "robinhood" else "/v2/sendTransaction"
        f = FakeFlow(host, path, req_body=body, resp_body="")
        f.request.headers = {"origin": "https://web3.okx.com"}
        f.response.status_code = 200
        A.addons[0].request(f)
        return f.metadata["speedex_leg"][0]

    def chan_frame(self, path, payload, host="www.okx.com"):
        f = FakeFlow(host, path)
        f.websocket = types.SimpleNamespace(messages=[FakeWSMsg(payload)])
        return f

    def test_okx_ac_host_robinhood_fullnode_discover_ws(self):
        """2026-09-22：rh 链域通知实证迁至 www.okx.ac/fullnode/robinhood/discover/ws
        （host 别名放行；同路径正则与 EVM eth_subscription 身份门不变）。"""
        body = "0x" + "34" * 100
        tx = A._evm_raw_tx_hash(body)
        self.send_leg("robinhood", json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_sendRawTransaction", "params": [body]}))
        frame = json.dumps({"jsonrpc": "2.0", "method": "eth_subscription",
            "params": {"subscription": "0xac1", "result": {"transactionHash": tx, "status": "0x1"}}})
        self.clock += 640
        A.addons[0].websocket_message(self.chan_frame("/fullnode/robinhood/discover/ws", frame, host="www.okx.ac"))
        leg = A.STORE.legs[self.run][0]
        row = A.STORE.timeline(self.run, full=True)["legs"][0]
        self.assertEqual(row["channelArrivals"], [{"channel": "fullnode", "api": "eth_subscription", "ms": 640}])
        self.assertIsNone(row["hkL1aMs"], "链域帧不产生成功计时")
        self.assertIsNone(leg.get("tSuccessPushMs"))
        # 未登记 host 变体（如 www.okx.ac.evil.example）仍拒绝
        A.STORE.legs[self.run][0].pop("_channelArrivals", None)
        self.clock += 100
        A.addons[0].websocket_message(self.chan_frame("/fullnode/robinhood/discover/ws", frame, host="www.okx.ac.evil.example"))
        self.assertIsNone(A.STORE.legs[self.run][0].get("_channelArrivals"), "相似 host 不放行")

    def test_nodeone_evm_receipt_frame_records_first_arrival(self):
        body = "0x" + "12" * 100
        tx = A._evm_raw_tx_hash(body)
        self.send_leg("robinhood", json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_sendRawTransaction", "params": [body]}))
        # eth_subscription 帧：result 内 transactionHash 精确 + status 0x1
        frame = json.dumps({"jsonrpc": "2.0", "method": "eth_subscription",
            "params": {"subscription": "0xabc", "result": {"transactionHash": tx, "status": "0x1"}}})
        self.clock += 700
        A.addons[0].websocket_message(self.chan_frame("/nodeone/robinhood/mainnet/v1/websocket", frame))
        self.clock += 500
        A.addons[0].websocket_message(self.chan_frame("/nodeone/robinhood/mainnet/v1/websocket", frame))  # 第二帧不覆盖首到
        leg = A.STORE.legs[self.run][0]
        tl = A.STORE.timeline(self.run, full=True)
        row = tl["legs"][0]
        self.assertEqual(row["channelArrivals"], [{"channel": "nodeone", "api": "eth_subscription", "ms": 700}])
        self.assertIsNone(row["hkL1aMs"], "链域帧不产生成功计时（与成功管线分离）")
        self.assertIsNone(leg.get("tSuccessPushMs"))

    def test_rejects_wrong_hash_unsuccess_and_nonschema(self):
        body = "0x" + "12" * 100
        tx = A._evm_raw_tx_hash(body)
        self.send_leg("robinhood", json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_sendRawTransaction", "params": [body]}))
        for result in [
            {"transactionHash": "0x" + "ff" * 32, "status": "0x1"},   # 异 tx
            {"transactionHash": tx, "status": "0x0"},                  # 失败态
            {"transactionHash": tx},                                   # 缺 status
            {"transactionHash": tx[:-2], "status": "0x1"},             # 前缀相似不完整
        ]:
            A.addons[0].websocket_message(self.chan_frame("/nodeone/robinhood/mainnet/v1/websocket",
                json.dumps({"jsonrpc": "2.0", "method": "eth_subscription", "params": {"subscription": "0x1", "result": result}})))
        self.assertIsNone(A.STORE.legs[self.run][0].get("_channelArrivals"))

    def test_load_hook_warms_egress_cache_with_epoch_guard(self):
        """v10.1：load 钩子即时温 egress 缓存（c9tar unknown-proxy 事故防回归）。"""
        calls = []
        from unittest.mock import patch
        p = patch.object(A, "_refresh_egress", lambda: calls.append("fetch") or True)
        p.start(); self.addCleanup(p.stop)
        # 测试结束即让后台线程换代退出，补丁撤销后不得真实发网
        self.addCleanup(lambda: setattr(A, "_EGRESS_REFRESH_EPOCH", A._EGRESS_REFRESH_EPOCH + 1))
        epoch_before = A._EGRESS_REFRESH_EPOCH
        A.addons[0].load(None)
        self.assertEqual(A._EGRESS_REFRESH_EPOCH, epoch_before + 1, "每代热重载递增 epoch（旧线程让位）")
        for _ in range(100):
            if calls:
                break
            time.sleep(0.02)
        self.assertEqual(calls[:1], ["fetch"], "load 即时温一次 egress 缓存（强制查询）")

    def test_solana_fullnode_signature_notification(self):
        sig_bytes = bytes((i * 7 + 3) & 0xFF for i in range(64))
        sig = A._b58encode(sig_bytes)
        wire = bytes([1]) + sig_bytes + bytes(32)
        import base64 as _b64
        leg = self.send_leg("solana", _b64.b64encode(wire).decode())
        self.assertEqual(leg.get("txHash"), sig, "请求侧首签名身份")
        ok_frame = json.dumps({"jsonrpc": "2.0", "method": "signatureNotification",
            "params": {"subscription": 1, "result": {"context": {"slot": 9}, "value": {"signature": sig, "err": None}}}})
        err_frame = json.dumps({"jsonrpc": "2.0", "method": "signatureNotification",
            "params": {"subscription": 1, "result": {"context": {"slot": 9}, "value": {"signature": sig, "err": {"Custom": 1}}}}})
        A.addons[0].websocket_message(self.chan_frame("/fullnode/sol/discover/ws", err_frame))
        self.assertIsNone(A.STORE.legs[self.run][-1].get("_channelArrivals"), "err 帧不认")
        self.clock += 450
        A.addons[0].websocket_message(self.chan_frame("/fullnode/sol/discover/ws", ok_frame))
        tl = A.STORE.timeline(self.run, full=True)
        sol_rows = [x for x in tl["legs"] if x.get("txHash") == sig]
        self.assertEqual(sol_rows[0]["channelArrivals"], [{"channel": "fullnode", "api": "signatureNotification", "ms": 450}])

    # ── v10.2：真实线形——signatureNotification 帧不含签名，身份走连接级订阅映射 ──
    def sol_conn(self):
        """同一条 fullnode 连接的持久 FakeFlow（订阅映射按连接存 flow.metadata）。"""
        f = FakeFlow("www.okx.com", "/fullnode/sol/discover/ws")
        f.websocket = types.SimpleNamespace(messages=[])
        return f

    def conn_send(self, f, payload, from_client=False):
        f.websocket.messages = [FakeWSMsg(payload, from_client=from_client)]
        A.addons[0].websocket_message(f)

    def sol_leg(self):
        sig_bytes = bytes((i * 7 + 3) & 0xFF for i in range(64))
        sig = A._b58encode(sig_bytes)
        wire = bytes([1]) + sig_bytes + bytes(32)
        import base64 as _b64
        leg = self.send_leg("solana", _b64.b64encode(wire).decode())
        self.assertEqual(leg.get("txHash"), sig)
        return sig

    def sub_pair(self, f, sig, req_id=7, sub_id=284):
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "id": req_id, "method": "signatureSubscribe",
            "params": [sig, {"commitment": "processed"}]}), from_client=True)
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "id": req_id, "result": sub_id}))

    def sol_rows(self, sig):
        tl = A.STORE.timeline(self.run, full=True)
        return [x for x in tl["legs"] if x.get("txHash") == sig]

    def test_solana_fullnode_subscription_mapped_notification(self):
        sig = self.sol_leg()
        f = self.sol_conn()
        self.sub_pair(f, sig)
        self.clock += 450
        # 真实帧形（1a9cs 实证）：value 只有 err:null，无 signature 字段
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "method": "signatureNotification",
            "params": {"subscription": 284, "result": {"context": {"slot": 449737968}, "value": {"err": None}}}}))
        self.assertEqual(self.sol_rows(sig)[0]["channelArrivals"],
            [{"channel": "fullnode", "api": "signatureNotification", "ms": 450}],
            "订阅映射还原签名 → 首到代理钟到达")
        # 第二帧不覆盖首到
        self.clock += 300
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "method": "signatureNotification",
            "params": {"subscription": 284, "result": {"context": {"slot": 449737970}, "value": {"err": None}}}}))
        self.assertEqual(self.sol_rows(sig)[0]["channelArrivals"][0]["ms"], 450)

    def test_solana_fullnode_rejects_unmapped_err_and_foreign(self):
        sig = self.sol_leg()
        f = self.sol_conn()
        self.sub_pair(f, sig)
        for frame in [
            # err 非 null → 失败态不认
            {"jsonrpc": "2.0", "method": "signatureNotification", "params": {"subscription": 284,
                "result": {"context": {"slot": 9}, "value": {"err": {"Custom": 1}}}}},
            # 未映射 subscription id → 不认
            {"jsonrpc": "2.0", "method": "signatureNotification", "params": {"subscription": 999,
                "result": {"context": {"slot": 9}, "value": {"err": None}}}},
            # value 缺 err 键 → 非 schema 不认
            {"jsonrpc": "2.0", "method": "signatureNotification", "params": {"subscription": 284,
                "result": {"context": {"slot": 9}, "value": {}}}},
        ]:
            self.conn_send(f, json.dumps(frame))
        self.assertIsNone(A.STORE.legs[self.run][-1].get("_channelArrivals"))

    def test_solana_fullnode_no_subscribe_no_arrival(self):
        sig = self.sol_leg()
        f = self.sol_conn()
        # 无订阅映射且帧内无签名 → 不记
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "method": "signatureNotification",
            "params": {"subscription": 284, "result": {"context": {"slot": 9}, "value": {"err": None}}}}))
        self.assertIsNone(A.STORE.legs[self.run][-1].get("_channelArrivals"))

    def test_solana_fullnode_unsubscribe_drops_mapping(self):
        sig = self.sol_leg()
        f = self.sol_conn()
        self.sub_pair(f, sig)
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "id": 8, "method": "signatureUnsubscribe",
            "params": [284]}), from_client=True)
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "method": "signatureNotification",
            "params": {"subscription": 284, "result": {"context": {"slot": 9}, "value": {"err": None}}}}))
        self.assertIsNone(A.STORE.legs[self.run][-1].get("_channelArrivals"), "退订后映射清除")

    def test_solana_fullnode_transaction_notification_direct(self):
        sig = self.sol_leg()
        f = self.sol_conn()
        self.clock += 200
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "method": "transactionNotification",
            "params": {"subscription": 12, "result": {"context": {"slot": 9},
                "transaction": {"signatures": [sig]}, "meta": {"err": None}}}}))
        self.assertEqual(self.sol_rows(sig)[0]["channelArrivals"],
            [{"channel": "fullnode", "api": "transactionNotification", "ms": 200}])
        # meta.err 失败态不认
        g = self.sol_conn()
        self.conn_send(g, json.dumps({"jsonrpc": "2.0", "method": "transactionNotification",
            "params": {"subscription": 12, "result": {"context": {"slot": 9},
                "transaction": {"signatures": [sig]}, "meta": {"err": {"InstructionError": [0, "Custom"]}}}}}))
        self.assertEqual(len(self.sol_rows(sig)[0]["channelArrivals"]), 1, "失败帧不新增/不覆盖")

    def test_solana_fullnode_subscription_state_cleared_on_close(self):
        sig = self.sol_leg()
        f = self.sol_conn()
        self.sub_pair(f, sig)
        A.addons[0].websocket_end(f)
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "method": "signatureNotification",
            "params": {"subscription": 284, "result": {"context": {"slot": 9}, "value": {"err": None}}}}))
        self.assertIsNone(A.STORE.legs[self.run][-1].get("_channelArrivals"), "连接结束清理订阅映射")


class TestHeliusAtlasArrival(TestChainChannelArrivals):
    """v10.30：OKX Solana 页面 Helius Atlas WS 的 transactionSubscribe(failed:false) → 映射
    transactionNotification → OKX 腿 channelArrivals helius（与 fullnode 同钟同形、首到冻结）。
    帧形取自真实抓包（okx-capture-20260916025303：字符串 reqId、整数 subId、result 只有 slot/signature/transactionIndex）。
    继承 TestChainChannelArrivals 的夹具；父类用例随之复跑（fullnode 行为不变）。"""

    API_KEY = "synthetic-helius-key-0f3a9c"

    def helius_conn(self):
        f = FakeFlow(A.HELIUS_ATLAS_WS_HOST, "/?api-key=" + self.API_KEY, "GET")
        f.websocket = types.SimpleNamespace(messages=[])
        return f

    def subscribe(self, f, sig, req_id=None, sub_id=3236739, failed=False, reply=True):
        req_id = sig if req_id is None else req_id  # 页面用签名本身作 reqId
        flt = {"signature": sig, "accountInclude": ["B48tXf" + "1" * 38]}
        if failed is not None:
            flt["failed"] = failed
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "id": req_id, "method": "transactionSubscribe",
            "params": [flt, {"commitment": "processed", "encoding": "jsonParsed",
                             "transactionDetails": "signatures", "showRewards": False,
                             "maxSupportedTransactionVersion": 0}]}), from_client=True)
        if reply:
            self.conn_send(f, json.dumps({"jsonrpc": "2.0", "id": req_id, "result": sub_id}))

    def notify(self, f, sig, sub_id=3236739):
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "method": "transactionNotification",
            "params": {"subscription": sub_id, "result": {"slot": 447413644, "signature": sig,
                                                          "transactionIndex": 430}}}))

    def arrivals(self):
        return A.STORE.legs[self.run][-1].get("_channelArrivals")

    def test_correlated_notification_records_helius_arrival(self):
        sig = self.sol_leg()
        f = self.helius_conn()
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "method": "ping"}), from_client=True)
        self.conn_send(f, json.dumps({"jsonrpc": "2.0", "id": None,
                                      "error": {"code": -32700, "message": "Parse error"}}))
        self.subscribe(f, sig)
        self.clock += 380
        self.notify(f, sig)
        self.assertEqual(self.sol_rows(sig)[0]["channelArrivals"],
            [{"channel": "helius", "api": "transactionNotification", "ms": 380}])
        # 首到冻结：第二帧不覆盖
        self.clock += 200
        self.notify(f, sig)
        self.assertEqual(self.sol_rows(sig)[0]["channelArrivals"][0]["ms"], 380)
        leg = A.STORE.legs[self.run][-1]
        self.assertIsNone(leg.get("tSuccessPushMs"), "链域到达不是平台成功")
        self.assertIsNone(leg.get("successEvidence"))
        self.assertEqual(A.STORE.diag.get("heliusNotify"), 2)

    def test_fullnode_and_helius_coexist_fullnode_unchanged(self):
        sig = self.sol_leg()
        fn = self.sol_conn()
        self.sub_pair(fn, sig)
        h = self.helius_conn()
        self.subscribe(h, sig, req_id=7, sub_id=284)  # 同 reqId/subId 数值：映射按连接隔离
        self.clock += 300
        self.notify(h, sig, sub_id=284)
        self.clock += 150
        self.conn_send(fn, json.dumps({"jsonrpc": "2.0", "method": "signatureNotification",
            "params": {"subscription": 284, "result": {"context": {"slot": 9}, "value": {"err": None}}}}))
        self.assertEqual(self.sol_rows(sig)[0]["channelArrivals"], [
            {"channel": "fullnode", "api": "signatureNotification", "ms": 450},
            {"channel": "helius", "api": "transactionNotification", "ms": 300},
        ])
        # Helius 通知帧形（无 meta/err）在 fullnode 连接上不被认
        g = self.sol_conn()
        self.assertIsNone(A._sol_fullnode_server_identity(g, json.dumps({"jsonrpc": "2.0",
            "method": "transactionNotification", "params": {"subscription": 1,
            "result": {"slot": 9, "signature": sig, "transactionIndex": 1}}})))

    def test_uncorrelated_frames_record_nothing(self):
        sig = self.sol_leg()
        other = A._b58encode(bytes((i * 11 + 5) & 0xFF for i in range(64)))
        cases = {
            "other subscription": lambda f: (self.subscribe(f, sig), self.notify(f, sig, sub_id=999)),
            "different signature in result": lambda f: (self.subscribe(f, sig), self.notify(f, other)),
            "subscribed to other signature": lambda f: (self.subscribe(f, other), self.notify(f, other)),
            "failed missing": lambda f: (self.subscribe(f, sig, failed=None), self.notify(f, sig)),
            "failed true": lambda f: (self.subscribe(f, sig, failed=True), self.notify(f, sig)),
            "failed string": lambda f: (self.subscribe(f, sig, failed="false"), self.notify(f, sig)),
            "no reply": lambda f: (self.subscribe(f, sig, reply=False), self.notify(f, sig)),
            "error reply": lambda f: (self.subscribe(f, sig, reply=False),
                self.conn_send(f, json.dumps({"jsonrpc": "2.0", "id": sig, "error": {"code": -32602}})),
                self.notify(f, sig)),
            "unsubscribed": lambda f: (self.subscribe(f, sig),
                self.conn_send(f, json.dumps({"jsonrpc": "2.0", "id": 9, "method": "transactionUnsubscribe",
                                              "params": [3236739]}), from_client=True),
                self.notify(f, sig)),
            "connection ended": lambda f: (self.subscribe(f, sig), A.addons[0].websocket_end(f),
                self.notify(f, sig)),
            "notification without subscribe": lambda f: self.notify(f, sig),
        }
        for name, scenario in cases.items():
            with self.subTest(name):
                scenario(self.helius_conn())
                self.assertIsNone(self.arrivals(), name)
        # 相似 host 不分派
        f = FakeFlow("atlas-mainnet.helius-rpc.com.evil.example", "/", "GET")
        f.websocket = types.SimpleNamespace(messages=[])
        self.subscribe(f, sig)
        self.notify(f, sig)
        self.assertIsNone(self.arrivals())
        self.assertGreaterEqual(A.STORE.diag.get("heliusNotifyUnmapped", 0), 1)
        self.assertGreaterEqual(A.STORE.diag.get("heliusNotifySigMismatch", 0), 1)
        self.assertGreaterEqual(A.STORE.diag.get("heliusSubscribeIneligible", 0), 3)

    def test_non_okx_leg_not_matched(self):
        sig = self.sol_leg()
        A.STORE.legs[self.run][-1]["platform"] = "gmgn"
        f = self.helius_conn()
        self.subscribe(f, sig)
        self.notify(f, sig)
        self.assertIsNone(self.arrivals(), "Helius 只登记 OKX 腿")

    def test_api_key_never_persisted(self):
        sig = self.sol_leg()
        f = self.helius_conn()
        A.addons[0].request(f)  # WS 升级请求（带 ?api-key=）走 request/response 钩子
        A.addons[0].response(f)
        self.subscribe(f, sig)
        self.clock += 120
        self.notify(f, sig)
        self.assertTrue(self.arrivals())
        with patch.dict(os.environ, {"SPEEDEX_HK_ALLOW_HOSTS": r"^atlas-mainnet\.helius-rpc\.com(:\d+)?$"}):
            surfaces = {
                "timeline": A.STORE.timeline(self.run),
                "timelineFull": A.STORE.timeline(self.run, full=True),
                "events": dict(A.STORE.events),
                "diag": dict(A.STORE.diag),
                "runDiag": {k: dict(v) for k, v in A.STORE.run_diag.items()},
                "collectionIdentity": A._collection_identity(),
                "health": _http_json("GET", "http://127.0.0.1:8072/health")[1],
                "timelineHttp": _http_json("GET", f"http://127.0.0.1:8072/timeline/{self.run}?full=1")[1],
            }
        for name, value in surfaces.items():
            dumped = json.dumps(value, default=str)
            self.assertNotIn(self.API_KEY, dumped, name)
            self.assertNotIn("api-key", dumped, name)
        legs_dump = json.dumps(A.STORE.legs[self.run], default=str)
        self.assertNotIn(self.API_KEY, legs_dump)
        self.assertNotIn(A._HELIUS_SUBS_KEY, legs_dump)


class TestWsRawRelay(unittest.TestCase):
    """v10.6：只承载行情的 WS（OKX ipublic、GMGN trs_ws）101 升级时转 rawtcp 原样中继。"""

    def setUp(self):
        fresh()
        A.MARKET_TAP.reset(False)

    def _upgrade(self, host, path):
        f = FakeFlow(host, path, "GET")
        f.websocket = object()  # mitmproxy 在 response hook 前为 101 WS 置 WebSocketData
        A.SpeedexHkTiming().response(f)
        return f

    def test_market_only_paths_relay_raw(self):
        for host, path in (("wsdexpri.okx.com", "/ws/v5/ipublic"), ("ws.gmgn.ai", "/trs_ws?rg=hk"), ("ws.gmgn.ai", "/trs_ws/")):
            f = self._upgrade(host, path)
            self.assertIsNone(f.websocket, (host, path))
            self.assertEqual(f.metadata[A._WS_RAW_RELAY_KEY], host)
        self.assertEqual(A.STORE.diag["wsRawRelay.wsdexpri.okx.com"], 1)
        self.assertEqual(A.STORE.diag["wsRawRelay.ws.gmgn.ai"], 2)

    def test_success_bearing_paths_keep_websocket(self):
        # 成功判据所在连接必须继续逐帧解析
        for host, path in (
            ("wsdexpri.okx.com", "/ws/v5/iprivate"),
            ("wsdexpri.okx.com", "/ws/v5/iprivate/dex"),
            ("ws.gmgn.ai", "/v2/ws"),
            ("ws.gmgn.ai.evil.example", "/trs_ws"),
            ("wsdexpri.okx.com", "/ws/v5/ipublicx"),
        ):
            f = self._upgrade(host, path)
            self.assertIsNotNone(f.websocket, (host, path))
            self.assertNotIn(A._WS_RAW_RELAY_KEY, f.metadata)

    def test_plain_http_untouched_and_tap_enabled_relays_with_sniffer(self):
        f = FakeFlow("wsdexpri.okx.com", "/ws/v5/ipublic", "GET")  # 非 WS 升级（websocket=None）
        A.SpeedexHkTiming().response(f)
        self.assertNotIn(A._WS_RAW_RELAY_KEY, f.metadata)
        f = self._upgrade("wsdexpri.okx.com", "/ws/v5/ipublic")
        self.assertNotIn(A._WS_SNIFF_KEY, f.metadata)  # tap 关：只中继不嗅探
        A.MARKET_TAP.reset(True)
        f = FakeFlow("wsdexpri.okx.com", "/ws/v5/ipublic", "GET")
        f.websocket = object()
        f.client_conn = types.SimpleNamespace(id="conn-1")
        A.SpeedexHkTiming().response(f)
        self.assertIsNone(f.websocket)  # v10.8：tap 开启也原样中继
        self.assertEqual(A.STORE.diag["wsSniff.wsdexpri.okx.com"], 1)
        # rawtcp 新建 TCPFlow（无 HTTPFlow.metadata）：tcp_start 按客户端连接 id 领取
        tf = types.SimpleNamespace(client_conn=types.SimpleNamespace(id="conn-1"), metadata={})
        A.SpeedexHkTiming().tcp_start(tf)
        self.assertIsInstance(tf.metadata[A._WS_SNIFF_KEY], A._WsSniff)
        self.assertNotIn("conn-1", A._WS_SNIFF_PENDING)
        other = types.SimpleNamespace(client_conn=types.SimpleNamespace(id="conn-2"), metadata={})
        A.SpeedexHkTiming().tcp_start(other)
        self.assertNotIn(A._WS_SNIFF_KEY, other.metadata)

    def test_tcp_message_keeps_only_latest(self):
        f = types.SimpleNamespace(messages=[1, 2, 3])
        A.SpeedexHkTiming().tcp_message(f)
        self.assertEqual(f.messages, [3])
        A.SpeedexHkTiming().tcp_message(types.SimpleNamespace())  # 无 messages 不抛


def _ws_server_frame(payload, opcode=1, fin=True, rsv1=False, masked=False):
    b0 = (0x80 if fin else 0) | (0x40 if rsv1 else 0) | opcode
    n = len(payload)
    if n < 126:
        head = bytes([b0, (0x80 if masked else 0) | n])
    elif n < 65536:
        head = bytes([b0, (0x80 if masked else 0) | 126]) + n.to_bytes(2, "big")
    else:
        head = bytes([b0, (0x80 if masked else 0) | 127]) + n.to_bytes(8, "big")
    return head + (b"\x00\x00\x00\x00" if masked else b"") + payload


def _deflate_msgs(msgs, ctx=True):
    """permessage-deflate 服务端压缩（上下文接管：同一压缩器；去尾 00 00 ff ff）。"""
    out = []
    c = zlib.compressobj(wbits=-15)
    for m in msgs:
        if not ctx:
            c = zlib.compressobj(wbits=-15)
        d = c.compress(m) + c.flush(zlib.Z_SYNC_FLUSH)
        out.append(d[:-4])
    return out


class TestWsSniff(unittest.TestCase):
    """v10.8：原样中继流被动嗅探——只把含发现频道名的消息交给 market-tap，字节不改、坏流判死。"""

    MINT = "So1anaMint" + "A" * 30 + "pump"
    EVM = "0x" + "cd" * 20

    def setUp(self):
        fresh()
        A.MARKET_TAP.reset(True)

    def _msgs(self):
        noise = json.dumps({"arg": {"channel": "dex-market-memepump-update-metrics"}, "data": [{"ca": "Other" + "B" * 39, "pad": "x" * 3000}]}).encode()
        key = json.dumps({"arg": {"channel": "dex-market-memepump-new-token", "chainIndex": "501"}, "data": [{"ca": self.MINT, "chain": "501"}]}).encode()
        key2 = json.dumps({"arg": {"channel": "dex-market-memepump-new-token", "chainIndex": "56"}, "data": [{"ca": self.EVM, "chain": "56"}]}).encode()
        return [noise, key, noise, key2]

    def _feed_chunked(self, sn, stream, sizes=(1, 7, 300, 2, 4096)):
        i = k = 0
        while i < len(stream):
            n = sizes[k % len(sizes)]
            sn.feed(stream[i:i + n], 1000.0 + k)
            i += n
            k += 1

    def test_deflate_context_takeover_chunked_with_control_and_fragments(self):
        msgs = self._msgs()
        comp = _deflate_msgs(msgs)
        stream = _ws_server_frame(b"", opcode=9)  # ping
        stream += _ws_server_frame(comp[0], rsv1=True)
        half = len(comp[1]) // 2  # 分片消息：首帧 RSV1，续帧 opcode 0
        stream += _ws_server_frame(comp[1][:half], fin=False, rsv1=True) + _ws_server_frame(b"", opcode=10) + _ws_server_frame(comp[1][half:], opcode=0)
        stream += _ws_server_frame(comp[2], rsv1=True) + _ws_server_frame(comp[3], rsv1=True)
        sn = A._WsSniff("wsdexpri.okx.com", "permessage-deflate; client_max_window_bits")
        self._feed_chunked(sn, stream)
        self.assertIsNone(sn.dead)
        self.assertEqual((sn.msgs, sn.hits), (4, 2))  # 噪声消息只解压不入 tap
        af = A.MARKET_TAP.snapshot()["addrFirst"]
        self.assertEqual(set(af), {f"wsdexpri.okx.com|dex-market-memepump-new-token|{self.MINT}", f"wsdexpri.okx.com|dex-market-memepump-new-token|{self.EVM}"})

    def test_no_context_takeover_and_uncompressed(self):
        msgs = self._msgs()
        sn = A._WsSniff("wsdexpri.okx.com", "permessage-deflate; server_no_context_takeover")
        sn.feed(b"".join(_ws_server_frame(c, rsv1=True) for c in _deflate_msgs(msgs, ctx=False)), 5.0)
        self.assertEqual((sn.dead, sn.hits), (None, 2))
        A.MARKET_TAP.reset(True)
        g = json.dumps({"channel": "trenches_delta", "data": {"fid": "sol_nc_x", "a": [self.MINT], "t": [{"a": self.MINT}]}}).encode()
        sn = A._WsSniff("ws.gmgn.ai", "")
        sn.feed(_ws_server_frame(g) + _ws_server_frame(b'{"channel":"heartbeat"}'), 7.0)
        self.assertEqual(A.MARKET_TAP.snapshot()["addrFirst"][f"ws.gmgn.ai|trenches_delta|{self.MINT}"]["t"], 7.0)

    def test_corrupt_streams_go_dead_without_raising(self):
        for why, data, ext in (
            ("masked-server-frame", _ws_server_frame(b"x", masked=True), ""),
            ("orphan-continuation", _ws_server_frame(b"x", opcode=0), ""),
            ("unknown-opcode", _ws_server_frame(b"x", opcode=3), ""),
            ("rsv1-without-deflate", _ws_server_frame(b"x", rsv1=True), ""),
            ("inflate-error", _ws_server_frame(b"\xff\xff\xff\xff", rsv1=True), "permessage-deflate"),
        ):
            sn = A._WsSniff("ws.gmgn.ai", ext)
            sn.feed(data, 1.0)
            self.assertEqual(sn.dead, why)
            sn.feed(_ws_server_frame(b'{"channel":"trenches_delta"}'), 2.0)  # 死后不再处理
        self.assertEqual(A.MARKET_TAP.snapshot()["frames"], 0)

    def test_tcp_message_hook_direction_and_tap_off(self):
        f = FakeFlow("ws.gmgn.ai", "/trs_ws", "GET")
        sn = A._WsSniff("ws.gmgn.ai", "")
        f.metadata[A._WS_SNIFF_KEY] = sn
        frame = _ws_server_frame(json.dumps({"channel": "trenches_delta", "data": {"a": [self.MINT]}}).encode())
        f.messages = [types.SimpleNamespace(content=frame, from_client=True)]
        A.SpeedexHkTiming().tcp_message(f)
        self.assertEqual(sn.msgs, 0)  # 客户端方向不嗅
        f.messages = [types.SimpleNamespace(content=frame, from_client=False)]
        A.SpeedexHkTiming().tcp_message(f)
        self.assertEqual(sn.hits, 1)
        self.assertEqual(A._WS_SNIFF_STATS["hits.ws.gmgn.ai"] >= 1, True)  # v10.9 计数进 market-tap 快照
        A.MARKET_TAP.set_enabled(False)
        A.SpeedexHkTiming().tcp_message(f)
        self.assertEqual(sn.dead, "tap-disabled")  # 关 tap 即永久停嗅（解压上下文已断）


class TestProcSampler(unittest.TestCase):
    """v10.7：market-tap 观测期负载守卫——进程 CPU% / 节点 steal% 区间均值。"""

    def test_first_sample_is_none_then_interval_values(self):
        sp = A._ProcSampler()
        first = sp.sample()
        self.assertEqual(first["cpuPct"], None)
        sp.last = (sp.last[0] - 2.0, sp.last[1] - 0.5, sp.last[2], sp.last[3])  # 合成：2s 内耗 0.5s CPU
        second = sp.sample()
        self.assertIsNotNone(second["cpuPct"])
        self.assertGreaterEqual(second["cpuPct"], 20.0)
        self.assertTrue(second["stealPct"] is None or 0.0 <= second["stealPct"] <= 100.0)

    def test_too_short_interval_reports_none(self):
        sp = A._ProcSampler()
        sp.sample()
        self.assertEqual(sp.sample()["cpuPct"], None)


class TestMarketTap(unittest.TestCase):
    """market-tap 支线：行情 WS 帧的 channel/首见地址记录，独立于开窗管线。"""

    def setUp(self):
        fresh()
        A.MARKET_TAP.reset(False)

    def test_records_channel_and_first_seen_addr(self):
        addr = "0x" + "Ab" * 20
        mint = "So1anaMint" + "A" * 30 + "pump"
        A.MARKET_TAP.reset(True)
        t0 = A._mono_ms()
        pub_flow = FakeFlow("ws.gmgn.ai", "/v2/ws", "GET")
        trs_flow = FakeFlow("ws.gmgn.ai", "/trs_ws", "GET")
        # 非发现频道只记 frames/channels，不入 addrFirst
        A._market_tap_note(pub_flow, json.dumps({"channel": "public_broadcast", "data": [{"token": addr, "mint": mint}]}), t0)
        self.assertEqual(A.MARKET_TAP.snapshot()["frames"], 1)
        self.assertIn("ws.gmgn.ai|public_broadcast", A.MARKET_TAP.snapshot()["channels"])
        self.assertEqual(A.MARKET_TAP.snapshot()["addrFirst"], {})
        # trs_delta（bscv2_nc_* / rb_nc_*）：只提 EVM 0x（同地址只记首见），忽略 base58
        A._market_tap_note(
            trs_flow,
            json.dumps({"channel": "trs_delta", "data": {"fid": "bscv2_nc_us", "t": [{"a": addr, "creator": mint}]}}),
            t0 + 2,
        )
        A._market_tap_note(
            trs_flow,
            json.dumps({"channel": "trs_delta", "data": {"fid": "rb_nc_us", "t": [{"a": addr}]}}),
            t0 + 5,
        )
        snap = A.MARKET_TAP.snapshot()
        self.assertEqual(snap["frames"], 3)
        self.assertEqual(set(snap["addrFirst"]), {f"ws.gmgn.ai|trs_delta|{addr.lower()}"})
        self.assertEqual(snap["addrFirst"][f"ws.gmgn.ai|trs_delta|{addr.lower()}"]["t"], t0 + 2)

    def test_solana_mint_only_on_new_token_channels(self):
        mint = "So1anaMint" + "A" * 30 + "pump"  # 44 位 base58
        evm_addr = "0x" + "ef" * 20
        A.MARKET_TAP.reset(True)
        t0 = A._mono_ms()
        g = FakeFlow("ws.gmgn.ai", "/trs_ws", "GET")
        o = FakeFlow("wsdexpri.okx.com", "/ws/v5/ipublic", "GET")
        logo = "data:image/png;base64," + "iVBORw0KGgo" + "B" * 40 + "/" + "C" * 40
        # trenches_delta（sol_nc_*）：只提 Solana base58，忽略 EVM 0x 与 base64 logo 子串
        A._market_tap_note(
            g,
            json.dumps({"channel": "trenches_delta", "data": {"fid": "sol_nc_us", "t": [{"a": mint, "evm": evm_addr, "f": {"ls_b64": logo}}]}}),
            t0,
        )
        # trs_delta 为 EVM 专属，不提 base58
        A._market_tap_note(g, json.dumps({"channel": "trs_delta", "data": {"fid": "bscv2_nc_us", "t": [{"a": mint}]}}), t0 + 1)
        A._market_tap_note(o, json.dumps({"channel": "dex-market-memepump-new-token", "data": [{"ca": mint}]}), t0 + 3)
        A._market_tap_note(o, json.dumps({"channel": "dex-market-memepump-update-metrics", "data": [{"ca": "Other" + "B" * 39, "evm": evm_addr}]}), t0 + 4)
        af = A.MARKET_TAP.snapshot()["addrFirst"]
        self.assertEqual(set(af), {f"ws.gmgn.ai|trenches_delta|{mint}", f"wsdexpri.okx.com|dex-market-memepump-new-token|{mint}"})
        self.assertEqual(af[f"ws.gmgn.ai|trenches_delta|{mint}"]["t"], t0)  # 大小写保留、logo 子串与 EVM 0x 不入

    def test_host_filter_and_binary_skip(self):
        A.MARKET_TAP.reset(True)
        t0 = A._mono_ms()
        A._market_tap_note(FakeFlow("example.com", "/", "GET"), '{"channel":"x"}', t0)
        A._market_tap_note(FakeFlow("ws.gmgn.ai.evil.example", "/", "GET"), '{"channel":"x"}', t0)
        self.assertEqual(A.MARKET_TAP.snapshot()["frames"], 0)  # 点边界——后缀相似主机不匹配
        # 二进制帧 utf8 归一：可解码则计入体量（无 channel/地址），不可解码只计体量
        A._market_tap_note(FakeFlow("wsdexpri.okx.com", "/ws/v5/ipublic", "GET"), b"\x00\x01", t0)
        s = A.MARKET_TAP.snapshot()
        self.assertEqual(s["frames"], 1)
        self.assertEqual(list(s["channels"].keys()), ["wsdexpri.okx.com|-"])
        self.assertEqual(s["addrFirst"], {})
        self.assertEqual(A.MARKET_TAP.snapshot()["addrFirst"], {})

    def test_okx_nested_channel(self):
        addr = "0x" + "cd" * 20
        A.MARKET_TAP.reset(True)
        t0 = A._mono_ms()
        flow = FakeFlow("wsdexpri.okx.com", "/ws/v5/ipublic", "GET")
        A._market_tap_note(
            flow,
            json.dumps({"arg": {"channel": "dex-market-new-token-logo-update"}, "data": [{"a": addr}]}),
            t0,
        )
        s = A.MARKET_TAP.snapshot()
        self.assertIn("wsdexpri.okx.com|dex-market-new-token-logo-update", s["channels"])
        self.assertEqual(s["addrFirst"], {})
        A._market_tap_note(
            flow,
            json.dumps({"arg": {"channel": "dex-market-memepump-new-token"}, "data": [{"ca": addr}]}),
            t0 + 2,
        )
        s2 = A.MARKET_TAP.snapshot()
        self.assertIn("wsdexpri.okx.com|dex-market-memepump-new-token|" + addr, s2["addrFirst"])


class TestPendingReceiptDedup(unittest.TestCase):
    """4ez2h: Solana platform POST and raw send share one exact transaction.
    Solana chainId=501 is not a chain anchor here; only its receipt may backfill it.
    Requests, responses and WS success use production hooks; no RPC is performed.
    """

    raw = TestExactBroadcastAnchors.raw
    platform = TestExactBroadcastAnchors.platform
    success = TestExactBroadcastAnchors.success
    EVM_BODY = TestExactBroadcastAnchors.EVM_BODY
    _wire_body = staticmethod(TestMergedSendNoPoison._wire_body)

    def setUp(self):
        self.real_poll_receipt = A._poll_receipt
        TestExactBroadcastAnchors.setUp(self)
        self.polls = []
        self.workers = []
        owner = self
        from unittest.mock import patch

        class DeferredPollThread:
            def __init__(self, target, args=(), daemon=None):
                self.target, self.args = target, args

            def start(self):
                owner.polls.append(self.args)
                owner.workers.append((self.target, self.args))

        # Capture production response -> claim -> real worker target/arguments.
        # Selected tests execute that target with the RPC stub captured at spawn;
        # the permutation tests assert scheduling before injecting timed callbacks.
        p = patch.object(A, "_poll_receipt", self.real_poll_receipt)
        p.start(); self.addCleanup(p.stop)
        p = patch.object(A.threading, "Thread", DeferredPollThread)
        p.start(); self.addCleanup(p.stop)

    def pair(self, reverse_ack=False, seed=0x31, oid="order-one"):
        body = self._wire_body(seed)
        tx = A._sol_wire_first_sig(body)
        early = self.platform("solana", tx, oid)
        A.addons[0].request(early)
        early_leg = early.metadata["speedex_leg"][0]
        self.assertTrue(early_leg["pendingBind"])
        self.clock += 7
        late = self.raw("solana", tx, body=body)
        A.addons[0].request(late)
        late_leg = late.metadata["speedex_leg"][0]
        for flow in ([late, early] if reverse_ack else [early, late]):
            self.clock += 10
            A.addons[0].response(flow)
        return early_leg, late_leg, tx

    def receipt(self, leg, slot=777):
        self.clock += 100
        A._settle_receipt(leg, {"rpc": "synthetic", "chain": "solana",
            "pollIntervalMs": 800, "status": 1, "slot": slot})
        return self.clock

    def check_pair(self, reverse_ack, reverse_receipt):
        early, late, tx = self.pair(reverse_ack)
        self.assertEqual(len(self.polls), 2)
        for leg in (early, late):
            polls = [args for args in self.polls if args[1] is leg]
            self.assertEqual(len(polls), 1, "each callback must have a real production poll claim")
            self.assertEqual(polls[0][0], self.run)
            self.assertEqual(polls[0][3], tx)
            self.assertEqual(polls[0][2], leg["chain"])
            self.assertIsNone(A.STORE.claim_receipt_poll(leg), "never start a second worker")
        self.assertIsNone(early["chain"], "no chain borrowed from another request")
        self.clock += 10
        A.addons[0].websocket_message(self.success(tx))
        success_t = self.clock
        self.assertEqual(late["tSuccessPushMs"], success_t)
        self.clock += 10
        channel_t = self.clock
        A.STORE.note_channel_arrival("solana", tx, "nodeone", "signatureNotification", channel_t)
        receipt_legs = [late, early] if reverse_receipt else [early, late]
        receipt_t = self.receipt(receipt_legs[0])
        self.receipt(receipt_legs[1], slot=778)
        self.clock += 50
        A.addons[0].websocket_message(self.success(tx))
        A.STORE.note_channel_arrival("solana", tx, "nodeone", "signatureNotification", self.clock)
        self.assertFalse(early["dup"])
        self.assertTrue(late["dup"])
        self.assertIs(late["_dupOf"], early)
        self.assertEqual(early["chain"], "solana")
        self.assertFalse(early["pendingBind"])
        self.assertEqual(early["tSuccessPushMs"], success_t)
        self.assertEqual(early["tReceiptMs"], receipt_t)
        self.assertEqual(early["receipt"]["slot"], 777, "first receipt frozen")
        self.assertEqual(early["_channelArrivals"]["nodeone"]["tMs"], channel_t)
        self.assertFalse(late.get("_channelArrivals"))
        self.assertIsNone(late["tReceiptMs"], "receipt never stays on a dup")
        self.assertIsNone(late["tSuccessPushMs"], "success never stays on a dup")
        self.assertIsNone(late["slot"])
        self.assertFalse(late["receiptPolling"])
        self.assertEqual(A.STORE.diag["orderReqDuplicate"], 1)
        tl = A.STORE.timeline(self.run, full=True)
        self.assertEqual(tl["counts"]["attempted"], 1)
        self.assertEqual(tl["counts"]["observed"], 1)
        self.assertEqual(tl["counts"]["unbound"], 0)
        row = next(x for x in tl["legs"] if x["orderRequestSource"] == "platform-order")
        self.assertEqual(row["hkL1aMs"], round(success_t - early["tOrderOutMs"], 1))
        self.assertEqual(row["hkL3Ms"], round(receipt_t - early["tOrderOutMs"], 1))
        self.assertEqual(row["channelArrivals"], [{"channel": "nodeone", "api": "signatureNotification",
            "ms": round(channel_t - early["tOrderOutMs"], 1)}])
        self.assertEqual(early["_headSnapshots"]["solana"]["anchorTs"], early["tOrderOutMs"])
        A.STORE.mark_close(self.run)
        with A.STORE.lock:
            self.assertFalse(A.STORE._run_pinned_locked(self.run))

    def test_platform_ack_and_receipt_first(self):
        self.check_pair(False, False)

    def test_platform_ack_first_raw_receipt_first(self):
        self.check_pair(False, True)

    def test_raw_ack_first_platform_receipt_first(self):
        self.check_pair(True, False)

    def test_raw_ack_and_receipt_first(self):
        self.check_pair(True, True)

    def test_same_order_dedup_precedes_full_slot_capacity(self):
        A.STORE.mark_open(self.run, manifest={"version": 1, "runId": self.run,
            "legs": [{"platform": "okx", "chain": "solana", "rounds": 1}]})
        early, late, _ = self.pair()
        self.receipt(early)
        self.receipt(late)
        self.assertEqual(early["slot"], 0)
        self.assertIsNone(late["slot"])
        self.assertEqual(A.STORE.timeline(self.run)["counts"],
            {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})

    def test_known_chain_dup_and_later_unknown_chain_dup_do_not_poll(self):
        body = self._wire_body(0x31)
        tx = A._sol_wire_first_sig(body)
        first = self.raw("solana", tx, body=body)
        A.addons[0].request(first); A.addons[0].response(first)
        self.clock += 10
        duplicate = self.raw("solana", tx, body=body)
        A.addons[0].request(duplicate); A.addons[0].response(duplicate)
        self.clock += 10
        later_unknown = self.platform("solana", tx)
        A.addons[0].request(later_unknown); A.addons[0].response(later_unknown)
        self.assertEqual(len(self.polls), 1)
        self.assertTrue(duplicate.metadata["speedex_leg"][0]["dup"])
        self.assertTrue(later_unknown.metadata["speedex_leg"][0]["dup"])
        self.assertFalse(later_unknown.metadata["speedex_leg"][0]["receiptPolling"])

    def test_closed_window_response_does_not_schedule_alias_poll(self):
        body = self._wire_body(0x31)
        tx = A._sol_wire_first_sig(body)
        early = self.platform("solana", tx)
        A.addons[0].request(early)
        self.clock += 7
        late = self.raw("solana", tx, body=body)
        A.addons[0].request(late); A.addons[0].response(late)
        A.STORE.mark_close(self.run)
        A.addons[0].response(early)
        self.assertEqual(len(self.polls), 1)
        self.assertFalse(early.metadata["speedex_leg"][0]["receiptPolling"])

    def test_alias_poll_requires_independent_equal_hash_and_same_run(self):
        early, late, _ = self.pair(reverse_ack=True)
        self.assertEqual(len(self.polls), 2)
        early["receiptPolling"] = False
        # Independent boundary checks, before a callback can qualify the alias.
        original = early["_anchor"]["txHash"]
        early["_anchor"]["txHash"] = None
        self.assertIsNone(A.STORE.claim_receipt_poll(early))
        early["_anchor"]["txHash"] = "4" * 88
        self.assertIsNone(A.STORE.claim_receipt_poll(early))
        early["_anchor"]["txHash"] = original
        late["runId"] = "other-window"
        self.assertIsNone(A.STORE.claim_receipt_poll(early))

    def check_alias_poll_failure(self, formal_receipt_first):
        early, late, tx = self.pair(reverse_ack=True)
        self.assertEqual(len(self.polls), 2)
        self.assertIsNone(early["chain"])
        self.clock += 10
        A.addons[0].websocket_message(self.success(tx))
        if formal_receipt_first:
            self.receipt(late)
        A._settle_incomplete(early, "receipt poll timeout")
        self.assertEqual(early["incomplete"], "receipt poll timeout")
        self.assertIsNone(late["incomplete"], "an unproven-chain alias cannot fail the formal request")
        self.assertIsNone(A.STORE.claim_receipt_poll(early), "failed probe is terminal")
        if not formal_receipt_first:
            self.receipt(late)
        self.assertIsNotNone(late["tReceiptMs"])
        self.assertIsNotNone(late["tSuccessPushMs"])
        self.assertIsNone(late["incomplete"])
        A.STORE.mark_close(self.run)
        with A.STORE.lock:
            self.assertFalse(A.STORE._run_pinned_locked(self.run))
        tl = A.STORE.timeline(self.run, full=True)
        row = next(x for x in tl["legs"] if not x["dup"] and x.get("txHash") == tx)
        self.assertIsNone(row["incomplete"])
        self.assertEqual(tl["counts"]["observed"], 1)

    def test_unknown_alias_failure_before_formal_receipt_is_diagnostic_only(self):
        self.check_alias_poll_failure(False)

    def test_unknown_alias_failure_after_formal_receipt_is_diagnostic_only(self):
        self.check_alias_poll_failure(True)

    def run_captured_worker(self, leg, rpc):
        target, args = next(x for x in self.workers if x[1][1] is leg)
        self.assertIs(target, self.real_poll_receipt)
        self.assertIs(args[4], rpc, "worker must use the captured synthetic RPC, never live RPC")
        target(*args)

    def test_real_poll_worker_success_rebinds_earlier_alias(self):
        from unittest.mock import patch
        calls = []

        def rpc(url, method, params):
            calls.append((method, params))
            return {"value": [{"confirmationStatus": "confirmed", "err": None, "slot": 777}]}

        with patch.object(A, "_jsonrpc", rpc):
            early, late, tx = self.pair(reverse_ack=True)
        self.clock += 10
        A.addons[0].websocket_message(self.success(tx))
        self.clock += 100
        self.run_captured_worker(late, rpc)
        first_receipt = late["tReceiptMs"]
        self.clock += 100
        self.run_captured_worker(early, rpc)
        self.assertEqual(calls, [("getSignatureStatuses", [[tx], {"searchTransactionHistory": True}])] * 2)
        self.assertFalse(early["dup"])
        self.assertTrue(late["dup"])
        self.assertEqual(early["chain"], "solana")
        self.assertEqual(early["tReceiptMs"], first_receipt)
        self.assertIsNone(late["tReceiptMs"])
        self.assertEqual(A.STORE.timeline(self.run)["counts"]["observed"], 1)

    def test_real_poll_worker_alias_err_cannot_fail_formal(self):
        from unittest.mock import patch
        calls = []

        def rpc(url, method, params):
            calls.append((method, params))
            err = {"InstructionError": [0, "synthetic"]} if len(calls) == 1 else None
            return {"value": [{"confirmationStatus": "confirmed", "err": err, "slot": 777}]}

        with patch.object(A, "_jsonrpc", rpc):
            early, late, tx = self.pair(reverse_ack=True)
        self.run_captured_worker(early, rpc)
        self.assertEqual(early["incomplete"], "signature err")
        self.assertIsNone(late["incomplete"])
        self.clock += 100
        self.run_captured_worker(late, rpc)
        self.assertEqual(calls, [("getSignatureStatuses", [[tx], {"searchTransactionHistory": True}])] * 2)
        self.assertIsNotNone(late["tReceiptMs"])
        self.assertIsNone(late["incomplete"])
        self.assertTrue(early["dup"])
        self.assertIsNone(early["tReceiptMs"])

    def test_later_round_and_old_hash_repeat_do_not_consume_another_slot(self):
        early1, late1, tx1 = self.pair()
        self.receipt(early1)
        self.receipt(late1)
        first_t = early1["tReceiptMs"]
        self.clock += 1000
        early2, late2, tx2 = self.pair(seed=0x32, oid="order-two")
        self.receipt(late2)
        self.receipt(early2)
        self.assertNotEqual(tx1, tx2)
        self.clock += 1000
        # A later fanout repeat of R1 remains R1's alias, never a new R3 slot.
        body = self._wire_body(0x31)
        repeat = self.raw("solana", tx1, body=body)
        A.addons[0].request(repeat)
        A.addons[0].response(repeat)
        replay = repeat.metadata["speedex_leg"][0]
        self.receipt(replay, slot=999)
        self.assertIs(replay["_dupOf"], early1)
        self.assertFalse(early1["dup"])
        self.assertFalse(early2["dup"])
        self.assertEqual(early1["tReceiptMs"], first_t)
        self.assertEqual(A.STORE.timeline(self.run)["counts"],
            {"requested": 8, "attempted": 2, "observed": 2, "unbound": 0})

    def candidate(self, platform, chain, ident):
        """Independent request anchors for strict identity boundary unit cases."""
        self.clock += 10
        leg = A.STORE.new_leg(self.run, platform, chain,
            {"t": self.clock, "tw": "synthetic", **ident})
        A.STORE.update_anchor(leg, ident)
        return leg

    def test_same_hash_conflicting_order_never_merges(self):
        tx = A._sol_wire_first_sig(self._wire_body(0x31))
        early = self.candidate("okx", None, {"txHash": tx, "orderId": "order-one"})
        late = self.candidate("okx", "solana", {"txHash": tx, "orderId": "order-two"})
        self.receipt(early)
        self.receipt(late)
        self.assertFalse(early["dup"])
        self.assertFalse(late["dup"])
        self.assertEqual(A.STORE.timeline(self.run)["counts"]["attempted"], 2)

    def test_same_order_conflicting_hash_never_merges(self):
        tx1 = A._sol_wire_first_sig(self._wire_body(0x31))
        tx2 = A._sol_wire_first_sig(self._wire_body(0x32))
        early = self.candidate("okx", None, {"txHash": tx1, "orderId": "order-one"})
        late = self.candidate("okx", "solana", {"txHash": tx2, "orderId": "order-one"})
        self.receipt(early)
        self.receipt(late)
        self.assertFalse(early["dup"])
        self.assertFalse(late["dup"])

    def test_no_shared_identity_chain_alone_does_not_merge(self):
        early = self.candidate("okx", None, {})
        late = self.candidate("okx", "solana", {"txHash": "3" * 88})
        self.receipt(early)
        self.assertFalse(early["dup"])
        self.assertFalse(late["dup"])

    def test_shared_identity_across_platforms_does_not_merge(self):
        ident = {"txHash": "3" * 88, "orderId": "order-one"}
        early = self.candidate("okx", None, ident)
        late = self.candidate("gmgn", "solana", ident)
        self.receipt(early)
        self.assertFalse(early["dup"])
        self.assertFalse(late["dup"])
        self.assertIsNone(late["tReceiptMs"])

    def test_receipt_chain_conflict_does_not_redirect_to_other_chain(self):
        ident = {"txHash": self.H, "orderId": "order-one"}
        early = self.candidate("okx", None, ident)
        late = self.candidate("okx", "bsc", ident)
        A.STORE.dedup_order_identity(early)
        self.assertTrue(early["dup"])
        self.clock += 100
        A._settle_receipt(early, {"chain": "arc", "status": 1,
            "blockHash": "0x" + "ab" * 32, "blockNumber": "0x123"})
        self.assertFalse(early["dup"])
        self.assertIsNone(late["tReceiptMs"])
        self.assertEqual(early["receipt"]["chain"], "arc")
        self.assertEqual(early["chain"], "arc")
        self.assertEqual(late["chain"], "bsc")
        self.assertNotEqual(early["slot"], late["slot"])
        specs = A.STORE.marks[self.run]["manifestLegs"]
        self.assertEqual(specs[early["slot"]]["chain"], "arc")
        self.assertEqual(specs[late["slot"]]["chain"], "bsc")
        self.assertEqual(sum(x["slot"] == early["slot"] for x in A.STORE.legs[self.run]), 1)
        self.assertEqual(A.STORE.timeline(self.run)["counts"],
            {"requested": 8, "attempted": 2, "observed": 1, "unbound": 0})

    def test_closed_old_window_receipt_cannot_mutate_new_run(self):
        early, late, _ = self.pair()
        A.STORE.mark_close(self.run)
        new_run = "next-window"
        A.STORE.mark_open(new_run, manifest={"version": 1, "runId": new_run,
            "legs": [{"platform": "okx", "chain": "solana", "rounds": 1}]})
        self.clock += 100
        self.receipt(early)
        self.receipt(late)
        self.assertIsNone(early["tReceiptMs"])
        self.assertIsNone(late["tReceiptMs"])
        self.assertEqual(A.STORE.timeline(new_run)["counts"]["attempted"], 0)

    def test_vetoed_pending_leg_cannot_acquire_slot_on_receipt(self):
        early, late, _ = self.pair()
        A.STORE.update_anchor(early, {"txHash": A._sol_wire_first_sig(self._wire_body(0x34))})
        self.receipt(early)
        self.assertTrue(early["_anchorVeto"])
        self.assertIsNone(early["slot"])
        self.assertIsNone(early["tReceiptMs"])
        self.assertFalse(late["dup"])




class TestTgFrameProbe(unittest.TestCase):
    """TG 帧探针（2026-10-03 LA bsc/sol 0/5 排查）——形状提取有界、无帧体。"""

    def test_order_channel_list_shape(self):
        info = A._tg_frame_probe(json.dumps({"channel": "tg_processed_order_info", "data": [
            {"h": "0x" + "ab" * 32, "oi": "od1", "st": "successful", "si": "buy", "ch": "bsc"},
            {"h": "0x" + "cd" * 32, "st": "failed", "si": "sell", "ch": "solana"},
        ]}))
        self.assertEqual(info["channel"], "tg_processed_order_info")
        self.assertEqual(info["dataShape"], "list")
        self.assertEqual(info["n"], 2)
        self.assertEqual(info["idKeys"], {"h", "oi"})
        self.assertEqual(info["st"], {"successful", "failed"})
        self.assertEqual(info["si"], {"buy", "sell"})
        self.assertEqual(info["chains"], {"bsc", "solana"})

    def test_channel_miss_data_not_list_no_ids(self):
        mkt = A._tg_frame_probe(json.dumps({"channel": "market-ticker", "data": {"price": 1}}))
        self.assertEqual(mkt["channel"], "market-ticker")
        self.assertEqual(mkt["dataShape"], "dict")
        self.assertEqual(mkt["n"], 0)
        self.assertEqual(mkt["idKeys"], set())
        nochan = A._tg_frame_probe(json.dumps({"data": []}))
        self.assertIsNone(nochan["channel"])
        nodict = A._tg_frame_probe("not-json{")
        self.assertIsNone(nodict)

    def test_probe_counters_bump_in_handler(self):
        fresh()
        run = "tg-probe-window"
        A.STORE.mark_open(run, manifest={"version": 1, "runId": run, "legs": [{"platform": "gmgn", "chain": "bsc", "rounds": 1}]})
        f = FakeFlow("ws.gmgn.ai", "/v2/ws")
        f.websocket = types.SimpleNamespace(messages=[FakeWSMsg(json.dumps({"channel": "tg_order_info", "data": [{"h": "0x" + "ab" * 32, "st": "successful", "si": "buy", "ch": "bsc"}]}))])
        A.addons[0].websocket_message(f)
        f.websocket.messages = [FakeWSMsg(json.dumps({"channel": "market-ticker", "data": {"p": 1}}))]
        A.addons[0].websocket_message(f)
        self.assertEqual(A.STORE.diag["tgProbeFrames"], 2)
        self.assertEqual(A.STORE.diag["tgProbeChan.tg_order_info"], 1)
        self.assertEqual(A.STORE.diag["tgProbeChan.market-ticker"], 1)
        self.assertEqual(A.STORE.diag["tgProbeDataNotList"], 1)
        self.assertEqual(A.STORE.diag["tgProbeNoIds"], 1)
        self.assertEqual(A.STORE.run_diag[run]["tgProbeFrames"], 2)


class TestFullnodeTxProbe(unittest.TestCase):
    """fullnode 按笔推送实证探针：默认关闭；okx+已登记链+开关 → 每腿一次点火。"""

    def setUp(self):
        from unittest.mock import patch
        fresh()
        self.threads = []
        owner = self

        class RecThread:
            def __init__(self, target, args=(), daemon=None):
                self.target, self.args = target, args

            def start(self):
                owner.threads.append((self.target, self.args))

        p = patch.object(A.threading, "Thread", RecThread)
        p.start()
        self.addCleanup(p.stop)
        p = patch.object(A, "_probe_enabled", lambda: True)
        p.start()
        self.addCleanup(p.stop)

    def leg(self, platform="okx", chain="bsc"):
        return {"platform": platform, "chain": chain, "runId": "probe-run",
                "tOrderOutMs": 12345.0}

    def test_okx_registered_chain_fires_once(self):
        tx = "0x" + "cd" * 32
        A._maybe_probe_fullnode(self.leg(), tx)
        self.assertEqual(len(self.threads), 1)
        target, args = self.threads[0]
        self.assertIs(target, A._fullnode_probe_worker)
        self.assertEqual(args, ("bsc", tx, "probe-run", 12345.0))

    def test_gates(self):
        from unittest.mock import patch
        tx = "0x" + "cd" * 32
        A._maybe_probe_fullnode(self.leg(platform="gmgn"), tx)
        A._maybe_probe_fullnode(self.leg(chain="arc"), tx)  # 未登记（上游无订阅）
        A._maybe_probe_fullnode(self.leg(chain=None), tx)
        A._maybe_probe_fullnode(self.leg(), None)
        self.assertEqual(len(self.threads), 0)
        with patch.object(A, "_probe_enabled", lambda: False):
            A._maybe_probe_fullnode(self.leg(), tx)
        self.assertEqual(len(self.threads), 0)

    def test_claim_receipt_poll_integration(self):
        """生产路径：okx 广播响应锁 hash → receipt 闩锁 → 探针同机点火（每腿一次）。"""
        run = "probe-claim-run"
        A.STORE.mark_open(run)
        h1 = "0x" + "ef" * 32
        f = FakeFlow(
            "web3.okx.com",
            "/priapi/v6/dx/trade/multi/broadcast",
            "POST",
            req_body=json.dumps({"chainId": 56, "signedTx": "0xdeadbeef"}),
            resp_body=json.dumps({"code": "0", "data": {"transactionHash": h1, "orderId": "o1"}}),
        )
        A.addons[0].request(f)
        A.addons[0].response(f)
        time.sleep(0.05)
        probes = [a for t, a in self.threads if t is A._fullnode_probe_worker]
        self.assertEqual(len(probes), 1, "receipt 闩锁同一时机点燃探针")
        self.assertEqual(probes[0][0], "bsc")
        self.assertEqual(probes[0][1], h1)
        leg = f.metadata["speedex_leg"][0]
        self.assertIsNone(A.STORE.claim_receipt_poll(leg), "闩锁幂等——探针不重复点火")
        self.assertEqual(len(probes), 1)

    def test_worker_subscribe_and_log(self):
        """worker：发送与页面同构的按笔订阅，入站帧落 JSONL，窗口结束收尾。"""
        from unittest.mock import patch
        import collections

        tx = "0x" + "ab" * 32
        sent = []
        logged = []

        class FakeWS:
            def __init__(self):
                self.queue = collections.deque()

            async def send(self, msg):
                sent.append(msg)

            async def recv(self):
                if self.queue:
                    return self.queue.popleft()
                raise asyncio.TimeoutError

            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

        import asyncio

        holder = {}

        class StubWSS:
            def connect(self, url, **kw):
                holder["url"] = url
                holder["kw"] = kw
                ws = FakeWS()
                ws.queue.append(json.dumps({"jsonrpc": "2.0", "id": tx, "result": "0xsub1"}))
                ws.queue.append(json.dumps({"jsonrpc": "2.0", "method": "eth_subscription",
                                            "params": {"subscription": "0xsub1", "result": {"hash": tx, "status": 1}}}))
                return ws

        with patch.object(A, "_PROBE_WINDOW_S", 0.4), \
             patch.object(A, "_PROBE_PING_S", 0.2), \
             patch.object(A, "_probe_log", lambda rec: logged.append(rec)), \
             patch.dict(sys.modules, {"websockets": StubWSS()}):
            A._fullnode_probe_worker("bsc", tx, "probe-run", 999.0)

        sub = json.loads(sent[0])
        self.assertEqual(sub["id"], tx)
        self.assertEqual(sub["method"], "eth_subscribe")
        self.assertEqual(sub["params"][0], "newTransactionSubscribe")
        self.assertEqual(sub["params"][1][0]["hash"], tx)
        self.assertEqual(sub["params"][1][0]["status"], "syncTxPush")
        self.assertEqual(holder["url"], A._PROBE_URLS["bsc"][1])
        events = [r["event"] for r in logged]
        self.assertEqual(events[0], "subscribed")
        frames = [r for r in logged if r["event"] == "frame"]
        self.assertEqual(len(frames), 2, "ACK + 通知帧都落日志")
        self.assertIn('"status":1', frames[1]["payload"].replace(" ", ""))
        self.assertEqual(frames[0]["tx"], tx)
        self.assertEqual(frames[0]["tOrderOutMs"], 999.0)
        self.assertEqual(events[-1], "window-end")
        # 记录无 secret 形键/值（公开链上数据）
        for r in logged:
            self.assertNotIn("authorization", json.dumps(r).lower())


class TestFomoRelayWsDiagV1023(unittest.TestCase):
    """v10.23: Relay WS frame diagnostics prove "zero frames"; Relay-frozen RH legs leave F-SOL swaps eligibility."""

    RID = "0x" + "9a" * 32
    FILL = "0x" + "12" * 32

    def setUp(self):
        fresh()

    @staticmethod
    def _manifest(run, chain="robinhood", rounds=1):
        return {"version": 1, "runId": run, "rounds": rounds, "legs": [{"platform": "fomo", "chain": chain, "rounds": rounds}]}

    def _rh_leg(self, run):
        A.STORE.mark_open(run, manifest=self._manifest(run))
        fomo_preview(relay=self.RID)
        fomo_sign()
        fomo_execution()
        fomo_subscribe(self.RID)
        legs = [x for x in A.STORE.legs[run] if x.get("anchorRole") == "order"]
        self.assertEqual(len(legs), 1)
        self.assertTrue(legs[0].get("_fomoRelayFrozen"))
        return legs[0]

    def test_zero_relay_frames_is_a_proven_zero_and_swaps_no_longer_mislabel(self):
        run = "run-relay-zero"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run)
            # The page's swaps poll without a pre-execution baseline used to stamp the RH leg.
            fomo_swaps([fomo_swap_row()])
            self.assertIsNone(leg.get("incomplete"), "Relay-frozen RH leg is not an F-SOL swaps candidate")
            self.assertEqual(A.STORE.diag.get("fomoSwapsBaselineMissing", 0), 0)
            A.STORE.mark_close(run)
            tl = A.STORE.timeline(run)
        rw = tl["diag"]["relayWsFrames"]
        self.assertEqual(rw["total"], 0)
        self.assertEqual(rw["statusUpdated"], 0)
        self.assertEqual(rw["subscribe"], 1)
        self.assertEqual(rw["subscribeBound"], 1)
        self.assertEqual(rw["byEvent"], {})
        self.assertEqual(rw["successGateFail"], {})
        order = [x for x in tl["legs"] if x["anchorRole"] == "order"][0]
        self.assertEqual(order["incomplete"], "no-success-observed")
        self.assertEqual(order["evidence"]["relayWs"], {
            "routed": 0, "subscribeBound": 1, "staleBeforeOrder": 0, "successGateFail": {}, "successAdopted": False,
        })
        self.assertNotIn(self.RID[2:], json.dumps(tl), "no identity value in default timeline")

    def test_frames_events_status_and_gate_reasons_are_counted(self):
        run = "run-relay-frames"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run)
            A.addons[0].websocket_message(ws_frame("ws.relay.link", json.dumps({"type": "connection.ack"})))
            A.addons[0].websocket_message(ws_frame("ws.relay.link", b"\xff\xfe not json"))
            fomo_status(self.RID, "pending")
            fomo_status(self.RID, "success", self.FILL, published_at=0)
            fomo_status(self.RID, "success", self.FILL, destination=792703809)
            fomo_status("0x" + "77" * 32, "success", self.FILL)  # another order's frame
            self.assertIsNone(leg.get("tSuccessPushMs"))
            fomo_status(self.RID, "success", self.FILL)
            self.assertIsNotNone(leg.get("tSuccessPushMs"), "existing success gate unchanged")
            A.STORE.mark_close(run)
            tl = A.STORE.timeline(run)
        rw = tl["diag"]["relayWsFrames"]
        self.assertEqual(rw["total"], 7)
        self.assertEqual(rw["statusUpdated"], 5)
        self.assertEqual(rw["byStatus"], {"pending": 1, "success": 4})
        self.assertEqual(rw["byEvent"].get("request.status.updated"), 5)
        self.assertEqual(rw["byEvent"].get("connection.ack"), 1)
        self.assertEqual(rw["decodeFail"], 1)
        self.assertEqual(rw["noIdentity"], 1)
        self.assertEqual(rw["successGateFail"], {"status-not-success": 1, "published-at-stale": 1, "destination-chain": 1})
        self.assertEqual(rw["successAdopted"], 1)
        self.assertGreaterEqual(rw["noLegMatch"] + rw["buffered"] + rw["routeRejected"], 1, "foreign order frame is not routed to the leg")
        order = [x for x in tl["legs"] if x["anchorRole"] == "order"][0]
        self.assertEqual(order["evidence"]["relayWs"]["successGateFail"], rw["successGateFail"])
        self.assertTrue(order["evidence"]["relayWs"]["successAdopted"])
        self.assertEqual(order["evidence"]["relayWs"]["routed"], 4)
        serialized = json.dumps(tl)
        self.assertNotIn("77" * 32, serialized)
        self.assertNotIn("12" * 32, serialized, "default timeline keeps only the short fill hash")

    def test_health_relay_frames_global_and_no_window(self):
        A.addons[0].websocket_message(ws_frame("ws.relay.link", json.dumps({"event": "request.status.updated", "data": {}})))
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual(code, 200)
        rw = body["diag"]["relayWsFrames"]
        self.assertEqual(rw["noWindow"], 1)
        self.assertEqual(rw["total"], 0, "no window → not classified")
        self.assertNotIn("relayWs.noWindow", body["diag"])
        fresh()
        code, body = _http_json("GET", "http://127.0.0.1:8072/health")
        self.assertEqual(body["diag"]["relayWsFrames"]["total"], 0, "always present: zero is explicit")

    def test_bounded_labels_and_non_fomo_runs_unchanged(self):
        run = "run-relay-labels"
        A.STORE.mark_open(run, manifest=self._manifest(run))
        for i in range(A.RELAY_WS_DIAG_DISTINCT + 3):
            A.addons[0].websocket_message(ws_frame("ws.relay.link", json.dumps({"event": f"evt-{i}"})))
        A.addons[0].websocket_message(ws_frame("ws.relay.link", json.dumps({"event": "x" * 200})))
        tl = A.STORE.timeline(run)
        by_event = tl["diag"]["relayWsFrames"]["byEvent"]
        self.assertLessEqual(len(by_event), A.RELAY_WS_DIAG_DISTINCT + 1)
        self.assertEqual(by_event["other"], 4)
        fresh()
        A.STORE.mark_open("run-okx-only", manifest={"version": 1, "runId": "run-okx-only", "rounds": 1, "legs": [{"platform": "okx", "chain": "bsc", "rounds": 1}]})
        self.assertNotIn("relayWsFrames", A.STORE.timeline("run-okx-only")["diag"])

    def test_gate_reason_labels_match_success_predicate(self):
        leg = {"orderRequestSource": "fomo-solana-execution", "_fomoRelayFrozen": True, "orderId": self.RID, "tOrderOutWallMs": 1000}

        def frame(**over):
            data = {"status": "success", "requestId": self.RID, "destinationChainId": 4663, "txHashes": [self.FILL]}
            data.update(over.pop("data", {}))
            obj = {"event": "request.status.updated", "data": data, "publishedAt": 2000}
            obj.update(over)
            return json.dumps(obj)

        cases = [
            (json.dumps({"event": "other"}), leg, "not-status-updated"),
            (frame(), {**leg, "orderRequestSource": "fomo-privy-sign"}, "leg-not-execution"),
            (frame(), {**leg, "_fomoRelayFrozen": False}, "leg-not-relay-frozen"),
            (frame(data={"status": "pending"}), leg, "status-not-success"),
            (frame(data={"requestId": "0x12"}), leg, "request-id-invalid"),
            (frame(), {**leg, "orderId": "0x" + "33" * 32}, "request-id-mismatch"),
            (frame(data={"destinationChainId": "x"}), leg, "destination-chain"),
            (frame(data={"txHashes": []}), leg, "fill-hash-invalid"),
            (frame(publishedAt=None), leg, "published-at-missing"),
            (frame(), {**leg, "tOrderOutWallMs": None}, "execution-wall-missing"),
            (frame(publishedAt=-5000), leg, "published-at-stale"),
            (frame(), leg, None),
        ]
        for payload, lg, want in cases:
            with self.subTest(want=want):
                self.assertEqual(A._fomo_relay_gate(payload, lg), want)
                self.assertEqual(A._fomo_relay_success(payload, lg), want is None)


class TestFomoStatusHttpV1024(unittest.TestCase):
    """v10.24: F-RH success = FOMO GET /swaps/v2/status?relaySwapId=<frozen Relay id> 200 SUCCESS.

    Replays the shapes proven by probe batch 1794454758474-4hemv (synthetic values): the query has
    exactly one key relaySwapId; an OPTIONS preflight answers 204; the body is only
    {success, message, responseObject:{status:'SUCCESS'}, statusCode} with no id/chain/hash.
    """

    RID = "0x" + "9a" * 32

    def setUp(self):
        fresh()

    @staticmethod
    def _manifest(run, rounds=1):
        return {"version": 1, "runId": run, "rounds": rounds,
                "legs": [{"platform": "fomo", "chain": "robinhood", "rounds": rounds}]}

    @staticmethod
    def _preview(rid, dest="omit"):
        v2 = {"relaySwapId": rid, "relayTransaction": {"type": "SOLANA", "tx": "c3ludGhldGljLXR4"}}
        if dest != "omit":
            v2["destinationChainId"] = dest
        f = FakeFlow("prod-api.fomo.family", "/swaps/v3", "POST", resp_body=json.dumps({
            "success": True, "statusCode": 200,
            "responseObject": {"source": "relay", "originChainType": "SOLANA", "v2Swap": v2},
        }))
        A.addons[0].request(f)
        A.addons[0].response(f)

    @staticmethod
    def _status_request(rid, method="GET", query=None):
        path = "/swaps/v2/status?" + (query if query is not None else f"relaySwapId={rid}")
        f = FakeFlow("prod-api.fomo.family", path, method)
        A.addons[0].request(f)
        return f

    @staticmethod
    def _status_response(f, state="SUCCESS", code=200, raw=None):
        f.response = FakeResp(
            raw if raw is not None else json.dumps({
                "success": True, "message": "synthetic-message-not-retained",
                "responseObject": {"status": state}, "statusCode": 200,
            }),
            code,
        )
        A.addons[0].response(f)

    def _poll(self, rid, **kw):
        f = self._status_request(rid)
        self._status_response(f, **kw)
        return f

    def _rh_leg(self, run, dest="omit", subscribe=True):
        A.STORE.mark_open(run, manifest=self._manifest(run))
        self._preview(self.RID, dest)
        fomo_sign()
        fomo_execution()
        if subscribe:
            fomo_subscribe(self.RID)
        legs = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"]
        self.assertEqual(len(legs), 1)
        return legs[0]

    def test_request_and_body_parsers_follow_the_proven_shape(self):
        rid = self.RID
        self.assertEqual(A._fomo_status_request("prod-api.fomo.family", f"/swaps/v2/status?relaySwapId={rid.upper().replace('0X', '0x')}", "GET"), {"relayId": rid})
        self.assertEqual(A._fomo_status_request("prod-api.fomo.family", f"/swaps/v2/status?relaySwapId={rid}", "OPTIONS"), {"preflight": True})
        for path in (
            f"/swaps/v2/status?relaySwapId={rid}&user=x",
            f"/swaps/v2/status?relaySwapId={rid}&relaySwapId={rid}",
            "/swaps/v2/status?relaySwapId=0x1234",
            "/swaps/v2/status",
            f"/swaps/v2/status?id={rid}",
        ):
            self.assertIn("invalid", A._fomo_status_request("prod-api.fomo.family", path, "GET"), path)
        self.assertIsNone(A._fomo_status_request("prod-api.fomo.family", "/swaps/v2/fast-fill", "POST"))
        self.assertIsNone(A._fomo_status_request("evil.example", f"/swaps/v2/status?relaySwapId={rid}", "GET"))
        ok = json.dumps({"success": True, "message": "m", "responseObject": {"status": "SUCCESS"}, "statusCode": 200})
        self.assertIsNone(A._fomo_status_success(200, ok))
        cases = {
            "http-status": (204, ""),
            "not-json": (200, "not json"),
            "envelope-not-success": (200, json.dumps({"success": False, "responseObject": {"status": "SUCCESS"}})),
            "envelope-status-code": (200, json.dumps({"success": True, "statusCode": 500, "responseObject": {"status": "SUCCESS"}})),
            "state-missing": (200, json.dumps({"success": True, "responseObject": {}})),
            "state-not-success": (200, json.dumps({"success": True, "responseObject": {"status": "PENDING"}})),
        }
        for want, (code, body) in cases.items():
            self.assertEqual(A._fomo_status_success(code, body), want)
        self.assertEqual(A._fomo_status_success(200, json.dumps({"success": True, "responseObject": {"status": "success"}})), "state-not-success", "case as observed")

    def test_positive_first_success_binds_hashless_leg_and_second_is_ignored(self):
        run = "run-fomo-status-http"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run, dest=4663)
            self.assertTrue(leg.get("pendingBind"))
            pre = self._status_request(self.RID, method="OPTIONS")
            self._status_response(pre, code=204, raw="")
            self._poll(self.RID, state="PENDING")
            self.assertIsNone(leg.get("tSuccessPushMs"))
            f = self._status_request(self.RID)
            t_req = f.metadata["speedex_fomo_status"]["tReq"]
            self._status_response(f)
            first = leg.get("tSuccessPushMs")
            self.assertIsNotNone(first)
            self.assertGreaterEqual(first, t_req)
            self._poll(self.RID)  # second SUCCESS poll
            self.assertEqual(leg.get("tSuccessPushMs"), first, "first observation frozen")
            self.assertIsNone(leg.get("txHash"), "status body has no hash; no tx is invented")
            A.STORE.mark_close(run)
        tl = A.STORE.timeline(run, full=True)
        out = [l for l in tl["legs"] if l.get("anchorRole") == "order"]
        self.assertEqual(len(out), 1)
        out = out[0]
        self.assertEqual(out["chain"], "robinhood")
        self.assertFalse(out["unbound"])
        self.assertFalse(out["pendingBind"])
        self.assertEqual(out["orderRequestSource"], "fomo-privy-sign")
        self.assertEqual(out["orderId"], self.RID)
        self.assertIsNone(out["txHash"])
        self.assertAlmostEqual(out["hkL1aMs"], out["tSuccessPushMs"] - out["tOrderOutMs"], places=0)
        self.assertEqual(out["incomplete"], "no-receipt-observed", "HK has no hash → no HK receipt; EU checks the exact tx")
        success = out["evidence"]["success"]
        self.assertEqual(success["channel"], "fomo-status-http")
        self.assertEqual(success["status"], "success")
        self.assertEqual(success["correlation"], "status-query-relaySwapId")
        self.assertEqual(success["matchedKeys"], ["orderId"])
        self.assertIsNone(success["txHash"])
        self.assertEqual(success["observedAtMs"], out["tSuccessPushMs"])
        self.assertEqual(success["frameSha"], out["evidence"]["wsFrameSha"])
        self.assertEqual(out["evidence"]["successAnchorKeys"], ["orderId"])
        self.assertEqual(out["evidence"]["fomoStatus"], {"fomoStatusAdopted": 1, "fomoStatusAfterSuccess": 1})
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})
        self.assertEqual(A.STORE.diag.get("fomoStatusPreflight"), 1)
        self.assertEqual(A.STORE.diag.get("fomoStatusRequest"), 3)
        self.assertEqual(A.STORE.diag.get("fomoStatusReject.state-not-success"), 1)
        self.assertEqual(A.STORE.diag.get("fomoStatusReject.http-status"), None, "preflight is not a status response")
        self.assertNotIn("synthetic-message-not-retained", json.dumps({"tl": tl, "events": A.STORE.events, "diag": A.STORE.diag}))
        # Public (non-full) timeline still hides the Relay id.
        self.assertIsNone(A.STORE.timeline(run)["legs"][[l.get("anchorRole") for l in A.STORE.timeline(run)["legs"]].index("order")]["orderId"])

    def test_preview_without_destination_chain_still_binds_by_relay_preview(self):
        run = "run-fomo-status-nodest"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run)
            self._poll(self.RID)
            self.assertIsNotNone(leg.get("tSuccessPushMs"))
            self.assertEqual(leg.get("chain"), "robinhood")

    def test_rejections_keep_the_leg_without_success(self):
        other = "0x" + "9b" * 32
        cases = {
            "wrong-relay-id": ("fomoStatusNoFrozenLeg", lambda self: self._poll(other)),
            "non-success-state": ("fomoStatusReject.state-not-success", lambda self: self._poll(self.RID, state="FAILURE")),
            "lowercase-state": ("fomoStatusReject.state-not-success", lambda self: self._poll(self.RID, state="success")),
            "get-204": ("fomoStatusReject.http-status", lambda self: self._poll(self.RID, code=204, raw="")),
            "non-json": ("fomoStatusReject.not-json", lambda self: self._poll(self.RID, raw="<html>")),
            "extra-query-key": ("fomoStatusRequestInvalid", lambda self: self._status_response(
                self._status_request(self.RID, query=f"relaySwapId={self.RID}&x=1"))),
        }
        for name, (diag, act) in cases.items():
            with self.subTest(name=name), patch.object(A, "_poll_receipt", lambda *a, **k: None):
                fresh()
                run = "run-fomo-status-reject-" + name
                leg = self._rh_leg(run, dest=4663)
                act(self)
                self.assertIsNone(leg.get("tSuccessPushMs"))
                self.assertEqual(A.STORE.diag.get(diag), 1, diag)
                self.assertEqual(A.STORE.diag.get("fomoStatusAdopted", 0), 0)
                A.STORE.mark_close(run)
                tl = A.STORE.timeline(run)
                self.assertEqual(tl["counts"]["observed"], 0)

    def test_request_before_order_anchor_is_rejected(self):
        run = "run-fomo-status-early"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run))
            self._preview(self.RID, 4663)
            early = self._status_request(self.RID)  # before the execution transport
            fomo_sign()
            fomo_execution()
            fomo_subscribe(self.RID)
            leg = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"][0]
            self._status_response(early)
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertEqual(A.STORE.diag.get("fomoStatusBeforeOrder"), 1)
            self._poll(self.RID)  # a later poll still binds
            self.assertIsNotNone(leg.get("tSuccessPushMs"))

    def test_leg_without_frozen_relay_id_never_succeeds(self):
        run = "run-fomo-status-unfrozen"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run, dest=4663, subscribe=False)
            self._poll(self.RID)
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertEqual(A.STORE.diag.get("fomoStatusNoFrozenLeg"), 1)
        # A subscribe that does not equal the latest Relay preview never freezes either.
        fresh()
        run = "run-fomo-status-mismatch"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run))
            self._preview(self.RID, 4663)
            fomo_sign()
            fomo_execution()
            fomo_subscribe("0x" + "9c" * 32)
            self._poll("0x" + "9c" * 32)
            self._poll(self.RID)
            self.assertEqual(A.STORE.diag.get("fomoStatusAdopted", 0), 0)
            self.assertEqual(A.STORE.diag.get("fomoStatusNoFrozenLeg"), 2)

    def test_chain_not_proven_means_no_success(self):
        run = "run-fomo-status-wrong-dest"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run, dest=792703809)
            self._poll(self.RID)
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertIsNone(leg.get("chain"))
            self.assertEqual(A.STORE.diag.get("fomoStatusChainUnproven"), 1)
        fresh()
        run = "run-fomo-status-bad-dest"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run, dest="not-a-number")
            self._poll(self.RID)
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertEqual(A.STORE.diag.get("fomoStatusChainUnproven"), 1)

    def test_closed_window_and_ws_precedence(self):
        run = "run-fomo-status-ws-first"
        fill = "0x" + "12" * 32
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run, dest=4663)
            fomo_status(self.RID, "success", fill)  # Relay WS success first (existing gates)
            ws_t = leg.get("tSuccessPushMs")
            self.assertIsNotNone(ws_t)
            self._poll(self.RID)
            self.assertEqual(leg.get("tSuccessPushMs"), ws_t)
            self.assertEqual(leg["successEvidence"]["channel"], "request.status.updated")
            self.assertEqual(A.STORE.diag.get("fomoStatusAfterSuccess"), 1)
        fresh()
        run = "run-fomo-status-first"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run, dest=4663)
            self._poll(self.RID)
            st = leg.get("tSuccessPushMs")
            fomo_status(self.RID, "success", fill)
            # v10.26: the status poll is a diagnostic; a fully gated Relay WS success with the
            # fill hash replaces it (was: "earliest adopted observation wins").
            self.assertGreaterEqual(leg.get("tSuccessPushMs"), st)
            self.assertEqual(leg["successEvidence"]["observedAtMs"], leg.get("tSuccessPushMs"))
            self.assertEqual(leg["successEvidence"]["channel"], "request.status.updated")
            self.assertEqual(leg.get("txHash"), fill, "a later gated WS frame may still supply the exact hash")
        fresh()
        run = "run-fomo-status-closed"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._rh_leg(run, dest=4663)
            f = self._status_request(self.RID)
            A.STORE.mark_close(run)
            self._status_response(f)
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertEqual(A.STORE.diag.get("fomoStatusWindowClosed"), 1)

    # ── v10.26 review fix: only the Relay WS success is a push signal; a status adoption yields to it ──

    FILL = "0x" + "12" * 32
    OTHER = "0x" + "9b" * 32
    _SUCCESS_FIELDS = ("tSuccessPushMs", "wsSha", "successEvidence", "successAnchorKeys",
                       "txHash", "chain", "receiptPolling", "_fomoStatus")

    @classmethod
    def _snap(cls, leg):
        return json.loads(json.dumps({k: leg.get(k) for k in cls._SUCCESS_FIELDS}))

    @staticmethod
    def _settle(polls, n):
        deadline = time.monotonic() + 2.0
        while len(polls) < n and time.monotonic() < deadline:
            time.sleep(0.01)
        time.sleep(0.05)  # room for any unexpected extra poller thread

    @staticmethod
    def _ws_events(run):
        return [e for e in A.STORE.events[run] if e.get("kind") == "ws_success"]

    def _status_adopted_leg(self, run, polls):
        leg = self._rh_leg(run, dest=4663)
        self._poll(self.RID)
        self.assertEqual(leg["successEvidence"]["channel"], "fomo-status-http")
        self.assertIsNone(leg.get("txHash"))
        self.assertEqual(polls, [])
        return leg

    def test_v1026_valid_ws_success_replaces_status_adoption(self):
        # Reference: what the WS branch writes for a first success on an identical leg.
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            ref = self._rh_leg("run-fomo-ws-reference", dest=4663)
            fomo_status(self.RID, "success", self.FILL)
            ref_ev = json.loads(json.dumps(ref["successEvidence"]))
            ref_keys = list(ref["successAnchorKeys"])
        fresh()
        run = "run-fomo-status-then-ws"
        polls = []
        with patch.object(A, "_poll_receipt", lambda *a, **k: polls.append(a[3])):
            leg = self._status_adopted_leg(run, polls)
            st, st_sha = leg["tSuccessPushMs"], leg["wsSha"]
            fomo_status(self.RID, "success", self.FILL)
            self._settle(polls, 1)
            ws_t = leg["tSuccessPushMs"]
            self.assertGreaterEqual(ws_t, st)
            self.assertNotEqual(leg["wsSha"], st_sha, "wsSha is the Relay frame's, not the status body's")
            ev = leg["successEvidence"]
            self.assertEqual(ev["channel"], "request.status.updated")
            self.assertEqual(ev["txHash"], self.FILL)
            self.assertEqual(ev["observedAtMs"], ws_t)
            self.assertEqual(ev["frameSha"], leg["wsSha"])
            self.assertNotIn("correlation", ev, "no status evidence field survives the replacement")
            self.assertNotIn("requestObservedAtMs", ev)
            strip = lambda e: {k: v for k, v in e.items() if k not in ("observedAtMs", "frameSha")}
            self.assertEqual(strip(ev), strip(ref_ev), "same evidence as a first WS success")
            self.assertEqual(leg["successAnchorKeys"], ref_keys)
            self.assertEqual(leg["successAnchorKeys"], ["orderId"])
            self.assertEqual(leg["txHash"], self.FILL)
            self.assertEqual(leg["chain"], "robinhood")
            self.assertEqual(polls, [self.FILL], "receipt poll claimed once, with the WS fill hash")
            self.assertEqual(leg["_fomoStatus"], {"fomoStatusAdopted": 1, "fomoStatusReplacedByWs": 1})
            self.assertEqual(A.STORE.diag.get("fomoStatusAdopted"), 1)
            self.assertEqual(A.STORE.run_diag[run].get("fomoStatusAdopted"), 1)
            self.assertEqual(A.STORE.diag.get("fomoStatusReplacedByWs"), 1)
            self.assertEqual(A.STORE.run_diag[run].get("fomoStatusReplacedByWs"), 1)
            self.assertTrue(leg["_relayWs"]["successAdopted"])
            self.assertEqual(A.STORE.diag.get("relayWs.successAdopted"), 1)
            self.assertEqual(len(self._ws_events(run)), 1)
            self.assertEqual([e["kind"] for e in A.STORE.events[run]].count("fomo_status_success"), 1)
            # The replacing WS success is now frozen like any first WS success.
            fomo_status(self.RID, "success", self.FILL)
            self._poll(self.RID)
            self._settle(polls, 2)
            self.assertEqual(leg["tSuccessPushMs"], ws_t)
            self.assertEqual(polls, [self.FILL])
            self.assertEqual(len(self._ws_events(run)), 1)
            self.assertEqual(A.STORE.diag.get("relayWs.successAdopted"), 1)
            self.assertEqual(leg["_fomoStatus"], {
                "fomoStatusAdopted": 1, "fomoStatusReplacedByWs": 1, "fomoStatusAfterSuccess": 1,
            })
            A.STORE.mark_close(run)
        tl = A.STORE.timeline(run, full=True)
        out = [l for l in tl["legs"] if l.get("anchorRole") == "order"]
        self.assertEqual(len(out), 1)
        out = out[0]
        self.assertEqual(out["evidence"]["success"]["channel"], "request.status.updated")
        self.assertEqual(out["evidence"]["success"]["txHash"], self.FILL)
        self.assertEqual(out["txHash"], self.FILL)
        self.assertEqual(out["evidence"]["successAnchorKeys"], ["orderId"])
        self.assertEqual(out["tSuccessPushMs"], ws_t)
        self.assertAlmostEqual(out["hkL1aMs"], out["tSuccessPushMs"] - out["tOrderOutMs"], places=0)
        self.assertEqual(out["evidence"]["fomoStatus"], {
            "fomoStatusAdopted": 1, "fomoStatusReplacedByWs": 1, "fomoStatusAfterSuccess": 1,
        })
        self.assertEqual(tl["diag"].get("fomoStatusReplacedByWs"), 1)
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})

    def test_v1026_ws_success_without_hash_or_failing_gate_keeps_status(self):
        cases = {
            "no-hash": ("fill-hash-invalid", lambda: fomo_status(self.RID, "success", None)),
            "solana-shaped-hash": ("fill-hash-invalid", lambda: fomo_status(self.RID, "success", "5" * 88)),
            "stale-published-at": ("published-at-stale", lambda: fomo_status(self.RID, "success", self.FILL, published_at=0)),
            "wrong-destination": ("destination-chain", lambda: fomo_status(self.RID, "success", self.FILL, destination=792703809)),
            "not-success": ("status-not-success", lambda: fomo_status(self.RID, "pending", self.FILL)),
        }
        for name, (gate, act) in cases.items():
            polls = []
            with self.subTest(name=name), patch.object(A, "_poll_receipt", lambda *a, **k: polls.append(a[3])):
                fresh()
                run = "run-fomo-status-ws-gate-" + name
                leg = self._status_adopted_leg(run, polls)
                before = self._snap(leg)
                act()
                self._settle(polls, 0)
                self.assertEqual(self._snap(leg), before)
                self.assertEqual(leg["_relayWs"]["successGateFail"], {gate: 1}, "frame reached the WS gate and failed it")
                self.assertEqual(polls, [])
                self.assertEqual(self._ws_events(run), [])
                self.assertIsNone(A.STORE.diag.get("fomoStatusReplacedByWs"))

    def test_v1026_ws_success_for_other_order_keeps_status(self):
        polls = []
        run = "run-fomo-status-ws-other-order"
        with patch.object(A, "_poll_receipt", lambda *a, **k: polls.append(a[3])):
            leg = self._status_adopted_leg(run, polls)
            before = self._snap(leg)
            fomo_status(self.OTHER, "success", self.FILL)
            self._settle(polls, 0)
            self.assertEqual(self._snap(leg), before)
            self.assertEqual((leg.get("_relayWs") or {}).get("routed", 0), 0, "another order's frame never routes here")
            self.assertEqual(polls, [])
            self.assertEqual(self._ws_events(run), [])
            self.assertIsNone(A.STORE.diag.get("fomoStatusReplacedByWs"))

    def test_v1026_ws_first_then_status_still_counts_after_success(self):
        polls = []
        run = "run-fomo-ws-then-status"
        with patch.object(A, "_poll_receipt", lambda *a, **k: polls.append(a[3])):
            leg = self._rh_leg(run, dest=4663)
            fomo_status(self.RID, "success", self.FILL)
            self._settle(polls, 1)
            before = self._snap(leg)
            self.assertEqual(before["successEvidence"]["channel"], "request.status.updated")
            self._poll(self.RID)
            self._settle(polls, 1)
            after = self._snap(leg)
            self.assertEqual(after.pop("_fomoStatus"), {"fomoStatusAfterSuccess": 1})
            before.pop("_fomoStatus")
            self.assertEqual(after, before)
            self.assertEqual(A.STORE.diag.get("fomoStatusAfterSuccess"), 1)
            self.assertIsNone(A.STORE.diag.get("fomoStatusAdopted"))
            self.assertIsNone(A.STORE.diag.get("fomoStatusReplacedByWs"))
            self.assertEqual(polls, [self.FILL])
            self.assertEqual(len(self._ws_events(run)), 1)

    def test_v1026_second_ws_success_never_replaces_first(self):
        fill2 = "0x" + "34" * 32
        for name in ("ws-first", "status-then-ws"):
            polls = []
            with self.subTest(name=name), patch.object(A, "_poll_receipt", lambda *a, **k: polls.append(a[3])):
                fresh()
                run = "run-fomo-second-ws-" + name
                if name == "ws-first":
                    leg = self._rh_leg(run, dest=4663)
                else:
                    leg = self._status_adopted_leg(run, polls)
                fomo_status(self.RID, "success", self.FILL)
                self._settle(polls, 1)
                before = self._snap(leg)
                self.assertEqual(before["successEvidence"]["channel"], "request.status.updated")
                fomo_status(self.RID, "success", self.FILL)  # same order, same fill, later frame
                fomo_status(self.RID, "success", fill2)  # same order, conflicting fill
                self._settle(polls, 1)
                self.assertEqual(self._snap(leg), before, "first WS success stays frozen")
                self.assertEqual(A.STORE.diag.get("wsFrameLegConflict"), 1)
                self.assertEqual(polls, [self.FILL])
                self.assertEqual(len(self._ws_events(run)), 1)
                self.assertEqual(A.STORE.diag.get("fomoStatusReplacedByWs"), None if name == "ws-first" else 1)

    def test_v1026_swaps_rest_adoption_unchanged_by_ws_success(self):
        """Out of scope, behaviour as before: a Relay id frozen onto a `fomo-swaps-rest` leg after
        its adoption routes a Relay success there, and the existing leg-conflict gate rejects it."""
        polls = []
        run = "run-fomo-swaps-then-ws"
        manifest = {"version": 1, "runId": run, "rounds": 1,
                    "legs": [{"platform": "fomo", "chain": "solana", "rounds": 1}]}
        old = fomo_swap_row({"id": "old-swap-0000-0000-0000-000000000001", "signature": "4" * 88,
                             "createdAt": "2020-01-01T00:00:00.000Z"})
        with patch.object(A, "_poll_receipt", lambda *a, **k: polls.append(a[3])):
            A.STORE.mark_open(run, manifest=manifest)
            fomo_swaps([old])
            self._preview(self.RID, 4663)
            fomo_sign()
            fomo_execution()
            fomo_swaps([old, fomo_swap_row()])
            self._settle(polls, 1)
            leg = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"][0]
            self.assertEqual(leg["successEvidence"]["channel"], "fomo-swaps-rest")
            fomo_subscribe(self.RID)
            self.assertEqual((leg.get("_anchor") or {}).get("orderId"), self.RID)
            before = self._snap(leg)
            fomo_status(self.RID, "success", self.FILL)
            self._settle(polls, 1)
            self.assertEqual(self._snap(leg), before)
            self.assertEqual(before["successEvidence"]["channel"], "fomo-swaps-rest")
            self.assertEqual(before["txHash"], FOMO_TEST_SIG)
            self.assertEqual(before["chain"], "solana")
            self.assertEqual(leg["_relayWs"].get("routed"), 1, "the frame routed to the leg")
            self.assertEqual(A.STORE.diag.get("wsFrameLegConflict"), 1, "rejected by the existing leg-conflict gate")
            self.assertEqual(polls, [FOMO_TEST_SIG])
            self.assertEqual(self._ws_events(run), [])
            self.assertIsNone(A.STORE.diag.get("fomoStatusReplacedByWs"))

    def test_v1026_closed_window_or_vetoed_leg_keeps_status(self):
        for name in ("window-closed", "anchor-veto"):
            polls = []
            with self.subTest(name=name), patch.object(A, "_poll_receipt", lambda *a, **k: polls.append(a[3])):
                fresh()
                run = "run-fomo-status-then-ws-" + name
                leg = self._status_adopted_leg(run, polls)
                if name == "window-closed":
                    A.STORE.mark_close(run)
                    self.assertTrue(leg.get("windowClosed"))
                else:
                    fomo_subscribe(self.OTHER)  # a second, different execution subscribe vetoes the leg
                    self.assertTrue(leg.get("_anchorVeto"))
                before = self._snap(leg)
                fomo_status(self.RID, "success", self.FILL)
                self._settle(polls, 0)
                self.assertEqual(self._snap(leg), before)
                self.assertEqual(before["successEvidence"]["channel"], "fomo-status-http")
                self.assertEqual(polls, [])
                self.assertEqual(self._ws_events(run), [])
                self.assertIsNone(A.STORE.diag.get("fomoStatusReplacedByWs"))
                if name == "anchor-veto":
                    self.assertEqual(A.STORE.diag.get("wsFrameAnchorVeto"), 1)

    def test_v1026_fill_hash_claimed_by_other_leg_keeps_status(self):
        """Cross-leg dedup: a gated Relay success whose fill hash another leg of the run already
        holds does not land the hash on this leg, so it cannot replace the status adoption."""
        rid_b = self.OTHER
        polls = []
        run = "run-fomo-status-ws-claimed-hash"
        with patch.object(A, "_poll_receipt", lambda *a, **k: polls.append(a[3])):
            A.STORE.mark_open(run, manifest=self._manifest(run, rounds=2))
            self._preview(self.RID, 4663)
            fomo_sign()
            fomo_execution()
            fomo_subscribe(self.RID)
            fomo_status(self.RID, "success", self.FILL)
            self._settle(polls, 1)
            execs = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"]
            self.assertEqual(len(execs), 1)
            leg_a = execs[0]
            self.assertEqual(leg_a["txHash"], self.FILL)
            leg_a["_fomoLastTransportMs"] -= A.FOMO_EXECUTION_FANOUT_MS + 1
            self._preview(rid_b, 4663)
            fomo_sign()
            fomo_execution()
            fomo_subscribe(rid_b)
            execs = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"]
            self.assertEqual(len(execs), 2)
            leg_b = execs[1]
            self._poll(rid_b)
            self.assertEqual(leg_b["successEvidence"]["channel"], "fomo-status-http")
            before = self._snap(leg_b)
            fomo_status(rid_b, "success", self.FILL)
            self._settle(polls, 1)
            self.assertEqual(leg_b["_relayWs"].get("routed"), 1, "the frame routed to leg B and passed the gate")
            self.assertEqual(leg_b["_relayWs"].get("successGateFail") or {}, {})
            self.assertEqual(self._snap(leg_b), before)
            self.assertIsNone(leg_b.get("txHash"))
            self.assertEqual(polls, [self.FILL], "only leg A polls the claimed hash")
            self.assertEqual(len(self._ws_events(run)), 1)
            self.assertIsNone(A.STORE.diag.get("fomoStatusReplacedByWs"))



class TestFomoMobulaStatusV1027(unittest.TestCase):
    """v10.27: FOMO Mobula (BSC/RH) success = the page's own toast signal, observed at HK:
    GET prod-api.fomo.family/swaps/v3/status?provider=mobula&intentId=<preview intentId>&wait=true
    (CORS preflight first, ~200 ms between attempts) → first HTTP 200 success:true +
    responseObject.status "SUCCESS". hkL1aMs = Privy share order anchor → that response hook.
    All ids are synthetic; the intent shape follows the current 7-7-3 lowercase hex schema."""

    INTENT = "a1b2c3d-4e5f607-89a"
    OTHER = "0f0f0f0-1e1e1e1-2d2"

    def setUp(self):
        fresh()

    @staticmethod
    def _manifest(run, chain="bsc", rounds=1):
        return {"version": 1, "runId": run, "rounds": rounds,
                "legs": [{"platform": "fomo", "chain": chain, "rounds": rounds}]}

    @staticmethod
    def _preview(intent, dest=56):
        f = FakeFlow("prod-api.fomo.family", "/swaps/v3", "POST", resp_body=json.dumps({
            "success": True, "statusCode": 200,
            "responseObject": {
                "source": "mobula", "originChainType": "SOLANA", "tradeInfo": {"provider": "SYNTHETIC"},
                "mobulaSwap": {"intentId": intent, "originNetworkId": 1399811149,
                               "destinationNetworkId": dest, "deposit": {"type": "SOLANA", "tx": "c3ludGhldGljLXR4"}},
            },
        }))
        A.addons[0].request(f)
        A.addons[0].response(f)

    @staticmethod
    def _status_request(intent, method="GET", query=None):
        q = query if query is not None else f"provider=mobula&intentId={intent}&wait=true"
        f = FakeFlow("prod-api.fomo.family", "/swaps/v3/status?" + q, method)
        A.addons[0].request(f)
        return f

    @staticmethod
    def _status_response(f, state="SUCCESS", code=200, raw=None, success=True):
        f.response = FakeResp(
            raw if raw is not None else json.dumps({
                "success": success, "message": "synthetic-message-not-retained",
                "responseObject": {"status": state}, "statusCode": 200,
            }),
            code,
        )
        A.addons[0].response(f)

    def _poll(self, intent, hold_s=0.0, **kw):
        f = self._status_request(intent)
        if hold_s:
            time.sleep(hold_s)  # wait=true: the server holds the GET before answering
        self._status_response(f, **kw)
        return f

    def _exec_leg(self, run, dest=56, chain="bsc", sign=True):
        A.STORE.mark_open(run, manifest=self._manifest(run, chain))
        self._preview(self.INTENT, dest)
        if sign:
            fomo_sign()
        fomo_execution()
        legs = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"]
        self.assertEqual(len(legs), 1)
        return legs[0]

    @staticmethod
    def _order_out(tl):
        out = [l for l in tl["legs"] if l.get("anchorRole") == "order"]
        assert len(out) == 1, out
        return out[0]

    def test_parsers_follow_the_page_shape(self):
        ok = f"/swaps/v3/status?provider=mobula&intentId={self.INTENT}&wait=true"
        self.assertEqual(A._fomo_mobula_status_request("prod-api.fomo.family", ok, "GET"),
                         {"intentId": self.INTENT, "wait": True})
        self.assertEqual(A._fomo_mobula_status_request("prod-api.fomo.family", ok, "OPTIONS"), {"preflight": True})
        self.assertEqual(A._fomo_mobula_status_request("prod-api.fomo.family", ok, "POST"), {"invalid": "method"})
        for path in (
            f"/swaps/v3/status?provider=mobula&intentId={self.INTENT}",
            f"/swaps/v3/status?provider=relay&intentId={self.INTENT}&wait=true",
            f"/swaps/v3/status?provider=mobula&intentId={self.INTENT}&wait=true&x=1",
            f"/swaps/v3/status?provider=mobula&intentId={self.INTENT}&intentId={self.INTENT}&wait=true",
            "/swaps/v3/status?provider=mobula&intentId=0x" + "ab" * 32 + "&wait=true",
            f"/swaps/v3/status?provider=mobula&intentId={self.INTENT.upper()}&wait=true",
            "/swaps/v3/status",
        ):
            self.assertEqual(A._fomo_mobula_status_request("prod-api.fomo.family", path, "GET"), {"invalid": "query"}, path)
        self.assertIsNone(A._fomo_mobula_status_request("evil.example", ok, "GET"))
        self.assertIsNone(A._fomo_mobula_status_request("prod-api.fomo.family", "/swaps/v3", "POST"))
        self.assertIsNone(A._fomo_mobula_status_request("prod-api.fomo.family", "/swaps/v2/status?relaySwapId=0x" + "9a" * 32, "GET"))
        self.assertIsNone(A._fomo_status_request("prod-api.fomo.family", ok, "GET"), "v2 parser unchanged")
        body = lambda state, success=True: json.dumps({"success": success, "responseObject": {"status": state}})
        self.assertEqual(A._fomo_mobula_status_verdict(200, body("SUCCESS")), ("success", None))
        self.assertEqual(A._fomo_mobula_status_verdict(200, body("FAILED")), ("failed", "state-failed"))
        self.assertEqual(A._fomo_mobula_status_verdict(200, body("PENDING")), ("pending", "state-pending"))
        self.assertEqual(A._fomo_mobula_status_verdict(200, body("success")), ("pending", "state-pending"), "case as the page checks")
        self.assertEqual(A._fomo_mobula_status_verdict(200, body("SUCCESS", success=False)), ("reject", "envelope-not-success"))
        self.assertEqual(A._fomo_mobula_status_verdict(204, ""), ("reject", "http-status"))
        self.assertEqual(A._fomo_mobula_status_verdict(200, "<html>"), ("reject", "not-json"))
        self.assertEqual(A._fomo_mobula_status_verdict(200, json.dumps({"success": True})), ("reject", "state-missing"))

    def test_realistic_flow_freezes_first_success_and_pushes_order_to_success(self):
        run = "run-fomo-mobula-status"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run)
            self.assertTrue(leg.get("pendingBind"), "chain unknown until the Mobula success proves it")
            pre = self._status_request(self.INTENT, method="OPTIONS")
            self._status_response(pre, code=204, raw="")
            self._poll(self.INTENT, hold_s=0.03, state="PENDING")
            self._poll(self.INTENT, state="PENDING")
            self.assertIsNone(leg.get("tSuccessPushMs"))
            f = self._status_request(self.INTENT)
            t_req = f.metadata["speedex_fomo_mobula_status"]["tReq"]
            time.sleep(0.03)
            self._status_response(f)
            first = leg.get("tSuccessPushMs")
            self.assertIsNotNone(first)
            self.assertGreaterEqual(first - t_req, 25, "response hook time includes the server hold")
            self._poll(self.INTENT)  # late duplicate SUCCESS
            self.assertEqual(leg.get("tSuccessPushMs"), first, "first observation frozen")
            self.assertIsNone(leg.get("txHash"))
            A.STORE.mark_close(run)
        tl = A.STORE.timeline(run, full=True)
        out = self._order_out(tl)
        self.assertEqual(out["chain"], "bsc")
        self.assertFalse(out["unbound"])
        self.assertFalse(out["pendingBind"])
        self.assertEqual(out["orderRequestSource"], "fomo-privy-sign")
        self.assertIsNone(out["orderAnchorMissing"])
        self.assertLess(out["tOrderOutMs"], out["tExecutionTransportMs"] + 1e-9)
        self.assertEqual(out["tSuccessPushMs"], first)
        self.assertAlmostEqual(out["hkL1aMs"], first - out["tOrderOutMs"], places=0)
        self.assertIsNone(out["hkL3Ms"])
        self.assertEqual(out["incomplete"], "no-receipt-observed")
        self.assertIsNone(out["txHash"])
        self.assertIsNone(out["orderId"], "intentId never becomes the order/Relay anchor")
        self.assertEqual(out["mobulaIntentId"], self.INTENT, "full=1 only: EU round-binding key")
        self.assertIsNone(self._order_out(A.STORE.timeline(run))["mobulaIntentId"], "default timeline hides it")
        success = out["evidence"]["success"]
        self.assertEqual(success, {
            "version": 1, "platform": "fomo", "channel": "fomo-mobula-status-http", "status": "success",
            "txHash": None, "txDigest": None, "matchedKeys": ["intentId"],
            "correlation": "status-query-intentId+preview-candidate",
            "observedAtMs": first, "requestObservedAtMs": t_req, "frameSha": out["evidence"]["wsFrameSha"],
        })
        self.assertEqual(out["evidence"]["successAnchorKeys"], ["intentId"])
        ms = out["evidence"]["fomoMobulaStatus"]
        self.assertTrue(ms["candidate"])
        self.assertTrue(ms["bound"])
        self.assertIsNone(ms["bindMissing"])
        self.assertEqual(ms["statusRequests"], 4)
        self.assertEqual(ms["responses"], 4)
        self.assertEqual(ms["pending"], 2)
        self.assertEqual(ms["afterSuccess"], 1)
        self.assertLessEqual(ms["firstRequestMs"], t_req)
        self.assertGreaterEqual(ms["firstRequestMs"], out["tExecutionTransportMs"])
        self.assertEqual(ms["firstSuccessResponseMs"], first)
        self.assertEqual(ms["successRequestMs"], t_req)
        self.assertAlmostEqual(ms["successHeldMs"], first - t_req, places=0)
        self.assertGreaterEqual(ms["maxHeldMs"], 25)
        self.assertIsNone(ms["failedAtMs"])
        self.assertEqual(ms["l3MissingReason"], "mobula-status-no-fill-hash")
        self.assertEqual(tl["counts"], {"requested": 1, "attempted": 1, "observed": 1, "unbound": 0})
        d = A.STORE.diag
        self.assertEqual(d.get("fomoMobulaStatusPreflight"), 1)
        self.assertEqual(d.get("fomoMobulaStatusRequest"), 4)
        self.assertEqual(d.get("fomoMobulaStatusBound"), 1)
        self.assertEqual(d.get("fomoMobulaStatusRequestRouted"), 3)
        self.assertEqual(d.get("fomoMobulaStatusPending"), 2)
        self.assertEqual(d.get("fomoMobulaStatusAdopted"), 1)
        self.assertEqual(d.get("fomoMobulaStatusAfterSuccess"), 1)
        self.assertEqual(d.get("fomoMobulaPreviewIntent"), 1)
        self.assertIsNone(d.get("fomoMobulaStatusReject.http-status"), "preflight is not a status response")
        self.assertIsNone(d.get("fomoStatusRequest"), "v2 counters untouched")
        kinds = [e["kind"] for e in A.STORE.events[run]]
        self.assertEqual(kinds.count("fomo_mobula_status_success"), 1)
        self.assertEqual(kinds.count("fomo_mobula_status_bound"), 1)
        tl_hidden = json.loads(json.dumps(tl))
        for l in tl_hidden["legs"]:
            l.pop("mobulaIntentId", None)
        dump = json.dumps({"tl": tl_hidden, "pub": A.STORE.timeline(run), "events": A.STORE.events,
                           "diag": A.STORE.diag, "runDiag": A.STORE.run_diag}, default=str)
        for secret in (self.INTENT, "synthetic-message-not-retained", FOMO_TEST_PRIVY_WALLET,
                       "synthetic-share-body-not-retained", "intentId="):
            self.assertNotIn(secret, dump)

    def test_wrong_intent_is_not_bound(self):
        run = "run-fomo-mobula-mismatch"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run)
            self._poll(self.OTHER)
            self.assertIsNone(leg.get("tSuccessPushMs"))
            A.STORE.mark_close(run)
        out = self._order_out(A.STORE.timeline(run))
        self.assertIsNone(out["hkL1aMs"])
        self.assertEqual(out["incomplete"], "no-success-observed")
        ms = out["evidence"]["fomoMobulaStatus"]
        self.assertIsNone(A.STORE.timeline(run, full=True)["legs"][[l.get("anchorRole") for l in A.STORE.timeline(run, full=True)["legs"]].index("order")]["mobulaIntentId"], "unbound legs never expose the candidate")
        self.assertFalse(ms["bound"])
        self.assertEqual(ms["bindMissing"], "intent-mismatch")
        self.assertEqual(ms["intentMismatch"], 1)
        self.assertEqual(A.STORE.diag.get("fomoMobulaStatusIntentMismatch"), 1)
        self.assertEqual(A.STORE.diag.get("fomoMobulaStatusRespUnbound"), 1)
        self.assertIsNone(A.STORE.diag.get("fomoMobulaStatusAdopted"))

    def test_post_execution_requote_does_not_rebind(self):
        run = "run-fomo-mobula-requote"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run)
            self._preview(self.OTHER)  # page re-quotes after the buy
            self._poll(self.OTHER)
            self.assertIsNone(leg.get("tSuccessPushMs"), "latest-after-execution preview is not this leg's candidate")
            self._poll(self.INTENT)
            self.assertIsNotNone(leg.get("tSuccessPushMs"))
            self.assertEqual(leg["successEvidence"]["channel"], "fomo-mobula-status-http")

    def test_failed_records_failure_and_blocks_later_success(self):
        run = "run-fomo-mobula-failed"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run)
            self._poll(self.INTENT, state="PENDING")
            self._poll(self.INTENT, state="FAILED")
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self._poll(self.INTENT)
            self.assertIsNone(leg.get("tSuccessPushMs"), "FAILED ends the page loop; no later success")
            A.STORE.mark_close(run)
        tl = A.STORE.timeline(run)
        out = [l for l in tl["legs"] if l.get("orderRequestSource") == "fomo-privy-sign"][0]
        self.assertIsNone(out["hkL1aMs"])
        self.assertIsNone(out["evidence"]["success"])
        self.assertEqual(out["incomplete"], "mobula-status-failed")
        ms = out["evidence"]["fomoMobulaStatus"]
        self.assertIsNotNone(ms["failedAtMs"])
        self.assertGreaterEqual(ms["failedAtMs"], ms["failedRequestMs"])
        self.assertEqual(ms["afterFailed"], 1)
        self.assertIsNone(ms["l3MissingReason"])
        self.assertEqual(A.STORE.diag.get("fomoMobulaStatusFailed"), 1)
        self.assertEqual([e["kind"] for e in A.STORE.events[run]].count("fomo_mobula_status_failed"), 1)

    def test_status_before_execution_is_not_bound(self):
        run = "run-fomo-mobula-early"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run))
            self._preview(self.INTENT)
            fomo_sign()
            self._poll(self.INTENT)  # before any execution transport
            self.assertEqual(A.STORE.diag.get("fomoMobulaStatusNoExecutionLeg"), 1)
            fomo_execution()
            leg = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"][0]
            self.assertIsNone(leg.get("tSuccessPushMs"), "an earlier SUCCESS response is never replayed")
            self.assertFalse(leg["_fomoMobula"]["bound"])
            self._poll(self.INTENT)  # first GET after the transport binds
            self.assertTrue(leg["_fomoMobula"]["bound"])
            self.assertIsNotNone(leg.get("tSuccessPushMs"))
            self.assertGreaterEqual(leg["_fomoMobula"]["firstRequestMs"], leg["tOrderOutMs"])

    def test_missing_order_anchor_keeps_push_missing(self):
        run = "run-fomo-mobula-nosign"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run, sign=False)
            self._poll(self.INTENT)
            self.assertIsNotNone(leg.get("tSuccessPushMs"))
            A.STORE.mark_close(run)
        out = self._order_out(A.STORE.timeline(run))
        self.assertEqual(out["orderRequestSource"], "fomo-solana-execution")
        self.assertEqual(out["orderAnchorMissing"], "fomo-sign-request-missing")
        self.assertIsNone(out["hkL1aMs"], "never falls back to the execution transport")

    def test_unproven_chain_is_not_adopted(self):
        run = "run-fomo-mobula-chain"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run, dest=999)
            self._poll(self.INTENT)
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertEqual(A.STORE.diag.get("fomoMobulaStatusChainUnproven"), 1)
            self.assertEqual(leg["_fomoMobula"]["chainUnproven"], 1)

    def test_robinhood_destination_binds_robinhood_slot(self):
        run = "run-fomo-mobula-rh"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run, dest=4663, chain="robinhood")
            self._poll(self.INTENT)
            A.STORE.mark_close(run)
        out = self._order_out(A.STORE.timeline(run))
        self.assertEqual(out["chain"], "robinhood")
        self.assertFalse(out["unbound"])
        self.assertIsNotNone(out["hkL1aMs"])

    def test_two_executions_with_the_same_candidate_are_ambiguous(self):
        run = "run-fomo-mobula-ambiguous"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run, rounds=2))
            self._preview(self.INTENT)
            fomo_sign()
            fomo_execution()
            first = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"][0]
            first["_fomoLastTransportMs"] -= A.FOMO_EXECUTION_FANOUT_MS + 1
            fomo_sign()
            fomo_execution()
            execs = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"]
            self.assertEqual(len(execs), 2)
            self._poll(self.INTENT)
            for leg in execs:
                self.assertFalse(leg["_fomoMobula"]["bound"])
                self.assertEqual(leg["_fomoMobula"]["bindMissing"], "ambiguous-execution-candidate")
                self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertEqual(A.STORE.diag.get("fomoMobulaStatusAmbiguousLeg"), 1)

    def test_bound_mobula_leg_is_not_an_fsol_swaps_candidate(self):
        run = "run-fomo-mobula-swaps"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run)
            self._poll(self.INTENT, state="PENDING")
            fomo_swaps([fomo_swap_row()])  # Solana swaps poll without a pre-execution baseline
            self.assertIsNone(leg.get("incomplete"))
            self._poll(self.INTENT)
            self.assertEqual(leg["successEvidence"]["channel"], "fomo-mobula-status-http")

    def test_relay_path_and_v2_status_unchanged(self):
        rid = "0x" + "9a" * 32
        run = "run-fomo-relay-unchanged"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            A.STORE.mark_open(run, manifest=self._manifest(run, chain="robinhood"))
            TestFomoStatusHttpV1024._preview(rid, 4663)
            fomo_sign()
            fomo_execution()
            fomo_subscribe(rid)
            leg = [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"][0]
            self._poll(self.INTENT)  # a Mobula poll never touches a Relay-frozen leg
            self.assertIsNone(leg.get("tSuccessPushMs"))
            self.assertEqual(A.STORE.diag.get("fomoMobulaStatusNoExecutionLeg"), 1)
            f = TestFomoStatusHttpV1024._status_request(rid)
            TestFomoStatusHttpV1024._status_response(f)
            self.assertEqual(leg["successEvidence"]["channel"], "fomo-status-http")
            A.STORE.mark_close(run)
        out = self._order_out(A.STORE.timeline(run))
        self.assertNotIn("fomoMobulaStatus", out["evidence"])
        self.assertEqual(out["evidence"]["success"]["correlation"], "status-query-relaySwapId")

    def test_closed_window_and_invalid_shapes_are_counted_only(self):
        run = "run-fomo-mobula-closed"
        with patch.object(A, "_poll_receipt", lambda *a, **k: None):
            leg = self._exec_leg(run)
            bad = self._status_request(self.INTENT, query=f"provider=mobula&intentId={self.INTENT}")
            self._status_response(bad)
            self.assertEqual(A.STORE.diag.get("fomoMobulaStatusRequestInvalid"), 1)
            self.assertIsNone(leg.get("tSuccessPushMs"))
            f = self._status_request(self.INTENT)
            A.STORE.mark_close(run)
            self._status_response(f)
            self.assertIsNone(leg.get("tSuccessPushMs"), "late response after close is discarded")
            self.assertEqual(A.STORE.diag.get("fomoMobulaStatusWindowClosed"), 1)


def _synthetic_sol_tx(seed):
    """Synthetic legacy wire tx: compact-u16 1 · 64B signature · message bytes. Values are not real."""
    sig = bytes(((seed * 31 + i * 7) % 255) + 1 for i in range(64))
    msg = bytes([1, 0, 1, 2]) + bytes((seed + i) % 256 for i in range(96))
    raw = bytes([1]) + sig + msg
    return raw, A._b58encode(sig)


class TestFomoProviderSignatureV1028(unittest.TestCase):
    """v10.28: FOMO Solana success = the page's own signatureNotification for the exact signature the
    execution transport carried, over wss://solana-provider-primary.prod-edge.fomo.family (kit
    signatureSubscribe, commitment confirmed). Bodies follow FOMO's swaps-v2 bundle; all values synthetic."""

    def setUp(self):
        fresh()
        self.raw, self.sig = _synthetic_sol_tx(3)
        self.b64 = __import__("base64").b64encode(self.raw).decode()
        self.raw2, self.sig2 = _synthetic_sol_tx(9)
        self.b64_2 = __import__("base64").b64encode(self.raw2).decode()
        self.receipts = []
        p = patch.object(A, "_poll_receipt", lambda *a, **k: self.receipts.append((a[2], a[3])))
        p.start()
        self.addCleanup(p.stop)

    TIP = "c3ludGhldGljLXRpcC10eA=="

    def bodies(self, b64):
        rpc = lambda method, params: json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        return {
            "solana-jito-web": ("mainnet.hudson.jito.wtf", "/api/v1/sendTransactionWeb?mev_protection_default=true", b64),
            "solana-jito-bundle": ("mainnet.block-engine.jito.wtf", "/api/v1/bundles?uuid=synthetic",
                                   rpc("sendBundle", [[b64, self.TIP], {"encoding": "base64"}])),
            "solana-helius-submit": ("sender.helius-rpc.com", "/fast?api-key=synthetic&rebate_address=synthetic",
                                     rpc("sendTransaction", [b64, {"encoding": "base64", "skipPreflight": True}])),
            "solana-circular-submit": ("cashback.circular.fi", "/transactions?api-key=synthetic",
                                       rpc("sendTransaction", [b64, {"forward": False, "cashbackAddress": "FxCash" + "2" * 38}])),
            "solana-lamport-submit": ("sender.lamport.dev", "/synthetic-opaque-route", b64),
            "solana-fomo-rpc-submit": ("solana-provider-3.prod-edge.fomo.family", "/",
                                       json.dumps({"id": "0", "jsonrpc": "2.0", "method": "sendTransaction", "params": [
                                           b64, {"encoding": "base64", "skipPreflight": True, "maxRetries": 0,
                                                 "preflightCommitment": "confirmed"}]})),
        }

    def send(self, kind, b64=None):
        host, path, body = self.bodies(b64 or self.b64)[kind]
        return fomo_execution(host=host, path=path, body=body)

    @staticmethod
    def manifest(run):
        return {"version": 1, "runId": run, "rounds": 1, "legs": [{"platform": "fomo", "chain": "solana", "rounds": 1}]}

    def open_buy(self, run, source="solana"):
        A.STORE.mark_open(run, manifest=self.manifest(run))
        if source == "relay":
            fomo_preview(relay="0x" + "9a" * 32)
        else:
            fomo_preview(source=source)
        fomo_sign()

    def exec_legs(self, run):
        return [l for l in A.STORE.legs[run] if l.get("orderRequestSource") == "fomo-solana-execution"]

    class Ws:
        def __init__(self):
            self.f = FakeFlow(A.FOMO_PROVIDER_WS_HOST, "/?token=synthetic-token-not-read", "GET")
            self.n = 0

        def push(self, obj, from_client=False):
            self.f.websocket = types.SimpleNamespace(messages=[FakeWSMsg(json.dumps(obj), from_client)])
            A.addons[0].websocket_message(self.f)

        def subscribe(self, sig, sub_id=42):
            rid = str(self.n)
            self.n += 1
            self.push({"id": rid, "jsonrpc": "2.0", "method": "signatureSubscribe",
                       "params": [sig, {"commitment": "confirmed"}]}, from_client=True)
            self.push({"jsonrpc": "2.0", "result": sub_id, "id": rid})

        def notify(self, sub_id=42, err=None):
            self.push({"jsonrpc": "2.0", "method": "signatureNotification",
                       "params": {"result": {"context": {"slot": 123}, "value": {"err": err}}, "subscription": sub_id}})

    def test_formats_confirmed_from_bundle(self):
        for kind, (host, path, body) in self.bodies(self.b64).items():
            self.assertEqual(A._fomo_exec_tx_sig(kind, body), (self.sig, "derived"), kind)
        rpc = lambda m, p: json.dumps({"jsonrpc": "2.0", "id": 1, "method": m, "params": p})
        b58 = A._b58encode(self.raw)
        self.assertEqual(A._b58decode(b58), self.raw)
        cases = [
            ("solana-helius-submit", rpc("sendTransaction", [b58, {"encoding": "base58"}]), (self.sig, "derived")),
            ("solana-helius-submit", rpc("sendTransaction", [self.b64]), (None, "encoding-unconfirmed")),
            ("solana-fomo-rpc-submit", rpc("sendTransaction", [self.b64, {"encoding": "json"}]), (None, "encoding-unconfirmed")),
            ("solana-jito-bundle", rpc("sendTransaction", [self.b64, {"encoding": "base64"}]), (None, "method-unconfirmed")),
            ("solana-jito-bundle", rpc("sendBundle", [self.b64, {"encoding": "base64"}]), (None, "params-shape")),
            ("solana-jito-bundle", rpc("sendBundle", [[self.b64] * 6, {"encoding": "base64"}]), (None, "params-shape")),
            ("solana-fomo-rpc-submit", json.dumps([json.loads(rpc("sendTransaction", [self.b64, {"encoding": "base64"}]))]),
             (None, "batch-unconfirmed")),
            ("solana-jito-web", rpc("sendTransaction", [self.b64]), (None, "not-raw-base64")),
            ("solana-jito-web", "", (None, "body-missing")),
            ("solana-lamport-submit", "not base64!", (None, "decode-failed")),
            ("solana-circular-submit", "<html>", (None, "not-json-rpc")),
        ]
        for kind, body, want in cases:
            self.assertEqual(A._fomo_exec_tx_sig(kind, body), want, (kind, body[:40]))

    def test_each_transport_ws_success_with_hk_l1a_and_receipt(self):
        for i, kind in enumerate(self.bodies(self.b64)):
            fresh()
            self.receipts.clear()
            run = f"run-fomo-provider-{i}"
            self.open_buy(run)
            self.send(kind)
            (leg,) = self.exec_legs(run)
            self.assertEqual(leg["_fomoExecSig"], self.sig, kind)
            ws = self.Ws()
            ws.subscribe(self.sig)
            self.assertTrue(leg["_fomoProvider"]["bound"], kind)
            self.assertIsNone(leg.get("tSuccessPushMs"), "subscribe alone is not success")
            ws.notify()
            self.assertIsNotNone(leg["tSuccessPushMs"], kind)
            self.assertEqual(self.receipts, [("solana", self.sig)], "exact signature starts the Solana receipt poll")
            ev = leg["successEvidence"]
            self.assertEqual(ev["channel"], "fomo-provider-signature-ws")
            self.assertEqual(ev["correlation"], "provider-signature-subscribe+exec-sig")
            self.assertEqual(ev["matchedKeys"], ["txHash"])
            self.assertEqual(ev["txHash"], self.sig)
            self.assertLessEqual(ev["subscribeObservedAtMs"], ev["observedAtMs"])
            full = [x for x in A.STORE.timeline(run, full=True)["legs"] if x.get("anchorRole") == "order"][0]
            pub = [x for x in A.STORE.timeline(run)["legs"] if x.get("anchorRole") == "order"][0]
            sign_t = A.STORE.fomo_signs[run]["items"][0]["t"]
            self.assertEqual(full["orderRequestSource"], "fomo-privy-sign")
            self.assertAlmostEqual(full["hkL1aMs"], round(leg["tSuccessPushMs"] - sign_t, 1), delta=0.11)
            self.assertEqual(full["chain"], "solana")
            self.assertFalse(full["pendingBind"])
            self.assertEqual(full["txHash"], self.sig)
            self.assertEqual(full["fomoExecutionSig"], self.sig)
            self.assertIsNone(pub["fomoExecutionSig"], "execution signature is full=1 only")
            self.assertNotEqual(pub["evidence"]["success"]["txHash"], self.sig)
            self.assertEqual(pub["evidence"]["fomoExecSig"]["transports"], [{"transport": kind, "sigDerived": True, "reason": "derived"}])
            self.assertEqual(A.STORE.timeline(run)["counts"]["observed"], 1)

    def test_fanout_agreement_and_disagreement(self):
        run = "run-fomo-provider-fanout"
        self.open_buy(run)
        for kind in ("solana-jito-web", "solana-helius-submit", "solana-lamport-submit"):
            self.send(kind)
        (leg,) = self.exec_legs(run)
        self.assertEqual(leg["_fomoExecSig"], self.sig)
        self.assertEqual(len(leg["_fomoExecSigDiag"]["transports"]), 3)
        fresh()
        run = "run-fomo-provider-conflict"
        self.open_buy(run)
        self.send("solana-jito-web")
        self.send("solana-helius-submit", b64=self.b64_2)
        self.send("solana-lamport-submit")
        (leg,) = self.exec_legs(run)
        self.assertIsNone(leg["_fomoExecSig"])
        self.assertTrue(leg["_fomoExecSigDiag"]["conflict"])
        self.assertEqual(A.STORE.diag.get("fomoExecSigConflict"), 1)
        ws = self.Ws()
        ws.subscribe(self.sig)
        ws.notify()
        self.assertIsNone(leg.get("tSuccessPushMs"))
        self.assertEqual(A.STORE.diag.get("fomoProviderSubscribeNoLeg"), 1)
        out = [x for x in A.STORE.timeline(run)["legs"] if x.get("anchorRole") == "order"][0]
        self.assertEqual(out["evidence"]["fomoExecSig"]["missingReason"], "fomo-exec-sig-conflict")

    def test_same_signature_after_fanout_window_folds_into_one_order(self):
        run = "run-fomo-provider-late-fallback"
        self.open_buy(run)
        self.send("solana-jito-web")
        (leg,) = self.exec_legs(run)
        leg["_fomoLastTransportMs"] -= 2600  # Hudson timed out (2 s); the RPC fallback lands later
        self.send("solana-fomo-rpc-submit")
        self.assertEqual(len(self.exec_legs(run)), 1, "same tx is one order, not a second attempt")
        self.assertEqual(A.STORE.diag.get("fomoExecSigFold"), 1)
        leg["_fomoLastTransportMs"] -= 2600
        self.send("solana-fomo-rpc-submit", b64=self.b64_2)  # a different tx outside the window = new leg
        self.assertEqual(len(self.exec_legs(run)), 2)
        ws = self.Ws()
        ws.subscribe(self.sig)
        ws.notify()
        self.assertEqual(leg["successEvidence"]["channel"], "fomo-provider-signature-ws")

    def test_subscribe_for_another_signature_or_before_execution_binds_nothing(self):
        run = "run-fomo-provider-other"
        self.open_buy(run)
        ws = self.Ws()
        ws.subscribe(self.sig, sub_id=7)  # before the transport: no leg carries this signature yet
        self.send("solana-jito-web")
        (leg,) = self.exec_legs(run)
        ws.notify(sub_id=7)
        ws.subscribe(self.sig2, sub_id=8)
        ws.notify(sub_id=8)
        ws.notify(sub_id=99)  # unmapped subscription id
        self.assertIsNone(leg.get("tSuccessPushMs"))
        self.assertNotIn("_fomoProvider", leg)
        self.assertEqual(A.STORE.diag.get("fomoProviderSubscribeNoLeg"), 2)
        self.assertEqual(A.STORE.diag.get("fomoProviderNotifyUnmapped"), 1)
        self.assertEqual(self.receipts, [])

    def test_err_non_null_is_failure_evidence(self):
        run = "run-fomo-provider-failed"
        self.open_buy(run)
        self.send("solana-jito-bundle")
        (leg,) = self.exec_legs(run)
        ws = self.Ws()
        ws.subscribe(self.sig)
        ws.notify(err={"InstructionError": [2, {"Custom": 6001}]})
        ws.notify()  # a later null-err frame cannot overturn the frozen first notification
        self.assertIsNone(leg.get("tSuccessPushMs"))
        self.assertEqual(leg["incomplete"], "fomo-provider-signature-failed")
        out = [x for x in A.STORE.timeline(run)["legs"] if x.get("anchorRole") == "order"][0]
        fail = out["evidence"]["fomoProviderWs"]["failure"]
        self.assertEqual((fail["status"], fail["channel"]), ("failed", "fomo-provider-signature-ws"))
        self.assertIsNone(out["hkL1aMs"])
        self.assertEqual(A.STORE.diag.get("fomoProviderNotifyRepeat"), 1)

    def test_rest_alone_still_adopted_and_ws_replaces_it(self):
        run = "run-fomo-provider-rest"
        self.open_buy(run)
        fomo_swaps([])
        self.send("solana-jito-web")
        (leg,) = self.exec_legs(run)
        fomo_swaps([fomo_swap_row({"signature": self.sig})])
        self.assertEqual(leg["successEvidence"]["channel"], "fomo-swaps-rest")
        t_rest = leg["tSuccessPushMs"]
        ws = self.Ws()
        ws.subscribe(self.sig)
        ws.notify()
        self.assertEqual(leg["successEvidence"]["channel"], "fomo-provider-signature-ws")
        self.assertEqual(leg["_fomoProvider"]["replacedRestAtMs"], t_rest)
        self.assertEqual(A.STORE.diag.get("fomoProviderReplacedRest"), 1)
        # REST record with another signature than the execution carried → not adopted
        fresh()
        run = "run-fomo-provider-rest-conflict"
        self.open_buy(run)
        fomo_swaps([])
        self.send("solana-jito-web")
        (leg,) = self.exec_legs(run)
        fomo_swaps([fomo_swap_row({"signature": self.sig2})])
        self.assertIsNone(leg.get("tSuccessPushMs"))
        self.assertEqual(leg["incomplete"], "swap-record-sig-conflict")
        # REST without any derivable signature (opaque body) still adopts as before
        fresh()
        run = "run-fomo-provider-rest-only"
        self.open_buy(run)
        fomo_swaps([])
        fomo_execution()
        (leg,) = self.exec_legs(run)
        fomo_swaps([fomo_swap_row()])
        self.assertEqual(leg["successEvidence"]["channel"], "fomo-swaps-rest")

    def test_relay_or_mobula_route_never_takes_the_origin_signature(self):
        for source in ("relay", "mobula"):
            fresh()
            run = f"run-fomo-provider-{source}"
            self.open_buy(run, source=source)
            self.send("solana-jito-web")
            (leg,) = self.exec_legs(run)
            ws = self.Ws()
            ws.subscribe(self.sig)
            ws.notify()
            self.assertIsNone(leg.get("tSuccessPushMs"), source)
            self.assertEqual(leg["_fomoProvider"]["successGateFail"], "preview-not-solana")

    def test_status_poll_is_diagnostic_and_okx_fullnode_path_unchanged(self):
        run = "run-fomo-provider-poll"
        self.open_buy(run)
        self.send("solana-jito-web")
        f = FakeFlow(A.FOMO_PROVIDER_WS_HOST, "/", "POST", req_body=json.dumps(
            {"id": "5", "jsonrpc": "2.0", "method": "getSignatureStatuses", "params": [[self.sig]]}))
        A.addons[0].request(f)
        self.assertEqual(A.STORE.diag.get("fomoProviderStatusPoll"), 1)
        (leg,) = self.exec_legs(run)
        self.assertIsNone(leg.get("tSuccessPushMs"))
        # A FOMO provider frame never reaches the OKX chain-channel arrival path, and vice versa.
        okx = FakeFlow("www.okx.com", "/fullnode/sol/discover/ws", "GET")
        for obj, fc in (({"id": 1, "method": "signatureSubscribe", "params": [self.sig]}, True),
                        ({"id": 1, "result": 5}, False),
                        ({"method": "signatureNotification", "params": {"result": {"value": {"err": None}}, "subscription": 5}}, False)):
            okx.websocket = types.SimpleNamespace(messages=[FakeWSMsg(json.dumps(obj), fc)])
            A.addons[0].websocket_message(okx)
        self.assertIsNone(leg.get("tSuccessPushMs"), "OKX fullnode frames are not FOMO success")
        self.assertIsNone(A.STORE.diag.get("fomoProviderNotify"))
        sub = {"req": {"1": self.sig}, "subs": {}}
        fake = types.SimpleNamespace(metadata={A._SOL_SUBS_KEY: sub})
        self.assertIsNone(A._sol_fullnode_server_identity(fake, json.dumps({"id": 1, "result": 5})))
        bad = {"method": "signatureNotification", "params": {"result": {"value": {"err": {"x": 1}}}, "subscription": 5}}
        self.assertIsNone(A._sol_fullnode_server_identity(fake, json.dumps(bad)), "OKX keeps err non-null → None")
        ok = {"method": "signatureNotification", "params": {"result": {"value": {"err": None}}, "subscription": 5}}
        self.assertEqual(A._sol_fullnode_server_identity(fake, json.dumps(ok)), (self.sig, "signatureNotification"))

    def test_nothing_from_the_body_is_persisted(self):
        import base64 as _b64
        import hashlib as _h
        run = "run-fomo-provider-privacy"
        self.open_buy(run)
        bodies = self.bodies(self.b64)
        for kind in bodies:
            self.send(kind)
        ws = self.Ws()
        ws.subscribe(self.sig)
        ws.notify()
        blob = json.dumps({
            "events": A.STORE.events.get(run),
            "full": A.STORE.timeline(run, full=True),
            "public": A.STORE.timeline(run),
            "diag": dict(A.STORE.diag),
            "runDiag": dict(A.STORE.run_diag.get(run) or {}),
            "legs": [{k: v for k, v in l.items() if k not in ("_dupOf",)} for l in A.STORE.legs[run]],
        }, default=str)
        msg_b58 = A._b58encode(self.raw[65:])
        needles = [self.b64, self.b64[:24], A._b58encode(self.raw), msg_b58[:24], self.TIP]
        for kind, (_, _, body) in bodies.items():
            needles.append(_h.sha256(body.encode()).hexdigest()[:16])
            needles.append(_h.sha256(self.raw).hexdigest()[:16])
        for n in needles:
            self.assertNotIn(n, blob)
        self.assertIn(self.sig, blob, "the public first signature is the one value kept")
        for ev in A.STORE.events[run]:
            if ev.get("orderRequestSource") == "fomo-solana-execution" or ev.get("kind") == "fomo_transport_req":
                self.assertIsNone(ev.get("bodySha"))


class TestGmgnOrderMevV1049(unittest.TestCase):
    RUN = "run-gmgn-mev"
    PATH = "/mrtapi/v2/swap_batch_order"

    def setUp(self):
        self.store = fresh()
        self.store.mark_open(self.RUN)

    def _submit(self, body, path=PATH, host="gmgn.ai", method="POST"):
        text = body if isinstance(body, str) else json.dumps(body)
        flow = FakeFlow(host, path, method, req_body=text)
        A.addons[0].request(flow)
        self.assertEqual(flow.request.get_text(), text)
        self.assertEqual(flow.request.path, path)
        return flow

    @patch.object(A, "_poll_receipt", lambda *args, **kwargs: None)
    def test_interleaved_buy_sell_keep_original_request_evidence(self):
        buy = self._submit({"chain": "sol", "is_anti_mev": True, "anti_mev_mode": "normal",
                            "other": "private-body-marker"}, self.PATH + "?opaque=private-query-marker")
        sell = self._submit({"chain": "sol", "is_anti_mev": False, "anti_mev_mode": "off"},
                            "/tapi/v1/swap_batch_order")
        expected = [{"isAntiMev": True, "antiMevMode": "normal"}, {"isAntiMev": False, "antiMevMode": "off"}]
        before = self.store.timeline(self.RUN)["legs"]
        self.assertEqual([x["evidence"]["gmgnMev"] for x in before], expected)
        # A caller mutating a snapshot, a changed request or a response cannot rewrite the observation.
        before[0]["evidence"]["gmgnMev"]["isAntiMev"] = False
        for flow, side, h in ((sell, "sell", "4" * 88), (buy, "buy", "5" * 88)):
            flow.request._body = "{}"
            flow.response = FakeResp(json.dumps({"code": 0, "data": {"orderId": side, "hash": h},
                                                 "is_anti_mev": True, "anti_mev_mode": "secure"}))
            A.addons[0].response(flow)
            msg = {"channel": "tg_processed_order_info",
                   "data": [{"oi": side, "h": h, "si": side, "ch": "sol", "st": "successful"}]}
            A.addons[0].websocket_message(ws_frame("ws.gmgn.ai", json.dumps(msg)))
        self.store.mark_close(self.RUN)
        for full in (False, True):
            tl = self.store.timeline(self.RUN, full=full)
            evidence = [leg["evidence"] for leg in tl["legs"]]
            self.assertEqual([e["orderFlowId"] for e in evidence], [buy.id, sell.id])
            self.assertEqual([e["gmgnMev"] for e in evidence], expected)
            self.assertEqual([e["success"]["side"] for e in evidence], ["buy", "sell"])
            self.assertEqual(tl["counts"]["attempted"], 2)
            self.assertEqual(tl["counts"]["observed"], 2)
            self.assertEqual([x["tOrderOutMs"] for x in tl["legs"]], [x["tOrderOutMs"] for x in before])
            self.assertNotIn("private-", json.dumps(tl))
        events = list(self.store.events[self.RUN])
        self.assertNotIn("private-", json.dumps(events))
        self.assertFalse(any("gmgnMev" in e for e in events))

    def test_nullable_mode_and_explicit_values_without_inference(self):
        self._submit({"chain": "bsc", "is_anti_mev": True})
        self._submit({"chain": "bsc", "is_anti_mev": False, "anti_mev_mode": None})
        self._submit({"chain": "sol", "is_anti_mev": True, "anti_mev_mode": "secure"},
                     "/td/api/v1/swap_batch_order")
        self._submit({"chain": "sol", "is_anti_mev": True, "anti_mev_mode": "off"})
        self._submit({"chain": "sol", "is_anti_mev": True, "data": {"anti_mev_mode": "normal"}})
        tl = self.store.timeline(self.RUN)
        self.assertEqual([leg["evidence"]["gmgnMev"] for leg in tl["legs"]], [
            {"isAntiMev": True, "antiMevMode": None}, {"isAntiMev": False, "antiMevMode": None},
            {"isAntiMev": True, "antiMevMode": "secure"}, {"isAntiMev": True, "antiMevMode": "off"},
            {"isAntiMev": True, "antiMevMode": None},
        ])
        self.assertEqual(tl["counts"]["observed"], 0)

    def test_missing_invalid_or_ambiguous_evidence_is_omitted(self):
        bad = [
            "", "null", [], [{"is_anti_mev": True}], {"anti_mev_mode": "normal"},
            {"data": {"is_anti_mev": True}}, {"isAntiMev": True},
            '{"is_anti_mev":true', '{"is_anti_mev":true}{}',
            '{"is_anti_mev":false,"is_anti_mev":true}',
            r'{"is_anti_mev":true,"is_\u0061nti_mev":true}',
            '{"is_anti_mev":true,"anti_mev_mode":"off","anti_mev_mode":null}',
            '{"is_anti_mev":true,"data":{"x":1,"x":1}}',
            '{"is_anti_mev":true,"other":NaN}', '{"is_anti_mev":true,"other":Infinity}',
            {"is_anti_mev": True, "other": "x" * 262144},
            *({"is_anti_mev": value} for value in (0, 1, None, "true", "false", [], {})),
            *({"chain": "bsc", "is_anti_mev": True, "anti_mev_mode": mode}
              for mode in ("", "normal ", "NORMAL", "private-unknown-mode", 0, False, [], {})),
        ]
        for body in bad:
            self._submit(body)
        for full in (False, True):
            tl = self.store.timeline(self.RUN, full=full)
            self.assertEqual(len(tl["legs"]), len(bad))  # order observation itself remains intact
            for leg in tl["legs"]:
                self.assertNotIn("gmgnMev", leg["evidence"])
            self.assertNotIn("private-", json.dumps(tl))

    def test_only_exact_gmgn_custodial_order_route(self):
        body = {"chain": "sol", "is_anti_mev": True, "anti_mev_mode": "normal"}
        for path in ("/txproxy/v2/send_transaction", self.PATH + "_preview", self.PATH + "/other",
                     "/mrtapi/v2/pre_swap_batch_order", "/other/swap_batch_order",
                     "/quote?target=" + self.PATH):
            self._submit(body, path)
        self._submit(body, method="GET")
        self._submit(body, host="gmgn.ai.invalid")
        self._submit(body, host="sub.gmgn.ai")
        self._submit(body, "/priapi/v6/dx/trade/multi/broadcast", host="web3.okx.com")
        legs = self.store.timeline(self.RUN)["legs"]
        self.assertIn("gmgn", [leg["platform"] for leg in legs])
        self.assertIn("okx", [leg["platform"] for leg in legs])
        for leg in legs:
            self.assertNotIn("gmgnMev", leg["evidence"])

    def test_closed_and_reopened_window_cannot_adopt_inflight_evidence(self):
        self.store.mark_close(self.RUN)
        with patch.object(A, "_gmgn_order_mev") as extract:
            self._submit({"is_anti_mev": True})
            extract.assert_not_called()
        self.store.mark_open(self.RUN)
        parse = A._gmgn_order_mev

        def reopen(path, body):
            obs = parse(path, body)
            self.store.mark_close(self.RUN)
            self.store.mark_open(self.RUN)
            return obs

        with patch.object(A, "_gmgn_order_mev", side_effect=reopen):
            self._submit({"is_anti_mev": True})
        self.assertEqual(self.store.timeline(self.RUN)["legs"], [])
        self.assertFalse(self.store.events.get(self.RUN))
        self._submit({"chain": "bsc"})
        self.assertNotIn("gmgnMev", self.store.timeline(self.RUN)["legs"][0]["evidence"])


class TestGmgnSellPushV1029(unittest.TestCase):
    """v10.29: GMGN tg_(processed_)order_info entries with st=="successful" and si in {buy, sell} are
    success; successEvidence carries side (GMGN = same-entry si; OKX dexData has no side field → null).
    A sell success binds only through the existing anchor routing: only the leg whose response anchor
    (oi/h) positively matches, never a buy leg of another order. Buy legs keep the v10.28 witness + side."""

    SIG_BUY = "5" * 88
    SIG_SELL = "4" * 88
    SIG_OTHER = "3" * 88
    V1028_KEYS = {"version", "platform", "channel", "status", "txHash", "txDigest", "observedAtMs",
                  "frameSha", "matchedKeys"}

    def setUp(self):
        fresh()
        orig = A._poll_receipt
        A._poll_receipt = lambda *a, **k: None
        self.addCleanup(setattr, A, "_poll_receipt", orig)

    def _open(self, run, rounds=2):
        A.STORE.mark_open(run, manifest={"version": 1, "runId": run, "rounds": rounds,
                                         "legs": [{"platform": "gmgn", "chain": "solana", "rounds": rounds}]})

    def _order(self, oi, h, respond=True):
        f = FakeFlow("gmgn.ai", "/tapi/v1/swap_batch_order", "POST", req_body=json.dumps({"chain": "sol"}),
                     resp_body=json.dumps({"code": 0, "data": {"hash": h, "orderId": oi}}))
        A.addons[0].request(f)
        if respond:
            A.addons[0].response(f)
        return f

    def _leg(self, run, oi):
        return next(l for l in A.STORE.legs[run] if (l.get("_anchor") or {}).get("orderId") == oi)

    @staticmethod
    def _entry(oi, h, si, st="successful"):
        e = {"st": st, "si": si, "ch": "sol"}
        if oi:
            e["oi"] = oi
        if h:
            e["h"] = h
        return e

    def _frame(self, *entries, channel="tg_processed_order_info"):
        A.addons[0].websocket_message(ws_frame("ws.gmgn.ai", json.dumps({"channel": channel, "data": list(entries)})))

    def test_entries_side_and_success(self):
        frame = json.dumps({"channel": "tg_order_info", "data": [
            self._entry("o1", self.SIG_BUY, "buy"),
            self._entry("o2", self.SIG_SELL, "sell"),
            self._entry("o3", self.SIG_OTHER, "sell", st="failed"),
            self._entry("o4", self.SIG_OTHER, "BUY"),
            self._entry("o5", self.SIG_OTHER, "transfer"),
            self._entry("o6", self.SIG_OTHER, None),
            {"oi": "o7", "h": self.SIG_OTHER, "st": "successful"},
        ]})
        got = [(u["ids"]["orderId"], u["success"], u["side"]) for u in A._gmgn_ws_entries(frame)]
        self.assertEqual(got, [
            ("o1", True, "buy"), ("o2", True, "sell"), ("o3", False, "sell"),
            ("o4", False, None), ("o5", False, None), ("o6", False, None), ("o7", False, None),
        ])

    def test_buy_leg_witness_unchanged_plus_side(self):
        import hashlib
        run = "run-v1029-buy"
        self._open(run, rounds=1)
        self._order("gBuy", self.SIG_BUY)
        leg = self._leg(run, "gBuy")
        self._frame(self._entry("gBuy", self.SIG_BUY, "buy"))
        d = hashlib.sha256(self.SIG_BUY.encode()).hexdigest()
        self.assertEqual(leg["successEvidence"], {
            "version": 1, "platform": "gmgn", "channel": "tg_processed_order_info", "status": "successful",
            "txHash": self.SIG_BUY, "txDigest": "-".join(d[i:i + 16] for i in range(0, 64, 16)),
            "observedAtMs": leg["tSuccessPushMs"], "frameSha": leg["wsSha"],
            "matchedKeys": ["orderId", "txHash"], "side": "buy",
        })
        self.assertEqual(set(leg["successEvidence"]) - {"side"}, self.V1028_KEYS, "no other schema key changes")
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["observed"], 1)
        self.assertEqual(tl["legs"][0]["evidence"]["success"]["side"], "buy")
        self.assertEqual(tl["legs"][0]["evidence"]["success"]["version"], 1)
        self.assertEqual(A.STORE.timeline(run, full=True)["legs"][0]["evidence"]["success"]["side"], "buy")

    def test_sell_binds_only_to_its_anchor_leg(self):
        run = "run-v1029-pair"
        self._open(run)
        self._order("gBuy", self.SIG_BUY)
        self._order("gSell", self.SIG_SELL)
        buy, sell = self._leg(run, "gBuy"), self._leg(run, "gSell")
        self.assertIsNot(buy, sell)
        # The sell success arrives while the buy leg is still open and without success.
        self._frame(self._entry("gSell", self.SIG_SELL, "sell"))
        self.assertIsNone(buy.get("tSuccessPushMs"), "sell success never lands on the buy leg")
        self.assertIsNone(buy.get("successEvidence"))
        self.assertIsNotNone(sell.get("tSuccessPushMs"))
        self.assertEqual(sell["successEvidence"]["side"], "sell")
        self.assertEqual(sell["successEvidence"]["txHash"], self.SIG_SELL)
        self.assertEqual(sell["successAnchorKeys"], ["orderId", "txHash"])
        t_sell = sell["tSuccessPushMs"]
        # The buy success later binds to the buy leg; the sell leg stays frozen.
        self._frame(self._entry("gBuy", self.SIG_BUY, "buy"))
        self.assertEqual(buy["successEvidence"]["side"], "buy")
        self.assertEqual(buy["successEvidence"]["txHash"], self.SIG_BUY)
        self.assertEqual(sell["tSuccessPushMs"], t_sell)
        self.assertEqual(sell["successEvidence"]["side"], "sell")
        tl = A.STORE.timeline(run)
        self.assertEqual(tl["counts"]["observed"], 2)
        self.assertEqual(sorted(l["evidence"]["success"]["side"] for l in tl["legs"]), ["buy", "sell"])

    def test_mixed_frame_splits_per_entry(self):
        run = "run-v1029-mixed"
        self._open(run)
        self._order("gBuy", self.SIG_BUY)
        self._order("gSell", self.SIG_SELL)
        buy, sell = self._leg(run, "gBuy"), self._leg(run, "gSell")
        self._frame(self._entry("gSell", self.SIG_SELL, "sell"), self._entry("gBuy", self.SIG_BUY, "buy"),
                    channel="tg_order_info")
        self.assertEqual((buy["successEvidence"]["side"], buy["successEvidence"]["txHash"]), ("buy", self.SIG_BUY))
        self.assertEqual((sell["successEvidence"]["side"], sell["successEvidence"]["txHash"]),
                         ("sell", self.SIG_SELL))

    def test_sell_without_matching_anchor_never_reaches_buy_leg(self):
        run = "run-v1029-noleak"
        self._open(run, rounds=1)
        self._order("gBuy", self.SIG_BUY)
        buy = self._leg(run, "gBuy")
        # Another order's sell (e.g. a platform auto-sell): every shared key differs → miss, not routed.
        self._frame(self._entry("gOther", self.SIG_OTHER, "sell"))
        self._frame(self._entry("gOther", None, "sell"))
        self._frame(self._entry(None, self.SIG_OTHER, "sell"))
        self.assertEqual(A.STORE.timeline(run)["diag"].get("wsFrameNoLegMatch"), 3)
        # A sell entry that shares only the buy's hash but carries another order id → conflict, rejected.
        self._frame(self._entry("gSell", self.SIG_BUY, "sell"))
        self.assertEqual(A.STORE.timeline(run)["diag"].get("wsFrameAnchorConflict"), 1)
        self.assertIsNone(buy.get("tSuccessPushMs"))
        self.assertIsNone(buy.get("successEvidence"))
        self.assertEqual(buy.get("txHash"), self.SIG_BUY, "anchor hash not overwritten")
        # The buy leg's own success still adopts exactly as before.
        self._frame(self._entry("gOther", self.SIG_OTHER, "sell"), self._entry("gBuy", self.SIG_BUY, "buy"))
        self.assertEqual(buy["successEvidence"]["side"], "buy")
        self.assertEqual(buy["successEvidence"]["txHash"], self.SIG_BUY)
        self.assertEqual(A.STORE.timeline(run)["counts"]["observed"], 1)

    def test_early_sell_frame_buffered_keeps_side_and_source_time(self):
        run = "run-v1029-early"
        self._open(run)
        self._order("gBuy", self.SIG_BUY)
        f = self._order("gSell", self.SIG_SELL, respond=False)
        time.sleep(0.02)
        self._frame(self._entry("gSell", self.SIG_SELL, "sell"))  # before the sell response → buffered
        self.assertEqual(len(A.STORE.ws_buffer.get(run) or []), 1)
        buf = A.STORE.ws_buffer[run][0]
        self.assertEqual((buf["success"], buf["side"]), (True, "sell"))
        t_frame = buf["t"]
        time.sleep(0.02)
        A.addons[0].response(f)
        buy, sell = self._leg(run, "gBuy"), self._leg(run, "gSell")
        self.assertEqual(sell["tSuccessPushMs"], t_frame, "buffered success keeps its source time")
        self.assertEqual(sell["successEvidence"]["side"], "sell")
        self.assertIsNone(buy.get("tSuccessPushMs"))

    def test_okx_side_null(self):
        """OKX dex-*-order-info dexData has no schema-known side field: side is null, even if a
        non-schema 'side' key appears in the entry."""
        h = "0x" + "ab" * 32
        frame = lambda dd: json.dumps({"arg": {"channel": "dex-across-order-info"}, "data": {"dexData": dd}})
        dd = {"status": "1", "orderId": "ord1", "transactionHash": h, "chainId": "56", "side": "sell"}
        self.assertEqual([u["side"] for u in A._okx_ws_entries(frame(dd))], [None])
        run = "run-v1029-okx"
        A.STORE.mark_open(run, manifest={"version": 1, "runId": run, "rounds": 1,
                                         "legs": [{"platform": "okx", "chain": "bsc", "rounds": 1}]})
        f = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST",
                     req_body=json.dumps({"data": {"chainId": "56"}}),
                     resp_body=json.dumps({"code": "0", "data": {"transactionHash": h, "orderId": "ord1"}}))
        A.addons[0].request(f)
        A.addons[0].response(f)
        A.addons[0].websocket_message(ws_frame("wsdexpri.okx.com", frame(dd)))
        ev = A.STORE.legs[run][0]["successEvidence"]
        self.assertIn("side", ev)
        self.assertIsNone(ev["side"])
        self.assertEqual((ev["version"], ev["status"]), (1, "1"))
        self.assertEqual(set(ev) - {"side"}, self.V1028_KEYS)


class TestGmgnTradeHashV1032(unittest.TestCase):
    """v10.32: ws.gmgn.ai wallet_trade_data t=="hash" (d.h exact tx, d.s truthy) → GMGN leg channelArrivals
    gmgn_trade_hash on the HK clock, ms relative to tOrderOutMs (same anchor as fullnode/helius). Arrival record
    only: success, eligibility, anchors and hkL1aMs come solely from the existing pipeline. Frame shape from
    speedex docs/gmgn.md §4 (entry h = block height, d.h = tx hash, wa = wallet, ch = chain)."""

    SIG_BUY = "5" * 88
    SIG_SELL = "4" * 88
    SIG_APPROVE = "6" * 88
    SIG_OTHER = "3" * 88
    WALLET = "Wa11et" + "7" * 38

    def setUp(self):
        fresh()
        self.clock = time.monotonic() * 1000 + 10
        from unittest.mock import patch
        for target, replacement in [("_mono_ms", lambda: self.clock), ("_poll_receipt", lambda *_a, **_k: None)]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)

    def _open(self, run, rounds=1, platform="gmgn", chain="solana"):
        A.STORE.mark_open(run, manifest={"version": 1, "runId": run, "rounds": rounds,
                                         "legs": [{"platform": platform, "chain": chain, "rounds": rounds}]})
        self.clock += 50

    def _order(self, oi, h):
        f = FakeFlow("gmgn.ai", "/tapi/v1/swap_batch_order", "POST", req_body=json.dumps({"chain": "sol"}),
                     resp_body=json.dumps({"code": 0, "data": {"hash": h, "orderId": oi}}))
        A.addons[0].request(f)
        A.addons[0].response(f)
        return next(l for legs in A.STORE.legs.values() for l in legs
                    if (l.get("_anchor") or {}).get("orderId") == oi)

    def _hash_entry(self, h, s=1, ch="sol", **over):
        e = {"wa": self.WALLET, "t": "hash", "h": 122142992, "ti": 22, "ts": 1789526324634, "ch": ch,
             "d": {"h": h, "s": s, "ec": ""}}
        e.update(over)
        return e

    def _frame(self, *entries, channel="wallet_trade_data", host="ws.gmgn.ai"):
        A.addons[0].websocket_message(ws_frame(host, json.dumps({"channel": channel, "data": list(entries)})))

    def _success(self, oi, h, si="buy"):
        self._frame({"st": "successful", "si": si, "ch": "sol", "oi": oi, "h": h}, channel="tg_processed_order_info")

    @staticmethod
    def _row(run, leg):
        return next(r for r in A.STORE.timeline(run, full=True)["legs"] if r["txHash"] == leg["txHash"])

    def test_buy_leg_records_arrival_first_frozen_success_unchanged(self):
        run = "run-v1032-buy"
        self._open(run)
        leg = self._order("gBuy", self.SIG_BUY)
        self.clock += 420
        self._frame(self._hash_entry(self.SIG_BUY))
        row = self._row(run, leg)
        self.assertEqual(row["channelArrivals"],
                         [{"channel": "gmgn_trade_hash", "api": "wallet_trade_data", "ms": 420}])
        self.assertAlmostEqual(self.clock - row["tOrderOutMs"], 420, places=3, msg="ms = tObs − tOrderOutMs")
        self.assertIsNone(row["hkL1aMs"], "an arrival is not platform success")
        for k in ("tSuccessPushMs", "successEvidence", "successAnchorKeys", "wsSha", "incomplete"):
            self.assertIsNone(leg.get(k), k)
        self.assertEqual(A.STORE.timeline(run)["counts"]["observed"], 0)
        # First arrival frozen: a later identical frame neither overwrites nor adds.
        self.clock += 200
        self._frame(self._hash_entry(self.SIG_BUY))
        self.assertEqual(self._row(run, leg)["channelArrivals"][0]["ms"], 420)
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashEntries"), 2)
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashArrivals"), 1)
        self.assertEqual(A.STORE.timeline(run)["diag"].get("gmgnTradeHashArrivals"), 1)
        # The success push still decides success and hkL1aMs exactly as before (tObs − tOrderOutMs).
        self.clock += 40
        self._success("gBuy", self.SIG_BUY)
        row = self._row(run, leg)
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        self.assertEqual(row["hkL1aMs"], 660)
        self.assertEqual(leg["successEvidence"]["channel"], "tg_processed_order_info")
        self.assertEqual(row["channelArrivals"],
                         [{"channel": "gmgn_trade_hash", "api": "wallet_trade_data", "ms": 420}])

    def test_success_and_l1a_identical_with_or_without_hash_frame(self):
        def run_once(run, with_hash):
            self._open(run)
            leg = self._order("o-" + run, self.SIG_BUY)
            t0 = leg["tOrderOutMs"]
            self.clock += 300
            if with_hash:
                self._frame(self._hash_entry(self.SIG_BUY))
            self.clock += 50
            self._success("o-" + run, self.SIG_BUY)
            row = self._row(run, leg)
            ev = dict(leg["successEvidence"])
            ev.pop("frameSha", None)
            return (row["hkL1aMs"], leg["tSuccessPushMs"] - t0, ev["channel"], ev["status"], ev["matchedKeys"],
                    row.get("incomplete"), A.STORE.timeline(run)["counts"]), row["channelArrivals"]
        a, arr_a = run_once("run-v1032-plain", False)
        fresh()
        b, arr_b = run_once("run-v1032-hash", True)
        self.assertEqual(a, b)
        self.assertIsNone(arr_a)
        self.assertEqual(arr_b, [{"channel": "gmgn_trade_hash", "api": "wallet_trade_data", "ms": 300}])

    def test_ineligible_entries_record_nothing(self):
        run = "run-v1032-reject"
        self._open(run)
        leg = self._order("gBuy", self.SIG_BUY)
        self.clock += 100
        no_d = self._hash_entry(self.SIG_BUY)
        no_d.pop("d")
        cases = {
            "s 0": self._hash_entry(self.SIG_BUY, s=0),
            "s empty": self._hash_entry(self.SIG_BUY, s=""),
            "s None": self._hash_entry(self.SIG_BUY, s=None),
            "s false + ec": self._hash_entry(self.SIG_BUY, s=False, d={"h": self.SIG_BUY, "ec": "fail"}),
            "s missing": self._hash_entry(self.SIG_BUY, d={"h": self.SIG_BUY, "ec": ""}),
            "d.h missing, only top-level h": dict(self._hash_entry(None, d={"s": 1}), h=self.SIG_BUY),
            "d.h non-string": self._hash_entry(12345),
            "d.h empty": self._hash_entry(""),
            "d missing": no_d,
            "d not a dict": self._hash_entry(self.SIG_BUY, d=[self.SIG_BUY]),
            "t balance": self._hash_entry(self.SIG_BUY, t="balance"),
            "another hash": self._hash_entry(self.SIG_OTHER),
            "prefix of hash": self._hash_entry(self.SIG_BUY[:-1]),
            "chain conflict": self._hash_entry(self.SIG_BUY, ch="bsc"),
        }
        for name, entry in cases.items():
            with self.subTest(name):
                self._frame(entry)
                self.assertIsNone(leg.get("_channelArrivals"), name)
        # Same entry on another channel or a look-alike host is not this channel.
        self._frame(self._hash_entry(self.SIG_BUY), channel="wallet_balance")
        self._frame(self._hash_entry(self.SIG_BUY), host="ws.gmgn.ai.evil.example")
        A.addons[0].websocket_message(ws_frame("ws.gmgn.ai", json.dumps(
            {"channel": "wallet_trade_data", "data": self._hash_entry(self.SIG_BUY)})))  # data not a list
        self.assertIsNone(leg.get("_channelArrivals"))
        self.assertIsNone(leg.get("tSuccessPushMs"))
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashArrivals", 0), 0)
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashEntries"), 3, "another hash / prefix / chain conflict")
        # Unknown chain string → chain from the leg; the exact hash still records.
        self._frame(self._hash_entry(self.SIG_BUY, ch="zz-unknown"))
        self.assertEqual(self._row(run, leg)["channelArrivals"],
                         [{"channel": "gmgn_trade_hash", "api": "wallet_trade_data", "ms": 100}])

    def test_okx_leg_with_same_hash_untouched(self):
        h = "0x" + "ab" * 32
        run = "run-v1032-okx"
        self._open(run, platform="okx", chain="bsc")
        f = FakeFlow("web3.okx.com", "/priapi/v6/dx/trade/multi/broadcast", "POST",
                     req_body=json.dumps({"data": {"chainId": "56"}}),
                     resp_body=json.dumps({"code": "0", "data": {"transactionHash": h, "orderId": "ord1"}}))
        A.addons[0].request(f)
        A.addons[0].response(f)
        okx = A.STORE.legs[run][0]
        self.assertEqual(okx["platform"], "okx")
        self.assertEqual((okx.get("_anchor") or {}).get("txHash"), h)
        self.clock += 100
        self._frame(self._hash_entry(h, ch="bsc"))
        self.assertIsNone(okx.get("_channelArrivals"), "platform filter: GMGN channel never lands on OKX legs")
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashEntries"), 1)
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashArrivals", 0), 0)

    def test_sell_leg_own_hash_and_approve_does_not_match(self):
        run = "run-v1032-sell"
        self._open(run, rounds=2)
        buy = self._order("gBuy", self.SIG_BUY)
        self.clock += 500
        sell = self._order("gSell", self.SIG_SELL)
        self.clock += 80
        # The sell's approve tx hash frame: no leg anchors it → nothing on the sell swap leg or the buy leg.
        self._frame(self._hash_entry(self.SIG_APPROVE))
        self.assertIsNone(sell.get("_channelArrivals"))
        self.assertIsNone(buy.get("_channelArrivals"))
        self.clock += 220
        # Mixed frame: approve + sell swap entries handled per entry.
        self._frame(self._hash_entry(self.SIG_APPROVE), self._hash_entry(self.SIG_SELL))
        self.assertEqual(self._row(run, sell)["channelArrivals"],
                         [{"channel": "gmgn_trade_hash", "api": "wallet_trade_data", "ms": 300}])
        self.assertIsNone(buy.get("_channelArrivals"), "sell hash never lands on the buy leg")
        self.assertIsNone(sell.get("tSuccessPushMs"))
        self.clock += 50
        self._frame(self._hash_entry(self.SIG_BUY))
        self.assertEqual(self._row(run, buy)["channelArrivals"],
                         [{"channel": "gmgn_trade_hash", "api": "wallet_trade_data", "ms": 850}])
        self.assertEqual(self._row(run, sell)["channelArrivals"][0]["ms"], 300)
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashArrivals"), 2)

    def test_parser_bytes_str_and_prefilter(self):
        frame = json.dumps({"channel": "wallet_trade_data", "data": [
            self._hash_entry(self.SIG_BUY), self._hash_entry(self.SIG_SELL, ch="bsc"),
            self._hash_entry(self.SIG_OTHER, ch=None)]})
        want = [("solana", self.SIG_BUY), ("bsc", self.SIG_SELL), (None, self.SIG_OTHER)]
        self.assertEqual(A._gmgn_trade_hash_entries(frame), want)
        self.assertEqual(A._gmgn_trade_hash_entries(frame.encode()), want)
        self.assertEqual(A._gmgn_trade_hash_entries(bytearray(frame.encode())), want)
        # Market frames without the channel name are skipped before any decode.
        from unittest.mock import patch
        with patch.object(A, "_decode_ws", side_effect=AssertionError("decoded")):
            for p in ('{"channel":"token_activity","data":[{"t":"hash"}]}', b'{"channel":"chain_stat"}', None, 7):
                self.assertEqual(A._gmgn_trade_hash_entries(p), [])

    def test_first_entry_per_hash_decides_failure_first(self):
        """GMGN page find(): the first t=="hash" entry with d.h decides — s:0 then s:1 → nothing."""
        run = "run-v1032-first-fail"
        self._open(run)
        leg = self._order("gBuy", self.SIG_BUY)
        self.clock += 100
        self._frame(self._hash_entry(self.SIG_BUY, s=0), self._hash_entry(self.SIG_BUY, s=1))
        self.assertIsNone(leg.get("_channelArrivals"))
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashEntries", 0), 0)
        # Non-hash entries and entries without a string d.h do not take the first-entry slot.
        frame = json.dumps({"channel": "wallet_trade_data", "data": [
            self._hash_entry(self.SIG_SELL, s=0, t="balance"), self._hash_entry(12345, s=0),
            self._hash_entry(self.SIG_SELL), self._hash_entry(self.SIG_OTHER, s=0), self._hash_entry(self.SIG_OTHER)]})
        self.assertEqual(A._gmgn_trade_hash_entries(frame), [("solana", self.SIG_SELL)])
        # EVM hashes compare normalized: an upper-case failure first also decides for the lower-case success.
        h = "0x" + "ab" * 32
        frame = json.dumps({"channel": "wallet_trade_data", "data": [
            self._hash_entry(h.upper().replace("0X", "0x"), s=0, ch="bsc"), self._hash_entry(h, ch="bsc")]})
        self.assertEqual(A._gmgn_trade_hash_entries(frame), [])

    def test_first_entry_per_hash_decides_success_first(self):
        """s:1 then s:0 for the same hash → the first (success) decides and records once."""
        run = "run-v1032-first-ok"
        self._open(run)
        leg = self._order("gBuy", self.SIG_BUY)
        self.clock += 130
        self._frame(self._hash_entry(self.SIG_BUY, s=1), self._hash_entry(self.SIG_BUY, s=0),
                    self._hash_entry(self.SIG_BUY, s=1))
        self.assertEqual(self._row(run, leg)["channelArrivals"],
                         [{"channel": "gmgn_trade_hash", "api": "wallet_trade_data", "ms": 130}])
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashEntries"), 1, "one decision per hash per frame")
        self.assertEqual(A.STORE.diag.get("gmgnTradeHashArrivals"), 1)
        self.assertIsNone(leg.get("tSuccessPushMs"))

    def test_frame_body_not_persisted(self):
        run = "run-v1032-privacy"
        self._open(run)
        self._order("gBuy", self.SIG_BUY)
        self.clock += 90
        self._frame(self._hash_entry(self.SIG_BUY))
        surfaces = {
            "timeline": A.STORE.timeline(run),
            "timelineFull": A.STORE.timeline(run, full=True),
            "events": dict(A.STORE.events),
            "diag": dict(A.STORE.diag),
            "runDiag": {k: dict(v) for k, v in A.STORE.run_diag.items()},
            "legs": A.STORE.legs[run],
            "health": _http_json("GET", "http://127.0.0.1:8072/health")[1],
        }
        for name, value in surfaces.items():
            dumped = json.dumps(value, default=str)
            self.assertNotIn(self.WALLET, dumped, name)
            self.assertNotIn("122142992", dumped, name)
        self.assertEqual(surfaces["health"]["diag"].get("gmgnTradeHashArrivals"), 1)
        self.assertEqual(surfaces["health"]["addonVersion"], "2026.12.25-okx-sol-relay-v10.54")


class TestAxiomSolana(unittest.TestCase):
    """v10.33: Axiom (axiom.trade, Solana). Send anchor on api.axiom.trade batched-send-tx-v4 or a Hellomoon
    lunar-lander region, same-signature fold, conflict veto, cluster user-tx success, Helius arrival.
    Transactions are the repo's synthetic v1 vector (single signer) with the 64 signature bytes replaced, plus
    the public mainnet v1 vector; prefixes, user ids, pair addresses and keys are synthetic."""

    VEC = json.loads(Path(__file__).with_name("tests").joinpath("fixtures", "sol-tx-v1-vectors.json").read_text())
    PREFIX = "k7Q-x_Z2p"  # synthetic opaque 9-char prefix (live length; alphabet unknown, deliberately not base64)
    USER = "5e1f0c2a-9b3d-4e7f-8a6b-0c1d2e3f4a5b"  # synthetic user uuid
    PAIR = "PairSynthetic" + "7" * 31
    HELIUS_HOST = "synthname-fast-mainnet.helius-rpc.com"
    HELIUS_KEY = "synthetic-axiom-helius-key-77a1"
    COOKIE = "synthetic-axiom-cookie-value-91"

    def setUp(self):
        fresh()
        self.clock = time.monotonic() * 1000 + 10
        self.polls = []
        for target, replacement in [("_mono_ms", lambda: self.clock),
                                    ("_poll_receipt", lambda *a: self.polls.append(a[3]))]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)
        p = patch.object(A.HEADS, "snapshot", lambda rid, t: {c: {
            "version": 1, "chain": c, "epoch": rid, "height": 40, "anchorTs": t,
            "observedTs": t - 1, "sampleAgeMs": 1} for c in A.CHAINS})
        p.start(); self.addCleanup(p.stop)
        self.run = "axiom-window"
        A.STORE.mark_open(self.run, manifest={"version": 1, "runId": self.run, "legs": [
            {"platform": "axiom", "chain": "solana", "rounds": 2}]})
        self.clock += 100

    # ── fixtures ──
    @classmethod
    def tx(cls, seed=0x41):
        import base64
        raw = base64.b64decode(cls.VEC["synthetic"]["signed"]["b64"])
        raw = raw[:-64] + bytes((seed + i) & 0xFF or 1 for i in range(64))
        return raw, A._b58encode(raw[-64:])

    @classmethod
    def api_body(cls, raw, flags="0|0"):
        import base64
        return flags + "|" + cls.PREFIX + ":" + base64.b64encode(raw).decode()

    @staticmethod
    def hm_body(raw):
        return len(raw).to_bytes(2, "big") + raw

    def send(self, transport, raw=None, body=None, host=None, path=None, method="POST",
             origin="https://axiom.trade", respond=True, status=200):
        if transport == "axiom-api":
            host = host or "api.axiom.trade"
            path = path or "/wo/batched-send-tx-v4"
            body = self.api_body(raw) if body is None else body
        else:
            host = host or "tyo.lunar-lander.hellomoon.io"
            path = path or "/sendBatch-cors"
            body = self.hm_body(raw) if body is None else body
        headers = {"cookie": self.COOKIE, "authorization": "Bearer " + self.COOKIE, "content-type": "text/plain"}
        if origin is not None:
            headers["origin"] = origin
        f = FakeFlow(host, path + "?k=synthetic-query", method, headers=headers, status_code=status)
        if isinstance(body, bytes):
            f.request.content = body
        else:
            f.request._body = body
        A.addons[0].request(f)
        if respond:
            A.addons[0].response(f)
        return f

    def cluster(self, sig, side="buy", room=None, host="cluster9.axiom.trade", content=None, from_client=False):
        room = room or ("sol-v2|user-tx:" + self.USER)
        content = content if content is not None else [sig, "2026-11-22T10:00:00.123Z", side, self.PAIR]
        f = FakeFlow(host, "/", "GET")
        f.websocket = types.SimpleNamespace(messages=[FakeWSMsg(
            json.dumps({"room": room, "seq": "1795000000000-0", "content": content}), from_client)])
        A.addons[0].websocket_message(f)

    def axiom_legs(self):
        return [x for x in A.STORE.legs[self.run] if x.get("platform") == "axiom"]

    def rows(self, full=True):
        return [x for x in A.STORE.timeline(self.run, full=full)["legs"] if x.get("platform") == "axiom"
                and x.get("anchorRole") == "order"]

    # ── signature derivation ──
    def test_v1_single_signer_trailing_64_bytes(self):
        import base64
        raw = base64.b64decode(self.VEC["mainnet"]["b64"])
        self.assertEqual((raw[0], raw[1]), (0x81, 1))
        sig, why = A._axiom_v1_single_sig(raw)
        self.assertEqual(sig, self.VEC["mainnet"]["sig"], "on-chain signature of the public mainnet v1 tx")
        self.assertEqual(sig, A._b58encode(raw[-64:]))
        self.assertIsNone(why)
        for name, data, reason in [
            ("two signers", base64.b64decode(self.VEC["synthetic"]["twoSig"]["b64"]), "not-single-signer"),
            ("bare message", base64.b64decode(self.VEC["synthetic_reject"]["bare"]), "v1-layout"),
            ("trailing data", base64.b64decode(self.VEC["synthetic_reject"]["trailing"]), "v1-layout"),
            ("extra byte", raw + b"\x00", "v1-layout"),
            ("truncated", raw[:-1], "v1-layout"),
            ("zero signature", raw[:-64] + b"\x00" * 64, "v1-layout"),
            ("legacy one-sig", bytes([1]) + b"\x41" * 64 + b"\x41" * 40, "not-v1"),
            ("empty", b"", "not-v1"),
        ]:
            with self.subTest(name):
                self.assertEqual(A._axiom_v1_single_sig(data), (None, reason))

    def test_both_body_formats_derive_the_same_signature(self):
        import base64
        raw = base64.b64decode(self.VEC["mainnet"]["b64"])
        h = {"origin": "https://axiom.trade"}
        sig = self.VEC["mainnet"]["sig"]
        self.assertEqual(A._axiom_send_sig("axiom-api", h, self.api_body(raw).encode()), (sig, None, (0, 0)))
        self.assertEqual(A._axiom_send_sig("hellomoon", h, self.hm_body(raw)), (sig, None, None))
        self.assertEqual(A._axiom_send_sig("axiom-api", h, self.api_body(raw, "1|0").encode()), (sig, None, (1, 0)),
                         "v10.45: other leading numbers (MEV Reduced) decode the same signature")
        bad = [
            ("axiom-api", {"origin": "https://evil.example"}, self.api_body(raw).encode(), "origin"),
            ("axiom-api", {}, self.api_body(raw).encode(), "origin"),
            ("axiom-api", {"origin": "https://axiom.trade.evil.example"}, self.api_body(raw).encode(), "origin"),
            ("axiom-api", h, self.api_body(raw, "1|0|0").encode(), "body-shape"),
            ("axiom-api", h, self.api_body(raw).replace("0|0|", "", 1).encode(), "body-shape"),
            ("axiom-api", h, ("0|0|" + "p" * 33 + ":" + base64.b64encode(raw).decode()).encode(), "body-shape"),
            ("axiom-api", h, (self.api_body(raw) + "," + self.PREFIX + ":" + base64.b64encode(raw).decode()).encode(),
             "body-shape"),
            ("axiom-api", h, self.api_body(raw)[:-3].encode() + b"!!!", "body-shape"),
            ("axiom-api", h, json.dumps({"tx": base64.b64encode(raw).decode()}).encode(), "body-shape"),
            ("axiom-api", h, ("0|0|" + self.PREFIX + ":" + base64.b64encode(
                base64.b64decode(self.VEC["synthetic"]["twoSig"]["b64"])).decode()).encode(), "not-single-signer"),
            ("hellomoon", h, (len(raw) + 1).to_bytes(2, "big") + raw, "body-shape"),
            ("hellomoon", h, self.hm_body(raw) + self.hm_body(raw), "body-shape"),
            ("hellomoon", h, b"\x00", "size"),
            ("hellomoon", h, self.hm_body(raw)[:-1], "body-shape"),
            ("hellomoon", {"origin": "https://evil.example"}, self.hm_body(raw), "origin"),
        ]
        for transport, headers, body, reason in bad:
            with self.subTest(f"{transport}:{reason}:{len(body)}"):
                self.assertEqual(A._axiom_send_sig(transport, headers, body), (None, reason, None))

    def test_exact_send_routes(self):
        self.assertEqual(len(A.AXIOM_HELLOMOON_HOSTS), 14)
        for r in ("lax", "nyc", "fra", "ams", "ash", "sgp", "tyo", "lon", "syd", "uae", "chi", "dal", "sea", "lit"):
            self.assertEqual(A._axiom_send_route(f"{r}.lunar-lander.hellomoon.io", "/sendBatch-cors", "POST"), "hellomoon")
        self.assertEqual(A._axiom_send_route("api.axiom.trade", "/wo/batched-send-tx-v4", "POST"), "axiom-api")
        for host, path, method in [
            ("api.axiom.trade", "/wo/batched-send-tx-v4", "GET"),
            ("api.axiom.trade", "/wo/batched-send-tx-v3", "POST"),
            ("api.axiom.trade", "/wo/batched-send-tx-v4/x", "POST"),
            ("api2.axiom.trade", "/wo/batched-send-tx-v4", "POST"),
            ("api.axiom.trade.evil.example", "/wo/batched-send-tx-v4", "POST"),
            ("tyo.lunar-lander.hellomoon.io", "/sendBatch", "POST"),
            ("tyo.lunar-lander.hellomoon.io", "/sendBatch-cors", "OPTIONS"),
            ("xyz.lunar-lander.hellomoon.io", "/sendBatch-cors", "POST"),
            ("tyo.lunar-lander.hellomoon.io.evil.example", "/sendBatch-cors", "POST"),
            ("lunar-lander.hellomoon.io", "/sendBatch-cors", "POST"),
        ]:
            self.assertIsNone(A._axiom_send_route(host, path, method), (host, path, method))

    # ── order anchor ──
    def test_send_anchor_from_axiom_api(self):
        raw, sig = self.tx()
        t_send = self.clock
        f = self.send("axiom-api", raw)
        legs = self.axiom_legs()
        self.assertEqual(len(legs), 1)
        leg = legs[0]
        self.assertIs(f.metadata["speedex_leg"][0], leg)
        self.assertEqual((leg["platform"], leg["chain"], leg["anchorRole"], leg["orderRequestSource"]),
                         ("axiom", "solana", "order", "axiom-solana-send"))
        self.assertEqual(leg["tOrderOutMs"], t_send)
        self.assertEqual(leg["_anchor"], {"txHash": sig})
        self.assertIsNotNone(leg["slot"], "chain known at the request → binds its axiom×solana slot")
        self.assertEqual(self.polls, [sig], "receipt poll from the exact send signature")
        row = self.rows()[0]
        self.assertEqual(row["orderRequestSource"], "axiom-solana-send")
        self.assertEqual(row["txHash"], sig)
        self.assertEqual(row["chainHead"]["anchorTs"], t_send, "chain head frozen at the send hook")
        self.assertEqual(row["evidence"]["axiomSend"],
                         {"firstTransport": "axiom-api", "transports": {"axiom-api": 1}, "conflict": False})
        req = next(e for e in A.STORE.events[self.run] if e["kind"] == "order_req")
        self.assertEqual((req["host"], req["path"], req["bodySha"]), ("api.axiom.trade", "/wo/batched-send-tx-v4", None))
        ack = next(e for e in A.STORE.events[self.run] if e["kind"] == "axiom_send_ack")
        self.assertEqual((ack["transport"], ack["code"], ack["ok"]), ("axiom-api", 200, True))

    def test_send_anchor_from_hellomoon_and_fanout_fold(self):
        raw, sig = self.tx()
        t_first = self.clock
        self.send("hellomoon", raw, host="lax.lunar-lander.hellomoon.io")
        for i, r in enumerate(A.AXIOM_HELLOMOON_REGIONS[1:]):
            self.clock += 0.3
            self.send("hellomoon", raw, host=f"{r}.lunar-lander.hellomoon.io")
        self.clock += 2
        self.send("axiom-api", raw)
        self.clock += 5000
        self.send("hellomoon", raw, host="sgp.lunar-lander.hellomoon.io")  # late same-signature resend still folds
        legs = self.axiom_legs()
        self.assertEqual(len(legs), 1, "one logical leg for the whole fanout")
        leg = legs[0]
        self.assertEqual(leg["tOrderOutMs"], t_first, "anchor = first qualifying send (either host)")
        self.assertEqual(leg["_axiomSend"]["transports"], {"hellomoon": 15, "axiom-api": 1})
        self.assertEqual(leg["_axiomSend"]["firstTransport"], "hellomoon")
        self.assertEqual(self.polls, [sig], "one receipt poller")
        self.assertEqual(A.STORE.diag["axiomSendFold"], 15)
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        self.assertEqual(tl["counts"]["attempted"], 1)
        self.assertEqual(len([e for e in A.STORE.events[self.run] if e["kind"] == "axiom_send_req"]), 15)

    def test_malformed_other_origin_other_path_record_nothing(self):
        raw, sig = self.tx()
        cases = [
            dict(transport="axiom-api", raw=raw, origin=None),
            dict(transport="axiom-api", raw=raw, origin="https://evil.example"),
            dict(transport="hellomoon", raw=raw, origin="https://axiom.trade.evil.example"),
            dict(transport="axiom-api", raw=raw, path="/wo/batched-send-tx-v3"),
            dict(transport="axiom-api", raw=raw, method="PUT"),
            dict(transport="hellomoon", raw=raw, path="/sendBatch"),
            dict(transport="hellomoon", raw=raw, host="tyo.lunar-lander.hellomoon.io.evil.example"),
            dict(transport="axiom-api", raw=raw, body="0|0|garbage"),
            dict(transport="hellomoon", raw=raw, body=b"\x00\x05" + raw),
            dict(transport="axiom-api", raw=raw, body=self.api_body(raw[:-1])),
        ]
        for case in cases:
            with self.subTest(str({k: v for k, v in case.items() if k != "raw"})[:80]):
                f = self.send(**case)
                self.assertNotIn("speedex_leg", f.metadata)
        self.assertEqual(self.axiom_legs(), [])
        self.assertEqual(A.STORE.events.get(self.run, []), [])
        self.assertEqual(self.polls, [])
        self.assertEqual(A.STORE.diag["axiomSendUnproven.axiom-api.origin"], 2)
        self.assertEqual(A.STORE.diag["axiomSendUnproven.hellomoon.origin"], 1)
        self.assertEqual(A.STORE.diag["axiomSendUnproven.axiom-api.body-shape"], 1)
        self.assertEqual(A.STORE.diag["axiomSendUnproven.hellomoon.body-shape"], 1)
        self.assertEqual(A.STORE.diag["axiomSendUnproven.axiom-api.v1-layout"], 1)
        # a success frame for that signature has nothing to bind to
        self.cluster(sig)
        self.assertEqual(A.STORE.diag["axiomUserTxNoLeg"], 1)

    def test_no_window_no_leg(self):
        A.STORE.mark_close(self.run)
        raw, _ = self.tx()
        self.clock += 10
        self.send("axiom-api", raw)
        self.assertEqual(self.axiom_legs(), [])

    def test_signature_conflict_in_fanout_vetoes(self):
        raw_a, sig_a = self.tx(0x41)
        raw_b, sig_b = self.tx(0x52)
        raw_c, sig_c = self.tx(0x63)
        self.send("axiom-api", raw_a)
        self.clock += 40
        self.send("hellomoon", raw_b)  # different tx inside A's fanout window
        legs = self.axiom_legs()
        self.assertEqual(len(legs), 1, "the conflicting signature gets no leg")
        leg_a = legs[0]
        self.assertTrue(leg_a["_anchorVeto"])
        self.assertEqual(leg_a["incomplete"], "axiom-send-sig-conflict")
        self.clock += 2000
        self.send("hellomoon", raw_b)  # B never gets a leg in this run, even after the window
        self.assertEqual(len(self.axiom_legs()), 1)
        self.clock += 300
        self.cluster(sig_a)
        self.assertIsNone(leg_a["tSuccessPushMs"], "vetoed leg takes no success")
        self.send("axiom-api", raw_c)  # next trade, well after A's first send
        legs = self.axiom_legs()
        self.assertEqual(len(legs), 2)
        self.assertEqual(legs[1]["_axiomSig"], sig_c)
        self.assertFalse(legs[1].get("_anchorVeto"))
        A.STORE.mark_close(self.run)
        row_a = next(x for x in self.rows() if x["txHash"] == sig_a)
        self.assertTrue(row_a["anchorVeto"])
        self.assertIsNone(row_a["hkL1aMs"])
        self.assertEqual(row_a["incomplete"], "axiom-send-sig-conflict")
        self.assertTrue(row_a["evidence"]["axiomSend"]["conflict"])
        self.assertEqual(A.STORE.diag["axiomSendSigConflict"], 1)
        self.assertEqual(A.STORE.diag["axiomSendConflictSig"], 1)
        self.assertNotIn(sig_b, json.dumps(A.STORE.timeline(self.run, full=True)))

    def test_buy_then_sell_two_legs(self):
        raw_buy, sig_buy = self.tx(0x41)
        raw_sell, sig_sell = self.tx(0x63)
        t_buy = self.clock
        self.send("axiom-api", raw_buy)
        self.clock += 380
        self.cluster(sig_buy, "buy")
        self.clock += 1500
        t_sell = self.clock
        self.send("hellomoon", raw_sell)
        self.clock += 410
        self.cluster(sig_sell, "sell")
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        rows = {x["txHash"]: x for x in tl["legs"] if x.get("platform") == "axiom"}
        self.assertEqual(rows[sig_buy]["hkL1aMs"], 380)
        self.assertEqual(rows[sig_sell]["hkL1aMs"], 410)
        self.assertEqual(rows[sig_buy]["tOrderOutMs"], t_buy)
        self.assertEqual(rows[sig_sell]["tOrderOutMs"], t_sell)
        self.assertEqual(rows[sig_buy]["evidence"]["success"]["side"], "buy")
        self.assertEqual(rows[sig_sell]["evidence"]["success"]["side"], "sell")
        self.assertEqual(tl["counts"], {"requested": 2, "attempted": 2, "observed": 2, "unbound": 0})

    # ── platform success ──
    def test_user_tx_frame_is_success(self):
        raw, sig = self.tx()
        self.send("axiom-api", raw)
        leg = self.axiom_legs()[0]
        self.clock += 352.4
        self.cluster(sig, "buy", host="cluster-euc2.axiom.trade")
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        ev = leg["successEvidence"]
        self.assertEqual({k: ev[k] for k in ("version", "platform", "channel", "status", "txHash", "matchedKeys",
                                             "correlation", "side")},
                         {"version": 1, "platform": "axiom", "channel": "axiom-user-tx-ws", "status": "success",
                          "txHash": sig, "matchedKeys": ["txHash"], "correlation": "user-tx-room+send-sig",
                          "side": "buy"})
        self.clock += 100
        self.cluster(sig, "buy")  # repeat frame does not move the frozen success
        self.assertEqual(leg["tSuccessPushMs"], self.clock - 100)
        self.assertEqual(A.STORE.diag["axiomUserTxRepeat"], 1)
        self.clock += 600
        A._settle_receipt(leg, {"rpc": "stub", "chain": "solana", "pollIntervalMs": 800, "status": 1, "slot": 777})
        A.STORE.mark_close(self.run)
        row = self.rows()[0]
        self.assertEqual(row["hkL1aMs"], 352.4)
        self.assertEqual(row["hkL3Ms"], 1052.4)
        self.assertIsNone(row["incomplete"])
        default_row = self.rows(full=False)[0]
        self.assertNotEqual(default_row["evidence"]["success"]["txHash"], sig, "default timeline shortens the hash")

    def test_socket_form_host_is_the_same_client_socket(self):
        # v10.39: socket8.axiom.trade (Singapore egress 2026-11-27) carries the same user-tx rooms as cluster*.
        raw, sig = self.tx()
        self.send("axiom-api", raw)
        leg = self.axiom_legs()[0]
        self.clock += 210.0
        for host in ("socketx.axiom.trade", "xsocket8.axiom.trade", "evil.socket8.axiom.trade",
                     "socket8.axiom.trade.evil.example", "socket.axiom.trade", "socket8-a.axiom.trade"):
            with self.subTest(host=host):
                self.cluster(sig, "buy", host=host)
                self.assertIsNone(leg["tSuccessPushMs"], f"{host} must not dispatch")
        self.cluster(sig, "buy", host="socket8.axiom.trade")
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        self.assertEqual(leg["successEvidence"]["channel"], "axiom-user-tx-ws")
        self.assertEqual(leg["successEvidence"]["txHash"], sig)
        for host in ("socket8.axiom.trade", "socket12.axiom.trade", "cluster9.axiom.trade", "cluster-atl1.axiom.trade"):
            self.assertIsNotNone(A.AXIOM_CLIENT_WS_HOST_RE.fullmatch(host), host)

    def test_wrong_signature_public_and_malformed_frames_ignored(self):
        raw, sig = self.tx()
        _, other = self.tx(0x63)
        self.send("axiom-api", raw)
        leg = self.axiom_legs()[0]
        self.clock += 300
        mint = "MintSynthetic" + "8" * 31
        cases = [
            dict(sig=other),
            dict(sig=sig, room="sol-v2|t:" + mint),
            dict(sig=sig, room="sol-v2|t:" + mint + "|user-tx:" + self.USER),
            dict(sig=sig, room="sol-v2|user-tx:not-a-uuid"),
            dict(sig=sig, room="sol|user-tx:" + self.USER),
            dict(sig=sig, room="balance-updates-user"),
            dict(sig=sig, side="swap"),
            dict(sig=sig, content=[sig, "2026-11-22T10:00:00Z", "buy"]),
            dict(sig=sig, content=[sig, 1795000000, "buy", self.PAIR, "extra"]),
            dict(sig=sig, content={"0": sig}),
            dict(sig=sig, from_client=True),
            dict(sig=sig, host="cluster9.axiom.trade.evil.example"),
            dict(sig=sig, host="axiom.trade"),
            dict(sig=sig, host="api.axiom.trade"),
        ]
        for case in cases:
            with self.subTest(str(case)[:90]):
                self.cluster(**case)
                self.assertIsNone(leg["tSuccessPushMs"])
        for payload in ("not json user-tx:", json.dumps([{"room": "sol-v2|user-tx:" + self.USER}])):
            f = FakeFlow("cluster9.axiom.trade", "/", "GET")
            f.websocket = types.SimpleNamespace(messages=[FakeWSMsg(payload)])
            A.addons[0].websocket_message(f)
        self.assertIsNone(leg["tSuccessPushMs"])
        self.assertEqual(A.STORE.diag["axiomUserTxNoLeg"], 1, "only the other-signature user-tx frame routes")
        self.assertEqual({k: v for k, v in A.STORE.diag.items() if k.startswith("axiomUserTxInvalid")}, {
            "axiomUserTxInvalid.room": 3, "axiomUserTxInvalid.side": 1, "axiomUserTxInvalid.content-len-3": 1,
            "axiomUserTxInvalid.at": 1, "axiomUserTxInvalid.content-type": 2, "axiomUserTxInvalid.not-json": 1})
        # A frame observed before the send hook (stale/replay) is not adopted.
        self.clock = leg["tOrderOutMs"] - 1
        self.cluster(sig)
        self.assertIsNone(leg["tSuccessPushMs"])
        self.assertEqual(A.STORE.diag["axiomUserTxBeforeSend"], 1)
        self.clock = leg["tOrderOutMs"] + 500
        self.cluster(sig)
        self.assertEqual(leg["tSuccessPushMs"], self.clock)

    def test_success_after_window_close_ignored(self):
        raw, sig = self.tx()
        self.send("axiom-api", raw)
        A.STORE.mark_close(self.run)
        self.clock += 300
        self.cluster(sig)
        self.assertIsNone(self.axiom_legs()[0]["tSuccessPushMs"])

    # ── Helius chain-domain arrival ──
    def helius_conn(self, host=None):
        f = FakeFlow(host or self.HELIUS_HOST, "/?api-key=" + self.HELIUS_KEY, "GET")
        f.websocket = types.SimpleNamespace(messages=[])
        return f

    def ws(self, f, obj, from_client=False):
        f.websocket.messages.append(FakeWSMsg(json.dumps(obj), from_client))
        A.addons[0].websocket_message(f)

    def subscribe(self, f, sig, rid=11, sub=6061, commitment="processed", reply=True):
        params = [sig, {"commitment": commitment}] if commitment is not None else [sig]
        self.ws(f, {"jsonrpc": "2.0", "id": rid, "method": "signatureSubscribe", "params": params}, True)
        if reply:
            self.ws(f, {"jsonrpc": "2.0", "id": rid, "result": sub})

    def notify(self, f, sub=6061, err=None):
        self.ws(f, {"jsonrpc": "2.0", "method": "signatureNotification", "params": {
            "subscription": sub, "result": {"context": {"slot": 382000111}, "value": {"err": err}}}})

    def test_helius_bound_notification_records_arrival(self):
        raw, sig = self.tx()
        self.send("axiom-api", raw)
        leg = self.axiom_legs()[0]
        f = self.helius_conn()
        self.clock += 20
        self.subscribe(f, sig)
        self.clock += 360
        self.notify(f)
        self.notify(f)  # subscription already consumed → unmapped, no second arrival
        self.assertEqual(self.rows()[0]["channelArrivals"],
                         [{"channel": "helius", "api": "signatureNotification", "ms": 380}])
        self.assertIsNone(leg["tSuccessPushMs"], "a chain-domain arrival is not platform success")
        self.assertEqual(A.STORE.diag["axiomHeliusNotify"], 1)
        self.assertEqual(A.STORE.diag["axiomHeliusNotifyUnmapped"], 1)

    def test_helius_unbound_or_failed_records_nothing(self):
        raw, sig = self.tx()
        _, other = self.tx(0x63)
        self.send("axiom-api", raw)
        cases = {
            "err non-null": lambda f: (self.subscribe(f, sig), self.notify(f, err={"InstructionError": [0, "x"]})),
            "other signature": lambda f: (self.subscribe(f, other), self.notify(f)),
            "other subscription": lambda f: (self.subscribe(f, sig), self.notify(f, sub=999)),
            "no reply": lambda f: (self.subscribe(f, sig, reply=False), self.notify(f)),
            "commitment confirmed": lambda f: (self.subscribe(f, sig, commitment="confirmed"), self.notify(f)),
            "no config": lambda f: (self.subscribe(f, sig, commitment=None), self.notify(f)),
            "unsubscribed": lambda f: (self.subscribe(f, sig), self.ws(f, {"jsonrpc": "2.0", "id": 12,
                "method": "signatureUnsubscribe", "params": [6061]}, True), self.notify(f)),
            "connection ended": lambda f: (self.subscribe(f, sig), A.addons[0].websocket_end(f), self.notify(f)),
            "lookalike host": lambda f: (self.subscribe(f, sig), self.notify(f)),
            "atlas host (OKX)": lambda f: (self.subscribe(f, sig), self.notify(f)),
        }
        hosts = {"lookalike host": self.HELIUS_HOST + ".evil.example", "atlas host (OKX)": A.HELIUS_ATLAS_WS_HOST}
        for name, scenario in cases.items():
            with self.subTest(name):
                scenario(self.helius_conn(hosts.get(name)))
                self.assertIsNone(self.axiom_legs()[0].get("_channelArrivals"), name)
        for host in ("atlas-mainnet.helius-rpc.com", "sender.helius-rpc.com", "fast-mainnet.helius-rpc.com",
                     "x.fast-mainnet.helius-rpc.com", "synthname-fast-mainnet.helius-rpc.com.evil.example",
                     "synthname-fast-devnet.helius-rpc.com"):
            self.assertIsNone(A.AXIOM_HELIUS_WS_HOST_RE.fullmatch(host), host)

    def test_helius_arrival_only_on_axiom_legs(self):
        raw, sig = self.tx()
        self.send("axiom-api", raw)
        A.STORE.legs[self.run][-1]["platform"] = "okx"
        f = self.helius_conn()
        self.subscribe(f, sig)
        self.notify(f)
        self.assertIsNone(A.STORE.legs[self.run][-1].get("_channelArrivals"))

    # ── privacy ──
    def test_no_body_header_query_or_user_id_persisted(self):
        import base64
        import contextlib
        import io
        raw, sig = self.tx()
        api_body = self.api_body(raw)
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            f1 = self.send("axiom-api", raw)
            f2 = self.send("hellomoon", raw)
            self.clock += 300
            self.cluster(sig)
            h = self.helius_conn()
            A.addons[0].request(h)
            A.addons[0].response(h)
            self.subscribe(h, sig)
            self.notify(h)
            surfaces = {
                "timeline": A.STORE.timeline(self.run),
                "timelineFull": A.STORE.timeline(self.run, full=True),
                "events": dict(A.STORE.events),
                "diag": dict(A.STORE.diag),
                "runDiag": {k: dict(v) for k, v in A.STORE.run_diag.items()},
                "legs": A.STORE.legs[self.run],
                "meta": [f1.metadata, f2.metadata],
                "health": _http_json("GET", "http://127.0.0.1:8072/health")[1],
                "timelineHttp": _http_json("GET", f"http://127.0.0.1:8072/timeline/{self.run}?full=1")[1],
                "stdio": [out.getvalue(), err.getvalue()],
            }
        secrets = [api_body, base64.b64encode(raw).decode(), self.PREFIX, self.USER, self.PAIR, self.HELIUS_KEY,
                   "api-key", self.COOKIE, "synthetic-query", "k="]
        for name, value in surfaces.items():
            dumped = json.dumps(value, default=str)
            for s in secrets:
                self.assertNotIn(s, dumped, (name, s[:24]))
        self.assertIn(sig, json.dumps(surfaces["timelineFull"]), "the public signature is the anchor")
        self.assertEqual(surfaces["health"]["addonVersion"], "2026.12.25-okx-sol-relay-v10.54")
        self.assertEqual(surfaces["health"]["diag"].get("axiomUserTxAdopted"), 1)

    # ── v10.34: opaque api body prefix ──
    def test_api_body_opaque_prefix(self):
        import base64
        raw = base64.b64decode(self.VEC["mainnet"]["b64"])
        sig = self.VEC["mainnet"]["sig"]
        tx = base64.b64encode(raw).decode()
        h = {"origin": "https://axiom.trade"}
        for prefix in (self.PREFIX, "AbCd1234", "x", "p" * 32, "1795.358/6+"):
            with self.subTest(prefix=len(prefix)):
                self.assertEqual(A._axiom_send_sig("axiom-api", h, f"0|0|{prefix}:{tx}".encode()), (sig, None, (0, 0)))
        two_sig = base64.b64encode(base64.b64decode(self.VEC["synthetic"]["twoSig"]["b64"])).decode()
        legacy = base64.b64encode(bytes([1]) + b"\x41" * 64 + b"\x41" * 40).decode()
        for name, body, reason in [
            ("missing prefix", f"0|0|:{tx}", "body-shape"),
            ("no separator", f"0|0|{tx}", "body-shape"),
            ("prefix over 32", f"0|0|{'p' * 33}:{tx}", "body-shape"),
            ("prefix with pipe", f"0|0|a|b:{tx}", "body-shape"),
            ("two txs colon", f"0|0|{self.PREFIX}:{tx}:{tx}", "body-shape"),
            ("two txs pipe", f"0|0|{self.PREFIX}:{tx}|{self.PREFIX}:{tx}", "body-shape"),
            ("two txs comma", f"0|0|{self.PREFIX}:{tx},{self.PREFIX}:{tx}", "body-shape"),
            ("non-base64 tx", f"0|0|{self.PREFIX}:{tx[:-4]}!!!!", "body-shape"),
            ("bad padding", f"0|0|{self.PREFIX}:{tx}A", "body-shape"),
            ("trailing newline", f"0|0|{self.PREFIX}:{tx}\n", "body-shape"),
            ("non-ascii prefix", f"0|0|préfix:{tx}", "body-shape"),
            ("legacy tx", f"0|0|{self.PREFIX}:{legacy}", "not-v1"),
            ("multi-signer tx", f"0|0|{self.PREFIX}:{two_sig}", "not-single-signer"),
            ("legacy tx, other numbers", f"7|42|{self.PREFIX}:{legacy}", "not-v1"),
        ]:
            with self.subTest(name):
                self.assertEqual(A._axiom_send_sig("axiom-api", h, body.encode("utf-8")), (None, reason, None))
        # End to end: a live-length 9-char prefix anchors a leg; nothing of it is kept anywhere.
        raw2, sig2 = self.tx()
        f = self.send("axiom-api", raw2)
        legs = self.axiom_legs()
        self.assertEqual([x["_axiomSig"] for x in legs], [sig2])
        self.assertEqual(A.STORE.diag["axiomSendLeg"], 1)
        self.assertFalse([k for k in A.STORE.diag if k.startswith("axiomSendUnproven")])
        dumped = json.dumps([A.STORE.timeline(self.run, full=True), dict(A.STORE.events), dict(A.STORE.diag),
                             legs, f.metadata], default=str)
        self.assertNotIn(self.PREFIX, dumped)

    # ── v10.45: api body leading numbers (MEV Off "0|0", MEV Reduced another pair) ──
    def test_v1045_any_leading_numbers_decode_the_same_signature(self):
        import base64
        raw = base64.b64decode(self.VEC["mainnet"]["b64"])
        sig = self.VEC["mainnet"]["sig"]
        h = {"origin": "https://axiom.trade"}
        base = A._axiom_send_sig("axiom-api", h, self.api_body(raw).encode())
        self.assertEqual(base, (sig, None, (0, 0)))
        for flags, pair in [("1|0", (1, 0)), ("0|1", (0, 1)), ("12|3456", (12, 3456)), ("9999|9999", (9999, 9999)),
                            ("0012|7", (12, 7)), ("0000|0", (0, 0))]:
            with self.subTest(flags=flags):
                self.assertEqual(A._axiom_send_sig("axiom-api", h, self.api_body(raw, flags).encode()),
                                 (sig, None, pair), "same tx → same signature as its 0|0 form; numbers not interpreted")
        for flags in ["12345|0", "0|10000", "|0", "0|", "|", "-1|0", "0|-1", "+1|0", "a|0", "0|b", "1.5|0", "0x1|0",
                      "1_0|0", " 1|0", "1 |0", "0|0|0", "1|0|0", "0",
                      "١|0", "0|٣", "１|0", "²|0", "১|২"]:
            with self.subTest(flags=flags.encode("unicode_escape").decode()):
                body = self.api_body(raw, flags).encode("utf-8")
                self.assertEqual(A._axiom_send_sig("axiom-api", h, body), (None, "body-shape", None))
        # ASCII [0-9] is in the pattern itself, not only a side effect of the ASCII decode (Python \d is Unicode).
        for flags in ("١|0", "１|2", "0|३"):
            self.assertIsNone(A._AXIOM_API_BODY_RE.fullmatch(f"{flags}|p:AAAA"), flags)
        self.assertIsNotNone(A._AXIOM_API_BODY_RE.fullmatch("1|2|p:AAAA"))
        # Every other check is unchanged under other numbers.
        legacy = base64.b64encode(bytes([1]) + b"\x41" * 64 + b"\x41" * 40).decode()
        tx = base64.b64encode(raw).decode()
        for name, body, reason in [
            ("other origin", (self.api_body(raw, "1|0"), {"origin": "https://evil.example"}), "origin"),
            ("prefix over 32", (f"1|0|{'p' * 33}:{tx}", h), "body-shape"),
            ("missing prefix", (f"12|3456|:{tx}", h), "body-shape"),
            ("two txs", (f"1|0|{self.PREFIX}:{tx}:{tx}", h), "body-shape"),
            ("non-base64 tx", (f"0|1|{self.PREFIX}:{tx[:-4]}!!!!", h), "body-shape"),
            ("legacy tx", (f"1|0|{self.PREFIX}:{legacy}", h), "not-v1"),
            ("oversized", ("1|0|p:" + "A" * (4 * A.AXIOM_SEND_BODY_MAX), h), "size"),
        ]:
            with self.subTest(name):
                text, headers = body
                self.assertEqual(A._axiom_send_sig("axiom-api", headers, text.encode()), (None, reason, None))

    def test_v1045_api_with_other_numbers_folds_with_hellomoon(self):
        raw, sig = self.tx()
        t_api = self.clock
        self.send("axiom-api", raw, body=self.api_body(raw, "1|0"))
        for r in ("lax", "nyc", "fra"):
            self.clock += 1  # the Hellomoon copies follow the api send by 0-1 ms live
            self.send("hellomoon", raw, host=f"{r}.lunar-lander.hellomoon.io")
        legs = self.axiom_legs()
        self.assertEqual(len(legs), 1, "api send (MEV Reduced numbers) + Hellomoon fanout = one logical leg")
        self.assertEqual(legs[0]["tOrderOutMs"], t_api, "anchored on the earliest send, the api request")
        self.assertEqual(legs[0]["_axiomSend"]["firstTransport"], "axiom-api")
        self.assertEqual(legs[0]["_axiomSend"]["transports"], {"axiom-api": 1, "hellomoon": 3})
        self.assertEqual(self.polls, [sig])
        self.clock += 300
        self.cluster(sig)
        self.assertEqual(self.rows()[0]["hkL1aMs"], 303, "HK-L1a′ from the api send (first) to the user-tx frame")
        self.assertFalse([k for k in A.STORE.diag if k.startswith("axiomSendUnproven")])
        # Hellomoon first, then the api body: the leg stays anchored on the first (Hellomoon) send.
        raw2, sig2 = self.tx(0x63)
        self.clock += 5000
        t_hm = self.clock
        self.send("hellomoon", raw2)
        self.clock += 1
        self.send("axiom-api", raw2, body=self.api_body(raw2, "12|3456"))
        leg2 = next(x for x in self.axiom_legs() if x["_axiomSig"] == sig2)
        self.assertEqual(leg2["tOrderOutMs"], t_hm)
        self.assertEqual(leg2["_axiomSend"]["firstTransport"], "hellomoon")
        self.assertEqual(leg2["_axiomSend"]["transports"], {"hellomoon": 1, "axiom-api": 1})

    def test_v1045_api_only_round_gets_a_leg(self):
        raw, sig = self.tx()
        t_api = self.clock
        self.send("axiom-api", raw, body=self.api_body(raw, "0|1"))
        legs = self.axiom_legs()
        self.assertEqual([(x["_axiomSig"], x["tOrderOutMs"]) for x in legs], [(sig, t_api)],
                         "a round whose page sends only the api request still has its order leg")
        self.assertEqual(legs[0]["_axiomSend"]["transports"], {"axiom-api": 1})

    def test_v1045_different_signature_within_1s_vetoes(self):
        raw_a, sig_a = self.tx(0x41)
        raw_b, sig_b = self.tx(0x52)
        self.send("axiom-api", raw_a, body=self.api_body(raw_a, "1|0"))
        self.clock += 40
        self.send("axiom-api", raw_b, body=self.api_body(raw_b, "1|0"))
        legs = self.axiom_legs()
        self.assertEqual(len(legs), 1, "the conflicting signature gets no leg")
        self.assertTrue(legs[0]["_anchorVeto"])
        self.assertEqual(legs[0]["incomplete"], "axiom-send-sig-conflict")
        self.clock += 20
        self.send("hellomoon", raw_b)
        self.assertEqual(len(self.axiom_legs()), 1)
        self.assertEqual(A.STORE.diag["axiomSendSigConflict"], 1)
        self.assertEqual(A.STORE.diag["axiomSendConflictSig"], 1)
        self.assertEqual(A.STORE.run_diag[self.run]["axiomSendApiFlags.1|0"], 2, "both api sends decoded")

    def test_v1045_flags_diag_counts_pairs_bounded(self):
        pairs = ["0|0", "1|0", "0|1", "12|3456", "9999|9999", "5|5", "0|0", "0012|3456"]
        for i, flags in enumerate(pairs):
            raw, _ = self.tx(0x10 + i)
            self.clock += 1500  # a new trade each time (outside the 1 s fanout veto)
            self.send("axiom-api", raw, body=self.api_body(raw, flags))
        self.assertEqual(len(self.axiom_legs()), len(pairs))
        expected = {"axiomSendApiFlags.0|0": 2, "axiomSendApiFlags.1|0": 1, "axiomSendApiFlags.0|1": 1,
                    "axiomSendApiFlags.12|3456": 2, "axiomSendApiFlags.other": 2}
        flag_keys = lambda d: {k: v for k, v in d.items() if k.startswith("axiomSendApiFlags.")}
        self.assertEqual(flag_keys(A.STORE.run_diag[self.run]), expected, "≤ 4 pairs, later pairs share .other")
        self.assertEqual(flag_keys(A.STORE.diag), expected)
        # Hellomoon sends and rejected api bodies are not counted; a send with no capture window is never parsed.
        raw, _ = self.tx(0x70)
        self.clock += 1500
        self.send("hellomoon", raw)
        self.send("axiom-api", raw, body=self.api_body(raw, "12345|0"))
        self.assertEqual(A.STORE.diag["axiomSendUnproven.axiom-api.body-shape"], 1)
        self.assertEqual(flag_keys(A.STORE.run_diag[self.run]), expected)
        tl = A.STORE.timeline(self.run)
        self.assertEqual(flag_keys(tl["diag"]), expected, "per-run counter in the timeline diag")
        health = _http_json("GET", "http://127.0.0.1:8072/health")[1]
        self.assertEqual(flag_keys(health["diag"]), expected, "global counter in /health diag")
        A.STORE.mark_close(self.run)
        raw, _ = self.tx(0x71)
        self.clock += 1500
        self.send("axiom-api", raw, body=self.api_body(raw, "1|0"))
        self.assertEqual(A.STORE.diag["axiomSendApiFlags.1|0"], 1)
        self.assertEqual(A.STORE.run_diag[self.run]["axiomSendApiFlags.1|0"], 1)
        # A window captured at hook entry that closed before the count → global only.
        A.STORE.note_axiom_api_flags((self.run, A.STORE.marks[self.run].get("epoch")), (1, 0), self.clock)
        self.assertEqual(A.STORE.diag["axiomSendApiFlags.1|0"], 2)
        self.assertEqual(A.STORE.run_diag[self.run]["axiomSendApiFlags.1|0"], 1)
        # Content-free: keys carry only the two integers; no prefix, signature or body.
        dumped = json.dumps([dict(A.STORE.diag), {k: dict(v) for k, v in A.STORE.run_diag.items()}])
        self.assertNotIn(self.PREFIX, dumped)
        self.assertNotIn("0012", dumped)
        for k in flag_keys(A.STORE.diag):
            self.assertRegex(k, r"^axiomSendApiFlags\.(?:other|(?:0|[1-9][0-9]{0,3})\|(?:0|[1-9][0-9]{0,3}))$")

    # ── v10.34: user-tx reasons and transport shapes ──
    def ws_frame(self, payload, is_text=True, host="cluster9.axiom.trade"):
        msg = FakeWSMsg(payload)
        msg.is_text = is_text
        f = FakeFlow(host, "/", "GET")
        f.websocket = types.SimpleNamespace(messages=[msg])
        A.addons[0].websocket_message(f)

    def frame_obj(self, sig, side="buy", room=None, content=None):
        return {"room": room or ("sol-v2|user-tx:" + self.USER), "seq": "D5B__g0AAg",
                "content": content if content is not None else [sig, "2026-11-22T06:29:38.913Z", side, self.PAIR]}

    def test_user_tx_invalid_reasons(self):
        _, sig = self.tx()
        room = "sol-v2|user-tx:" + self.USER
        ok = self.frame_obj(sig)
        self.assertEqual(A._axiom_user_tx_frame(json.dumps(ok).encode()), (["axiomUserTx"], [(sig, "buy", None)]))
        self.assertEqual(A._axiom_user_tx_frame(json.dumps(ok)), (["axiomUserTx"], [(sig, "buy", None)]))
        cases = [
            ("not-json", b"42[\"user-tx:\"," + b"{}]", True),
            ("not-json", b"\xff\xfeuser-tx:", True),
            ("binary", b"\x82\xa4room\xb3sol-v2|user-tx:" + self.USER.encode(), False),
            ("top-type-str", json.dumps("sol-v2|user-tx:" + self.USER), True),
            ("room", json.dumps({"room": "sol-v2|t:Mint|user-tx:" + self.USER, "content": ok["content"]}), True),
            ("room", json.dumps({"room": "sol-v2|user-tx:" + "z" * 12, "content": ok["content"]}), True),
            ("room", json.dumps({"room": "sol-v2|user-tx:" + "a" * 7, "content": ok["content"]}), True),
            ("room", json.dumps({"room": "sol-v2|user-tx:" + "a" * 65, "content": ok["content"]}), True),
            ("room", json.dumps({"rooms": room, "content": ok["content"]}), True),
            ("content-type", json.dumps({"room": room, "content": {"0": sig}}), True),
            ("content-type", json.dumps({"room": room}), True),
            ("content-len-0", json.dumps({"room": room, "content": []}), True),
            ("content-len-3", json.dumps({"room": room, "content": ok["content"][:3]}), True),
            ("sig", json.dumps({"room": room, "content": ["0x" + "ab" * 32] + ok["content"][1:]}), True),
            ("sig", json.dumps({"room": room, "content": [None] + ok["content"][1:]}), True),
            ("at", json.dumps({"room": room, "content": [sig, None, "buy", self.PAIR]}), True),
            ("side", json.dumps({"room": room, "content": [sig, "t", "swap", self.PAIR]}), True),
            ("side", json.dumps({"room": room, "content": [sig, "t", "BUY", self.PAIR]}), True),
            ("pair", json.dumps({"room": room, "content": [sig, "t", "sell", 42]}), True),
            ("batch-size", json.dumps([ok] * 33), True),
            ("batch-size", "\n".join([json.dumps(ok)] * 33), True),
        ]
        for reason, payload, is_text in cases:
            with self.subTest(reason=reason, n=len(payload)):
                self.assertIn(reason, A.AXIOM_USER_TX_INVALID_REASONS)
                self.assertEqual(A._axiom_user_tx_frame(payload, is_text),
                                 (["axiomUserTxInvalid." + reason], []))
        # A scalar JSON number/bool/null cannot contain "user-tx:" (prefiltered), so those reasons are
        # checked on the item helper directly.
        self.assertEqual(A._axiom_user_tx_item(7)[0], "top-type-num")
        self.assertEqual(A._axiom_user_tx_item(True)[0], "top-type-bool")
        self.assertEqual(A._axiom_user_tx_item(None)[0], "top-type-null")
        self.assertEqual(A._axiom_user_tx_item("x")[0], "top-type-str")
        # Frames without "user-tx:" are skipped before decode (public trades, balances).
        for payload in (json.dumps({"room": "sol-v2|t:Mint", "content": ok["content"]}),
                        json.dumps({"room": "sol-v2|balance-updates-user:" + self.USER, "content": [1]}),
                        b"\x00\x01binary", "not json"):
            self.assertEqual(A._axiom_user_tx_frame(payload, False), ([], []))

    def test_user_tx_tolerated_shapes(self):
        _, sig = self.tx()
        _, other = self.tx(0x63)
        ok = self.frame_obj(sig, "sell")
        pub = {"room": "sol-v2|t:Mint" + "8" * 31, "content": [other, "t", "buy", self.PAIR]}
        expect = (["axiomUserTx"], [(sig, "sell", None)])
        for name, payload, is_text in [
            ("live single object as bytes", json.dumps(ok, separators=(",", ":")).encode(), True),
            ("binary opcode carrying json", json.dumps(ok).encode(), False),
            ("array", json.dumps([ok]), True),
            ("array with public item first", json.dumps([pub, 5, "x", ok]), True),
            ("array same sig twice", json.dumps([ok, ok]), True),
            ("array invalid user-tx item then valid", json.dumps([self.frame_obj(sig, "swap"), ok]), True),
            ("array of 32", json.dumps([pub] * 31 + [ok]), True),
            ("ndjson", json.dumps(pub) + "\n" + json.dumps(ok) + "\n", True),
            ("ndjson crlf", (json.dumps(ok) + "\r\n" + json.dumps(pub)).encode(), True),
            ("content extra items", json.dumps(self.frame_obj(sig, "sell", content=[
                sig, "2026-11-22T06:29:38.913Z", "sell", self.PAIR, {"x": 1}, 9])), True),
            ("room id 8 chars", json.dumps(self.frame_obj(sig, "sell", room="sol-v2|user-tx:abcdef12")), True),
            ("room id 64 chars", json.dumps(self.frame_obj(sig, "sell", room="sol-v2|user-tx:" + "A-" * 32)), True),
            ("room id no dashes", json.dumps(self.frame_obj(sig, "sell",
                                                            room="sol-v2|user-tx:" + self.USER.replace("-", ""))),
             True),
        ]:
            with self.subTest(name):
                self.assertEqual(A._axiom_user_tx_frame(payload, is_text), expect)
        # v10.35: distinct valid signatures are all returned in frame order (each matched to its own leg later)
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([ok, self.frame_obj(other)])),
                         (["axiomUserTx"], [(sig, "sell", None), (other, "buy", None)]))
        self.assertEqual(A._axiom_user_tx_frame(json.dumps(self.frame_obj(other)) + "\n" + json.dumps(ok)),
                         (["axiomUserTx"], [(other, "buy", None), (sig, "sell", None)]))
        # same signature with both sides → that signature is ambiguous and not returned; others still are
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([ok, self.frame_obj(sig, "buy")])),
                         (["axiomUserTxAmbiguousSide"], []))
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([ok, self.frame_obj(other), self.frame_obj(sig, "buy")])),
                         (["axiomUserTxAmbiguousSide", "axiomUserTx"], [(other, "buy", None)]))
        # a batch whose only user-tx-looking item is malformed → that item's reason
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([pub, self.frame_obj(sig, room="sol-v2|user-tx:x")])),
                         (["axiomUserTxInvalid.room"], []))
        # NDJSON with one non-JSON line is not decoded at all
        self.assertEqual(A._axiom_user_tx_frame(json.dumps(ok) + "\nping"),
                         (["axiomUserTxInvalid.not-json"], []))
        # public rooms never count, even inside a batch and even when they carry the leg's signature
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([{"room": "sol-v2|t:Mint", "content": ok["content"]},
                                                            {"room": "user-tx:" + self.USER,
                                                             "content": ok["content"]}])),
                         (["axiomUserTxInvalid.room"], []))

    def test_user_tx_batches_end_to_end(self):
        raw, sig = self.tx()
        _, other = self.tx(0x63)
        self.send("axiom-api", raw)
        leg = self.axiom_legs()[0]
        self.clock += 200
        # ambiguous side: the leg's signature as both buy and sell in one frame → nothing adopted
        self.ws_frame(json.dumps([self.frame_obj(sig), self.frame_obj(sig, "sell")]).encode())
        self.assertIsNone(leg["tSuccessPushMs"])
        self.assertEqual(A.STORE.diag["axiomUserTxAmbiguousSide"], 1)
        self.assertEqual(A.STORE.run_diag[self.run]["axiomUserTxAmbiguousSide"], 1)
        self.assertEqual(A.STORE.diag.get("axiomUserTx", 0), 0)
        self.assertEqual(A.STORE.diag.get("axiomUserTxAdopted", 0), 0)
        # non-JSON binary frame → reason binary, nothing adopted
        self.ws_frame(b"\x93\xa5room\xb0sol-v2|user-tx:" + bytes(range(0x80, 0x90)), is_text=False)
        self.assertIsNone(leg["tSuccessPushMs"])
        self.assertEqual(A.STORE.diag["axiomUserTxInvalid.binary"], 1)
        # public sol-v2|t: frame with the leg's signature never counts
        self.ws_frame(json.dumps({"room": "sol-v2|t:Mint", "content": [sig, "t", "buy", self.PAIR]}).encode())
        self.assertIsNone(leg["tSuccessPushMs"])
        # live shape inside a JSON array with a public item → adopted at this frame's hook entry
        self.clock += 150
        self.ws_frame(json.dumps([{"room": "sol-v2|t:Mint", "content": []}, self.frame_obj(sig)],
                                 separators=(",", ":")).encode())
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        self.assertEqual(leg["successEvidence"]["side"], "buy")
        self.assertEqual(A.STORE.diag["axiomUserTxAdopted"], 1)
        frozen = self.clock
        self.clock += 50
        self.ws_frame("\n".join([json.dumps(self.frame_obj(sig))] * 2))
        self.assertEqual(leg["tSuccessPushMs"], frozen)
        self.assertEqual(A.STORE.diag["axiomUserTxRepeat"], 1)
        A.STORE.mark_close(self.run)
        dumped = json.dumps([A.STORE.timeline(self.run, full=True), dict(A.STORE.diag),
                             {k: dict(v) for k, v in A.STORE.run_diag.items()}, A.STORE.legs[self.run]], default=str)
        for secret in (self.USER, self.PAIR, "D5B__g0AAg", "2026-11-22T06:29:38.913Z"):
            self.assertNotIn(secret, dumped)
        self.assertFalse([k for k in A.STORE.diag if k.startswith("axiomUserTxInvalid.")
                          and k[len("axiomUserTxInvalid."):] not in A.AXIOM_USER_TX_INVALID_REASONS])

    # ── v10.35: every batch entry is tried against the send legs by exact signature ──
    def test_batch_matching_sig_second_entry_adopted(self):
        raw, sig = self.tx()
        _, prev_sell = self.tx(0x63)  # e.g. the previous round's sell, no open leg here
        self.send("axiom-api", raw)
        leg = self.axiom_legs()[0]
        self.clock += 275
        self.ws_frame(json.dumps([self.frame_obj(prev_sell, "sell"), self.frame_obj(sig, "buy")]).encode())
        self.assertEqual(leg["tSuccessPushMs"], self.clock, "proxy observation time of the frame")
        self.assertEqual(leg["successEvidence"]["txHash"], sig)
        self.assertEqual(leg["successEvidence"]["side"], "buy")
        self.assertEqual(A.STORE.diag["axiomUserTx"], 1)
        self.assertEqual(A.STORE.diag["axiomUserTxAdopted"], 1)
        self.assertEqual(A.STORE.diag["axiomUserTxNoLeg"], 1, "the other signature routes nowhere")
        A.STORE.mark_close(self.run)
        self.assertEqual(self.rows()[0]["hkL1aMs"], 275)

    def test_batch_ndjson_matching_sig_second_line_adopted(self):
        raw, sig = self.tx()
        _, other = self.tx(0x63)
        self.send("hellomoon", raw)
        leg = self.axiom_legs()[0]
        self.clock += 190
        self.ws_frame(json.dumps(self.frame_obj(other, "sell")) + "\n" + json.dumps(self.frame_obj(sig, "sell")))
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        self.assertEqual(leg["successEvidence"]["side"], "sell")
        self.assertEqual(A.STORE.diag["axiomUserTxAdopted"], 1)
        self.assertEqual(A.STORE.diag["axiomUserTxNoLeg"], 1)

    def test_batch_two_sigs_each_matches_only_its_own_leg(self):
        raw_buy, sig_buy = self.tx(0x41)
        raw_sell, sig_sell = self.tx(0x63)
        _, stray = self.tx(0x05)
        self.send("axiom-api", raw_buy)
        buy_leg = self.axiom_legs()[0]
        self.clock += 1500
        self.send("axiom-api", raw_sell)
        sell_leg = [x for x in self.axiom_legs() if x is not buy_leg][0]
        self.clock += 300
        # one matching signature + one stray → only the buy leg adopts; the sell leg stays open
        self.ws_frame(json.dumps([self.frame_obj(stray, "sell"), self.frame_obj(sig_buy, "buy")]))
        self.assertEqual(buy_leg["tSuccessPushMs"], self.clock)
        self.assertEqual(buy_leg["successEvidence"]["txHash"], sig_buy)
        self.assertIsNone(sell_leg["tSuccessPushMs"])
        t_buy_success = self.clock
        self.clock += 120
        # previous round's buy (already adopted) + this round's sell in one frame → the sell is not lost
        self.ws_frame(json.dumps([self.frame_obj(sig_buy, "buy"), self.frame_obj(sig_sell, "sell")]))
        self.assertEqual(buy_leg["tSuccessPushMs"], t_buy_success, "first observation stays frozen")
        self.assertEqual(sell_leg["tSuccessPushMs"], self.clock)
        self.assertEqual(sell_leg["successEvidence"]["txHash"], sig_sell)
        self.assertEqual(sell_leg["successEvidence"]["side"], "sell")
        self.assertEqual(A.STORE.diag["axiomUserTxAdopted"], 2)
        self.assertEqual(A.STORE.diag["axiomUserTxRepeat"], 1)
        self.assertEqual(A.STORE.diag["axiomUserTxNoLeg"], 1)
        self.assertEqual(A.STORE.diag.get("axiomUserTxAmbiguous", 0), 0)

    def test_batch_entry_before_its_send_not_adopted(self):
        raw_buy, sig_buy = self.tx(0x41)
        raw_sell, sig_sell = self.tx(0x63)
        self.send("axiom-api", raw_buy)
        buy_leg = self.axiom_legs()[0]
        self.clock += 1500  # beyond AXIOM_SEND_FANOUT_MS: a separate leg, not a conflicting fanout
        self.send("axiom-api", raw_sell)
        sell_leg = [x for x in self.axiom_legs() if x is not buy_leg][0]
        self.clock += 100
        sell_leg["tOrderOutMs"] = self.clock + 50  # synthetic: this leg's send time lies after the frame
        self.ws_frame(json.dumps([self.frame_obj(sig_sell, "sell"), self.frame_obj(sig_buy, "buy")]))
        self.assertIsNone(sell_leg["tSuccessPushMs"])
        self.assertEqual(buy_leg["tSuccessPushMs"], self.clock)
        self.assertEqual(A.STORE.diag["axiomUserTxBeforeSend"], 1)
        self.assertEqual(A.STORE.diag["axiomUserTxAdopted"], 1)

    def test_batch_same_sig_both_sides_not_adopted(self):
        raw, sig = self.tx()
        self.send("axiom-api", raw)
        leg = self.axiom_legs()[0]
        self.clock += 200
        self.ws_frame("\n".join([json.dumps(self.frame_obj(sig, "sell")), json.dumps(self.frame_obj(sig, "buy"))]))
        self.assertIsNone(leg["tSuccessPushMs"])
        self.assertEqual(A.STORE.diag["axiomUserTxAmbiguousSide"], 1)
        self.assertEqual(A.STORE.diag.get("axiomUserTxAdopted", 0), 0)
        # a later unambiguous frame still adopts at its own observation time
        self.clock += 40
        self.ws_frame(json.dumps(self.frame_obj(sig, "buy")))
        self.assertEqual(leg["tSuccessPushMs"], self.clock)

    def test_batch_size_limit(self):
        raw, sig = self.tx()
        self.send("axiom-api", raw)
        leg = self.axiom_legs()[0]
        self.clock += 200
        others = [self.tx(0x60 + i)[1] for i in range(A.AXIOM_USER_TX_BATCH_MAX)]
        over = [self.frame_obj(o, "sell") for o in others] + [self.frame_obj(sig)]
        self.assertEqual(len(over), A.AXIOM_USER_TX_BATCH_MAX + 1)
        self.ws_frame(json.dumps(over))
        self.ws_frame("\n".join(json.dumps(x) for x in over))
        self.assertIsNone(leg["tSuccessPushMs"])
        self.assertEqual(A.STORE.diag["axiomUserTxInvalid.batch-size"], 2)
        # at the limit every distinct signature is returned (bounded by AXIOM_USER_TX_BATCH_MAX)
        at = over[1:]
        keys, entries = A._axiom_user_tx_frame(json.dumps(at))
        self.assertEqual((keys, len(entries), entries[-1]), (["axiomUserTx"], A.AXIOM_USER_TX_BATCH_MAX, (sig, "buy", None)))
        self.ws_frame(json.dumps(at))
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        self.assertEqual(A.STORE.diag["axiomUserTxNoLeg"], A.AXIOM_USER_TX_BATCH_MAX - 1)

    # ── other platforms unaffected ──
    def test_existing_platforms_unaffected(self):
        self.assertEqual(sorted(A.RULES), ["binance", "fomo", "gmgn", "okx", "padre"])
        for host, path in [("api.axiom.trade", "/wo/batched-send-tx-v4"),
                           ("tyo.lunar-lander.hellomoon.io", "/sendBatch-cors")]:
            self.assertIsNone(A._classify_order(host, path, "POST"))
        self.assertIsNone(A._classify_ws("cluster9.axiom.trade"))
        # An OKX Solana BlockRazor send keeps its v10.32 shape.
        body = __import__("base64").b64encode(self.tx()[0]).decode()
        meta = A._okx_rpc_request("hongkong.solana.blockrazor.io", "/v2/sendTransaction", "POST",
                                  {"origin": "https://web3.okx.com"}, body)
        self.assertEqual(meta["source"], "okx-solana-send")
        # Axiom bodies sent with the OKX origin to Axiom hosts are not OKX legs either.
        raw, _ = self.tx()
        self.send("axiom-api", raw, origin="https://web3.okx.com")
        self.assertEqual(A.STORE.legs.get(self.run, []), [])


# ── v10.36 Axiom EVM test signer ──────────────────────────────────────────────
# No secp256k1/RLP library is installed offline, so the test builds and signs EIP-1559 txs itself with a minimal
# pure-Python secp256k1 ECDSA over THROWAWAY keys (sha256 of fixed test labels below — never a real wallet,
# never funded). Nothing here comes from a live capture body; addresses/calldata are synthetic. v10.41: the curve
# and RLP helpers moved into the addon (sender recovery); the signer uses them.
_SECP_P, _SECP_N, _SECP_G = A._SECP_P, A._SECP_N, A._SECP_G
_secp_add, _secp_mul, _rlp_enc = A._secp_add, A._secp_mul, A._rlp_encode
_EVM_TEST_KEY = int.from_bytes(__import__("hashlib").sha256(b"speedex-hk-axiom-evm-throwaway-test-key").digest(), "big") % _SECP_N
_EVM_TEST_KEY2 = int.from_bytes(__import__("hashlib").sha256(b"speedex-hk-axiom-evm-throwaway-test-key-2").digest(), "big") % _SECP_N


def _evm_key_addr(key):
    """Address of a throwaway test key (keccak256 of the uncompressed public key, last 20 bytes)."""
    pub = _secp_mul(key)
    return "0x" + A._keccak256(pub[0].to_bytes(32, "big") + pub[1].to_bytes(32, "big"))[-20:].hex()


def _evm_type2_tx(chain_id, nonce, data, to=b"\x7a" * 20, key=_EVM_TEST_KEY, r_override=None):
    """Signed EIP-1559 tx (0x-hex) over the throwaway key → (raw_hex, keccak hash)."""
    unsigned = [chain_id, nonce, 1_000_000_000, 3_000_000_000, 250_000, to, 0, data, []]
    digest = int.from_bytes(A._keccak256(b"\x02" + _rlp_enc(unsigned)), "big")
    k = int.from_bytes(__import__("hashlib").sha256(key.to_bytes(32, "big") + digest.to_bytes(32, "big")).digest(), "big") % _SECP_N
    R = _secp_mul(k)
    r = R[0] % _SECP_N
    s = pow(k, -1, _SECP_N) * (digest + r * key) % _SECP_N
    y = R[1] & 1
    if s > _SECP_N // 2:
        s, y = _SECP_N - s, y ^ 1
    raw = b"\x02" + _rlp_enc(unsigned + [y, r if r_override is None else r_override, s])
    return "0x" + raw.hex(), "0x" + A._keccak256(raw).hex()


def _evm_sig_valid(raw_hex):
    """Test sanity: the fixture's (r, s) verifies against the throwaway public key."""
    raw = bytes.fromhex(raw_hex[2:])
    fields, _ = A._rlp_decode(raw, 1)
    digest = int.from_bytes(A._keccak256(b"\x02" + _rlp_enc(fields[:9])), "big")
    r, s = int.from_bytes(fields[10], "big"), int.from_bytes(fields[11], "big")
    w = pow(s, -1, _SECP_N)
    pt = _secp_add(_secp_mul(digest * w % _SECP_N), _secp_mul(r * w % _SECP_N, _secp_mul(_EVM_TEST_KEY)))
    return pt is not None and pt[0] % _SECP_N == r


_SWAP_DATA = bytes.fromhex("7ff36ab5") + b"\x00" * 31 + b"\x01" + b"\x00" * 64  # synthetic swap calldata
_APPROVE_DATA = bytes.fromhex("095ea7b3") + b"\x00" * 12 + b"\x5b" * 20 + b"\xff" * 32  # approve(spender, max)


class TestAxiomEvm(unittest.TestCase):
    """v10.36: Axiom EVM (BSC + Robinhood) order-out legs. Sends on api.axiom.trade /wo/batched-(bnb|rh)-send-tx
    and the Robinhood sequencer eth_sendRawTransaction; legs keyed by (chainId, hash); same-hash fanout folds;
    approve txs are their own legs; unauthorized chains counted (v10.38 success push: TestAxiomEvmPushV1038). Txs are signed in the test
    with a throwaway key (see _EVM_TEST_KEY); cookies/keys are synthetic."""

    COOKIE = "synthetic-axiom-evm-cookie-value-42"

    def setUp(self):
        fresh()
        self.clock = time.monotonic() * 1000 + 10
        self.polls = []
        for target, replacement in [("_mono_ms", lambda: self.clock),
                                    ("_poll_receipt", lambda *a: self.polls.append(a[3]))]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)
        p = patch.object(A.HEADS, "snapshot", lambda rid, t: {c: {
            "version": 1, "chain": c, "epoch": rid, "height": 40, "anchorTs": t,
            "observedTs": t - 1, "sampleAgeMs": 1} for c in A.CHAINS})
        p.start(); self.addCleanup(p.stop)
        self.run = "axiom-evm-window"

    def open(self, legs):
        A.STORE.mark_open(self.run, manifest={"version": 1, "runId": self.run, "legs": legs})
        self.clock += 100

    def post(self, transport, txs=None, body=None, origin="https://axiom.trade", rpc_id=7, respond=True):
        if transport == "rh-sequencer":
            host, path = "sequencer.mainnet.chain.robinhood.com", "/"
            if body is None:
                body = json.dumps({"jsonrpc": "2.0", "id": rpc_id, "method": "eth_sendRawTransaction", "params": txs})
        else:
            host = "api.axiom.trade"
            path = "/wo/batched-bnb-send-tx" if transport == "axiom-bnb-api" else "/wo/batched-rh-send-tx"
            if body is None:
                obj = {"txs": txs, "sherwood": False, "v": 2}
                if transport == "axiom-bnb-api":
                    obj.update(antiMevRpc=True, allAnswers=False)
                body = json.dumps(obj)
        headers = {"cookie": self.COOKIE, "authorization": "Bearer " + self.COOKIE,
                   "content-type": "application/json"}
        if origin is not None:
            headers["origin"] = origin
        f = FakeFlow(host, path, "POST", headers=headers)
        f.request.content = body.encode() if isinstance(body, str) else body
        A.addons[0].request(f)
        if respond:
            A.addons[0].response(f)
        return f

    def legs(self):
        return [x for x in A.STORE.legs.get(self.run, []) if x.get("platform") == "axiom"]

    def rows(self, full=True):
        return [x for x in A.STORE.timeline(self.run, full=full)["legs"] if x.get("platform") == "axiom"
                and x.get("anchorRole") in ("order", "approve")]

    # ── decode ──
    def test_tx_facts_from_signed_type2(self):
        raw, h = _evm_type2_tx(56, 9, _SWAP_DATA)
        self.assertTrue(_evm_sig_valid(raw), "fixture is a real signature over the throwaway key")
        self.assertEqual(A._evm_raw_tx_hash(raw), h)
        facts, reason = A._axiom_evm_tx_facts(raw)
        recover = facts.pop("_recover")
        self.assertEqual((facts, reason), (
            {"hash": h, "chainId": 56, "chain": "bsc", "nonce": 9, "call": "other", "to": "0x" + "7a" * 20}, None))
        self.assertEqual(A._axiom_evm_recover_facts(recover), _evm_key_addr(_EVM_TEST_KEY), "v10.41 sender")
        raw_a, h_a = _evm_type2_tx(4663, 0, _APPROVE_DATA)
        facts, _ = A._axiom_evm_tx_facts(raw_a.upper().replace("0X", "0x"))
        self.assertEqual((facts["hash"], facts["chain"], facts["nonce"], facts["call"]),
                         (h_a, "robinhood", 0, "approve"))
        body = bytes.fromhex(raw[2:])
        fields, _ = A._rlp_decode(body, 1)
        legacy = "0x" + _rlp_enc([9, 1, 21000, b"\x7a" * 20, 0, b"", 0x93, 1, 1]).hex()
        bad = [
            ("not hex", "0x" + "zz" * 40, "tx-hex"),
            ("no prefix", raw[2:], "tx-hex"),
            ("not a string", 123, "tx-hex"),
            ("legacy", legacy, "tx-type"),
            ("type 1", "0x01" + raw[4:], "tx-type"),
            ("trailing byte", raw + "00", "tx-rlp"),
            ("truncated", raw[:-2], "tx-rlp"),
            ("11 fields", "0x02" + _rlp_enc(fields[:11]).hex(), "tx-rlp"),
            ("leading-zero nonce", "0x02" + _rlp_enc([fields[0], b"\x00\x09"] + fields[2:]).hex(), "tx-rlp"),
            ("bad to", "0x02" + _rlp_enc(fields[:5] + [b"\x7a" * 19] + fields[6:]).hex(), "tx-rlp"),
            ("yParity 2", "0x02" + _rlp_enc(fields[:9] + [b"\x02"] + fields[10:]).hex(), "tx-sig"),
            ("r zero", _evm_type2_tx(56, 9, _SWAP_DATA, r_override=0)[0], "tx-sig"),
            ("chainId 1", _evm_type2_tx(1, 9, _SWAP_DATA)[0], "chain-id"),
            ("chainId 5042 (arc)", _evm_type2_tx(5042, 9, _SWAP_DATA)[0], "chain-id"),
        ]
        for name, value, reason in bad:
            with self.subTest(name):
                self.assertEqual(A._axiom_evm_tx_facts(value), (None, reason))

    def test_exact_routes(self):
        self.assertEqual(A._axiom_evm_send_route("api.axiom.trade", "/wo/batched-bnb-send-tx", "POST"), "axiom-bnb-api")
        self.assertEqual(A._axiom_evm_send_route("api.axiom.trade", "/wo/batched-rh-send-tx", "POST"), "axiom-rh-api")
        self.assertEqual(A._axiom_evm_send_route("sequencer.mainnet.chain.robinhood.com", "/", "POST"), "rh-sequencer")
        for host, path, method in [
            ("api.axiom.trade", "/wo/batched-bnb-send-tx", "OPTIONS"),
            ("api.axiom.trade", "/wo/batched-send-tx-v4", "POST"),  # Solana route stays Solana
            ("api.axiom.trade", "/wo/batched-eth-send-tx", "POST"),
            ("api.axiom.trade.evil.example", "/wo/batched-rh-send-tx", "POST"),
            ("sequencer.mainnet.chain.robinhood.com", "/rpc", "POST"),
            ("sequencer.mainnet.chain.robinhood.com", "/", "GET"),
            ("rpc.mainnet.chain.robinhood.com", "/", "POST"),  # OKX's RH RPC is not an Axiom route
            ("evil.sequencer.mainnet.chain.robinhood.com", "/", "POST"),
        ]:
            self.assertIsNone(A._axiom_evm_send_route(host, path, method), (host, path, method))
        for path in A.AXIOM_EVM_API_ROUTES:
            self.assertIsNone(A._axiom_send_route("api.axiom.trade", path, "POST"))

    # ── legs ──
    def test_bsc_swap_then_approve_two_legs(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        swap, h_swap = _evm_type2_tx(56, 4, _SWAP_DATA)
        appr, h_appr = _evm_type2_tx(56, 5, _APPROVE_DATA)
        t_swap = self.clock
        f1 = self.post("axiom-bnb-api", [swap])
        self.clock += 8
        t_appr = self.clock
        self.post("axiom-bnb-api", [appr])
        legs = self.legs()
        self.assertEqual(len(legs), 2, "separate txs (different nonce/hash) are separate legs")
        s, a = legs
        self.assertIs(f1.metadata["speedex_leg"][0], s)
        self.assertEqual((s["chain"], s["anchorRole"], s["orderRequestSource"], s["txHash"], s["tOrderOutMs"]),
                         ("bsc", "order", "axiom-evm-send", h_swap, t_swap))
        self.assertIsNotNone(s["slot"], "the swap binds the axiom×bsc slot")
        self.assertEqual((a["chain"], a["anchorRole"], a["txHash"], a["tOrderOutMs"], a["slot"], a["unbound"]),
                         ("bsc", "approve", h_appr, t_appr, None, False), "approve never takes a slot")
        self.assertEqual(self.polls, [h_swap], "v10.38: the order leg polls its exact-hash receipt; approve does not")
        self.assertEqual(A.STORE.diag["axiomEvmSendLeg"], 1)
        self.assertEqual(A.STORE.diag["axiomEvmSendApproveLeg"], 1)
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        self.assertEqual((tl["counts"]["requested"], tl["counts"]["attempted"]), (1, 1))
        rows = self.rows()
        self.assertEqual([r["evidence"]["axiomEvmSend"] for r in rows], [
            {"chainId": 56, "nonce": 4, "call": "other", "firstTransport": "axiom-bnb-api",
             "transports": {"axiom-bnb-api": 1}, "fanout": 1},
            {"chainId": 56, "nonce": 5, "call": "approve", "firstTransport": "axiom-bnb-api",
             "transports": {"axiom-bnb-api": 1}, "fanout": 1},
        ])
        for r in rows:
            self.assertEqual((r["orderRequestSource"], r["hkL1aMs"], r.get("successEvidence"), r["incomplete"]),
                             ("axiom-evm-send", None, None, "no-success-observed"))
            self.assertEqual(r["chainHead"]["anchorTs"], r["tOrderOutMs"], "chain head frozen at the send hook")
        req = [e for e in A.STORE.events[self.run] if e["kind"] == "order_req"]
        self.assertEqual([(e["host"], e["path"], e["bodySha"]) for e in req],
                         [("api.axiom.trade", "/wo/batched-bnb-send-tx", None)] * 2)
        ack = [e for e in A.STORE.events[self.run] if e["kind"] == "axiom_send_ack"]
        self.assertEqual([(e["transport"], e["ok"]) for e in ack], [("axiom-bnb-api", True)] * 2)
        dump = json.dumps([tl, A.STORE.timeline(self.run), list(A.STORE.events[self.run]), dict(A.STORE.diag)],
                          default=str)
        for secret in (swap[2:], appr[2:], swap[-130:], self.COOKIE):
            self.assertNotIn(secret, dump, "raw tx / signature / headers never persisted")

    def test_rh_api_and_sequencer_fanout_one_leg(self):
        self.open([{"platform": "axiom", "chain": "robinhood", "rounds": 2}])
        raw, h = _evm_type2_tx(4663, 12, _SWAP_DATA)
        t_api = self.clock
        self.post("axiom-rh-api", [raw])
        self.clock += 2
        f2 = self.post("rh-sequencer", [raw])
        legs = self.legs()
        self.assertEqual(len(legs), 1, "same hash = one leg")
        leg = legs[0]
        self.assertIs(f2.metadata["speedex_leg"][0], leg)
        self.assertEqual((leg["chain"], leg["txHash"], leg["tOrderOutMs"]), ("robinhood", h, t_api))
        self.assertEqual(leg["_axiomEvmSend"]["fanout"], 2)
        self.assertEqual(leg["_axiomEvmSend"]["transports"], {"axiom-rh-api": 1, "rh-sequencer": 1})
        self.assertEqual(A.STORE.diag["axiomEvmSendFold"], 1)
        # sequencer first in another round: the first observation anchors, the api send folds
        raw2, h2 = _evm_type2_tx(4663, 13, _SWAP_DATA)
        self.clock += 3000
        t_seq = self.clock
        self.post("rh-sequencer", [raw2])
        self.clock += 1
        self.post("axiom-rh-api", [raw2])
        leg2 = self.legs()[1]
        self.assertEqual((leg2["txHash"], leg2["tOrderOutMs"], leg2["_axiomEvmSend"]["firstTransport"],
                          leg2["_axiomEvmSend"]["fanout"]), (h2, t_seq, "rh-sequencer", 2))
        self.assertEqual(A.STORE.timeline(self.run)["counts"]["attempted"], 2)

    def test_one_post_swap_and_approve_both_get_first_response(self):
        """v10.37: one POST carrying swap + approve → every leg it opened gets the response-hook time."""
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        swap, h_swap = _evm_type2_tx(56, 4, _SWAP_DATA)
        appr, h_appr = _evm_type2_tx(56, 5, _APPROVE_DATA)
        f = self.post("axiom-bnb-api", [appr, swap], respond=False)
        a, s = self.legs()
        self.assertEqual((a["txHash"], a["anchorRole"], s["txHash"], s["anchorRole"]),
                         (h_appr, "approve", h_swap, "order"))
        self.assertIs(f.metadata["speedex_leg"][0], a, "speedex_leg stays the first leg")
        self.assertEqual([x for x, _ in f.metadata["speedex_axiom_evm_legs"]], [a, s])
        self.assertEqual((a["tFirstRespMs"], s["tFirstRespMs"]), (None, None))
        self.clock += 40
        t_resp = self.clock
        A.addons[0].response(f)
        self.assertEqual((a["tFirstRespMs"], s["tFirstRespMs"]), (t_resp, t_resp))
        ack = [e for e in A.STORE.events[self.run] if e["kind"] == "axiom_send_ack"]
        self.assertEqual([(e["transport"], e["t"]) for e in ack], [("axiom-bnb-api", t_resp)], "one ack per flow")
        # a repeated response hook never moves the frozen first observation
        self.clock += 5
        A.addons[0].response(f)
        self.assertEqual((a["tFirstRespMs"], s["tFirstRespMs"]), (t_resp, t_resp))
        rows = self.rows()
        self.assertEqual([r["tFirstRespMs"] for r in rows], [t_resp, t_resp])

    def test_same_hash_twice_in_one_post_is_one_leg_entry(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        swap, _ = _evm_type2_tx(56, 4, _SWAP_DATA)
        f = self.post("axiom-bnb-api", [swap, swap])
        (leg,) = self.legs()
        self.assertEqual(f.metadata["speedex_axiom_evm_legs"], [(leg, self.run)])
        self.assertEqual((leg["_axiomEvmSend"]["fanout"], leg["tFirstRespMs"]), (2, self.clock))

    def test_sequencer_fold_does_not_overwrite_first_response(self):
        self.open([{"platform": "axiom", "chain": "robinhood", "rounds": 1}])
        swap, _ = _evm_type2_tx(4663, 20, _SWAP_DATA)
        appr, _ = _evm_type2_tx(4663, 19, _APPROVE_DATA)
        f_api = self.post("axiom-rh-api", [appr, swap], respond=False)
        self.clock += 2
        f_seq = self.post("rh-sequencer", [swap], respond=False)
        a, s = self.legs()
        self.assertEqual(s["_axiomEvmSend"]["fanout"], 2)
        self.assertEqual([x for x, _ in f_seq.metadata["speedex_axiom_evm_legs"]], [s])
        # sequencer response lands first: it is the first response observed for the swap only
        self.clock += 10
        t_seq = self.clock
        A.addons[0].response(f_seq)
        self.assertEqual((a["tFirstRespMs"], s["tFirstRespMs"]), (None, t_seq))
        self.clock += 30
        t_api = self.clock
        A.addons[0].response(f_api)
        self.assertEqual((a["tFirstRespMs"], s["tFirstRespMs"]), (t_api, t_seq), "fold never overwrites")
        # a later sequencer fold of the swap after both responses changes nothing
        self.clock += 50
        self.post("rh-sequencer", [swap])
        self.assertEqual((a["tFirstRespMs"], s["tFirstRespMs"], s["_axiomEvmSend"]["fanout"]), (t_api, t_seq, 3))

    def test_response_after_window_close_sets_nothing(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        swap, _ = _evm_type2_tx(56, 4, _SWAP_DATA)
        appr, _ = _evm_type2_tx(56, 5, _APPROVE_DATA)
        f = self.post("axiom-bnb-api", [swap, appr], respond=False)
        A.STORE.mark_close(self.run)
        self.clock += 10
        A.addons[0].response(f)
        self.assertEqual([x["tFirstRespMs"] for x in self.legs()], [None, None])

    def test_chain_not_authorized_by_batch_not_adopted(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}, {"platform": "okx", "chain": "robinhood", "rounds": 1}])
        rh, _ = _evm_type2_tx(4663, 1, _SWAP_DATA)
        self.post("axiom-rh-api", [rh])
        self.post("rh-sequencer", [rh])
        self.assertEqual(self.legs(), [], "robinhood is not an axiom chain in this batch")
        self.assertEqual(A.STORE.diag["axiomEvmSendChainUnauthorized"], 2)
        self.assertEqual(A.STORE.run_diag[self.run]["axiomEvmSendChainUnauthorized"], 2)
        # chainId comes from the signed tx: a BSC tx posted to the RH routes is a route/chain mismatch, no leg
        bsc, _ = _evm_type2_tx(56, 1, _SWAP_DATA)
        self.post("axiom-rh-api", [bsc])
        self.post("rh-sequencer", [bsc])
        self.post("axiom-bnb-api", [rh])
        self.assertEqual(self.legs(), [])
        for key in ("axiomEvmSendUnproven.axiom-rh-api.route-chain", "axiomEvmSendUnproven.rh-sequencer.route-chain",
                    "axiomEvmSendUnproven.axiom-bnb-api.route-chain"):
            self.assertEqual(A.STORE.diag[key], 1, key)
        # a Solana-only Axiom batch does not authorize BSC either
        fresh()
        self.open([{"platform": "axiom", "chain": "solana", "rounds": 1}])
        self.post("axiom-bnb-api", [bsc])
        self.assertEqual((self.legs(), A.STORE.diag["axiomEvmSendChainUnauthorized"]), ([], 1))
        # no detail manifest → no chain authorization to check (same as other platforms)
        fresh()
        A.STORE.mark_open(self.run)
        self.clock += 100
        self.post("axiom-bnb-api", [bsc])
        self.assertEqual([x["chain"] for x in self.legs()], ["bsc"])

    def test_malformed_bodies_count_fixed_reasons(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}, {"platform": "axiom", "chain": "robinhood", "rounds": 1}])
        good, _ = _evm_type2_tx(56, 3, _SWAP_DATA)
        rh, _ = _evm_type2_tx(4663, 3, _SWAP_DATA)
        cases = [
            ("axiom-bnb-api", dict(txs=[good], origin="https://evil.example"), "origin"),
            ("axiom-bnb-api", dict(txs=[good], origin=None), "origin"),
            ("axiom-bnb-api", dict(body="not json"), "body-shape"),
            ("axiom-bnb-api", dict(body=json.dumps({"tx": good})), "body-shape"),
            ("axiom-bnb-api", dict(txs=[]), "body-shape"),
            ("axiom-bnb-api", dict(txs=[good] * 5), "body-shape"),
            ("axiom-bnb-api", dict(body=b"\xff\xfe"), "body-shape"),
            ("axiom-bnb-api", dict(txs=[good, "0x02c0"]), "tx-hex"),
            ("axiom-bnb-api", dict(txs=["0x02" + "c1" * 20]), "tx-rlp"),
            ("axiom-rh-api", dict(txs=[rh + "00"]), "tx-rlp"),
            ("axiom-rh-api", dict(txs=[_evm_type2_tx(1, 1, b"")[0]]), "chain-id"),
            ("rh-sequencer", dict(body=json.dumps([{"jsonrpc": "2.0", "id": 1, "method": "eth_sendRawTransaction",
                                                    "params": [rh]}])), "body-shape"),
            ("rh-sequencer", dict(txs=[rh, rh]), "body-shape"),
            ("rh-sequencer", dict(body=json.dumps({"id": 1, "method": "eth_sendRawTransaction", "params": [rh]})),
             "body-shape"),
            ("rh-sequencer", dict(txs=[rh], origin="https://web3.okx.com"), "origin"),
            ("rh-sequencer", dict(txs=["0x" + "00" * 40]), "tx-type"),
            ("axiom-bnb-api", dict(body=b"{" * (A.AXIOM_EVM_BODY_MAX + 1)), "size"),
        ]
        for transport, kw, reason in cases:
            with self.subTest(f"{transport}:{reason}"):
                before = A.STORE.diag[f"axiomEvmSendUnproven.{transport}.{reason}"]
                self.post(transport, **kw)
                self.assertEqual(A.STORE.diag[f"axiomEvmSendUnproven.{transport}.{reason}"], before + 1)
        self.assertEqual(self.legs(), [], "a body that does not decode never opens a leg (no partial batch)")
        # non-send sequencer JSON-RPC is not a send: counted separately, no reject
        self.post("rh-sequencer", body=json.dumps({"jsonrpc": "2.0", "id": 2, "method": "eth_chainId", "params": []}))
        self.assertEqual(A.STORE.diag["axiomEvmSequencerOther"], 1)
        for key in A.STORE.diag:
            if key.startswith("axiomEvmSendUnproven."):
                _, transport, reason = key.split(".")
                self.assertIn(transport, A.AXIOM_EVM_TRANSPORT_CHAIN_ID)
                self.assertIn(reason, A.AXIOM_EVM_UNPROVEN_REASONS)
        # outside a window nothing is counted per run and no leg appears
        A.STORE.mark_close(self.run)
        self.post("axiom-bnb-api", [good])
        self.assertEqual(self.legs(), [])

    def test_solana_axiom_unchanged_alongside_evm(self):
        self.open([{"platform": "axiom", "chain": "solana", "rounds": 1}, {"platform": "axiom", "chain": "bsc", "rounds": 1}])
        sol_raw, sig = TestAxiomSolana.tx()
        f = FakeFlow("api.axiom.trade", "/wo/batched-send-tx-v4", "POST", headers={"origin": "https://axiom.trade"})
        f.request._body = TestAxiomSolana.api_body(sol_raw)
        t_sol = self.clock
        A.addons[0].request(f)
        A.addons[0].response(f)
        self.clock += 5  # EVM send 5 ms later: different source, never a Solana fanout conflict
        bsc, h = _evm_type2_tx(56, 2, _SWAP_DATA)
        self.post("axiom-bnb-api", [bsc])
        sol_leg, evm_leg = self.legs()
        self.assertEqual((sol_leg["chain"], sol_leg["orderRequestSource"], sol_leg["txHash"], sol_leg["tOrderOutMs"]),
                         ("solana", "axiom-solana-send", sig, t_sol))
        self.assertFalse(sol_leg.get("_anchorVeto"))
        self.assertNotIn("_axiomEvmSend", sol_leg)
        self.assertNotIn("speedex_axiom_evm_legs", f.metadata, "Solana keeps the single-leg metadata shape")
        self.assertEqual(f.metadata["speedex_leg"], (sol_leg, self.run))
        self.assertEqual(sol_leg["tFirstRespMs"], t_sol)
        self.assertEqual(self.polls, [sig, h], "Solana receipt poll as before; v10.38 EVM order leg polls too")
        self.assertEqual((evm_leg["chain"], evm_leg["txHash"]), ("bsc", h))
        self.clock += 300
        frame = FakeFlow("cluster9.axiom.trade", "/", "GET")
        frame.websocket = types.SimpleNamespace(messages=[FakeWSMsg(json.dumps({
            "room": "sol-v2|user-tx:" + TestAxiomSolana.USER,
            "content": [sig, "2026-11-23T10:00:00.000Z", "buy", TestAxiomSolana.PAIR]}))])
        A.addons[0].websocket_message(frame)
        self.assertEqual(sol_leg["tSuccessPushMs"], self.clock)
        self.assertIsNone(evm_leg["tSuccessPushMs"])
        sol_row = next(r for r in self.rows() if r["chain"] == "solana")
        self.assertNotIn("axiomEvmSend", sol_row["evidence"])
        self.assertEqual(sol_row["evidence"]["axiomSend"],
                         {"firstTransport": "axiom-api", "transports": {"axiom-api": 1}, "conflict": False})


_EVM_TEST_ADDR = "0x" + "3e" * 20  # synthetic wallet (content[5] shape only; never compared)
_EVM_OTHER_ADDR = "0x" + "9f" * 20  # another synthetic wallet


class TestAxiomEvmPushV1038(unittest.TestCase):
    """v10.38: Axiom EVM success push from cluster*.axiom.trade rooms bnb-v2|user-tx:<id> / rh-v2|user-tx:<id>.
    Adopted only on the order leg of the same exact (chainId, hash); content[4]/[5] are shape-checked only. Order
    legs poll the exact-hash receipt from the send. Wallet/user/pair/token values are synthetic; txs are signed
    with the throwaway test key."""

    USER = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"  # synthetic user uuid
    PAIR = "0x" + "5c" * 20  # synthetic pair address
    TOKEN = "0x" + "7d" * 20  # synthetic token address
    # same send harness as TestAxiomEvm (borrowed, not inherited, so its tests are not collected twice)
    COOKIE = TestAxiomEvm.COOKIE
    setUp = TestAxiomEvm.setUp
    open = TestAxiomEvm.open
    post = TestAxiomEvm.post
    legs = TestAxiomEvm.legs
    rows = TestAxiomEvm.rows

    def frame_obj(self, tx_hash, side="buy", chain="bnb", wallet=None, content=None, room=None):
        wallet = _EVM_TEST_ADDR if wallet is None else wallet
        if content is None:
            content = [tx_hash, "2026-11-24T08:00:00.000Z", side, self.PAIR, self.TOKEN, wallet]
            content += [0.5, 1200.0, 0.01, 3, 0.0, 1, 2, 0.0, 0.0, 0, 0, 48000123, 0, "axiom", 7]
        return {"room": room or f"{chain}-v2|user-tx:{self.USER}", "seq": "1795000000000-0", "content": content}

    def frame(self, payload, is_text=True, host="cluster9.axiom.trade"):
        if not isinstance(payload, (str, bytes)):
            payload = json.dumps(payload, separators=(",", ":"))
        msg = FakeWSMsg(payload)
        msg.is_text = is_text
        f = FakeFlow(host, "/", "GET")
        f.websocket = types.SimpleNamespace(messages=[msg])
        A.addons[0].websocket_message(f)

    def swap(self, chain_id=56, nonce=4, transport=None):
        raw, h = _evm_type2_tx(chain_id, nonce, _SWAP_DATA)
        self.post(transport or ("axiom-bnb-api" if chain_id == 56 else "axiom-rh-api"), [raw])
        leg = next(x for x in self.legs() if x["txHash"] == h)
        return leg, h, raw

    def adopted(self):
        return A.STORE.diag.get("axiomUserTxAdopted", 0)

    # ── parser ──
    def test_evm_item_and_room_parse(self):
        h = "0x" + "AB" * 32
        wallet = "0x" + "C" * 40
        self.assertEqual(A._axiom_user_tx_item(self.frame_obj(h, "sell", wallet=wallet)),
                         (None, (56, h.lower()), "sell", wallet.lower()))
        self.assertEqual(A._axiom_user_tx_item(self.frame_obj(h, chain="rh"))[1][0], 4663)
        self.assertEqual(A._axiom_user_tx_frame(json.dumps(self.frame_obj(h))),
                         (["axiomUserTx"], [((56, h.lower()), "buy", _EVM_TEST_ADDR)]))
        _, sol_sig = TestAxiomSolana.tx()
        base = self.frame_obj(h)["content"]
        room = "bnb-v2|user-tx:" + self.USER
        cases = [
            ("room", {"room": "eth-v2|user-tx:" + self.USER, "content": base}),
            ("room", {"room": "bnb-v2|user-tx:short", "content": base}),
            ("room", {"room": "bnb-v2|t:" + self.TOKEN + "|user-tx:" + self.USER, "content": base}),
            ("room", {"room": "bnb-v2|balance-updates-user:" + self.USER + "|user-tx:", "content": base}),
            ("hash", {"room": room, "content": [sol_sig] + base[1:]}),
            ("hash", {"room": room, "content": ["0x" + "ab" * 31] + base[1:]}),
            ("hash", {"room": room, "content": ["ab" * 32] + base[1:]}),
            ("sig", {"room": "sol-v2|user-tx:" + self.USER, "content": base}),
            ("at", {"room": room, "content": [h, None] + base[2:]}),
            ("side", {"room": room, "content": [h, "t", "swap"] + base[3:]}),
            ("pair", {"room": room, "content": [h, "t", "buy", None] + base[4:]}),
            ("content-len-4", {"room": room, "content": base[:4]}),
            ("content-len-5", {"room": room, "content": base[:5]}),
            ("token", {"room": room, "content": base[:4] + [None] + base[5:]}),
            ("token", {"room": room, "content": base[:4] + ["0x" + "7d" * 19] + base[5:]}),  # 39 bytes
            ("token", {"room": room, "content": base[:4] + ["7d" * 20] + base[5:]}),  # no 0x
            ("token", {"room": room, "content": base[:4] + ["PEPE"] + base[5:]}),  # symbol, not address
            ("wallet", {"room": room, "content": base[:5] + ["0x" + "c" * 39] + base[6:]}),
            ("wallet", {"room": room, "content": base[:5] + [None] + base[6:]}),
            ("content-type", {"room": room, "content": {"0": h}}),
        ]
        for reason, obj in cases:
            with self.subTest(reason=reason, room=obj["room"][:12]):
                self.assertIn(reason, A.AXIOM_USER_TX_INVALID_REASONS)
                self.assertEqual(A._axiom_user_tx_frame(json.dumps(obj)), (["axiomUserTxInvalid." + reason], []))
        self.assertEqual(A._axiom_user_tx_frame(b"\x93\xa5room\xafbnb-v2|user-tx:" + bytes(range(0x80, 0x90)),
                                                False), (["axiomUserTxInvalid.binary"], []))
        # same (chainId, hash) with both sides in one frame → ambiguous, not returned; a second item with another
        # (shape-valid) wallet is not a conflict for exact-hash adoption (v10.41: that entry's wallet is None, so a
        # same-nonce replacement bind can never use it)
        other = "0x" + "cd" * 32
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([self.frame_obj(h), self.frame_obj(h, "sell")])),
                         (["axiomUserTxAmbiguousSide"], []))
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([self.frame_obj(h), self.frame_obj(h, "sell"),
                                                            self.frame_obj(other, "sell")])),
                         (["axiomUserTxAmbiguousSide", "axiomUserTx"], [((56, other), "sell", _EVM_TEST_ADDR)]))
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([self.frame_obj(h), self.frame_obj(h, wallet=wallet)])),
                         (["axiomUserTx"], [((56, h.lower()), "buy", None)]))
        # same hash on two chains is two identities; mixed Solana + EVM batch keeps frame order
        self.assertEqual(A._axiom_user_tx_frame(json.dumps([self.frame_obj(h), self.frame_obj(h, chain="rh"),
                                                            TestAxiomSolana.frame_obj(TestAxiomSolana, sol_sig)])),
                         (["axiomUserTx"], [((56, h.lower()), "buy", _EVM_TEST_ADDR),
                                            ((4663, h.lower()), "buy", _EVM_TEST_ADDR), (sol_sig, "buy", None)]))

    # ── adoption ──
    def test_bsc_buy_success_l1a_and_receipt_l3(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, h, _ = self.swap(56, 4)
        self.assertEqual(self.polls, [h], "the exact-hash receipt poll starts at the send")
        t0 = leg["tOrderOutMs"]
        self.clock += 1012.5
        # live frames may carry mixed-case hex: matched case-insensitively, stored lowercase
        self.frame(self.frame_obj(h.upper().replace("0X", "0x"), wallet=_EVM_TEST_ADDR.upper().replace("0X", "0x")))
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        ev = leg["successEvidence"]
        digest = __import__("hashlib").sha256(h.encode()).hexdigest()
        self.assertEqual(ev, {
            "version": 1, "platform": "axiom", "channel": "axiom-user-tx-ws", "status": "success", "txHash": h,
            "txDigest": "-".join(digest[i:i + 16] for i in range(0, 64, 16)), "matchedKeys": ["txHash"],
            "correlation": "user-tx-room+send-sig", "observedAtMs": self.clock, "frameSha": leg["wsSha"],
            "side": "buy"})
        self.assertEqual(set(ev), set(TestAxiomSolanaEvidenceKeys.KEYS), "same evidence shape as Solana Axiom")
        self.assertEqual((A.STORE.diag["axiomUserTx"], self.adopted(), A.STORE.run_diag[self.run]["axiomUserTxAdopted"]),
                         (1, 1, 1))
        self.clock += 50
        self.frame(self.frame_obj(h))  # repeat: first observation frozen
        self.assertEqual(leg["tSuccessPushMs"], self.clock - 50)
        self.assertEqual(A.STORE.diag["axiomUserTxRepeat"], 1)
        self.clock += 400
        A._settle_receipt(leg, {"rpc": "stub", "chain": "bsc", "pollIntervalMs": 800, "status": 1,
                                "blockHash": "0x" + "11" * 32, "blockNumber": "0x2dc6c0b"})
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        row = self.rows()[0]
        self.assertEqual((row["incomplete"], row["hkL1aMs"], row["hkL3Ms"], row["tReceiptMs"], row["anchorVeto"]),
                         (None, 1012.5, 1462.5, t0 + 1462.5, False))
        self.assertEqual(row["evidence"]["success"]["txHash"], h)
        self.assertEqual(row["evidence"]["receipt"]["chain"], "bsc")
        self.assertEqual((tl["counts"]["attempted"], tl["counts"]["observed"]), (1, 1))
        short = next(r for r in A.STORE.timeline(self.run)["legs"] if r.get("platform") == "axiom")
        self.assertNotEqual(short["evidence"]["success"]["txHash"], h, "default timeline shortens the hash")

    def test_binds_on_exact_hash_regardless_of_wallet(self):
        """The exact (chainId, hash) pins the signed tx; content[5] is shape-checked only, never compared."""
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}, {"platform": "axiom", "chain": "robinhood",
                                                                      "rounds": 1}])
        leg, h, _ = self.swap(56, 4)
        leg2, h2, _ = self.swap(56, 5)
        leg3, h3, _ = self.swap(4663, 1)
        self.clock += 700
        self.frame(self.frame_obj(h, wallet=_EVM_OTHER_ADDR))
        self.frame(self.frame_obj(h2, "sell", wallet="0x" + "AbCdEf" * 6 + "abcd"))
        self.frame(self.frame_obj(h3, chain="rh", wallet="0x" + "0" * 40))
        for x in (leg, leg2, leg3):
            self.assertEqual(x["tSuccessPushMs"], self.clock)
        self.assertEqual(self.adopted(), 3)
        self.assertFalse([k for k in A.STORE.diag if "Sender" in k], "no sender counters exist any more")

    def test_rh_buy_api_and_sequencer_fanout(self):
        self.open([{"platform": "axiom", "chain": "robinhood", "rounds": 1}])
        raw, h = _evm_type2_tx(4663, 2, _SWAP_DATA)
        self.post("axiom-rh-api", [raw])
        self.clock += 2
        self.post("rh-sequencer", [raw])
        (leg,) = self.legs()
        self.assertEqual((leg["_axiomEvmSend"]["fanout"], self.polls), (2, [h]), "one leg, one poll")
        self.clock += 398
        self.frame(self.frame_obj(h, chain="rh"))
        self.assertEqual(leg["tSuccessPushMs"] - leg["tOrderOutMs"], 400)
        self.clock += 300
        A._settle_receipt(leg, {"rpc": "stub", "chain": "robinhood", "pollIntervalMs": 800, "status": 1,
                                "blockHash": "0x" + "22" * 32, "blockNumber": "0x99"})
        A.STORE.mark_close(self.run)
        row = self.rows()[0]
        self.assertEqual((row["chain"], row["incomplete"], row["hkL1aMs"], row["hkL3Ms"]), ("robinhood", None, 400, 700))

    def test_buy_and_sell_frames_each_on_own_leg(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}])
        buy, h_buy, _ = self.swap(56, 4)
        self.clock += 1000
        self.frame(self.frame_obj(h_buy))
        self.clock += 3000
        sell, h_sell, _ = self.swap(56, 5)
        self.clock += 900
        # one frame carrying the previous buy (repeat) and this sell: the sell is adopted on the sell leg
        self.frame([self.frame_obj(h_buy), self.frame_obj(h_sell, "sell")])
        self.assertEqual(sell["tSuccessPushMs"] - sell["tOrderOutMs"], 900)
        self.assertEqual((buy["successEvidence"]["side"], sell["successEvidence"]["side"]), ("buy", "sell"))
        self.assertEqual(buy["tSuccessPushMs"] - buy["tOrderOutMs"], 1000)
        self.assertEqual((self.adopted(), A.STORE.diag["axiomUserTxRepeat"]), (2, 1))

    def test_rejections(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}, {"platform": "axiom", "chain": "robinhood",
                                                                      "rounds": 1}])
        leg, h, _ = self.swap(56, 4)
        appr, h_appr = _evm_type2_tx(56, 5, _APPROVE_DATA)
        self.post("axiom-bnb-api", [appr])
        appr_leg = next(x for x in self.legs() if x["txHash"] == h_appr)
        self.assertEqual(self.polls, [h], "approve legs never poll")
        self.clock += 600
        diag = A.STORE.diag
        steps = [
            (self.frame_obj(h, chain="rh"), "axiomUserTxNoLeg"),  # BSC hash in the Robinhood room
            (self.frame_obj("0x" + "ee" * 32), "axiomUserTxNoLeg"),  # other hash
            (self.frame_obj(h_appr), "axiomUserTxLegIneligible"),  # approve-leg hash
            ([self.frame_obj(h), self.frame_obj(h, "sell")], "axiomUserTxAmbiguousSide"),  # side conflict
            (self.frame_obj(h, wallet="0x" + "9" * 39), "axiomUserTxInvalid.wallet"),  # wallet shape still checked
            (self.frame_obj(h, content=self.frame_obj(h)["content"][:5]), "axiomUserTxInvalid.content-len-5"),
            (self.frame_obj(h, room="bnb-v2|user-tx:x"), "axiomUserTxInvalid.room"),
        ]
        for payload, key in steps:
            with self.subTest(key=key):
                before = diag.get(key, 0)
                self.frame(payload)
                self.assertEqual(diag.get(key, 0), before + 1)
                self.assertIsNone(leg["tSuccessPushMs"])
                self.assertIsNone(appr_leg["tSuccessPushMs"])
        before = diag.get("axiomUserTxInvalid.binary", 0)
        self.frame(b"\x93\xa5room\xafbnb-v2|user-tx:" + bytes(range(0x80, 0x90)), is_text=False)
        self.assertEqual(diag["axiomUserTxInvalid.binary"], before + 1)
        self.frame(self.frame_obj(h), host="cluster9.axiom.trade.evil.example")  # other host: not dispatched
        self.assertIsNone(leg["tSuccessPushMs"])
        # before the send hook (stale/replay) is not adopted
        self.clock = leg["tOrderOutMs"] - 1
        self.frame(self.frame_obj(h))
        self.assertEqual(diag["axiomUserTxBeforeSend"], 1)
        # the rejections consumed nothing: the exact frame still binds
        self.clock = leg["tOrderOutMs"] + 1100
        self.frame(self.frame_obj(h))
        self.assertEqual(leg["tSuccessPushMs"], leg["tOrderOutMs"] + 1100)
        A.STORE.mark_close(self.run)
        rows = {r["anchorRole"]: r for r in self.rows()}
        self.assertEqual(rows["approve"]["incomplete"], "no-success-observed")
        self.assertIsNone(rows["approve"]["evidence"]["success"])

    def test_closed_window_and_no_frame(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}])
        leg, h, _ = self.swap(56, 4)
        leg2, h2, _ = self.swap(56, 6)
        # a receipt alone is not success: no frame → no-success-observed stays
        self.clock += 1500
        A._settle_receipt(leg2, {"rpc": "stub", "chain": "bsc", "pollIntervalMs": 800, "status": 1,
                                 "blockHash": "0x" + "33" * 32, "blockNumber": "0x1"})
        A.STORE.mark_close(self.run)
        self.frame(self.frame_obj(h))
        self.assertIsNone(leg["tSuccessPushMs"])
        rows = {r["txHash"]: r for r in self.rows()}
        self.assertEqual((rows[h]["incomplete"], rows[h]["hkL1aMs"]), ("no-success-observed", None))
        self.assertEqual((rows[h2]["incomplete"], rows[h2]["hkL1aMs"]), ("no-success-observed", None))
        self.assertIsNotNone(rows[h2]["hkL3Ms"])

    def test_no_wallet_user_pair_or_raw_persisted(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, h, raw = self.swap(56, 4)
        self.clock += 1000
        self.frame(self.frame_obj(h))
        self.frame(self.frame_obj(h, wallet=_EVM_OTHER_ADDR))
        A.STORE.mark_close(self.run)
        dump = json.dumps([A.STORE.timeline(self.run, full=True), A.STORE.timeline(self.run),
                           list(A.STORE.events[self.run]), dict(A.STORE.diag),
                           {k: dict(v) for k, v in A.STORE.run_diag.items()}], default=str).lower()
        for value in (_EVM_TEST_ADDR, _EVM_OTHER_ADDR, self.USER, self.PAIR, self.TOKEN, raw[2:].lower(),
                      raw[-130:].lower(), "2026-11-24t08:00:00", "48000123", self.COOKIE.lower()):
            self.assertNotIn(value.lower(), dump)
        self.assertFalse([k for k in A.STORE.diag if k.startswith("axiomUserTxInvalid.")
                          and k[len("axiomUserTxInvalid."):] not in A.AXIOM_USER_TX_INVALID_REASONS])


_REAL_POLL_RECEIPT = A._poll_receipt  # captured before any setUp patches it (v10.41 receipt-switch tests)
_SELL_DATA = bytes.fromhex("18cbafe5") + b"\x00" * 31 + b"\x02" + b"\x00" * 64  # synthetic sell calldata


class TestAxiomEvmReplacementV1041(unittest.TestCase):
    """v10.41: an Axiom BSC sell whose page-signed tx X (order leg keyed (56, X)) is replaced on chain by Y (same
    sender, nonce and `to`). The bnb-v2 user-tx frame for Y has no hash match → one resolver (synchronous here)
    proves Y with eth_getTransactionByHash (fake _jsonrpc) and binds it to X's leg. Txs are signed with throwaway
    keys; every hash, address and RPC answer is synthetic."""

    USER = TestAxiomEvmPushV1038.USER
    PAIR = TestAxiomEvmPushV1038.PAIR
    TOKEN = TestAxiomEvmPushV1038.TOKEN
    COOKIE = TestAxiomEvm.COOKIE
    open = TestAxiomEvm.open
    post = TestAxiomEvm.post
    legs = TestAxiomEvm.legs
    rows = TestAxiomEvm.rows
    frame_obj = TestAxiomEvmPushV1038.frame_obj
    frame = TestAxiomEvmPushV1038.frame

    SENDER = _evm_key_addr(_EVM_TEST_KEY)
    OTHER_SENDER = _evm_key_addr(_EVM_TEST_KEY2)
    ROUTER = "0x" + "7a" * 20
    Y = "0x" + "e1" * 32  # the replacement tx Y (never sent by the page)
    BSC_RPCS = A._receipt_rpcs(A.CHAINS["bsc"])

    def setUp(self):
        TestAxiomEvm.setUp(self)
        self.calls = []
        self.lookup = None  # value, exception instance or callable(url) for eth_getTransactionByHash
        self.deferred = []  # jobs held back by a deferring runner
        self.defer = set()  # job functions to hold back
        self.spawned = []  # every job handed to the spawn hook (function names)
        self.recoveries = []  # every secp256k1 recovery call (results)
        self.recover_hook = None  # optional callable(result) → result, run inside each recovery
        real_recover = A._evm_recover_sender

        def counting_recover(*args):
            out = real_recover(*args)
            if self.recover_hook is not None:
                out = self.recover_hook(out)
            self.recoveries.append(out)
            return out

        for target, replacement in [
            ("_axiom_evm_spawn", self.spawn),
            ("_jsonrpc", self.rpc),
            ("AXIOM_EVM_REPLACEMENT_LOOKUP_GAP_S", 0),
            ("_evm_recover_sender", counting_recover),
        ]:
            p = patch.object(A, target, replacement); p.start(); self.addCleanup(p.stop)

    def spawn(self, fn, *args):
        self.spawned.append(fn.__name__)
        if fn in self.defer:
            self.deferred.append((fn, args))
        else:
            fn(*args)

    def run_deferred(self):
        jobs, self.deferred = self.deferred, []
        for fn, args in jobs:
            fn(*args)

    def rpc(self, url, method, params, timeout=10):
        self.calls.append((url, method, list(params)))
        v = self.lookup(url) if callable(self.lookup) else self.lookup
        if isinstance(v, Exception):
            raise v
        return v

    def ytx(self, nonce=7, frm=None, to=None, **over):
        """Synthetic eth_getTransactionByHash answer for Y (mixed-case from; carries r/s/input like a real node)."""
        out = {
            "hash": self.Y, "type": "0x2", "chainId": "0x38", "blockNumber": "0x2dc6c0b",
            "blockHash": "0x" + "4b" * 32, "from": (frm or self.SENDER).upper().replace("0X", "0x"),
            "nonce": hex(nonce), "to": to if to is not None else self.ROUTER, "gas": "0x3d090",
            "input": "0x18cbafe5" + "c3" * 40, "r": "0x" + "d4" * 32, "s": "0x" + "5e" * 32, "v": "0x1",
            "yParity": "0x1", "value": "0x0", "maxFeePerGas": "0xb2d05e00", "transactionIndex": "0x7",
        }
        out.update(over)
        return {k: v for k, v in out.items() if v is not Ellipsis}

    def sell(self, nonce=7, key=_EVM_TEST_KEY, to=b"\x7a" * 20, data=_SELL_DATA, chain_id=56):
        raw, h = _evm_type2_tx(chain_id, nonce, data, to=to, key=key)
        self.post("axiom-bnb-api" if chain_id == 56 else "axiom-rh-api", [raw])
        return next(x for x in self.legs() if x["_axiomEvmKey"][1] == h), h, raw

    def y_frame(self, side="sell", wallet=None, y=None, chain="bnb"):
        self.frame(self.frame_obj(y or self.Y, side, chain=chain, wallet=wallet or self.SENDER))

    def lookups(self):
        return [c for c in self.calls if c[1] == "eth_getTransactionByHash"]

    def rdiag(self, key):
        return A.STORE.diag.get("axiomEvmReplacement" + key, 0)

    def assert_unbound(self, leg, x, counter, lookups=1):
        self.assertEqual(self.rdiag(counter), 1, counter)
        self.assertEqual(self.rdiag("Bound"), 0)
        self.assertEqual(len(self.lookups()), lookups)
        self.assertEqual((leg["txHash"], leg["tSuccessPushMs"], leg["successEvidence"]), (x, None, None))
        self.assertNotIn("_axiomEvmReplacement", leg)
        self.assertNotIn("_axiomEvmReplacementKey", leg)
        self.assertNotIn("_receiptSwitch", leg)
        A.STORE.mark_close(self.run)
        self.assertNotIn("_axiomEvmRecover", leg, "material dropped when the window freezes")
        row = self.rows()[0]
        self.assertNotIn("axiomEvmReplacement", row["evidence"])
        self.assertEqual((row["txHash"], row["incomplete"]), (x, "no-success-observed"))

    # ── recovery ──
    def test_recover_sender_both_parities_and_invalid(self):
        seen = set()
        for key in (_EVM_TEST_KEY, _EVM_TEST_KEY2):
            for nonce in range(12):
                raw, _ = _evm_type2_tx(56, nonce, _SELL_DATA, key=key)
                facts, _ = A._axiom_evm_tx_facts(raw)
                unsigned, y, r, s = facts["_recover"]
                seen.add(y)
                with self.subTest(nonce=nonce, y=y):
                    self.assertEqual(A._axiom_evm_recover_facts(facts["_recover"]), _evm_key_addr(key))
                    self.assertNotEqual(A._axiom_evm_recover_facts((unsigned, 1 - y, r, s)), _evm_key_addr(key))
        self.assertEqual(seen, {0, 1}, "both y parities covered")
        self.assertNotEqual(self.SENDER, self.OTHER_SENDER)
        raw, _ = _evm_type2_tx(56, 3, _SELL_DATA)
        unsigned, y, r, s = A._axiom_evm_tx_facts(raw)[0]["_recover"]
        z = A._keccak256(b"\x02" + A._rlp_encode(unsigned))
        self.assertEqual(A._evm_recover_sender(z, y, r, s), self.SENDER)
        off_curve = next(x for x in range(1, 100)
                         if pow((x ** 3 + 7) % _SECP_P, (_SECP_P + 1) // 4, _SECP_P) ** 2 % _SECP_P != (x ** 3 + 7) % _SECP_P)
        for name, args in [
            ("r=0", (z, y, 0, s)), ("s=0", (z, y, r, 0)), ("r=n", (z, y, _SECP_N, s)), ("s=n", (z, y, r, _SECP_N)),
            ("r>n", (z, y, _SECP_N + 5, s)), ("s<0", (z, y, r, -s)), ("y=2", (z, 2, r, s)), ("y=None", (z, None, r, s)),
            ("hash 31 bytes", (z[:31], y, r, s)), ("hash str", (z.hex(), y, r, s)), ("r not int", (z, y, str(r), s)),
            ("r off curve", (z, y, off_curve, s)),
        ]:
            with self.subTest(name):
                self.assertIsNone(A._evm_recover_sender(*args))
        self.assertIsNone(A._axiom_evm_recover_facts(None))

    def test_recovery_material_only_on_bsc_order_legs(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}, {"platform": "axiom", "chain": "robinhood",
                                                                      "rounds": 1}])
        leg, _, raw = self.sell(7)
        appr, h_appr = _evm_type2_tx(56, 8, _APPROVE_DATA)
        self.post("axiom-bnb-api", [appr])
        appr_leg = next(x for x in self.legs() if x["txHash"] == h_appr)
        rh, _, _ = self.sell(3, chain_id=4663)
        unsigned, y, r, s = leg["_axiomEvmRecover"]
        fields = A._rlp_decode(bytes.fromhex(raw[2:]), 1)[0]
        self.assertEqual((unsigned, y, r, s), (fields[:9], fields[9] == b"\x01", int.from_bytes(fields[10], "big"),
                                               int.from_bytes(fields[11], "big")))
        self.assertEqual(leg["_axiomEvmTo"], self.ROUTER)
        for x in (appr_leg, rh):
            self.assertNotIn("_axiomEvmRecover", x)
            self.assertNotIn("_axiomEvmTo", x)
        for x in (leg, appr_leg, rh):
            self.assertNotIn("_axiomEvmFrom", x)
        self.assertEqual((self.spawned, self.recoveries), ([], []), "nothing recovered or spawned at the send")
        # the timeline never carries the material, even while the window is open
        dump = json.dumps([A.STORE.timeline(self.run, full=True), A.STORE.timeline(self.run)], default=str)
        self.assertNotIn("_axiomEvmRecover", dump)
        self.assertNotIn(str(r), dump)
        self.assertNotIn(fields[10].hex(), dump)

    def test_no_recovery_or_thread_at_send_for_buys_and_sells(self):
        """The click instant: a new BSC order leg (buy or sell) starts no thread and no recovery; an exact-hash
        success (buy or sell) needs none either."""
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 3}])
        buy, h_buy, _ = self.sell(4, data=_SWAP_DATA)
        sell, h_sell, _ = self.sell(5)
        self.assertEqual((self.spawned, self.recoveries), ([], []))
        self.clock += 700
        self.frame(self.frame_obj(h_buy, "buy", wallet=self.SENDER))
        self.frame(self.frame_obj(h_sell, "sell", wallet=self.SENDER))
        self.assertEqual((buy["successEvidence"]["correlation"], sell["successEvidence"]["correlation"]),
                         ("user-tx-room+send-sig", "user-tx-room+send-sig"))
        self.assertEqual((self.spawned, self.recoveries, self.calls), ([], [], []))
        # an unmatched BSC buy frame never reaches a lookup or recovery either
        self.y_frame(side="buy")
        self.assertEqual((self.spawned, self.recoveries, self.calls), ([], [], []))
        # only a replacement resolver spawns and recovers (one candidate → one recovery), after its lookup
        leg, x, _ = self.sell(6)
        self.assertEqual((self.spawned, self.recoveries), ([], []))
        self.clock += 300
        self.lookup = self.ytx(6)
        self.y_frame()
        self.assertEqual((self.spawned, self.recoveries), (["_axiom_evm_replacement_resolve"], [self.SENDER]))
        self.assertEqual((self.rdiag("Bound"), leg["txHash"]), (1, self.Y))

    def test_recovery_material_dropped_on_bind_close_and_supersede(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 3}])
        leg, x, _ = self.sell(7)
        other, _, _ = self.sell(8)  # never replaced
        self.clock += 400
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assertEqual(self.rdiag("Bound"), 1)
        self.assertNotIn("_axiomEvmRecover", leg, "dropped on bind")
        self.assertIn("_axiomEvmRecover", other, "kept while the window is open")
        A.STORE.mark_close(self.run)
        self.assertNotIn("_axiomEvmRecover", other, "dropped when the window closes")
        # a window superseded by a new mark (or TTL) freezes the same way
        fresh()
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        old, _, _ = self.sell(9)
        self.assertIn("_axiomEvmRecover", old)
        A.STORE.mark_open("next-window")
        self.assertNotIn("_axiomEvmRecover", old, "dropped when a new window supersedes the run")
        # prune drops it too (defensive: a pruned run's legs are already frozen)
        leg_p = {"_axiomEvmRecover": ("x",)}
        A.STORE.marks["gone-run"] = {"opened": 0.0, "closed": 1.0}
        A.STORE.legs["gone-run"] = [leg_p]
        with patch.object(A, "RETENTION_RUNS", 0):
            A.STORE._prune_locked()
        self.assertNotIn("_axiomEvmRecover", leg_p)
        self.assertIn("gone-run", A.STORE.gone)

    def test_more_candidates_than_recover_cap_is_ambiguous_without_recovery(self):
        n = A.AXIOM_EVM_REPLACEMENT_RECOVER_MAX + 1
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": n}])
        legs = [self.sell(7, data=_SELL_DATA + bytes([i]))[0] for i in range(n)]
        self.clock += 400
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assertEqual((self.rdiag("Ambiguous"), self.rdiag("Bound"), self.recoveries), (1, 0, []))
        self.assertTrue(all(x["tSuccessPushMs"] is None for x in legs))

    def test_two_candidates_only_the_recovered_sender_binds(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}])
        mine, x, _ = self.sell(7)
        theirs, x2, _ = self.sell(7, key=_EVM_TEST_KEY2)
        self.clock += 400
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assertEqual(sorted(self.recoveries), sorted([self.SENDER, self.OTHER_SENDER]))
        self.assertEqual((self.rdiag("Bound"), mine["txHash"], theirs["txHash"], theirs["tSuccessPushMs"]),
                         (1, self.Y, x2, None))

    def test_bind_rechecks_gates_after_recovery(self):
        """State may change while senders are recovered outside the lock: the bind re-checks every gate."""
        cases = {
            "window closes": (lambda leg: A.STORE.mark_close(self.run), "WindowClosed"),
            "receipt lands": (lambda leg: A._settle_receipt(leg, {
                "rpc": "stub", "chain": "bsc", "pollIntervalMs": 800, "status": 1,
                "blockHash": "0x" + "11" * 32, "blockNumber": "0x1"}), "NoLeg"),
            "exact success lands": (lambda leg: self.frame(self.frame_obj(leg["_axiomEvmKey"][1], "sell",
                                                                          wallet=self.SENDER)), "NoLeg"),
            "new candidate appears": (lambda leg: self.sell(7, data=_SELL_DATA + b"\x09"), "Ambiguous"),
        }
        for name, (change, counter) in cases.items():
            with self.subTest(name):
                fresh()
                self.calls, self.recoveries = [], []
                self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}])
                leg, x, _ = self.sell(7)
                self.clock += 400
                self.lookup = self.ytx(7)
                done = []

                def hook(out, leg=leg, change=change):
                    if not done:
                        done.append(1)
                        change(leg)
                    return out

                self.recover_hook = hook
                self.y_frame()
                self.recover_hook = None
                self.assertEqual((self.rdiag(counter), self.rdiag("Bound"), leg.get("_axiomEvmReplacementKey")),
                                 (1, 0, None))
                self.assertNotEqual(leg["txHash"], self.Y)

    # ── positive ──
    def test_bsc_sell_binds_same_nonce_replacement(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, raw_x = self.sell(7)
        t0 = leg["tOrderOutMs"]
        self.assertEqual(self.polls, [x], "X's receipt poll started at the send")
        self.clock += 900
        t_frame = self.clock
        self.lookup = self.ytx(7)
        self.y_frame(wallet=self.SENDER.upper().replace("0X", "0x"))
        self.assertEqual(self.lookups(), [(self.BSC_RPCS[0], "eth_getTransactionByHash", [self.Y])])
        self.assertEqual((leg["txHash"], leg["tSuccessPushMs"], leg["_axiomEvmKey"], leg["_anchor"]["txHash"]),
                         (self.Y, t_frame, (56, x), x))
        self.assertEqual(leg["_axiomEvmReplacementKey"], (56, self.Y))
        self.assertEqual(leg["_receiptSwitch"]["txHash"], self.Y)
        self.assertGreaterEqual(leg["_receiptSwitch"]["deadline"], time.monotonic() + 29)
        self.assertEqual(self.polls, [x], "the live X poller switches; no second poller")
        self.assertEqual(self.recoveries, [self.SENDER], "one lazy recovery, after the lookup")
        self.assertNotIn("_axiomEvmRecover", leg)
        d = A.STORE.diag
        self.assertEqual((d["axiomUserTxNoLeg"], d.get("axiomUserTxAdopted", 0), self.rdiag("Started"),
                          self.rdiag("Bound"), A.STORE.run_diag[self.run]["axiomEvmReplacementBound"]), (1, 0, 1, 1, 1))
        # a repeat frame for Y now matches the leg (replacement key): repeat, frozen, no second lookup
        self.clock += 30
        self.y_frame()
        self.assertEqual((leg["tSuccessPushMs"], d["axiomUserTxRepeat"], len(self.lookups()), self.rdiag("Started")),
                         (t_frame, 1, 1, 1))
        # a later fanout of X still folds into the leg
        self.clock += 10
        self.post("axiom-bnb-api", [raw_x])
        self.assertEqual((len(self.legs()), leg["_axiomEvmSend"]["fanout"], d["axiomEvmSendFold"]), (1, 2, 1))
        # the receipt of Y
        self.clock += 400
        A._settle_receipt(leg, {"rpc": self.BSC_RPCS[0], "chain": "bsc", "pollIntervalMs": 800, "status": 1,
                                "blockHash": "0x" + "4b" * 32, "blockNumber": "0x2dc6c0b"})
        A.STORE.mark_close(self.run)
        tl = A.STORE.timeline(self.run, full=True)
        row = self.rows()[0]
        digest = __import__("hashlib").sha256(self.Y.encode()).hexdigest()
        self.assertEqual(row["evidence"]["axiomEvmReplacement"], {
            "version": 1, "signedTxHash": x, "txHash": self.Y, "chainId": 56, "nonce": 7,
            "correlation": "same-chain+same-sender+same-nonce+same-to"})
        self.assertEqual(row["evidence"]["success"], {
            "version": 1, "platform": "axiom", "channel": "axiom-user-tx-ws", "status": "success", "txHash": self.Y,
            "txDigest": "-".join(digest[i:i + 16] for i in range(0, 64, 16)), "matchedKeys": ["txHash"],
            "correlation": "user-tx-room+same-nonce-replacement", "observedAtMs": t_frame,
            "frameSha": leg["wsSha"], "side": "sell"})
        self.assertEqual(set(row["evidence"]["success"]), set(TestAxiomSolanaEvidenceKeys.KEYS))
        self.assertEqual(row["evidence"]["receipt"], {"rpc": self.BSC_RPCS[0], "chain": "bsc", "pollIntervalMs": 800,
                                                      "status": 1, "blockHash": "0x" + "4b" * 32,
                                                      "blockNumber": "0x2dc6c0b"})
        self.assertEqual(row["evidence"]["axiomEvmSend"]["nonce"], 7)
        self.assertEqual(row["evidence"]["anchor"]["keys"], ["txHash"])
        self.assertEqual((row["txHash"], row["incomplete"], row["hkL1aMs"], row["hkL3Ms"], row["tReceiptMs"],
                          row["tSuccessPushMs"], row["hkL3MsVetoed"]),
                         (self.Y, None, 900, None, t0 + 1340, t_frame, None))
        self.assertEqual((tl["counts"]["attempted"], tl["counts"]["observed"]), (1, 1))
        self.assertEqual(row["chainHead"]["inclusion"]["height"], 0x2dc6c0b)
        short = next(r for r in A.STORE.timeline(self.run)["legs"] if r.get("platform") == "axiom")
        rep = short["evidence"]["axiomEvmReplacement"]
        self.assertEqual((short["txHash"], rep["txHash"], rep["signedTxHash"], short["evidence"]["success"]["txHash"]),
                         (A._short_hash(self.Y), A._short_hash(self.Y), A._short_hash(x), A._short_hash(self.Y)))
        # the bound row has exactly the normal row keys; evidence adds only axiomEvmReplacement
        normal = self.normal_row()
        self.assertEqual(set(row), set(normal))
        self.assertEqual(set(row["evidence"]) - set(normal["evidence"]), {"axiomEvmReplacement"})

    def normal_row(self):
        """A v10.38 exact-hash BSC sell row in a separate store (shape reference)."""
        saved, saved_clock = A.STORE, self.clock
        try:
            fresh()
            run = self.run
            A.STORE.mark_open(run, manifest={"version": 1, "runId": run,
                                             "legs": [{"platform": "axiom", "chain": "bsc", "rounds": 1}]})
            self.clock += 100
            leg, x, _ = self.sell(9)
            self.clock += 500
            self.frame(self.frame_obj(x, "sell", wallet=self.SENDER))
            A._settle_receipt(leg, {"rpc": "stub", "chain": "bsc", "pollIntervalMs": 800, "status": 1,
                                    "blockHash": "0x" + "11" * 32, "blockNumber": "0x1"})
            A.STORE.mark_close(run)
            row = self.rows()[0]
            assert row["hkL3Ms"] is not None and "axiomEvmReplacement" not in row["evidence"]
            return row
        finally:
            A.STORE, self.clock = saved, saved_clock

    def test_receipt_poller_switches_to_replacement(self):
        """Real _poll_receipt: polling X, the bind lands between two rounds → the next round polls Y and only a
        receipt whose transactionHash is Y is accepted."""
        p = patch.object(A, "RECEIPT_POLL_INTERVAL_S", 0.001); p.start(); self.addCleanup(p.stop)
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        polled = []

        def lookup(url):
            method = self.calls[-1][1]
            h = self.calls[-1][2][0]
            if method == "eth_getTransactionByHash":
                return self.ytx(7)
            polled.append(h)
            if h == x:
                if "_axiomEvmReplacementKey" not in leg:
                    self.clock += 700
                    self.y_frame()  # bind happens while X's poller is between rounds
                return {"transactionHash": x, "status": "0x1", "blockHash": "0x" + "aa" * 32, "blockNumber": "0x5"} \
                    if len(polled) > 3 else None
            # a node answering with a different tx's receipt is not adopted
            if len(polled) == 2:
                return {"transactionHash": x, "status": "0x1", "blockHash": "0x" + "aa" * 32, "blockNumber": "0x5"}
            return {"transactionHash": self.Y, "status": "0x1", "blockHash": "0x" + "bb" * 32, "blockNumber": "0x6"}

        self.lookup = lookup
        _REAL_POLL_RECEIPT(self.run, leg, "bsc", x, self.rpc)
        self.assertEqual(polled, [x, self.Y, self.Y])
        self.assertEqual((leg["receipt"]["blockHash"], leg["receipt"]["blockNumber"], leg["incomplete"]),
                         ("0x" + "bb" * 32, "0x6", None))
        self.assertEqual(self.rdiag("Bound"), 1)

    def test_poller_deadline_picks_up_switch_atomically(self):
        """A bind that lands after the poller's last look is picked up at its deadline (never settled as timeout),
        and the deadline is extended to ≥ bind + 30 s."""
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 500
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assertEqual(self.rdiag("Bound"), 1)
        # finish with the old hash returns the switch and settles nothing
        self.assertEqual(A._receipt_poll_finish(leg, x, "receipt poll timeout")["txHash"], self.Y)
        self.assertIsNone(leg["incomplete"])
        # a poller whose own deadline is already over still polls Y (extended deadline) and gets its receipt
        p = patch.object(A, "RECEIPT_POLL_TIMEOUT_S", 0.0); p.start(); self.addCleanup(p.stop)
        self.lookup = lambda url: {"transactionHash": self.Y, "status": "0x1", "blockHash": "0x" + "cc" * 32,
                                   "blockNumber": "0x7"}
        _REAL_POLL_RECEIPT(self.run, leg, "bsc", x, self.rpc)
        self.assertEqual([c[2][0] for c in self.calls if c[1] == "eth_getTransactionReceipt"], [self.Y])
        self.assertEqual((leg["receipt"]["blockNumber"], leg["incomplete"]), ("0x7", None))
        # with the switched hash (or no switch) the deadline settles the timeout as before
        other = {"runId": self.run, "tReceiptMs": None, "incomplete": None}
        self.assertIsNone(A._receipt_poll_finish(other, x, "receipt poll timeout"))
        self.assertEqual(other["incomplete"], "receipt poll timeout")

    def test_bind_between_last_look_and_deadline_is_not_lost(self):
        """The bind lands exactly between the poller's switch check and its deadline check (injected through a
        clock proxy on the addon's `time`): the deadline path (_receipt_poll_finish, under the lock) must take the
        switch and poll Y, not settle 'receipt poll timeout'."""
        real_time = time
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 500
        state = {"n": 0, "busy": False}
        test = self

        class Clock:
            def __getattr__(self, name):
                return getattr(real_time, name)

            def monotonic(self):
                if not state["busy"]:
                    state["n"] += 1
                    if state["n"] == 2:  # 1 = the poller's t0, 2 = its first deadline check
                        state["busy"] = True
                        try:
                            test.y_frame()
                        finally:
                            state["busy"] = False
                return real_time.monotonic()

        def answer(url):
            method, params = self.calls[-1][1], self.calls[-1][2]
            if method == "eth_getTransactionByHash":
                return self.ytx(7)
            return {"transactionHash": params[0], "status": "0x1", "blockHash": "0x" + "dd" * 32,
                    "blockNumber": "0x8"}

        self.lookup = answer
        with patch.object(A, "RECEIPT_POLL_TIMEOUT_S", 0.0), patch.object(A, "time", Clock()):
            _REAL_POLL_RECEIPT(self.run, leg, "bsc", x, self.rpc)
        self.assertEqual(state["n"] >= 2, True)
        self.assertEqual(self.rdiag("Bound"), 1)
        self.assertEqual([c[2][0] for c in self.calls if c[1] == "eth_getTransactionReceipt"], [self.Y])
        self.assertEqual((leg["incomplete"], leg["receipt"]["blockNumber"]), (None, "0x8"))

    def test_bind_after_x_poller_timed_out_restarts_on_y(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        A._settle_incomplete(leg, "receipt poll timeout")  # X's poller already gave up
        self.clock += 800
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assertEqual((self.rdiag("Bound"), leg["incomplete"], leg["receiptPolling"]), (1, None, True))
        self.assertEqual(self.polls, [x, self.Y], "a new poller on Y")

    def test_sender_unrecoverable_then_retry_keeps_first_frame(self):
        """SenderUnproven = the recovery returned None: no bind; a later frame re-arms and binds with the first
        frame's frozen time."""
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 600
        t_first = self.clock
        self.lookup = self.ytx(7)
        self.recover_hook = lambda out: None
        self.y_frame()
        self.recover_hook = None
        self.assertEqual((self.rdiag("SenderUnproven"), self.rdiag("Bound"), leg["tSuccessPushMs"]), (1, 0, None))
        self.assertIn("_axiomEvmRecover", leg, "material kept for a retry while the window is open")
        self.clock += 200
        self.y_frame()  # re-armed by a later frame: the first frame's time/sha stay frozen
        self.assertEqual((self.rdiag("Bound"), self.rdiag("Started"), leg["tSuccessPushMs"]), (1, 2, t_first))
        self.assertEqual(leg["successEvidence"]["observedAtMs"], t_first)

    def test_pending_dedup_and_per_run_cap(self):
        self.defer = {A._axiom_evm_replacement_resolve}
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 600
        self.y_frame()
        self.y_frame()
        self.assertEqual((self.rdiag("Started"), self.rdiag("Dedup"), len(self.deferred)), (1, 1, 1))
        self.lookup = None
        self.run_deferred()
        self.assertEqual(self.rdiag("Lookup.not-found"), 1)
        self.defer = set()
        for i in range(A.AXIOM_EVM_REPLACEMENT_RESOLVERS_PER_RUN - 1):
            self.y_frame(y="0x" + ("%02x" % (0x10 + i)) * 32)
        self.assertEqual(self.rdiag("Started"), A.AXIOM_EVM_REPLACEMENT_RESOLVERS_PER_RUN)
        self.y_frame(y="0x" + "f9" * 32)
        self.y_frame()  # the failed Y would re-arm, but the run is at its cap
        self.assertEqual((self.rdiag("Capped"), self.rdiag("Started")), (2, A.AXIOM_EVM_REPLACEMENT_RESOLVERS_PER_RUN))
        self.assertEqual(len(A.STORE.axiom_evm_replacements[self.run]["entries"]),
                         A.AXIOM_EVM_REPLACEMENT_RESOLVERS_PER_RUN)
        self.assertIsNone(leg["tSuccessPushMs"])

    # ── negative ──
    def test_different_nonce(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 500
        self.lookup = self.ytx(8)
        self.y_frame()
        self.assert_unbound(leg, x, "NoLeg")

    def test_different_sender(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7, key=_EVM_TEST_KEY2)
        self.clock += 500
        self.lookup = self.ytx(7)  # Y from SENDER, the leg signed by OTHER_SENDER
        self.y_frame()
        self.assertEqual(self.recoveries, [self.OTHER_SENDER])
        self.assert_unbound(leg, x, "NoLeg")

    def test_different_to(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 500
        self.lookup = self.ytx(7, to="0x" + "8b" * 20)
        self.y_frame()
        self.assert_unbound(leg, x, "NoLeg")

    def test_frame_wallet_differs_from_y_sender(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 500
        self.lookup = self.ytx(7)
        self.y_frame(wallet=self.OTHER_SENDER)
        self.assert_unbound(leg, x, "WalletMismatch")

    def test_two_candidate_legs_same_nonce(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}])
        leg, x, _ = self.sell(7)
        self.clock += 2000
        leg2, x2, _ = self.sell(7, data=_SELL_DATA + b"\x01")
        self.assertNotEqual(x, x2)
        self.clock += 500
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assertEqual(self.rdiag("Ambiguous"), 1)
        self.assertIsNone(leg2["tSuccessPushMs"])
        self.assert_unbound(leg, x, "Ambiguous")

    def test_frame_before_send(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock = leg["tOrderOutMs"] - 5
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assert_unbound(leg, x, "BeforeSend")

    def test_lookup_failures(self):
        rpcs = self.BSC_RPCS
        cases = [
            ("null", None, "not-found"),
            ("raises", OSError("synthetic rpc failure"), "rpc-error"),
            ("wrong hash", self.ytx(7, hash="0x" + "e2" * 32), "hash-mismatch"),
            ("no hash", self.ytx(7, hash=...), "hash-mismatch"),
            ("wrong chainId", self.ytx(7, chainId="0x1"), "shape"),
            ("no blockNumber", self.ytx(7, blockNumber=None), "shape"),
            ("pending", self.ytx(7, blockNumber=...), "shape"),
            ("type 0", self.ytx(7, type="0x0"), "shape"),
            ("no from", self.ytx(7, **{"from": None}), "shape"),
            ("no nonce", {k: v for k, v in self.ytx(7).items() if k != "nonce"}, "shape"),
            ("not an object", ["x"], "shape"),
        ]
        for name, answer, reason in cases:
            with self.subTest(name):
                fresh()
                self.calls = []
                self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
                leg, x, _ = self.sell(7)
                self.clock += 500
                self.lookup = answer
                self.y_frame()
                self.assertEqual(self.rdiag("Lookup." + reason), 1)
                self.assertEqual([c[0] for c in self.lookups()],
                                 [rpcs[i % len(rpcs)] for i in range(A.AXIOM_EVM_REPLACEMENT_LOOKUP_TRIES)],
                                 "bounded tries, endpoints rotate")
                self.assert_unbound(leg, x, "Lookup." + reason, lookups=A.AXIOM_EVM_REPLACEMENT_LOOKUP_TRIES)
        # a transient failure followed by the proof binds within the tries
        fresh()
        self.calls = []
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 500
        answers = [OSError("x"), None, self.ytx(7, blockNumber=None), self.ytx(7)]
        self.lookup = lambda url: answers.pop(0)
        self.y_frame()
        self.assertEqual((self.rdiag("Bound"), len(self.lookups()), leg["txHash"]), (1, 4, self.Y))

    def test_window_closed_before_bind(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 500

        def close_then_answer(url):
            A.STORE.mark_close(self.run)
            return self.ytx(7)

        self.lookup = close_then_answer
        self.y_frame()
        self.assertEqual((self.rdiag("WindowClosed"), self.rdiag("Bound"), leg["txHash"], leg["tSuccessPushMs"]),
                         (1, 0, x, None))
        self.assertNotIn(self.run, A.STORE.axiom_evm_replacements, "freeze drops the pending state")
        self.assertEqual(self.rows()[0]["incomplete"], "no-success-observed")

    def test_leg_with_success_or_receipt_never_rebinds(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}])
        leg, x, _ = self.sell(7)
        self.clock += 400
        self.frame(self.frame_obj(x, "sell", wallet=self.SENDER))  # exact-hash success of X
        self.assertEqual(leg["successEvidence"]["correlation"], "user-tx-room+send-sig")
        self.clock += 100
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assertEqual((self.rdiag("NoLeg"), leg["txHash"], leg["successEvidence"]["txHash"]), (1, x, x))
        leg2, x2, _ = self.sell(8)
        A._settle_receipt(leg2, {"rpc": "stub", "chain": "bsc", "pollIntervalMs": 800, "status": 1,
                                 "blockHash": "0x" + "11" * 32, "blockNumber": "0x1"})
        self.clock += 300
        self.lookup = self.ytx(8, hash="0x" + "e3" * 32)
        self.y_frame(y="0x" + "e3" * 32)
        self.assertEqual((self.rdiag("NoLeg"), self.rdiag("Bound"), leg2["txHash"], leg2["tSuccessPushMs"]),
                         (2, 0, x2, None))

    def test_buy_side_no_lookup(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, x, _ = self.sell(7)
        self.clock += 500
        self.lookup = self.ytx(7)
        self.y_frame(side="buy")
        self.assertEqual((self.calls, A.STORE.diag["axiomUserTxNoLeg"]), ([], 1))
        self.assertFalse([k for k in A.STORE.diag if k.startswith("axiomEvmReplacement")])
        self.assertIsNone(leg["tSuccessPushMs"])

    def test_robinhood_no_lookup(self):
        self.open([{"platform": "axiom", "chain": "robinhood", "rounds": 1}])
        leg, x, _ = self.sell(7, chain_id=4663)
        self.clock += 500
        self.lookup = self.ytx(7, chainId="0x1237")
        self.y_frame(chain="rh")
        self.assertEqual((self.calls, A.STORE.diag["axiomUserTxNoLeg"]), ([], 1))
        self.assertFalse([k for k in A.STORE.diag if k.startswith("axiomEvmReplacement")])
        self.assertIsNone(leg["tSuccessPushMs"])

    def test_solana_unchanged(self):
        self.open([{"platform": "axiom", "chain": "solana", "rounds": 1}])
        _, sig = TestAxiomSolana.tx()
        self.clock += 500
        self.frame(TestAxiomSolana.frame_obj(TestAxiomSolana, sig, "sell"))
        self.assertEqual((self.calls, A.STORE.diag["axiomUserTxNoLeg"]), ([], 1))
        self.assertFalse([k for k in A.STORE.diag if k.startswith("axiomEvmReplacement")])

    def test_approve_leg_never_binds(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        appr, h_appr = _evm_type2_tx(56, 7, _APPROVE_DATA)
        self.post("axiom-bnb-api", [appr])
        appr_leg = next(x for x in self.legs() if x["txHash"] == h_appr)
        self.clock += 500
        self.lookup = self.ytx(7)
        self.y_frame()
        self.assertEqual((self.rdiag("NoLeg"), self.rdiag("Bound"), appr_leg["txHash"], appr_leg["tSuccessPushMs"]),
                         (1, 0, h_appr, None))

    def test_nothing_persisted(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}])
        leg, x, raw = self.sell(7)
        leg2, x2, raw2 = self.sell(9, key=_EVM_TEST_KEY2)
        fields = A._rlp_decode(bytes.fromhex(raw[2:]), 1)[0]
        r_hex, s_hex = fields[10].hex(), fields[11].hex()
        self.clock += 500
        answer = self.ytx(7)
        self.lookup = answer
        self.y_frame()
        self.lookup = self.ytx(9, frm=self.OTHER_SENDER, hash="0x" + "e5" * 32)
        self.y_frame(y="0x" + "e5" * 32, wallet=self.SENDER)  # wallet mismatch path
        self.assertEqual((self.rdiag("Bound"), self.rdiag("WalletMismatch")), (1, 1))
        A.STORE.mark_close(self.run)
        dump = json.dumps([A.STORE.timeline(self.run, full=True), A.STORE.timeline(self.run),
                           list(A.STORE.events[self.run]), dict(A.STORE.diag),
                           {k: dict(v) for k, v in A.STORE.run_diag.items()},
                           A.STORE.axiom_evm_replacements], default=str).lower()
        for value in (self.SENDER, self.OTHER_SENDER, self.SENDER[2:], self.OTHER_SENDER[2:], raw[2:], raw2[2:],
                      raw[-130:], r_hex, s_hex, answer["r"][2:], answer["s"][2:], answer["input"][10:],
                      _SELL_DATA.hex(), self.ROUTER[2:], self.USER, self.PAIR, self.TOKEN, self.COOKIE):
            self.assertNotIn(value.lower(), dump)
        for x_ in (leg, leg2):
            self.assertFalse({"_recover", "_axiomEvmRecover", "_axiomEvmFrom", "r", "s", "raw", "rawTx"} & set(x_))
        self.assertEqual(set(A.STORE.timeline(self.run, full=True)["legs"][0]) & {"_axiomEvmRecover", "_axiomEvmTo"},
                         set())


class TestAxiomEvmRpcReceiptV1043(unittest.TestCase):
    """v10.43: the Axiom page's own JSON-RPC eth_getTransactionReceipt poll to its provider (<label>.bsc.quiknode.pro /
    <label>.robinhood-mainnet.quiknode.pro) → chain-domain arrival "rpc-receipt" on the order leg of that exact
    (chainId, hash), at the response hook, first arrival frozen. Hosts, provider path token, ids and receipts are
    synthetic; txs are signed with the throwaway test key."""

    BSC_HOST = "synthetic-label-one.bsc.quiknode.pro"
    RH_HOST = "synthetic-label-two.robinhood-mainnet.quiknode.pro"
    TOKEN_PATH = "/" + "9f" * 16 + "/"  # synthetic provider token (path segment): must never be kept
    COOKIE = TestAxiomEvm.COOKIE
    setUp = TestAxiomEvm.setUp
    open = TestAxiomEvm.open
    post = TestAxiomEvm.post
    legs = TestAxiomEvm.legs
    rows = TestAxiomEvm.rows
    swap = TestAxiomEvmPushV1038.swap
    frame_obj = TestAxiomEvmPushV1038.frame_obj
    frame = TestAxiomEvmPushV1038.frame
    USER = TestAxiomEvmPushV1038.USER
    PAIR = TestAxiomEvmPushV1038.PAIR
    TOKEN = TestAxiomEvmPushV1038.TOKEN

    @staticmethod
    def call(h, rpc_id=1, method="eth_getTransactionReceipt"):
        return {"method": method, "params": [h], "id": rpc_id, "jsonrpc": "2.0"}

    @staticmethod
    def receipt(h, status="0x1", **over):
        out = {"transactionHash": h, "status": status, "blockNumber": "0x2dc6c0b", "blockHash": "0x" + "4b" * 32,
               "transactionIndex": "0x3", "from": "0x" + "c1" * 20, "to": "0x" + "7a" * 20, "logs": [],
               "gasUsed": "0x2f0a1", "effectiveGasPrice": "0x3b9aca00", "type": "0x2"}
        out.update(over)
        return out

    def poll(self, req, resp, host=None, origin="https://axiom.trade", code=200, respond=True, method="POST"):
        """One provider POST through the hooks: request at the current clock, reply at the clock when respond."""
        headers = {"content-type": "application/json", "cookie": self.COOKIE}
        if origin is not None:
            headers["origin"] = origin
        f = FakeFlow(host or self.BSC_HOST, self.TOKEN_PATH, method, headers=headers, status_code=code)
        f.request.content = (json.dumps(req) if not isinstance(req, (str, bytes)) else req)
        if isinstance(f.request.content, str):
            f.request.content = f.request.content.encode()
        A.addons[0].request(f)
        if respond:
            f.response.content = (json.dumps(resp) if not isinstance(resp, (str, bytes)) else resp)
            if isinstance(f.response.content, str):
                f.response.content = f.response.content.encode()
            A.addons[0].response(f)
        return f

    def reply(self, rpc_id, result):
        return {"jsonrpc": "2.0", "id": rpc_id, "result": result}

    def rdiag(self, label):
        return A.STORE.diag.get("axiomEvmRpc.rpc-receipt." + label, 0)

    def arrivals(self, leg):
        return leg.get("_channelArrivals") or {}

    # ── parser ──
    def test_route_and_request_parse(self):
        self.assertEqual(A._axiom_evm_rpc_route(self.BSC_HOST, "POST"), 56)
        self.assertEqual(A._axiom_evm_rpc_route(self.RH_HOST, "POST"), 4663)
        for host, method in [(self.BSC_HOST, "GET"), (self.BSC_HOST, "OPTIONS"), ("bsc.quiknode.pro", "POST"),
                             ("x.bsc.quiknode.pro.evil.example", "POST"), ("a.b.bsc.quiknode.pro", "POST"),
                             ("x.eth.quiknode.pro", "POST"), ("x.robinhood.quiknode.pro", "POST"),
                             ("-x.bsc.quiknode.pro", "POST"), ("x_y.bsc.quiknode.pro", "POST"),
                             ("x.bsc.quiknode.pro:443", "POST"), ("api.axiom.trade", "POST"), (None, "POST")]:
            with self.subTest(host=host, method=method):
                self.assertIsNone(A._axiom_evm_rpc_route(host, method))
        h = "0x" + "AB" * 32
        hdr = FakeHeaders({"origin": "https://axiom.trade"})
        enc = lambda o: json.dumps(o).encode()
        self.assertEqual(A._axiom_evm_rpc_receipt_items(56, hdr, enc(self.call(h, 7))), ([(("i", 7), (56, h.lower()))], None))
        batch = [self.call(h, "a"), {"method": "eth_blockNumber", "params": [], "id": 2, "jsonrpc": "2.0"},
                 self.call("0x" + "cd" * 32, 3)]
        self.assertEqual(A._axiom_evm_rpc_receipt_items(4663, hdr, enc(batch)),
                         ([(("s", "a"), (4663, h.lower())), (("i", 3), (4663, "0x" + "cd" * 32))], None))
        # not a receipt poll: not counted, nothing kept (whatever the Origin)
        for body in (enc({"method": "eth_blockNumber", "params": [], "id": 1, "jsonrpc": "2.0"}), b"", None, b"x" * 20000):
            self.assertEqual(A._axiom_evm_rpc_receipt_items(56, FakeHeaders({}), body), ([], None))
        rejects = [
            ("origin", FakeHeaders({"origin": "https://evil.example"}), enc(self.call(h))),
            ("origin", FakeHeaders({}), enc(self.call(h))),
            ("size", hdr, enc([self.call(h, i) for i in range(16)]) + b" " * 16384),
            ("body-shape", hdr, b"{eth_getTransactionReceipt"),
            ("body-shape", hdr, enc({**self.call(h), "jsonrpc": "1.0"})),
            ("body-shape", hdr, enc({**self.call(h), "id": None})),
            ("body-shape", hdr, enc({**self.call(h), "id": True})),
            ("body-shape", hdr, enc({**self.call(h), "id": "x" * 65})),
            ("body-shape", hdr, enc([self.call(h), "eth_getTransactionReceipt"])),
            ("batch-size", hdr, enc([self.call(h, i) for i in range(17)])),
            ("batch-id", hdr, enc([self.call(h, 1), self.call("0x" + "cd" * 32, 1)])),
            ("params", hdr, enc({**self.call(h), "params": [h, "latest"]})),
            ("params", hdr, enc({**self.call(h), "params": ["0x" + "ab" * 31]})),
            ("params", hdr, enc({**self.call(h), "params": "0x" + "ab" * 32})),
            ("params", hdr, enc({**self.call(h), "params": [{"hash": h}]})),
        ]
        for reason, headers, body in rejects:
            with self.subTest(reason=reason, body=body[:40]):
                self.assertIn(reason, A.AXIOM_EVM_RPC_REQ_REJECTS)
                self.assertEqual(A._axiom_evm_rpc_receipt_items(56, headers, body), ([], reason))
        # a string id and an int id of the same text are different ids
        self.assertEqual(len(A._axiom_evm_rpc_receipt_items(56, hdr, enc([self.call(h, 1), self.call(h, "1")]))[0]), 2)

    def test_response_outcomes(self):
        h, g = "0x" + "ab" * 32, "0x" + "cd" * 32
        k_h, k_g = (56, h), (56, g)
        items = [(("i", 1), k_h)]
        enc = lambda o: json.dumps(o).encode()
        out = A._axiom_evm_rpc_receipt_outcomes
        self.assertEqual(out(items, 200, enc(self.reply(1, self.receipt(h.upper().replace("0X", "0x"))))), ([k_h], []))
        cases = [
            ("http-status", 429, enc(self.reply(1, self.receipt(h)))),
            ("http-status", None, enc(self.reply(1, self.receipt(h)))),
            ("size", 200, None),
            ("size", 200, b"{"),
            ("size", 200, enc(self.reply(1, self.receipt(h, logs=["x" * 300000])))),
            ("body-shape", 200, b"not json"),
            ("body-shape", 200, enc({"id": 1, "result": self.receipt(h)})),
            ("body-shape", 200, enc([self.reply(1, self.receipt(h)), self.reply(1, None)])),
            ("id", 200, enc(self.reply(2, self.receipt(h)))),
            ("id", 200, enc(self.reply("1", self.receipt(h)))),
            ("error", 200, enc({"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "x"}})),
            ("error", 200, enc({"jsonrpc": "2.0", "id": 1})),
            ("pending", 200, enc(self.reply(1, None))),
            ("result-shape", 200, enc(self.reply(1, "0x1"))),
            ("result-shape", 200, enc(self.reply(1, self.receipt(h, blockNumber=None)))),
            ("result-shape", 200, enc(self.reply(1, self.receipt(h, blockNumber="pending")))),
            ("hash-mismatch", 200, enc(self.reply(1, self.receipt(g)))),
            ("hash-mismatch", 200, enc(self.reply(1, self.receipt(h, transactionHash=None)))),
            ("failed", 200, enc(self.reply(1, self.receipt(h, "0x0")))),
            ("status-shape", 200, enc(self.reply(1, self.receipt(h, "0x01")))),
            ("status-shape", 200, enc(self.reply(1, self.receipt(h, 1)))),
            ("status-shape", 200, enc(self.reply(1, self.receipt(h, status=None)))),
        ]
        for label, code, body in cases:
            with self.subTest(label=label, code=code):
                self.assertIn(label, A.AXIOM_EVM_RPC_RESP_REJECTS)
                self.assertEqual(out(items, code, body), ([], [label]))
        # batch: paired by id in any order; an id-null entry pairs with nothing; one label per non-success item
        both = [(("i", 1), k_h), (("s", "b"), k_g)]
        self.assertEqual(out(both, 200, enc([{"jsonrpc": "2.0", "id": None, "error": {"code": -32700}},
                                             self.reply("b", self.receipt(g)), self.reply(1, None)])), ([k_g], ["pending"]))
        self.assertEqual(out(both, 200, enc(self.reply(1, self.receipt(h)))), ([k_h], ["id"]))

    # ── adoption ──
    def test_bsc_receipt_reply_is_the_arrival_before_user_tx(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, h, _ = self.swap(56, 4)
        t0 = leg["tOrderOutMs"]
        self.clock += 700
        self.poll(self.call(h, 41), self.reply(41, None))  # not mined yet
        self.clock += 100
        f = self.poll(self.call(h, 42), None, respond=False)
        self.clock += 12.5  # reply lands 12.5 ms after the request reached the proxy
        t_reply = self.clock
        f.response.content = json.dumps(self.reply(42, self.receipt(h))).encode()
        A.addons[0].response(f)
        self.assertEqual(self.arrivals(leg), {"rpc-receipt": {"tMs": t_reply, "api": "eth_getTransactionReceipt"}})
        self.assertIsNone(leg["tSuccessPushMs"], "an arrival, never platform success")
        self.clock += 30
        self.frame(self.frame_obj(h))  # the user-tx frame 30 ms later is still the platform success
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        self.clock += 100
        self.poll(self.call(h, 43), self.reply(43, self.receipt(h)))  # later replies: frozen
        self.assertEqual(self.arrivals(leg)["rpc-receipt"]["tMs"], t_reply)
        self.assertEqual((self.rdiag("polls"), self.rdiag("resp.pending"), self.rdiag("adopted"), self.rdiag("repeat"),
                          A.STORE.run_diag[self.run]["axiomEvmRpc.rpc-receipt.adopted"]), (3, 1, 1, 1, 1))
        A.STORE.mark_close(self.run)
        row = self.rows()[0]
        self.assertEqual(row["channelArrivals"], [{"channel": "rpc-receipt", "api": "eth_getTransactionReceipt",
                                                    "ms": round(t_reply - t0, 1)}])
        self.assertEqual((row["hkL1aMs"], row["evidence"]["success"]["channel"]),
                         (round(t_reply + 30 - t0, 1), "axiom-user-tx-ws"), "HK-L1a′ stays the user-tx frame")
        self.assertEqual(self.polls, [h], "our own receipt poll is unchanged and independent")

    def test_rh_host_binds_rh_leg_only(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}, {"platform": "axiom", "chain": "robinhood",
                                                                      "rounds": 1}])
        leg_b, h_b, _ = self.swap(56, 4)
        leg_r, h_r, _ = self.swap(4663, 2)
        self.clock += 400
        self.poll(self.call(h_b), self.reply(1, self.receipt(h_b)), host=self.RH_HOST)  # BSC hash on the RH provider
        self.poll(self.call(h_r), self.reply(1, self.receipt(h_r)), host=self.BSC_HOST)  # and the reverse
        self.assertEqual((self.arrivals(leg_b), self.arrivals(leg_r), self.rdiag("no-leg")), ({}, {}, 2))
        self.poll(self.call(h_r, 5), self.reply(5, self.receipt(h_r)), host=self.RH_HOST)
        self.assertEqual(self.arrivals(leg_r)["rpc-receipt"]["tMs"], self.clock)
        self.assertEqual(self.arrivals(leg_b), {})

    def test_batch_poll_binds_each_hash(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 2}])
        leg, h, _ = self.swap(56, 4)
        leg2, h2, _ = self.swap(56, 5)
        self.clock += 300
        self.poll([self.call(h, 1), {"method": "eth_blockNumber", "params": [], "id": 2, "jsonrpc": "2.0"},
                   self.call(h2, 3)],
                  [self.reply(3, self.receipt(h2)), self.reply(2, "0x2dc6c0b"), self.reply(1, self.receipt(h))])
        for x in (leg, leg2):
            self.assertEqual(self.arrivals(x)["rpc-receipt"]["tMs"], self.clock)
        self.assertEqual((self.rdiag("polls"), self.rdiag("adopted")), (2, 2))

    def test_non_success_replies_record_nothing(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, h, _ = self.swap(56, 4)
        self.clock += 300
        self.poll(self.call(h), self.reply(1, self.receipt(h, "0x0")))  # reverted: never a success source
        self.poll(self.call(h, 2), self.reply(2, self.receipt("0x" + "ef" * 32)))
        self.poll(self.call(h, 3), self.reply(3, self.receipt(h)), code=502)
        self.poll(self.call(h, 4), self.reply(4, self.receipt(h)), origin=None)
        self.poll(self.call(h, 5), self.reply(5, self.receipt(h)), origin="https://evil.example")
        self.poll(self.call(h, 6), self.reply(6, self.receipt(h)), method="GET")
        self.poll(self.call(h, 7), {"jsonrpc": "2.0", "id": 7, "error": {"code": -32005, "message": "limit"}})
        self.assertEqual(self.arrivals(leg), {})
        self.assertEqual([self.rdiag(k) for k in ("resp.failed", "resp.hash-mismatch", "resp.http-status",
                                                  "req.origin", "resp.error", "adopted")], [1, 1, 1, 2, 1, 0])

    def test_gates_window_approve_before_send_and_unknown_hash(self):
        self.poll(self.call("0x" + "ab" * 32), self.reply(1, self.receipt("0x" + "ab" * 32)))  # no window open
        self.assertEqual(A.STORE.diag.get("axiomEvmRpc.rpc-receipt.polls", 0), 0, "no window: not even counted")
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        raw_a, h_a = _evm_type2_tx(56, 3, _APPROVE_DATA)
        self.post("axiom-bnb-api", [raw_a])
        appr = next(x for x in self.legs() if x["txHash"] == h_a)
        leg, h, _ = self.swap(56, 4)
        self.clock += 200
        self.poll(self.call(h_a), self.reply(1, self.receipt(h_a)))  # approve leg: never
        self.poll(self.call("0x" + "ef" * 32), self.reply(1, self.receipt("0x" + "ef" * 32)))  # not our tx
        self.assertEqual((self.arrivals(appr), self.rdiag("ineligible"), self.rdiag("no-leg")), ({}, 1, 1))
        # a reply observed before the send's request hook (clock skew in a synthetic replay) is not adopted
        f = self.poll(self.call(h, 9), None, respond=False)
        leg["tOrderOutMs"] = self.clock + 5
        f.response.content = json.dumps(self.reply(9, self.receipt(h))).encode()
        A.addons[0].response(f)
        self.assertEqual((self.arrivals(leg), self.rdiag("before-send")), ({}, 1))
        leg["tOrderOutMs"] = self.clock - 200
        # the window closes between the poll's request and its reply → the run's window, not any other
        f = self.poll(self.call(h, 10), None, respond=False)
        A.STORE.mark_close(self.run)
        self.clock += 15
        f.response.content = json.dumps(self.reply(10, self.receipt(h))).encode()
        A.addons[0].response(f)
        self.assertEqual((self.arrivals(leg), self.rdiag("no-window")), ({}, 1))

    def test_replacement_leg_answers_to_y_only_after_bind(self):
        # the v10.41 harness (its Store, its patched clock t.clock and synchronous resolver) drives this test
        t = TestAxiomEvmReplacementV1041("test_bsc_sell_binds_same_nonce_replacement")
        t.setUp()
        try:
            t.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
            leg, x, _ = t.sell(7)
            t.clock += 300
            # Y's reply before the bind: no leg (fail closed, never a guessed bind)
            self.poll(self.call(t.Y), self.reply(1, self.receipt(t.Y)))
            self.assertEqual((self.arrivals(leg), self.rdiag("no-leg")), ({}, 1))
            t.clock += 600
            t.lookup = t.ytx(7)
            t.y_frame()
            self.assertEqual(leg["_axiomEvmReplacementKey"], (56, t.Y))
            t.clock += 40
            self.poll(self.call(x, 2), self.reply(2, self.receipt(x)))  # X's receipt can no longer be this leg's
            self.assertEqual((self.arrivals(leg), self.rdiag("replaced")), ({}, 1))
            t.clock += 10
            self.poll(self.call(t.Y, 3), self.reply(3, self.receipt(t.Y)))
            self.assertEqual(self.arrivals(leg)["rpc-receipt"]["tMs"], t.clock)
        finally:
            t.doCleanups()

    def test_nothing_sensitive_is_kept(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, h, raw = self.swap(56, 4)
        self.clock += 300
        f = self.poll(self.call(h, "rpc-id-synthetic-77"), self.reply("rpc-id-synthetic-77", self.receipt(h)))
        self.assertEqual(set(f.metadata[A._AXIOM_EVM_RPC_META]), {"window", "tReq", "items"})
        A.STORE.mark_close(self.run)
        dump = json.dumps([A.STORE.timeline(self.run, full=True), A.STORE.diag, dict(A.STORE.run_diag),
                           A.STORE.events.get(self.run, [])], default=str)
        for value in (self.BSC_HOST, "quiknode", self.TOKEN_PATH.strip("/"), self.COOKIE, "rpc-id-synthetic-77",
                      "4b" * 32, "effectiveGasPrice"):
            self.assertNotIn(value, dump)
        self.assertIn("rpc-receipt", dump)


class TestKeccakPadV1046(unittest.TestCase):
    """v10.46: Keccak-256 pad10*1 boundary fix when len(data) % 136 == 135 (final byte 0x81, never an extra 136B block).
    All reference digests, signed tx hashes, and ECDSA signatures below were computed independently with ethers@6.17.0
    (@noble/hashes/sha3) over synthetic inputs / throwaway key 0x33..33 (never self-verified against _keccak256)."""

    # Independent ethers@6.17.0 (@noble/hashes/sha3) Keccak-256 digests on bytes((i * 31 + 17) & 0xFF for i in range(n))
    RATE_BOUNDARY_VECTORS = (
        (0, "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"),
        (1, "0552ab8dc52e1cf9328ddb97e0966b9c88de9cca97f48b0110d7800982596158"),
        (134, "841d6db4918533c74b2a18c0e05959d0bb8ae46b3c9e34a4c6252cec9659071a"),
        (135, "3a848e1503ac309144cabe51bf9730ad3a6f9046dda8f1a34e38b17b7c26dbc2"),  # rate - 1 -> pad byte 0x81
        (136, "c6d6d0c8a35c97a20143fe33bfecb376109bd4ef4b3bf72dc67584e67a17be79"),  # rate
        (137, "0a65ec386008feb3af842f7c806a633c877ab272da8203c5c74ea863506ac0e9"),
        (271, "ce70e47c97dfbd49a9c706a41a2de2bd40e5cb0d7b19e0f2cf2e11753f3f9c55"),  # 2*rate - 1 -> pad byte 0x81
        (272, "46e7950dc4739dc15611cbc95a841728fe6bccd47c56729de1b30e19975d2ab0"),
        (950, "b4581080eaf4ae6dcd31fa1cb5de2f40a3f053d949e9668f3f7096c998ded6c0"),
        (951, "ac4b1325b0e440e99ba032aa3e15edf5d233f59533ff48ca76b6f35c8a690b50"),  # 7*rate - 1 -> pad byte 0x81
        (952, "0740e61700615426c17bb61c8c4baa1afcf5341ab5e315cd47e72e3e9914cbba"),
    )
    REPEAT_A_VECTORS = (
        (135, "34367dc248bbd832f4e3e69dfaac2f92638bd0bbd18f2912ba4ef454919cf446"),
        (136, "a6c4d403279fe3e0af03729caada8374b5ca54d8065329a3ebcaeb4b60aa386e"),
        (271, "132f47effd6c8b1b299efa53fe68aece77ec8ae4eb2e294f668eec94f76001e1"),
        (951, "d36356b3a0c23bd14824bec3d2530f5bdfc212b034b27cfcf1e975f37a8c0c87"),
    )
    # Throwaway ethers@6.17.0 Wallet("0x" + "33"*32) signed BSC EIP-1559 vectors (holds nothing, synthetic calldata)
    ETHERS_SENDER = "0x5cbdd86a2fa8dc4bddd8a8f69dba48572eec07fb"
    TX_951_HASH = "0xb47182093f340214893a4a78c4a3aaf4ff9ae1770383d919e6bbd206ef4e19fe"
    TX_951_SIG = (
        0,
        int("9dbcfa19e4de34972a54a22f6349623e1f46324c86f465701b7d5cac5c97d83b", 16),
        int("3d26bc100422548bc5cfa1660bd5f3cd26e16214411762362610e5e0d8fd7c33", 16),
    )
    TX_U271_HASH = "0x5dd43882abff4a946cb724cedbf17495531d672a9d8d4b8faed04578acaa2081"
    TX_U271_SIGHASH = "cb91c877787284a2efcebe4175c68733148aa0f0a5c75e3ba9cf56d63b9de23a"
    TX_U271_SIG = (
        1,
        int("2f04000eb05a110ea8dc3a5184d74889d993797408dd880bde80ef82ec352b37", 16),
        int("04411015e423eb5484fc8baf5605be4bbc6441829d76b425c08b35482964bcf4", 16),
    )

    @classmethod
    def _build_signed_tx(cls, nonce, data, sig):
        unsigned = [56, nonce, 1_000_000_000, 3_000_000_000, 250_000, b"\x7a" * 20, 0, data, []]
        y, r, s = sig
        raw = b"\x02" + A._rlp_encode(unsigned + [y, r, s])
        return "0x" + raw.hex(), raw, b"\x02" + A._rlp_encode(unsigned)

    def test_keccak256_rate_boundary_vectors(self):
        for n, want in self.RATE_BOUNDARY_VECTORS:
            payload = bytes((i * 31 + 17) & 0xFF for i in range(n))
            with self.subTest(pattern="lcg", length=n, mod136=n % 136):
                self.assertEqual(A._keccak256(payload).hex(), want)
        for n, want in self.REPEAT_A_VECTORS:
            with self.subTest(pattern="a", length=n, mod136=n % 136):
                self.assertEqual(A._keccak256(b"a" * n).hex(), want)

    def test_951_byte_signed_bsc_sell_binds_directly_to_user_tx_and_rpc_receipt_without_replacement(self):
        raw_hex, raw_bytes, _ = self._build_signed_tx(260, bytes.fromhex("18cbafe5") + b"\xab" * 832, self.TX_951_SIG)
        self.assertEqual(len(raw_bytes), 951)
        self.assertEqual(len(raw_bytes) % 136, 135)
        self.assertEqual(A._evm_raw_tx_hash(raw_hex), self.TX_951_HASH)

        t = TestAxiomEvmRpcReceiptV1043("test_route_and_request_parse")
        t.setUp()
        try:
            t.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
            t.post("axiom-bnb-api", [raw_hex])
            legs = t.legs()
            self.assertEqual(len(legs), 1)
            leg = legs[0]
            self.assertEqual(leg["txHash"], self.TX_951_HASH)
            self.assertEqual(leg["_axiomEvmKey"], (56, self.TX_951_HASH))
            # user-tx WS frame with true Keccak-256 hash binds directly (no replacement lookup)
            t.clock += 210
            t.frame(t.frame_obj(self.TX_951_HASH, "sell", chain="bnb", wallet=self.ETHERS_SENDER))
            self.assertEqual(leg["tSuccessPushMs"], t.clock)
            self.assertNotIn("_axiomEvmReplacement", leg)
            # page rpc-receipt reply with true Keccak-256 hash binds directly as channelArrivals["rpc-receipt"]
            t.clock += 45
            t.poll(t.call(self.TX_951_HASH, 7), t.reply(7, t.receipt(self.TX_951_HASH)))
            self.assertEqual(t.arrivals(leg)["rpc-receipt"]["tMs"], t.clock)
            A.STORE.mark_close(t.run)
            row = t.rows()[0]
            self.assertEqual(row["txHash"], self.TX_951_HASH)
            self.assertEqual(row["hkL1aMs"], 210.0)
            self.assertIsNone(row["evidence"].get("axiomEvmReplacement"))
            self.assertEqual([c["channel"] for c in row["channelArrivals"]], ["rpc-receipt"])
            self.assertEqual(row["channelArrivals"][0]["ms"], 255.0)
        finally:
            t.doCleanups()

    def test_unsigned_payload_mod136_eq_135_sender_recovery(self):
        raw_hex, _, unsigned_bytes = self._build_signed_tx(261, bytes.fromhex("18cbafe5") + b"\xcd" * 220, self.TX_U271_SIG)
        self.assertEqual(len(unsigned_bytes), 271)
        self.assertEqual(len(unsigned_bytes) % 136, 135)
        self.assertEqual(A._keccak256(unsigned_bytes).hex(), self.TX_U271_SIGHASH)
        self.assertEqual(A._evm_raw_tx_hash(raw_hex), self.TX_U271_HASH)
        facts, reason = A._axiom_evm_tx_facts(raw_hex)
        self.assertIsNone(reason)
        self.assertEqual(facts["hash"], self.TX_U271_HASH)
        self.assertEqual(A._axiom_evm_recover_facts(facts["_recover"]), self.ETHERS_SENDER)
        # Also verify direct _evm_recover_sender with the recomputed 271-byte sighash
        _, y, r, s = facts["_recover"]
        self.assertEqual(A._evm_recover_sender(A._keccak256(unsigned_bytes), y, r, s), self.ETHERS_SENDER)


class TestAxiomEvmRpcWsReceiptV1047(unittest.TestCase):
    """v10.47: inbound WSS eth_subscription receipt push on Axiom's EVM RPC provider host
    (<label>.bsc.quiknode.pro / <label>.robinhood-mainnet.quiknode.pro) → channelArrivals['rpc-receipt']
    with api='eth_subscription', sharing first-arrival-frozen adoption with HTTP eth_getTransactionReceipt."""

    BSC_HOST = TestAxiomEvmRpcReceiptV1043.BSC_HOST
    RH_HOST = TestAxiomEvmRpcReceiptV1043.RH_HOST
    TOKEN_PATH = TestAxiomEvmRpcReceiptV1043.TOKEN_PATH
    COOKIE = TestAxiomEvm.COOKIE
    setUp = TestAxiomEvm.setUp
    open = TestAxiomEvm.open
    post = TestAxiomEvm.post
    legs = TestAxiomEvm.legs
    rows = TestAxiomEvm.rows
    swap = TestAxiomEvmPushV1038.swap
    frame_obj = TestAxiomEvmPushV1038.frame_obj
    frame = TestAxiomEvmPushV1038.frame
    USER = TestAxiomEvmPushV1038.USER
    PAIR = TestAxiomEvmPushV1038.PAIR
    TOKEN = TestAxiomEvmPushV1038.TOKEN
    call = staticmethod(TestAxiomEvmRpcReceiptV1043.call)
    receipt = staticmethod(TestAxiomEvmRpcReceiptV1043.receipt)
    poll = TestAxiomEvmRpcReceiptV1043.poll
    reply = TestAxiomEvmRpcReceiptV1043.reply
    rdiag = TestAxiomEvmRpcReceiptV1043.rdiag
    arrivals = TestAxiomEvmRpcReceiptV1043.arrivals

    @staticmethod
    def ws_sub(result, sub="0xsub1a2b3c4d"):
        return {"jsonrpc": "2.0", "method": "eth_subscription", "params": {"subscription": sub, "result": result}}

    def ws_push(self, payload, host=None, origin="https://axiom.trade", is_text=True, from_client=False):
        if not isinstance(payload, (str, bytes)):
            payload = json.dumps(payload, separators=(",", ":"))
        msg = FakeWSMsg(payload, from_client=from_client)
        msg.is_text = is_text
        headers = {"cookie": self.COOKIE}
        if origin is not None:
            headers["origin"] = origin
        f = FakeFlow(host or self.BSC_HOST, self.TOKEN_PATH, "GET", headers=headers)
        f.websocket = types.SimpleNamespace(messages=[msg])
        A.addons[0].websocket_message(f)
        return f

    def test_ws_parser_shapes_and_rejects(self):
        h = "0x" + "AB" * 32
        g = "0x" + "CD" * 32
        hdr = FakeHeaders({"origin": "https://axiom.trade"})
        enc = lambda o: json.dumps(o).encode()
        out = A._axiom_evm_rpc_ws_outcomes
        # Geth transactionReceipts list shape [receipt] and multi-receipt list
        self.assertEqual(out(56, hdr, enc(self.ws_sub([self.receipt(h)]))), ([(56, h.lower())], []))
        self.assertEqual(out(4663, hdr, enc(self.ws_sub([self.receipt(h), self.receipt(g)]))),
                         ([(4663, h.lower()), (4663, g.lower())], []))
        # single receipt dict shape
        self.assertEqual(out(56, hdr, enc(self.ws_sub(self.receipt(h)))), ([(56, h.lower())], []))
        # non-receipt frames and non-eth_subscription frames ignored cleanly (zero labels)
        for payload, is_text in [
            (enc({"jsonrpc": "2.0", "id": 1, "result": "0xsub1"}), True),  # eth_subscribe ack
            (b"pong", True),
            (enc(self.ws_sub({"number": "0x2dc6c0b", "hash": "0x" + "11" * 32, "parentHash": "0x" + "22" * 32})), True),  # newHeads
            (enc(self.ws_sub("0x" + "ab" * 32)), True),  # newPendingTransactions string
            (enc(self.ws_sub([])), True),  # empty batch
            (enc(self.ws_sub([self.receipt(h)])), False),  # binary frame
        ]:
            self.assertEqual(out(56, hdr, payload, is_text=is_text), ([], []))
        # strict rejects (all labels must be in AXIOM_EVM_RPC_WS_REJECTS)
        rejects = [
            ("origin", FakeHeaders({}), enc(self.ws_sub([self.receipt(h)]))),
            ("origin", FakeHeaders({"origin": "https://evil.example"}), enc(self.ws_sub([self.receipt(h)]))),
            ("size", hdr, enc(self.ws_sub([self.receipt(h, logs=["x" * 300000])]))),
            ("body-shape", hdr, b"{eth_subscription"),
            ("body-shape", hdr, enc({"jsonrpc": "1.0", "method": "eth_subscription", "params": {"subscription": "0x1", "result": [self.receipt(h)]}})),
            ("body-shape", hdr, enc({"jsonrpc": "2.0", "method": "other_eth_subscription", "params": {"subscription": "0x1", "result": [self.receipt(h)]}})),
            ("body-shape", hdr, enc({"jsonrpc": "2.0", "method": "eth_subscription", "params": {"subscription": "", "result": [self.receipt(h)]}})),
            ("body-shape", hdr, enc({"jsonrpc": "2.0", "method": "eth_subscription", "params": {"subscription": "0x1"}})),
            ("result-shape", hdr, enc(self.ws_sub([self.receipt(h)] * 65))),
            ("result-shape", hdr, enc(self.ws_sub(["not-a-dict"]))),
            ("result-shape", hdr, enc(self.ws_sub([self.receipt(h, blockNumber="pending")]))),
            ("result-shape", hdr, enc(self.ws_sub([self.receipt(h, blockNumber=12345)]))),
            ("hash-shape", hdr, enc(self.ws_sub([self.receipt("0x1234")]))),
            ("hash-shape", hdr, enc(self.ws_sub([self.receipt(None)]))),
            ("failed", hdr, enc(self.ws_sub([self.receipt(h, "0x0")]))),
            ("status-shape", hdr, enc(self.ws_sub([self.receipt(h, "0x01")]))),
            ("status-shape", hdr, enc(self.ws_sub([self.receipt(h, status=None)]))),
            ("status-shape", hdr, enc(self.ws_sub({"transactionHash": h, "blockNumber": "0x1", "topics": []}))),
        ]
        for label, headers, body in rejects:
            with self.subTest(label=label):
                self.assertIn(label, A.AXIOM_EVM_RPC_WS_REJECTS)
                self.assertEqual(out(56, headers, body), ([], [label]))

    def test_ws_beats_http_and_freezes_eth_subscription(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, h, _ = self.swap(56, 4)
        t0 = leg["tOrderOutMs"]
        self.clock += 520.5
        t_ws = self.clock
        self.ws_push(self.ws_sub([self.receipt(h)]))
        self.assertEqual(self.arrivals(leg), {"rpc-receipt": {"tMs": t_ws, "api": "eth_subscription"}})
        self.assertIsNone(leg["tSuccessPushMs"], "WS rpc-receipt is an arrival, never platform success")
        # HTTP poll arrives 15 ms later: frozen on WS arrival, counted as repeat
        self.clock += 15
        self.poll(self.call(h, 42), self.reply(42, self.receipt(h)))
        self.assertEqual(self.arrivals(leg), {"rpc-receipt": {"tMs": t_ws, "api": "eth_subscription"}})
        # user-tx arrives 40 ms after WS: still platform success / hkL1aMs
        self.clock += 25
        self.frame(self.frame_obj(h))
        self.assertEqual(leg["tSuccessPushMs"], self.clock)
        self.assertEqual((self.rdiag("adopted"), self.rdiag("repeat"),
                          A.STORE.run_diag[self.run]["axiomEvmRpc.rpc-receipt.adopted"]), (1, 1, 1))
        A.STORE.mark_close(self.run)
        row = self.rows()[0]
        self.assertEqual(row["channelArrivals"], [{"channel": "rpc-receipt", "api": "eth_subscription",
                                                   "ms": round(t_ws - t0, 1)}])
        self.assertEqual((row["hkL1aMs"], row["evidence"]["success"]["channel"]),
                         (round(t_ws + 40 - t0, 1), "axiom-user-tx-ws"))

    def test_http_beats_ws_and_freezes_http_api(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, h, _ = self.swap(56, 4)
        self.clock += 410
        t_http = self.clock
        self.poll(self.call(h, 11), self.reply(11, self.receipt(h)))
        self.clock += 12
        self.ws_push(self.ws_sub([self.receipt(h)]))
        self.assertEqual(self.arrivals(leg), {"rpc-receipt": {"tMs": t_http, "api": "eth_getTransactionReceipt"}})
        self.assertEqual((self.rdiag("adopted"), self.rdiag("repeat")), (1, 1))

    def test_single_dict_and_robinhood_host_isolation(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1},
                   {"platform": "axiom", "chain": "robinhood", "rounds": 1}])
        leg_b, h_b, _ = self.swap(56, 4)
        leg_r, h_r, _ = self.swap(4663, 2)
        self.clock += 180
        # cross-chain host mismatch never binds
        self.ws_push(self.ws_sub(self.receipt(h_b)), host=self.RH_HOST)
        self.ws_push(self.ws_sub(self.receipt(h_r)), host=self.BSC_HOST)
        self.assertEqual((self.arrivals(leg_b), self.arrivals(leg_r), self.rdiag("no-leg")), ({}, {}, 2))
        # matching single-dict receipt binds RH leg cleanly
        self.ws_push(self.ws_sub(self.receipt(h_r)), host=self.RH_HOST)
        self.assertEqual(self.arrivals(leg_r), {"rpc-receipt": {"tMs": self.clock, "api": "eth_subscription"}})
        self.assertEqual(self.arrivals(leg_b), {})

    def test_ws_gates_window_origin_host_newheads_approve_before_send_size(self):
        # outside open capture window: completely ignored, zero counters
        self.ws_push(self.ws_sub([self.receipt("0x" + "ab" * 32)]))
        self.assertEqual(A.STORE.diag.get("axiomEvmRpc.rpc-receipt.adopted", 0), 0)
        self.assertEqual(A.STORE.diag.get("axiomEvmRpc.rpc-receipt.no-leg", 0), 0)

        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        raw_a, h_a = _evm_type2_tx(56, 3, _APPROVE_DATA)
        self.post("axiom-bnb-api", [raw_a])
        appr = next(x for x in self.legs() if x["txHash"] == h_a)
        leg, h, _ = self.swap(56, 4)
        self.clock += 200
        # newHeads + outbound client frame + wrong host → zero diag counters
        self.ws_push(self.ws_sub({"number": "0x2dc6c0b", "hash": "0x" + "11" * 32}))
        self.ws_push(self.ws_sub([self.receipt(h)]), from_client=True)
        self.ws_push(self.ws_sub([self.receipt(h)]), host="other.eth.quiknode.pro")
        self.assertEqual([k for k in A.STORE.diag if k.startswith("axiomEvmRpc.")], [])
        # rejects counted under ws.<label>
        self.ws_push(self.ws_sub([self.receipt(h, "0x0")]))
        self.ws_push(self.ws_sub([self.receipt(h)]), origin="https://evil.example")
        self.ws_push(self.ws_sub([self.receipt(h)]), origin=None)
        self.ws_push(self.ws_sub([self.receipt(h, logs=["x" * 300000])]))
        # approve leg rejected (ineligible)
        self.ws_push(self.ws_sub([self.receipt(h_a)]))
        # before-send rejected
        leg["tOrderOutMs"] = self.clock + 5
        self.ws_push(self.ws_sub([self.receipt(h)]))
        leg["tOrderOutMs"] = self.clock - 200
        self.assertEqual((self.arrivals(appr), self.arrivals(leg)), ({}, {}))
        self.assertEqual([self.rdiag(k) for k in ("ws.failed", "ws.origin", "ws.size", "ineligible", "before-send", "adopted")],
                         [1, 2, 1, 1, 1, 0])

    def test_ws_nothing_sensitive_is_kept(self):
        self.open([{"platform": "axiom", "chain": "bsc", "rounds": 1}])
        leg, h, _ = self.swap(56, 4)
        self.clock += 250
        self.ws_push(self.ws_sub([self.receipt(h)], sub="0xsub-synthetic-secret-99"))
        self.assertEqual(self.arrivals(leg), {"rpc-receipt": {"tMs": self.clock, "api": "eth_subscription"}})
        A.STORE.mark_close(self.run)
        dump = json.dumps([A.STORE.timeline(self.run, full=True), A.STORE.diag, dict(A.STORE.run_diag),
                           A.STORE.events.get(self.run, [])], default=str)
        for value in (self.BSC_HOST, "quiknode", self.TOKEN_PATH.strip("/"), self.COOKIE, "0xsub-synthetic-secret-99",
                      "4b" * 32, "effectiveGasPrice"):
            self.assertNotIn(value, dump)
        self.assertIn("rpc-receipt", dump)
        self.assertIn("eth_subscription", dump)


class TestAxiomSolanaEvidenceKeys(unittest.TestCase):
    """The success-evidence key set of a Solana Axiom leg (the EVM shape is asserted equal to it)."""

    KEYS = ("version", "platform", "channel", "status", "txHash", "txDigest", "matchedKeys", "correlation",
            "observedAtMs", "frameSha", "side")

    def test_solana_evidence_keys(self):
        t = TestAxiomSolana("test_user_tx_frame_is_success")
        t.setUp()
        try:
            raw, sig = t.tx()
            t.send("axiom-api", raw)
            t.clock += 100
            t.cluster(sig)
            self.assertEqual(set(t.axiom_legs()[0]["successEvidence"]), set(self.KEYS))
        finally:
            t.doCleanups()


class TestMarketTapSendTsV1048(unittest.TestCase):
    """v10.48: single-call _wall_ms_and_iso, market-tap arrival twMs, OKX sendTimestamp
    (sendTs + signed sendToProxyMs + okxSendToProxy nearest-rank summary), GMGN trs_delta
    sniff/base58, and O(1) light=1 polling."""

    MINT_SOL = "So1anaMintV48AA" + "A" * 25 + "pump"  # 44-char base58
    MINT_TRS = "TrsDe1taMintV48" + "B" * 25 + "pump"  # 44-char base58
    OTHER_B58 = "CreatorWa11et48" + "C" * 25 + "base"  # 44-char base58 (non-ca field)
    EVM_UPPER = "0x" + "AbCd" * 10
    EVM_LOWER = EVM_UPPER.lower()

    def setUp(self):
        fresh()
        A.MARKET_TAP.reset(True)
        A._WS_SNIFF_STATS.clear()

    def tearDown(self):
        A.MARKET_TAP.reset(False)

    def test_wall_ms_and_iso_second_boundaries(self):
        cases = [
            (1797246733.999, 1797246733999, "2026-12-14T11:12:13.999Z"),
            (1797246733.9999, 1797246733999, "2026-12-14T11:12:13.999Z"),
            (1797246734.000, 1797246734000, "2026-12-14T11:12:14.000Z"),
            (1797246734.0001, 1797246734000, "2026-12-14T11:12:14.000Z"),
            (1700000000.999, 1700000000999, "2023-11-14T22:13:20.999Z"),
            (1700000001.000, 1700000001000, "2023-11-14T22:13:21.000Z"),
        ]
        for now_s, exp_ms, exp_iso in cases:
            with self.subTest(now_s=now_s):
                ms, iso = A._wall_ms_and_iso(now_s)
                self.assertEqual(ms, exp_ms)
                self.assertEqual(iso, exp_iso)
                with patch.object(A.time, "time", return_value=now_s):
                    self.assertEqual(A._wall_iso(), exp_iso)

    def test_okx_new_token_send_timestamp_solana_evm_and_negative_cross_clock(self):
        t_wall_ms, t_wall_iso = A._wall_ms_and_iso(1797246733.500)
        payload = json.dumps({
            "arg": {"channel": "dex-market-memepump-new-token", "chainIndex": "501"},
            "data": [
                # JSON int sendTimestamp, positive delta (+120ms), plus non-ca base58 field
                {"ca": self.MINT_SOL, "sendTimestamp": t_wall_ms - 120, "dev": self.OTHER_B58},
                # Trimmed numeric string sendTimestamp, uppercase EVM ca, negative cross-clock (-45ms preserved!)
                {"ca": self.EVM_UPPER, "sendTimestamp": f"  {t_wall_ms + 45} \n"},
                # Duplicate ca later in same frame: first sendTimestamp must win
                {"ca": self.MINT_SOL, "sendTimestamp": t_wall_ms - 999},
            ],
        })
        A.MARKET_TAP.note("wsdexpri.okx.com", payload, 100.5, t_wall_ms, t_wall_iso)
        # Second frame for same ca must not overwrite first observation
        A.MARKET_TAP.note(
            "wsdexpri.okx.com",
            json.dumps({"arg": {"channel": "dex-market-memepump-new-token"}, "data": [{"ca": self.MINT_SOL, "sendTimestamp": t_wall_ms}]}),
            200.5, t_wall_ms + 500, A._wall_iso_from_ms(t_wall_ms + 500),
        )
        af = A.MARKET_TAP.snapshot()["addrFirst"]
        sol_rec = af[f"wsdexpri.okx.com|dex-market-memepump-new-token|{self.MINT_SOL}"]
        self.assertEqual(sol_rec["t"], 100.5)
        self.assertEqual(sol_rec["tw"], t_wall_iso)
        self.assertEqual(sol_rec["twMs"], t_wall_ms)
        self.assertEqual(sol_rec["sendTs"], t_wall_ms - 120)
        self.assertEqual(sol_rec["sendToProxyMs"], 120)

        evm_rec = af[f"wsdexpri.okx.com|dex-market-memepump-new-token|{self.EVM_LOWER}"]
        self.assertEqual(evm_rec["twMs"], t_wall_ms)
        self.assertEqual(evm_rec["sendTs"], t_wall_ms + 45)
        self.assertEqual(evm_rec["sendToProxyMs"], -45)  # negative cross-clock preserved, never clamped

        other_rec = af[f"wsdexpri.okx.com|dex-market-memepump-new-token|{self.OTHER_B58}"]
        self.assertEqual(other_rec["twMs"], t_wall_ms)
        self.assertNotIn("sendTs", other_rec)
        self.assertNotIn("sendToProxyMs", other_rec)

        # Dot-delimited subdomain of wsdexpri.okx.com also extracts sendTimestamp; look-alike / non-OKX hosts do not
        sub_mint = "SubDomainMint48" + "D" * 25 + "pump"
        A.MARKET_TAP.note(
            "edge.wsdexpri.okx.com",
            json.dumps({"arg": {"channel": "dex-market-memepump-new-token"}, "data": [{"ca": sub_mint, "sendTimestamp": t_wall_ms - 30}]}),
            105.0, t_wall_ms, t_wall_iso,
        )
        sub_rec = A.MARKET_TAP.snapshot()["addrFirst"][f"edge.wsdexpri.okx.com|dex-market-memepump-new-token|{sub_mint}"]
        self.assertEqual(sub_rec["sendTs"], t_wall_ms - 30)
        self.assertEqual(sub_rec["sendToProxyMs"], 30)

        spoof_mint = "SpoofHostMint48" + "E" * 25 + "pump"
        with patch.object(A.json, "loads", side_effect=AssertionError("json.loads must not run on non-OKX hosts/channels")):
            A.MARKET_TAP.note(
                "ws.gmgn.ai",
                json.dumps({"channel": "dex-market-memepump-new-token", "data": [{"ca": spoof_mint, "sendTimestamp": t_wall_ms - 10}]}),
                110.0, t_wall_ms, t_wall_iso,
            )
            A.MARKET_TAP.note(
                "evilwsdexpri.okx.com",
                json.dumps({"channel": "dex-market-memepump-new-token", "data": [{"ca": spoof_mint, "sendTimestamp": t_wall_ms - 10}]}),
                111.0, t_wall_ms, t_wall_iso,
            )
            A.MARKET_TAP.note(
                "wsdexpri.okx.com",
                json.dumps({"arg": {"channel": "dex-market-memepump-update-metrics"}, "data": [{"ca": self.EVM_UPPER, "sendTimestamp": t_wall_ms - 10}]}),
                112.0, t_wall_ms, t_wall_iso,
            )
        snap2 = A.MARKET_TAP.snapshot()
        af2 = snap2["addrFirst"]
        self.assertNotIn("sendTs", af2[f"ws.gmgn.ai|dex-market-memepump-new-token|{spoof_mint}"])
        self.assertIn("wsdexpri.okx.com|dex-market-memepump-update-metrics", snap2["channels"])
        self.assertNotIn(f"wsdexpri.okx.com|dex-market-memepump-update-metrics|{self.EVM_LOWER}", af2)

    def test_create_time_only_and_invalid_send_timestamp_no_fallback(self):
        t_wall_ms, t_wall_iso = A._wall_ms_and_iso(1797246734.250)
        cases = [
            ("CreateTime1n1yA" + "1" * 25 + "pump", {"createTime": t_wall_ms - 200}),
            ("Boo1TrueSendTsA" + "2" * 25 + "pump", {"sendTimestamp": True, "createTime": t_wall_ms - 200}),
            ("SecondsNotMsTsA" + "3" * 25 + "pump", {"sendTimestamp": 1797246734, "createTime": t_wall_ms - 200}),
            ("F1oatSendTsVa1A" + "4" * 25 + "pump", {"sendTimestamp": float(t_wall_ms - 50)}),
            ("NonDigitStrTsAA" + "5" * 25 + "pump", {"sendTimestamp": "not-a-ts"}),
            ("NegStrSendTsAAA" + "6" * 25 + "pump", {"sendTimestamp": "-1797246734000"}),
            ("NoneSendTsVa1AA" + "7" * 25 + "pump", {"sendTimestamp": None, "createTime": t_wall_ms - 200}),
        ]
        payload = json.dumps({
            "arg": {"channel": "dex-market-memepump-new-token"},
            "data": [{"ca": ca, **fields} for ca, fields in cases],
        })
        A.MARKET_TAP.note("wsdexpri.okx.com", payload, 50.0, t_wall_ms, t_wall_iso)
        af = A.MARKET_TAP.snapshot()["addrFirst"]
        for ca, _ in cases:
            rec = af[f"wsdexpri.okx.com|dex-market-memepump-new-token|{ca}"]
            self.assertEqual(rec["twMs"], t_wall_ms)
            self.assertNotIn("sendTs", rec)
            self.assertNotIn("sendToProxyMs", rec)
        self.assertEqual(A.MARKET_TAP.snapshot()["okxSendToProxy"], {"n": 0, "method": "nearest-rank"})

    def test_ws_sniff_trenches_delta_trs_delta_and_okx_without_mutating_bytes(self):
        # GMGN: trenches_delta (Solana-only) + trs_delta (EVM-only: bscv2_nc_* / rb_nc_*) + ignored noise, via tcp_message without altering forwarded bytes
        evm_ignored_on_trenches = "0x" + "1234" * 10
        evm_rb = "0x" + "9876" * 10
        f_gmgn = FakeFlow("ws.gmgn.ai", "/trs_ws", "GET")
        sn_g = A._WsSniff("ws.gmgn.ai", "")
        f_gmgn.metadata[A._WS_SNIFF_KEY] = sn_g
        m_trenches = json.dumps({"channel": "trenches_delta", "data": {"fid": "sol_nc_us", "t": [{"a": self.MINT_SOL, "evm": evm_ignored_on_trenches}]}}).encode()
        m_trs = json.dumps({"channel": "trs_delta", "data": {"fid": "bscv2_nc_us", "t": [{"a": self.MINT_TRS}, {"a": self.EVM_UPPER}, {"a": evm_rb, "fid": "rb_nc_us"}]}}).encode()
        m_noise = json.dumps({"channel": "heartbeat", "data": {"a": self.OTHER_B58, "evm": evm_ignored_on_trenches}}).encode()
        wire_g = _ws_server_frame(m_noise) + _ws_server_frame(m_trenches) + _ws_server_frame(m_trs)
        wire_g_copy = bytes(wire_g)
        msg_g = types.SimpleNamespace(content=wire_g, from_client=False)
        f_gmgn.messages = [msg_g]
        with patch.object(A.time, "time", return_value=1797246735.125):
            A.SpeedexHkTiming().tcp_message(f_gmgn)
        self.assertEqual(msg_g.content, wire_g_copy)  # passive read-only: bytes never altered
        self.assertEqual((sn_g.msgs, sn_g.hits), (3, 2))

        # OKX: permessage-deflate dex-market-memepump-new-token + ignored update-metrics
        t_wall_s = 1797246735.500
        t_wall_ms = int(t_wall_s * 1000)
        okx_noise = json.dumps({"arg": {"channel": "dex-market-memepump-update-metrics"}, "data": [{"ca": self.OTHER_B58, "evm": evm_ignored_on_trenches}]}).encode()
        okx_new = json.dumps({
            "arg": {"channel": "dex-market-memepump-new-token", "chainIndex": "501"},
            "data": [{"ca": self.MINT_SOL, "sendTimestamp": t_wall_ms - 88}],
        }).encode()
        comp = _deflate_msgs([okx_noise, okx_new])
        wire_o = _ws_server_frame(comp[0], rsv1=True) + _ws_server_frame(comp[1], rsv1=True)
        wire_o_copy = bytes(wire_o)
        f_okx = FakeFlow("wsdexpri.okx.com", "/ws/v5/ipublic", "GET")
        sn_o = A._WsSniff("wsdexpri.okx.com", "permessage-deflate")
        f_okx.metadata[A._WS_SNIFF_KEY] = sn_o
        msg_o = types.SimpleNamespace(content=wire_o, from_client=False)
        f_okx.messages = [msg_o]
        with patch.object(A.time, "time", return_value=t_wall_s):
            A.SpeedexHkTiming().tcp_message(f_okx)
        self.assertEqual(msg_o.content, wire_o_copy)
        self.assertEqual((sn_o.msgs, sn_o.hits), (2, 1))

        af = A.MARKET_TAP.snapshot()["addrFirst"]
        self.assertIn(f"ws.gmgn.ai|trenches_delta|{self.MINT_SOL}", af)
        self.assertEqual(af[f"ws.gmgn.ai|trenches_delta|{self.MINT_SOL}"]["twMs"], 1797246735125)
        self.assertNotIn(f"ws.gmgn.ai|trenches_delta|{evm_ignored_on_trenches}", af)
        self.assertNotIn(f"ws.gmgn.ai|trs_delta|{self.MINT_TRS}", af)
        self.assertIn(f"ws.gmgn.ai|trs_delta|{self.EVM_LOWER}", af)
        self.assertIn(f"ws.gmgn.ai|trs_delta|{evm_rb}", af)
        self.assertEqual(af[f"ws.gmgn.ai|trs_delta|{self.EVM_LOWER}"]["twMs"], 1797246735125)
        self.assertNotIn(f"ws.gmgn.ai|heartbeat|{self.OTHER_B58}", af)
        self.assertNotIn(f"ws.gmgn.ai|heartbeat|{evm_ignored_on_trenches}", af)
        okx_rec = af[f"wsdexpri.okx.com|dex-market-memepump-new-token|{self.MINT_SOL}"]
        self.assertEqual(okx_rec["twMs"], t_wall_ms)
        self.assertEqual(okx_rec["tw"], "2026-12-14T11:12:15.500Z")
        self.assertEqual(okx_rec["sendTs"], t_wall_ms - 88)
        self.assertEqual(okx_rec["sendToProxyMs"], 88)

    def test_http_market_tap_full_summary_and_light_omits_addrs_and_summary(self):
        # Empty tap first
        code, full0 = _http_json("GET", "http://127.0.0.1:8072/market-tap")
        self.assertEqual(code, 200)
        self.assertEqual(full0["marketTap"]["okxSendToProxy"], {"n": 0, "method": "nearest-rank"})
        self.assertEqual(full0["marketTap"]["addrFirst"], {})
        code_l, light0 = _http_json("GET", "http://127.0.0.1:8072/market-tap?light=1")
        self.assertEqual(code_l, 200)
        self.assertNotIn("addrFirst", light0["marketTap"])
        self.assertNotIn("okxSendToProxy", light0["marketTap"])
        self.assertEqual(light0["marketTap"]["addrCount"], 0)

        # Populate 10 OKX sendToProxyMs values (unsorted, including negatives) + 1 GMGN trs_delta without sendTs
        t_wall_ms, t_wall_iso = A._wall_ms_and_iso(1797246736.000)
        deltas = [80, -45, 300, 0, 25, -10, 120, 12, 55, 40]
        # Sorted: [-45, -10, 0, 12, 25, 40, 55, 80, 120, 300] (n=10)
        # nearest-rank ceil(p*10/100)-1: p25->idx 2 (0), p50->idx 4 (25), p75->idx 7 (80), p90->idx 8 (120)
        data = [
            {"ca": f"0x{i:040x}", "sendTimestamp": t_wall_ms - d}
            for i, d in enumerate(deltas, start=1)
        ]
        A.MARKET_TAP.note(
            "wsdexpri.okx.com",
            json.dumps({"arg": {"channel": "dex-market-memepump-new-token"}, "data": data}),
            10.0, t_wall_ms, t_wall_iso,
        )
        A.MARKET_TAP.note(
            "ws.gmgn.ai",
            json.dumps({"channel": "trs_delta", "data": {"fid": "bscv2_nc_us", "t": [{"a": self.EVM_UPPER}]}}),
            11.0, t_wall_ms, t_wall_iso,
        )

        code, full = _http_json("GET", "http://127.0.0.1:8072/market-tap")
        self.assertEqual(code, 200)
        mt = full["marketTap"]
        self.assertEqual(len(mt["addrFirst"]), 11)
        self.assertEqual(mt["okxSendToProxy"], {
            "n": 10,
            "method": "nearest-rank",
            "min": -45,
            "p25": 0,
            "p50": 25,
            "p75": 80,
            "p90": 120,
            "max": 300,
        })

        code_l, light = _http_json("GET", "http://127.0.0.1:8072/market-tap?light=1")
        self.assertEqual(code_l, 200)
        mtl = light["marketTap"]
        self.assertNotIn("addrFirst", mtl)
        self.assertNotIn("okxSendToProxy", mtl)
        self.assertEqual(mtl["addrCount"], 11)
        self.assertNotIn("okxSendToProxy", A.MARKET_TAP.snapshot(include_summary=False))

    def test_oversized_okx_frame_malformed_json_and_item_cap_degrade_safely(self):
        t_wall_ms, t_wall_iso = A._wall_ms_and_iso(1797246737.000)
        # > 65536 bytes: must skip json.loads completely and still record head[:20000] addresses with twMs
        big = json.dumps({
            "arg": {"channel": "dex-market-memepump-new-token"},
            "data": [{"ca": self.MINT_SOL, "sendTimestamp": t_wall_ms - 50, "pad": "x" * 70000}],
        })
        self.assertGreater(len(big), 65536)
        with patch.object(A.json, "loads", side_effect=AssertionError("json.loads must not run for >65536 frame")):
            A.MARKET_TAP.note("wsdexpri.okx.com", big, 20.0, t_wall_ms, t_wall_iso)
        rec = A.MARKET_TAP.snapshot()["addrFirst"][f"wsdexpri.okx.com|dex-market-memepump-new-token|{self.MINT_SOL}"]
        self.assertEqual(rec["twMs"], t_wall_ms)
        self.assertNotIn("sendTs", rec)
        self.assertNotIn("sendToProxyMs", rec)

        # Malformed JSON <= 65536: degrades safely without raising
        bad = '{"arg":{"channel":"dex-market-memepump-new-token"},"data":[{"ca":"' + self.EVM_UPPER + '","sendTimestamp":'
        A.MARKET_TAP.note("wsdexpri.okx.com", bad, 21.0, t_wall_ms, t_wall_iso)
        rec_bad = A.MARKET_TAP.snapshot()["addrFirst"][f"wsdexpri.okx.com|dex-market-memepump-new-token|{self.EVM_LOWER}"]
        self.assertEqual(rec_bad["twMs"], t_wall_ms)
        self.assertNotIn("sendTs", rec_bad)

        # > 64 items cap: 65th item does not get sendTs
        A.MARKET_TAP.reset(True)
        items = [{"ca": f"0x{i:040x}", "sendTimestamp": t_wall_ms - i} for i in range(1, 70)]
        payload_70 = json.dumps({"arg": {"channel": "dex-market-memepump-new-token"}, "data": items})
        self.assertLessEqual(len(payload_70), 65536)
        A.MARKET_TAP.note("wsdexpri.okx.com", payload_70, 22.0, t_wall_ms, t_wall_iso)
        af = A.MARKET_TAP.snapshot()["addrFirst"]
        self.assertEqual(af[f"wsdexpri.okx.com|dex-market-memepump-new-token|0x{64:040x}"]["sendToProxyMs"], 64)
        k65 = f"wsdexpri.okx.com|dex-market-memepump-new-token|0x{65:040x}"
        self.assertIn(k65, af)  # still within head[:20000] regex
        self.assertNotIn("sendTs", af[k65])
        self.assertEqual(A.MARKET_TAP.snapshot()["okxSendToProxy"]["n"], 64)


class TestMarketTapOkxLogoV1051(unittest.TestCase):
    """v10.51: OKX dex-market-new-token-logo-update WS sniffing + narrow JSON extraction in _MarketTap
    (contractAddress + sendTimeMillis when logoBase64 is non-empty, no regex over raw logoBase64,
    no logoBase64 retention, and strict okxSendToProxy vs okxLogoSendToProxy separation)."""

    MINT_SOL = "So1anaLogoV51AA" + "A" * 25 + "pump"  # 44-char base58
    FAKE_B58_A = "FakeBase58InB64" + "9" * 25 + "logo"  # 44-char base58 inside logoBase64
    FAKE_B58_B = "FakeQuotedField" + "8" * 25 + "fake"  # 44-char base58 in sibling JSON field
    FAKE_EVM = "0x" + "deadbeef" * 5
    EVM_UPPER = "0x" + "AbCd" * 10
    EVM_LOWER = EVM_UPPER.lower()

    def setUp(self):
        fresh()
        A.MARKET_TAP.reset(True)
        A._WS_SNIFF_STATS.clear()

    def tearDown(self):
        A.MARKET_TAP.reset(False)

    def test_channel_sets_and_sniff_needles_contract(self):
        self.assertEqual(A._MARKET_EVM_CHANNELS, frozenset(("trs_delta", "dex-market-memepump-new-token")))
        self.assertEqual(A._MARKET_B58_CHANNELS, frozenset(("trenches_delta", "dex-market-memepump-new-token")))
        self.assertIn(b"dex-market-new-token-logo-update", A._WS_SNIFF_NEEDLES)
        self.assertEqual(A._OKX_LOGO_UPDATE_JSON_MAX, 524288)

    def test_ws_sniff_delivers_large_compressed_and_uncompressed_logo_frames(self):
        t_wall_s = 1797850000.250
        t_wall_ms = int(t_wall_s * 1000)
        # > 64 KiB up to 512 KiB logoBase64 payloads carrying embedded base58 substrings
        big_logo_1 = "data:image/webp;base64,UklGR" + self.FAKE_B58_A + ("Q" * 120000)
        big_logo_2 = "data:image/webp;base64,UklGR" + self.FAKE_B58_A + ("R" * 200000)

        msg_deflate = json.dumps({
            "arg": {"channel": "dex-market-new-token-logo-update"},
            "data": [{
                "chainId": "501",
                "contractAddress": self.MINT_SOL,
                "logoBase64": big_logo_1,
                "sendTimeMillis": t_wall_ms - 95,
            }],
        }).encode()
        self.assertGreater(len(msg_deflate), 65536)
        self.assertLessEqual(len(msg_deflate), 524288)

        comp = _deflate_msgs([msg_deflate])
        wire_comp = _ws_server_frame(comp[0], rsv1=True)
        wire_comp_copy = bytes(wire_comp)
        f_comp = FakeFlow("wsdexpri.okx.com", "/ws/v5/ipublic", "GET")
        sn_comp = A._WsSniff("wsdexpri.okx.com", "permessage-deflate")
        f_comp.metadata[A._WS_SNIFF_KEY] = sn_comp
        f_comp.messages = [types.SimpleNamespace(content=wire_comp, from_client=False)]
        with patch.object(A.time, "time", return_value=t_wall_s):
            A.SpeedexHkTiming().tcp_message(f_comp)
        self.assertEqual(f_comp.messages[0].content, wire_comp_copy)
        self.assertIsNone(sn_comp.dead)
        self.assertEqual((sn_comp.msgs, sn_comp.hits), (1, 1))

        # Uncompressed > 200 KiB RFC 6455 64-bit-length frame
        msg_plain = json.dumps({
            "arg": {"channel": "dex-market-new-token-logo-update"},
            "data": [{
                "chainId": "56",
                "contractAddress": self.EVM_UPPER,
                "logoBase64": big_logo_2,
                "sendTimeMillis": str(t_wall_ms + 15),
            }],
        }).encode()
        self.assertGreater(len(msg_plain), 200000)
        self.assertLessEqual(len(msg_plain), 524288)
        wire_plain = _ws_server_frame(msg_plain, rsv1=False)
        wire_plain_copy = bytes(wire_plain)
        f_plain = FakeFlow("wsdexpri.okx.com", "/ws/v5/ipublic", "GET")
        sn_plain = A._WsSniff("wsdexpri.okx.com", "")
        f_plain.metadata[A._WS_SNIFF_KEY] = sn_plain
        f_plain.messages = [types.SimpleNamespace(content=wire_plain, from_client=False)]
        with patch.object(A.time, "time", return_value=t_wall_s):
            A.SpeedexHkTiming().tcp_message(f_plain)
        self.assertEqual(f_plain.messages[0].content, wire_plain_copy)
        self.assertIsNone(sn_plain.dead)
        self.assertEqual((sn_plain.msgs, sn_plain.hits), (1, 1))

        snap = A.MARKET_TAP.snapshot()
        af = snap["addrFirst"]
        sol_key = f"wsdexpri.okx.com|dex-market-new-token-logo-update|{self.MINT_SOL}"
        evm_key = f"wsdexpri.okx.com|dex-market-new-token-logo-update|{self.EVM_LOWER}"
        self.assertEqual(set(af), {sol_key, evm_key})
        self.assertEqual(af[sol_key]["twMs"], t_wall_ms)
        self.assertEqual(af[sol_key]["ch"], "dex-market-new-token-logo-update")
        self.assertEqual(af[sol_key]["sendTs"], t_wall_ms - 95)
        self.assertEqual(af[sol_key]["sendToProxyMs"], 95)
        self.assertEqual(af[evm_key]["sendTs"], t_wall_ms + 15)
        self.assertEqual(af[evm_key]["sendToProxyMs"], -15)  # negative cross-clock preserved

    def test_note_extraction_rejects_acks_empty_logo_fake_substrings_and_never_persists_b64(self):
        t_wall_ms, t_wall_iso = A._wall_ms_and_iso(1797850001.500)
        secret_b64 = f'data:image/webp;base64,UNIQUE_LOGO_MARKER_{self.FAKE_B58_A}_{self.FAKE_EVM}'

        # 1. Subscribe ack (even if synthetic data is present) must be ignored for addrFirst
        ack = json.dumps({
            "event": "subscribe",
            "arg": {"channel": "dex-market-new-token-logo-update"},
            "connId": "c1",
            "data": [{
                "chainId": "501",
                "contractAddress": self.MINT_SOL,
                "logoBase64": secret_b64,
                "sendTimeMillis": t_wall_ms - 10,
            }],
        })
        A.MARKET_TAP.note("wsdexpri.okx.com", ack, 10.0, t_wall_ms, t_wall_iso)
        self.assertEqual(A.MARKET_TAP.snapshot()["addrFirst"], {})

        # 2. Empty / missing / non-string logoBase64 entries must be ignored, without extracting sibling fields
        bad_entries_frame = json.dumps({
            "arg": {"channel": "dex-market-new-token-logo-update"},
            "data": [
                None,
                "not-a-dict",
                {"contractAddress": self.MINT_SOL, "sendTimeMillis": t_wall_ms - 20},
                {"contractAddress": self.MINT_SOL, "logoBase64": "", "sendTimeMillis": t_wall_ms - 20},
                {"contractAddress": self.MINT_SOL, "logoBase64": None, "sendTimeMillis": t_wall_ms - 20},
                {"contractAddress": self.MINT_SOL, "logoBase64": 123, "sendTimeMillis": t_wall_ms - 20},
                {"contractAddress": self.MINT_SOL, "logoBase64": True, "sendTimeMillis": t_wall_ms - 20},
                {"contractAddress": "not-an-address", "logoBase64": secret_b64, "sendTimeMillis": t_wall_ms - 20},
                {"ca": self.EVM_UPPER, "other": self.FAKE_B58_B, "evm": self.FAKE_EVM, "logoBase64": secret_b64},
            ],
        })
        A.MARKET_TAP.note("wsdexpri.okx.com", bad_entries_frame, 11.0, t_wall_ms, t_wall_iso)
        self.assertEqual(A.MARKET_TAP.snapshot()["addrFirst"], {})

        # 3. Valid push: Solana + EVM + entry without sendTimeMillis + duplicate contractAddress in same frame
        mint_no_ts = "NoSendTsLogoV51" + "C" * 25 + "pump"
        valid_frame = json.dumps({
            "arg": {"channel": "dex-market-new-token-logo-update"},
            "data": [
                {
                    "chainId": "501",
                    "contractAddress": self.MINT_SOL,
                    "logoBase64": secret_b64,
                    "extraB58": self.FAKE_B58_B,
                    "extraEvm": self.FAKE_EVM,
                    "sendTimeMillis": t_wall_ms - 140,
                },
                {
                    "chainId": "501",
                    "contractAddress": self.MINT_SOL,
                    "logoBase64": secret_b64,
                    "sendTimeMillis": t_wall_ms - 999,  # duplicate in same frame: first wins
                },
                {
                    "chainId": "4663",
                    "contractAddress": self.EVM_UPPER,
                    "logoBase64": secret_b64,
                    "sendTimeMillis": f" {t_wall_ms - 55} ",
                },
                {
                    "chainId": "501",
                    "contractAddress": mint_no_ts,
                    "logoBase64": secret_b64,
                    "sendTimestamp": t_wall_ms - 33,  # wrong field name for logo-update: no fallback
                },
            ],
        })
        A.MARKET_TAP.note("wsdexpri.okx.com", valid_frame, 25.5, t_wall_ms, t_wall_iso)
        # Later frame for same address must not overwrite first observation
        A.MARKET_TAP.note(
            "wsdexpri.okx.com",
            json.dumps({
                "arg": {"channel": "dex-market-new-token-logo-update"},
                "data": [{"contractAddress": self.MINT_SOL, "logoBase64": secret_b64, "sendTimeMillis": t_wall_ms}],
            }),
            99.0, t_wall_ms + 500, A._wall_iso_from_ms(t_wall_ms + 500),
        )

        snap = A.MARKET_TAP.snapshot()
        af = snap["addrFirst"]
        sol_key = f"wsdexpri.okx.com|dex-market-new-token-logo-update|{self.MINT_SOL}"
        evm_key = f"wsdexpri.okx.com|dex-market-new-token-logo-update|{self.EVM_LOWER}"
        nots_key = f"wsdexpri.okx.com|dex-market-new-token-logo-update|{mint_no_ts}"
        self.assertEqual(set(af), {sol_key, evm_key, nots_key})
        self.assertEqual(af[sol_key], {
            "t": 25.5,
            "tw": t_wall_iso,
            "twMs": t_wall_ms,
            "ch": "dex-market-new-token-logo-update",
            "sendTs": t_wall_ms - 140,
            "sendToProxyMs": 140,
        })
        self.assertEqual(af[evm_key]["sendTs"], t_wall_ms - 55)
        self.assertEqual(af[evm_key]["sendToProxyMs"], 55)
        self.assertNotIn("sendTs", af[nots_key])
        self.assertNotIn("sendToProxyMs", af[nots_key])

        # Fake base58 / EVM substrings in logoBase64 or sibling fields never extracted
        for forbidden in (self.FAKE_B58_A, self.FAKE_B58_B, self.FAKE_EVM, "UNIQUE_LOGO_MARKER", "data:image/webp"):
            self.assertNotIn(forbidden, json.dumps(snap))
        code, http_full = _http_json("GET", "http://127.0.0.1:8072/market-tap")
        self.assertEqual(code, 200)
        self.assertNotIn("UNIQUE_LOGO_MARKER", json.dumps(http_full))
        self.assertNotIn("data:image/webp", json.dumps(http_full))

    def test_host_guard_oversized_512k_cap_and_malformed_json_do_not_leak_regex_addrs(self):
        t_wall_ms, t_wall_iso = A._wall_ms_and_iso(1797850002.000)
        # Non-OKX hosts must not run json.loads
        with patch.object(A.json, "loads", side_effect=AssertionError("json.loads must not run on non-OKX hosts")):
            A.MARKET_TAP.note(
                "ws.gmgn.ai",
                json.dumps({
                    "arg": {"channel": "dex-market-new-token-logo-update"},
                    "data": [{"contractAddress": self.MINT_SOL, "logoBase64": "x", "sendTimeMillis": t_wall_ms - 10}],
                }),
                10.0, t_wall_ms, t_wall_iso,
            )
            A.MARKET_TAP.note(
                "evilwsdexpri.okx.com",
                json.dumps({
                    "arg": {"channel": "dex-market-new-token-logo-update"},
                    "data": [{"contractAddress": self.MINT_SOL, "logoBase64": "x", "sendTimeMillis": t_wall_ms - 10}],
                }),
                11.0, t_wall_ms, t_wall_iso,
            )
        self.assertEqual(A.MARKET_TAP.snapshot()["addrFirst"], {})

        # > 524288 bytes: must skip json.loads AND must not fallback to regex extraction
        oversized = json.dumps({
            "arg": {"channel": "dex-market-new-token-logo-update"},
            "data": [{
                "contractAddress": self.MINT_SOL,
                "evm": self.EVM_UPPER,
                "logoBase64": "data:image/webp;base64," + self.FAKE_B58_A + ("Z" * 530000),
                "sendTimeMillis": t_wall_ms - 25,
            }],
        })
        self.assertGreater(len(oversized), 524288)
        with patch.object(A.json, "loads", side_effect=AssertionError("json.loads must not run for >524288 frame")):
            A.MARKET_TAP.note("wsdexpri.okx.com", oversized, 12.0, t_wall_ms, t_wall_iso)
        self.assertEqual(A.MARKET_TAP.snapshot()["addrFirst"], {})

        # Malformed JSON <= 524288: must not raise and must not leak regex addrs
        malformed = '{"arg":{"channel":"dex-market-new-token-logo-update"},"data":[{"contractAddress":"' + self.MINT_SOL + '","evm":"' + self.EVM_UPPER + '","logoBase64":"' + self.FAKE_B58_A
        A.MARKET_TAP.note("wsdexpri.okx.com", malformed, 13.0, t_wall_ms, t_wall_iso)
        self.assertEqual(A.MARKET_TAP.snapshot()["addrFirst"], {})

        # Dot-subdomain of wsdexpri.okx.com is accepted
        A.MARKET_TAP.note(
            "edge.wsdexpri.okx.com",
            json.dumps({
                "arg": {"channel": "dex-market-new-token-logo-update"},
                "data": [{"contractAddress": self.MINT_SOL, "logoBase64": "data:image/webp;base64,AA==", "sendTimeMillis": t_wall_ms - 42}],
            }),
            14.0, t_wall_ms, t_wall_iso,
        )
        af = A.MARKET_TAP.snapshot()["addrFirst"]
        self.assertEqual(af[f"edge.wsdexpri.okx.com|dex-market-new-token-logo-update|{self.MINT_SOL}"]["sendToProxyMs"], 42)

    def test_snapshot_strictly_separates_okx_new_token_and_logo_summaries(self):
        # Empty tap has both summaries with n=0; light=1 omits both
        snap0 = A.MARKET_TAP.snapshot()
        self.assertEqual(snap0["okxSendToProxy"], {"n": 0, "method": "nearest-rank"})
        self.assertEqual(snap0["okxLogoSendToProxy"], {"n": 0, "method": "nearest-rank"})
        snap0_no_addrs = A.MARKET_TAP.snapshot(include_summary=True, include_addrs=False)
        self.assertEqual(snap0_no_addrs["okxSendToProxy"], {"n": 0, "method": "nearest-rank"})
        self.assertEqual(snap0_no_addrs["okxLogoSendToProxy"], {"n": 0, "method": "nearest-rank"})

        t_wall_ms, t_wall_iso = A._wall_ms_and_iso(1797850003.000)
        new_deltas = [10, 20, 30, 40]
        logo_deltas = [500, 700, 900, 1100]

        # Same contract addresses appear on BOTH channels to verify channel-scoped addrFirst & unmixed summaries
        addrs = [f"0x{i:040x}" for i in range(1, 5)]
        A.MARKET_TAP.note(
            "wsdexpri.okx.com",
            json.dumps({
                "arg": {"channel": "dex-market-memepump-new-token"},
                "data": [{"ca": a, "sendTimestamp": t_wall_ms - d} for a, d in zip(addrs, new_deltas)],
            }),
            30.0, t_wall_ms, t_wall_iso,
        )
        A.MARKET_TAP.note(
            "wsdexpri.okx.com",
            json.dumps({
                "arg": {"channel": "dex-market-new-token-logo-update"},
                "data": [
                    {"contractAddress": a, "logoBase64": "data:image/webp;base64,b2t4", "sendTimeMillis": t_wall_ms - d}
                    for a, d in zip(addrs, logo_deltas)
                ],
            }),
            50.0, t_wall_ms + 20, A._wall_iso_from_ms(t_wall_ms + 20),
        )
        # note: for logo_deltas above, arrival twMs is t_wall_ms + 20, so sendToProxyMs = (t_wall_ms + 20) - (t_wall_ms - d) = d + 20
        exp_new = {
            "n": 4,
            "method": "nearest-rank",
            "min": 10,
            "p25": 10,
            "p50": 20,
            "p75": 30,
            "p90": 40,
            "max": 40,
        }
        exp_logo = {
            "n": 4,
            "method": "nearest-rank",
            "min": 520,
            "p25": 520,
            "p50": 720,
            "p75": 920,
            "p90": 1120,
            "max": 1120,
        }

        # Mode 1: include_addrs=True, include_summary=True
        s_full = A.MARKET_TAP.snapshot(include_summary=True, include_addrs=True)
        self.assertEqual(len(s_full["addrFirst"]), 8)
        self.assertEqual(s_full["okxSendToProxy"], exp_new)
        self.assertEqual(s_full["okxLogoSendToProxy"], exp_logo)

        # Mode 2: include_addrs=False, include_summary=True
        s_no_addrs = A.MARKET_TAP.snapshot(include_summary=True, include_addrs=False)
        self.assertNotIn("addrFirst", s_no_addrs)
        self.assertEqual(s_no_addrs["addrCount"], 8)
        self.assertEqual(s_no_addrs["okxSendToProxy"], exp_new)
        self.assertEqual(s_no_addrs["okxLogoSendToProxy"], exp_logo)

        # Mode 3: include_summary=False (and HTTP light=1)
        s_no_sum = A.MARKET_TAP.snapshot(include_summary=False, include_addrs=False)
        self.assertNotIn("okxSendToProxy", s_no_sum)
        self.assertNotIn("okxLogoSendToProxy", s_no_sum)

        code_f, http_f = _http_json("GET", "http://127.0.0.1:8072/market-tap")
        self.assertEqual(code_f, 200)
        self.assertEqual(http_f["marketTap"]["okxSendToProxy"], exp_new)
        self.assertEqual(http_f["marketTap"]["okxLogoSendToProxy"], exp_logo)

        code_l, http_l = _http_json("GET", "http://127.0.0.1:8072/market-tap?light=1")
        self.assertEqual(code_l, 200)
        self.assertNotIn("okxSendToProxy", http_l["marketTap"])
        self.assertNotIn("okxLogoSendToProxy", http_l["marketTap"])


if __name__ == "__main__":
    unittest.main()
