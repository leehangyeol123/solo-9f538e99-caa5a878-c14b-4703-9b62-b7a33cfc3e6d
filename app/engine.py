"""QPACK 阻塞模拟引擎。

用 pylsqpack 的真实 Encoder/Decoder 产生并解析 QPACK 字节，模拟一个
逐拍（tick）推进的网络：

* 每个拍（tick）有统一的字节发送额度（budget），所有流共享该额度；
* 流之间采用固定的调度顺序（请求流按 ID 升序，然后编码器流、解码器流），
  每个流在本拍内最多把自己的待发队列发空或吃满剩余额度；
* 各流内部严格保序（字节片段按入队顺序发送）；
* 编码器指令流可以暂停 / 恢复，暂停期间其字节继续排队但不发送，
  因此引用了尚未到达的动态表项的请求流会被解码器阻塞（StreamBlocked）；
* 解码器产生的 Section Acknowledgement / Insert Count Increment 等反馈
  同样按真实字节进入解码器流，占用后续拍的额度，并送回编码器；
* 开场可启用“提前确认”（early_ack）：完整插入指令到齐、但引用它的长头块
  尚未发完时，解码器按 RFC 9204 §4.4.2 主动产生 Insert Count Increment，
  最迟在收齐后的下一拍开头入解码器流队列，让后续请求尽早用上已到齐的表项。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pylsqpack

from . import qpack_inspect as qi

# 固定的动态表容量协商值。开场时通过 SETTINGS 向编码器通告，
# 编码器 apply_settings 返回的 Set Dynamic Table Capacity 指令走编码器流。
TABLE_CAPACITY = 4096

# 内部使用的单向流 ID（仅作展示标签，pylsqpack 不依赖其数值）。
ENCODER_STREAM_ID = 6  # HTTP/3: 0x2
DECODER_STREAM_ID = 10  # HTTP/3: 0x3（取偶数仅为内部排序方便）


class EngineError(Exception):
    """引擎层面的错误（非法参数、重复推进等）。"""


@dataclass
class Chunk:
    """一段在某条流上排队等待发送的 QPACK 字节。"""

    kind: str  # 'settings' | 'encoder_instr' | 'header_block' | 'decoder_fb'
    label: str
    data: bytes
    queued_tick: int
    ref_stream: int | None = None  # 该片段关联的请求流（如头块/对应指令）
    # 解码器反馈的细分类：
    #   'section_ack'  Section Acknowledgement（节确认，按交付节回送）
    #   'ici'          Insert Count Increment（插入计数增量，含提前确认）
    fb_type: str | None = None
    # fb_type=='ici' 时该段携带的插入计数增量（收齐后一次性计入编码器确认数）
    ici_increment: int | None = None
    # 该片段已实发的字节数（用于整段收齐时统计整条反馈的线长）
    bytes_used: int = 0


@dataclass
class RequestStream:
    stream_id: int
    path: str
    headers: list[tuple[str, str]]
    # 编码产物
    header_block: bytes = b""
    encoder_bytes: bytes = b""
    # 接收侧累计
    recv_header: bytes = b""
    # 状态机: queued(头块未到齐) -> waiting(被动态表阻塞) -> delivered | error
    state: str = "queued"
    delivered_tick: int | None = None
    decoded_headers: list[tuple[str, str]] | None = None
    error: str | None = None
    created_tick: int | None = None
    # 头块前缀的 Required Insert Count（>0 表示依赖前 RIC 个动态表插入）
    ric: int = 0
    # 各流实发字节统计（含头块在请求流上的字节）
    bytes_sent: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "stream_id": self.stream_id,
            "path": self.path,
            "headers": self.headers,
            "header_block_hex": self.header_block.hex(),
            "encoder_bytes_hex": self.encoder_bytes.hex(),
            "state": self.state,
            "delivered_tick": self.delivered_tick,
            "decoded_headers": self.decoded_headers,
            "ric": self.ric,
            "error": self.error,
            "created_tick": self.created_tick,
            "bytes_sent": self.bytes_sent,
            "recv_header_len": len(self.recv_header),
            "header_block_len": len(self.header_block),
        }


@dataclass
class SimState:
    max_blocked: int
    budget: int
    early_ack: bool = False
    tick: int = 0
    encoder_paused: bool = False
    encoder: Any = None
    decoder: Any = None
    # stream_id -> RequestStream
    streams: dict[int, RequestStream] = field(default_factory=dict)
    # 每条流的待发 Chunk 队列（请求流 id / ENCODER_STREAM_ID / DECODER_STREAM_ID）
    pending: dict[int, list[Chunk]] = field(default_factory=dict)
    # 已被解码器标记阻塞、等待表项的流 id
    blocked: set[int] = field(default_factory=set)
    next_stream_id: int = 0
    # 逐拍历史
    history: list[dict[str, Any]] = field(default_factory=list)
    event_log: list[dict[str, Any]] = field(default_factory=list)
    # 统计
    total_bytes_sent: int = 0
    settings_sent: bool = False
    # ---- 提前确认 / 插入计数记账 ----
    # 解码器已从编码器流解析出的“完整”插入指令条数（半截指令不计）
    inserts_seen: int = 0
    # 解码器累计收到的编码器流原始字节（用于重算完整插入数，兼容跨拍分片）
    encoder_recv: bytes = b""
    # 已进入解码器流队列的反馈所覆盖到的插入数（ICI 与节确认去重后的高水位）
    inserts_feedback_queued: int = 0
    # 编码器实际收齐反馈后已确认的插入数（feedback 字节发出后才推进）
    inserts_acknowledged: int = 0
    # 上一拍末已看到的完整插入数（advance_tick 结尾快照）：用于下一拍开头
    # 判定“上拍是否有新插入到齐”，确保提前 ICI 最早只在收齐的下一拍开头入队。
    inserts_seen_prev_tick: int = 0
    # 解码器流上两类反馈的累计实发字节
    section_ack_bytes_sent: int = 0
    ici_bytes_sent: int = 0

    def log_event(self, kind: str, message: str) -> None:
        self.event_log.append({"tick": self.tick, "kind": kind, "message": message})

    # ---- 序列化（去掉 pylsqpack 对象）----
    def to_dict(self) -> dict[str, Any]:
        return {
            "max_blocked": self.max_blocked,
            "budget": self.budget,
            "early_ack": self.early_ack,
            "tick": self.tick,
            "encoder_paused": self.encoder_paused,
            "streams": [s.to_dict() for s in sorted(self.streams.values(), key=lambda x: x.stream_id)],
            "blocked": sorted(self.blocked),
            "next_stream_id": self.next_stream_id,
            "history": self.history,
            "event_log": self.event_log[-200:],
            "total_bytes_sent": self.total_bytes_sent,
            "settings_sent": self.settings_sent,
            "inserts_seen": self.inserts_seen,
            "inserts_feedback_queued": self.inserts_feedback_queued,
            "inserts_acknowledged": self.inserts_acknowledged,
            "section_ack_bytes_sent": self.section_ack_bytes_sent,
            "ici_bytes_sent": self.ici_bytes_sent,
            "pending": {
                str(sid): [
                    {"kind": c.kind, "label": c.label, "queued_tick": c.queued_tick,
                     "ref_stream": c.ref_stream, "fb_type": c.fb_type, "len": len(c.data),
                     "hex_preview": c.data[:24].hex()}
                    for c in chunks
                ]
                for sid, chunks in sorted(self.pending.items())
                if chunks
            },
        }


def create_session(max_blocked: int, budget: int, early_ack: bool = False) -> SimState:
    """开场：设置阻塞流上限与每拍字节额度，完成 QPACK 能力协商。

    early_ack=True 时启用提前确认：完整插入到齐但引用它的头块还没发完，
    解码器也会按标准产生 Insert Count Increment（最迟下一拍开头入队）。
    """
    if not isinstance(max_blocked, int) or max_blocked < 0 or max_blocked > 65535:
        raise EngineError("max_blocked 必须是 0..65535 的整数")
    if not isinstance(budget, int) or budget <= 0:
        raise EngineError("budget 必须是正整数")
    early_ack = bool(early_ack)

    encoder = pylsqpack.Encoder()
    decoder = pylsqpack.Decoder(TABLE_CAPACITY, max_blocked)

    state = SimState(max_blocked=max_blocked, budget=budget, early_ack=early_ack,
                     encoder=encoder, decoder=decoder)

    # SETTINGS 通告动态表容量/阻塞上限 -> 编码器产出 Set Dynamic Table Capacity
    settings_bytes = encoder.apply_settings(TABLE_CAPACITY, max_blocked)
    # 解码器侧本地同样知晓该协商参数（构造时已传入），无需线上字节。
    state.pending.setdefault(ENCODER_STREAM_ID, []).append(
        Chunk("settings", "Set Dynamic Table Capacity (SETTINGS 协商)",
              settings_bytes, queued_tick=0)
    )
    state.log_event("init", f"开场：max_blocked={max_blocked}，每拍额度={budget}B，"
                            f"动态表容量={TABLE_CAPACITY}B，"
                            f"提前确认={'开启' if early_ack else '关闭'}")
    return state


def _log(state: SimState, kind: str, message: str) -> None:
    state.log_event(kind, message)


def _encode_headers(raw_headers: list[tuple[str, str]]) -> list[tuple[bytes, bytes]]:
    encoded: list[tuple[bytes, bytes]] = []
    for name, value in raw_headers:
        if not isinstance(name, str) or not name:
            raise EngineError("头字段名必须是非空字符串")
        if not isinstance(value, str):
            raise EngineError("头字段值必须是字符串")
        encoded.append((name.encode("utf-8"), value.encode("utf-8")))
    return encoded


def _header_ric(header_block: bytes) -> int:
    """取头块前缀的 Required Insert Count（8 位前缀整数）；空/截断按 0 处理。"""
    if not header_block:
        return 0
    parsed = qi.parse_header_block(header_block)
    for item in parsed.items:
        if item["name"] == "头块前缀":
            return int(item["detail"]["required_insert_count"])
    return 0


def add_request(
    state: SimState,
    path: str,
    extra_headers: list[tuple[str, str]] | None = None,
    method: str = "GET",
) -> int:
    """在两拍之间加入一个请求头块，立即用 pylsqpack 真实编码并入队。"""
    if not path.startswith("/"):
        raise EngineError("path 必须以 / 开头")

    raw = [(":method", method), (":scheme", "https"), (":authority", "example.com"),
           (":path", path)]
    if extra_headers:
        raw.extend(extra_headers)
    headers = _encode_headers(raw)

    stream_id = state.next_stream_id
    state.next_stream_id += 4  # 客户端发起的双向流在 HTTP/3 中为偶数 id

    try:
        encoder_bytes, header_block = state.encoder.encode(stream_id, headers)
    except Exception as exc:  # pragma: no cover - pylsqpack 内部错误兜底
        raise EngineError(f"编码器失败: {exc}") from exc

    req = RequestStream(
        stream_id=stream_id,
        path=path,
        headers=[(n, v) for n, v in raw],
        header_block=header_block,
        encoder_bytes=encoder_bytes,
        created_tick=state.tick,
        ric=_header_ric(header_block),
    )
    state.streams[stream_id] = req

    # 编码器指令先入队、头块后入队：真实实现里编码器也是先吐指令再吐头块，
    # 且二者在不同流上，调度顺序由调度器决定；同一请求的两段字节都带 ref_stream。
    if encoder_bytes:
        state.pending.setdefault(ENCODER_STREAM_ID, []).append(
            Chunk("encoder_instr", f"编码器指令（流 {stream_id} {path}）",
                  encoder_bytes, queued_tick=state.tick, ref_stream=stream_id)
        )
    state.pending.setdefault(stream_id, []).append(
        Chunk("header_block", f"请求头块（流 {stream_id} {path}）",
              header_block, queued_tick=state.tick, ref_stream=stream_id)
    )
    _log(state, "request",
         f"流 {stream_id} 加入请求 {path}：头块 {len(header_block)}B"
         + (f"，编码器指令 {len(encoder_bytes)}B" if encoder_bytes else "（无动态表插入）"))
    return stream_id


def set_encoder_paused(state: SimState, paused: bool) -> None:
    if state.encoder_paused == paused:
        return
    state.encoder_paused = paused
    _log(state, "pause" if paused else "resume",
         "编码器指令流已" + ("暂停（指令继续排队，不发送）" if paused else "恢复"))


def set_budget(state: SimState, budget: int) -> None:
    if not isinstance(budget, int) or budget <= 0:
        raise EngineError("budget 必须是正整数")
    state.budget = budget
    _log(state, "budget", f"每拍额度调整为 {budget}B")


# ---- 提前确认（Insert Count Increment）相关 ----

def _encode_ici(increment: int) -> bytes:
    """按 RFC 9204 §4.4.2 编码 Insert Count Increment：01 + 6 位前缀整数。"""
    if increment <= 0:
        raise EngineError("ICI increment 必须为正整数")
    if increment < 63:
        return bytes([0x40 | increment])
    out = bytearray([0x7F])  # 前缀满值 63
    remaining = increment - 63
    while remaining >= 128:
        out.append((remaining & 0x7F) | 0x80)
        remaining >>= 7
    out.append(remaining)
    return bytes(out)


class _Truncated(Exception):
    """内部信号：指令负载超出已有字节（半截指令）。"""


def _read_int(data: bytes, pos: int, prefix_bits: int, first: int) -> tuple[int, int]:
    """解析前缀整数（首字节 first 已在 pos-1 处消费），返回 (值, 整数后位置)。"""
    mask = (1 << prefix_bits) - 1
    value = first & mask
    if value < mask:
        return value, pos
    shift = 0
    while pos < len(data):
        b = data[pos]
        pos += 1
        value += (b & 0x7F) << shift
        if not (b & 0x80):
            return value, pos
        shift += 7
    raise _Truncated


def _skip_int(data: bytes, pos: int, prefix_bits: int, first: int) -> int:
    return _read_int(data, pos, prefix_bits, first)[1]


def _skip_string(data: bytes, pos: int, prefix_bits: int = 7,
                 first: int | None = None) -> int:
    """跳过带 H 位的字符串，返回其后位置；first 给定时表示长度前缀与标志位
    共享首字节（该字节已在 pos-1 处消费）。截断则抛 _Truncated。"""
    if first is None:
        if pos >= len(data):
            raise _Truncated
        first = data[pos]
        pos += 1
    length, pos = _read_int(data, pos, prefix_bits, first)
    end = pos + length
    if end > len(data):
        raise _Truncated
    return end


def _count_complete_inserts(data: bytes) -> int:
    """统计编码器流字节中“完整”的插入类指令条数（半截指令不计）。

    Set Dynamic Table Capacity / Duplicate 不增加动态表插入计数；
    Insert With Name Reference / Insert With Literal Name 各计 1。

    按 RFC 9204 §4.3 做一次跟踪“指令结束位置”的确定性解析：每条指令只有在
    其全部负载都落在 data 内时才计入；任何半截指令都使解析在该处停止。
    """
    pos = 0
    total = 0
    n = len(data)
    while pos < n:
        first = data[pos]
        pos += 1
        try:
            if first & 0x80:
                # §4.3.2 Insert With Name Reference：1 T NameIdx(6+) + value 串
                pos = _skip_int(data, pos, 6, first)
                pos = _skip_string(data, pos)
                total += 1
            elif first & 0xC0 == 0x40:
                # §4.3.3 Insert With Literal Name：01 H NameLen(5+) + name + value
                pos = _skip_string(data, pos, prefix_bits=5, first=first)
                pos = _skip_string(data, pos)
                total += 1
            elif first & 0xE0 == 0x20:
                # §4.3.1 Set Dynamic Table Capacity：001 Capacity(5+)，非插入
                pos = _skip_int(data, pos, 5, first)
            elif not (first & 0xE0):
                # §4.3.4 Duplicate：000 Index(5+)，非插入
                pos = _skip_int(data, pos, 5, first)
            else:
                # 无法识别的指令：交给 pylsqpack 在真正喂入时报错，这里停止计数。
                return total
        except _Truncated:
            return total
    return total


def _enqueue_ici(state: SimState, new_count: int, label: str,
                 ref_stream: int | None, early: bool) -> None:
    """把覆盖到 new_count 的 ICI 入解码器流队列，并更新反馈覆盖高水位。

    两类反馈（提前 ICI / 节确认覆盖）对同一插入只累计一次：调用方负责只在
    new_count 超过 inserts_feedback_queued 时调用本函数。
    """
    increment = new_count - state.inserts_feedback_queued
    if increment <= 0:
        return
    data = _encode_ici(increment)
    state.pending.setdefault(DECODER_STREAM_ID, []).append(
        Chunk("decoder_fb", label, data, queued_tick=state.tick,
              ref_stream=ref_stream, fb_type="ici", ici_increment=increment)
    )
    state.inserts_feedback_queued = new_count
    _log(state, "feedback",
         f"{'提前确认' if early else '插入计数'} ICI：increment={increment}，"
         f"覆盖插入 1..{new_count}，{len(data)}B 排入解码器流")


def _enqueue_section_ack(state: SimState, feedback: bytes, stream_id: int,
                         ric: int) -> None:
    """节确认（Section Acknowledgement）照常回送，并顺带覆盖该节引用的插入。

    入队顺序固定为“先节确认、后附带 ICI”，与解码器流上反馈的产生顺序一致。
    pylsqpack 1.1.3 的节确认字节由 feed_header/resume_header 返回（0x80 前缀）。
    若该节的 RIC 高于已排队反馈的覆盖水位，补一段标准 ICI，保证同一插入只计一次。
    """
    queue = state.pending.setdefault(DECODER_STREAM_ID, [])
    # 先算需要覆盖到的插入高水位（RIC 以实际完整插入数封顶，避免超报）。
    cover = min(ric, state.inserts_seen)
    need_ici = cover > state.inserts_feedback_queued
    if feedback:
        queue.append(
            Chunk("decoder_fb", f"节确认 Section ACK（流 {stream_id}）",
                  feedback, queued_tick=state.tick, ref_stream=stream_id,
                  fb_type="section_ack")
        )
        _log(state, "feedback",
             f"节确认：流 {stream_id} 的 Section ACK {len(feedback)}B 排入解码器流")
    # 节确认之后，若它引用的插入尚无反馈覆盖，再补一段 ICI（去重）。
    if need_ici:
        _enqueue_ici(
            state, cover,
            f"节确认附带 ICI（流 {stream_id}，RIC={ric}，实盖 {cover}）",
            ref_stream=stream_id, early=False,
        )


def _pending_section_ack_coverage(state: SimState) -> int:
    """估算解码器流上“已排队但尚未发出”的节确认最终会覆盖到的插入高水位。

    节确认入队时若带附带 ICI 已直接推高 inserts_feedback_queued；本函数专门
    处理“节确认已排队、但其附带 ICI 因水位已满足而未生成”的情形，避免下一拍
    开头又为同一批插入重复生成提前 ICI。计算依据是各待交付节 RIC 的封顶最大值。
    """
    cover = state.inserts_feedback_queued
    for chunk in state.pending.get(DECODER_STREAM_ID, []):
        if chunk.fb_type == "section_ack" and chunk.ref_stream is not None:
            req = state.streams.get(chunk.ref_stream)
            if req is not None:
                cover = max(cover, min(req.ric, state.inserts_seen))
    return cover


def _maybe_enqueue_early_ack(state: SimState) -> None:
    """拍开头：为“上一拍及更早已完整到齐、但尚未被任何反馈覆盖”的插入补 ICI。

    时序保证（RFC 9204 的提前确认思路）：
      * 插入在第 K 拍内才收齐时，本函数在第 K 拍开头看到的上拍快照仍停留在
        收齐前的计数，因此绝不会在第 K 拍内提前入队；
      * 到第 K+1 拍开头，上拍快照已包含这些插入，若它们还没被节确认等反馈
        覆盖，才在这里入一段提前 ICI —— 即“最迟在收齐后的下一拍开头入队”。
    与节确认共用同一条解码器流、同一套覆盖高水位，所以同一插入只累计一次；
    已排队节确认即将覆盖的插入也不再重复生成提前 ICI。
    """
    if not state.early_ack:
        return
    # 只覆盖“上拍末之前”就已完整的插入；本拍新到齐的留给下一拍处理。
    coverable = min(state.inserts_seen, state.inserts_seen_prev_tick)
    # 把已排队节确认（含其将附带的 ICI）的覆盖范围也算进去，避免重复。
    already = max(state.inserts_feedback_queued,
                  _pending_section_ack_coverage(state))
    if coverable > already:
        # 先把高水位抬到 already，使 _enqueue_ici 计算出的增量与去重基准一致，
        # 不会因为节确认“尚未生成附带 ICI”而少算或重复计入同一插入。
        state.inserts_feedback_queued = already
        _enqueue_ici(
            state, coverable,
            f"提前确认 ICI（{coverable - already} 条插入已到齐且尚无节确认覆盖，"
            "引用头块未全部交付）",
            ref_stream=None, early=True,
        )


def _stream_order(state: SimState) -> list[int]:
    """固定调度顺序：请求流按 ID 升序，编码器流次之，解码器反馈流最后。"""
    ids = sorted(state.pending.keys())
    return [sid for sid in ids if state.pending.get(sid)]


def _send_available(state: SimState, sid: int, remaining: int,
                    sent_log: list[dict[str, Any]]) -> int:
    """从某条流的待发队列中按序发送，返回本流占用的字节数。"""
    if sid == ENCODER_STREAM_ID and state.encoder_paused:
        return 0
    used = 0
    queue = state.pending[sid]
    while queue and used < remaining:
        chunk = queue[0]
        take = min(len(chunk.data), remaining - used)
        wire = chunk.data[:take]
        chunk.data = chunk.data[take:]
        used += take
        chunk.bytes_used += take

        tag = _stream_tag(sid)
        sent_log.append({"stream": tag, "stream_id": sid, "kind": chunk.kind,
                         "bytes": take, "label": chunk.label,
                         "ref_stream": chunk.ref_stream, "fb_type": chunk.fb_type})

        # 接收侧处理
        if sid == ENCODER_STREAM_ID:
            # 编码器流允许指令分段到达，pylsqpack 内部缓存不完整指令。
            unblocked = state.decoder.feed_encoder(wire)
            # 累计原始字节后重算完整插入数：半截指令不计，跨拍补齐才计入。
            state.encoder_recv += wire
            state.inserts_seen = _count_complete_inserts(state.encoder_recv)
            for rid in unblocked:
                state.blocked.discard(rid)
                _drain_resumed(state, rid)
        elif sid == DECODER_STREAM_ID:
            state.encoder.feed_decoder(wire)
            # 两类反馈按入队顺序发送；只有整段反馈收齐（chunk 发空）才更新
            # 编码器已确认插入数 / 累计实发字节，半截反馈不提前记账。
            if not chunk.data:
                if chunk.fb_type == "section_ack":
                    state.section_ack_bytes_sent += chunk.bytes_used
                elif chunk.fb_type == "ici":
                    state.ici_bytes_sent += chunk.bytes_used
                    if chunk.ici_increment:
                        state.inserts_acknowledged += chunk.ici_increment
        else:
            req = state.streams[sid]
            req.recv_header += wire
            req.bytes_sent += take
            if len(req.recv_header) >= len(req.header_block):
                _try_decode(state, req)

        if not chunk.data:
            queue.pop(0)
            if chunk.kind == "settings":
                state.settings_sent = True
    return used


def _stream_tag(sid: int) -> str:
    if sid == ENCODER_STREAM_ID:
        return "encoder"
    if sid == DECODER_STREAM_ID:
        return "decoder"
    return f"request/{sid}"


def _try_decode(state: SimState, req: RequestStream) -> None:
    """头块到齐后尝试解码；缺表项则进入 waiting，表项到齐后由恢复路径交付。"""
    if req.state in ("delivered", "error"):
        return
    try:
        feedback, headers = state.decoder.feed_header(req.stream_id, req.recv_header)
    except pylsqpack.StreamBlocked:
        if req.state != "waiting":
            req.state = "waiting"
            state.blocked.add(req.stream_id)
            _log(state, "blocked",
                 f"流 {req.stream_id}（{req.path}）头块已到齐但缺少动态表项，等待编码器指令")
        return
    except (pylsqpack.DecoderStreamError, pylsqpack.DecompressionFailed,
            pylsqpack.FieldSectionTooLarge) as exc:
        req.state = "error"
        req.error = f"{type(exc).__name__}: {exc}"
        _log(state, "error", f"流 {req.stream_id} 解码失败：{req.error}")
        return

    _deliver(state, req, feedback, headers)


def _drain_resumed(state: SimState, stream_id: int) -> None:
    """编码器指令补齐后，恢复此前被阻塞的流并交付（每条流只交付一次）。"""
    req = state.streams.get(stream_id)
    if req is None or req.state in ("delivered", "error"):
        return
    try:
        feedback, headers = state.decoder.resume_header(stream_id)
    except pylsqpack.StreamBlocked:
        # 指令只到了一部分，继续等待。
        state.blocked.add(stream_id)
        return
    except (pylsqpack.DecoderStreamError, pylsqpack.DecompressionFailed,
            pylsqpack.FieldSectionTooLarge) as exc:
        req.state = "error"
        req.error = f"{type(exc).__name__}: {exc}"
        _log(state, "error", f"流 {stream_id} 恢复解码失败：{req.error}")
        return
    _deliver(state, req, feedback, headers)


def _deliver(state: SimState, req: RequestStream, feedback: bytes,
             headers: list[tuple[bytes, bytes]]) -> None:
    req.state = "delivered"
    req.delivered_tick = state.tick
    req.decoded_headers = [(n.decode("utf-8", "replace"), v.decode("utf-8", "replace"))
                           for n, v in headers]
    state.blocked.discard(req.stream_id)
    _log(state, "deliver",
         f"流 {req.stream_id}（{req.path}）在第 {state.tick} 拍交付，"
         f"共 {len(headers)} 个头字段，RIC={req.ric}")
    # 节确认照常回送；其 RIC 覆盖的插入若尚未被提前 ICI 覆盖则在此补齐（去重）。
    _enqueue_section_ack(state, feedback, req.stream_id, req.ric)


def advance_tick(state: SimState) -> dict[str, Any]:
    """推进一拍：在共享额度内按固定流顺序发送真实 QPACK 字节。"""
    # 拍开头：为上拍（及更早）已到齐、但还没被任何反馈覆盖的插入补提前 ICI。
    # 本拍内才收齐的插入不在此处理，最早下一拍开头入队。
    _maybe_enqueue_early_ack(state)

    ack_bytes_before = state.section_ack_bytes_sent
    ici_bytes_before = state.ici_bytes_sent
    acked_before = state.inserts_acknowledged

    remaining = state.budget
    sent_log: list[dict[str, Any]] = []

    # 多轮扫描：头部到齐触发的反馈可能在同拍内新入队，
    # 但反馈流排在最后，循环可保证同拍新产生的字节也参与调度（额度允许时）。
    while remaining > 0:
        order = _stream_order(state)
        if not order:
            break
        progress = False
        for sid in order:
            if remaining <= 0:
                break
            used = _send_available(state, sid, remaining, sent_log)
            if used:
                remaining -= used
                progress = True
        if not progress:
            # 剩余可调度的只有暂停中的编码器流。
            break

    sent_total = state.budget - remaining
    state.total_bytes_sent += sent_total

    per_stream: dict[str, int] = {}
    for item in sent_log:
        per_stream[item["stream"]] = per_stream.get(item["stream"], 0) + item["bytes"]

    # 本拍两类解码器反馈的实发字节（按整段反馈收齐才计入）。
    section_ack_bytes = state.section_ack_bytes_sent - ack_bytes_before
    ici_bytes = state.ici_bytes_sent - ici_bytes_before

    delivered_this_tick = sorted(
        s.stream_id for s in state.streams.values() if s.delivered_tick == state.tick
    )
    record = {
        "tick": state.tick,
        "budget": state.budget,
        "bytes_sent": sent_total,
        "per_stream": per_stream,
        "detail": sent_log,
        "delivered": delivered_this_tick,
        "blocked_now": sorted(state.blocked),
        "encoder_paused": state.encoder_paused,
        # 两类反馈逐拍实发字节 + 编码器在收齐反馈后已确认的插入数
        "section_ack_bytes": section_ack_bytes,
        "ici_bytes": ici_bytes,
        "inserts_seen": state.inserts_seen,
        "inserts_acknowledged": state.inserts_acknowledged,
        "inserts_acknowledged_delta": state.inserts_acknowledged - acked_before,
        "early_ack": state.early_ack,
    }
    state.history.append(record)
    state.inserts_seen_prev_tick = state.inserts_seen
    state.tick += 1
    return record
