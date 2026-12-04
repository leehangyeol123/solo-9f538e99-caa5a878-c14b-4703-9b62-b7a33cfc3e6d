"""命令行复现“提前确认（Insert Count Increment）在长头块收齐前先到达”。

用法：
    PYTHONPATH=. python3 examples/reproduce_early_ack.py

编排（max_blocked=1，开场启用 early_ack，真实 pylsqpack 字节）：
  1. 两个同字段请求：第 1 个自包含长头块（无指令），第 2 个产生 37B 插入指令
     （内含 2 条插入）+ 14B 引用头块（RIC=3）；
  2. 暂停编码器流并排空请求流：引用流头块到齐但缺表项，进入 waiting；
  3. 恢复编码器流，让插入指令跨拍：先到 39B（第 1 条插入完整、第 2 条半截），
     下一拍只给 2B 额度——1B 补齐指令尾（第 2 条插入收齐），另 1B 正好是解码器
     流上的提前 ICI；
  4. 在下一拍之前加入同字段请求，查看其新头块大小（max_blocked=1 下回退为
     自包含字面量，RIC=0、无新指令）；
  5. 逐拍推进，验证新头块尚未收齐时，编码器已确认插入数已经 > 0。

断言：
  * 半截插入指令不计入 inserts_seen，补齐当拍才计入；
  * 提前 ICI 与节确认共用解码器流、按入队顺序发送，同一插入只累计一次；
  * 编码器已确认插入数只在整段 ICI 收齐后推进；
  * 新头块收齐前，编码器已通过提前确认收到插入计数（acked >= 1）。
"""

from app import engine

WARM = [("x-trace-id", "trace-early-ack-demo-0001")]


def main() -> None:
    state = engine.create_session(max_blocked=1, budget=100, early_ack=True)
    s1 = engine.add_request(state, "/warm-1", WARM)
    s2 = engine.add_request(state, "/warm-2", WARM)
    r1, r2 = state.streams[s1], state.streams[s2]
    enc_total = 3 + len(r2.encoder_bytes)  # settings 3B + 插入指令
    print(f"流{s1} 自包含长头块 {len(r1.header_block)}B；"
          f"流{s2} 插入指令 {len(r2.encoder_bytes)}B + 引用头块 "
          f"{len(r2.header_block)}B，RIC={r2.ric}")

    def tick(budget: int, tag: str = "") -> dict:
        engine.set_budget(state, budget)
        rec = engine.advance_tick(state)
        detail = "，".join(
            f"{d['stream']}[{d.get('fb_type') or d['kind']}]{d['bytes']}B"
            for d in rec["detail"]) or "无字节可发"
        print(f"拍{rec['tick']:2d}{tag} 额{rec['budget']:3d} 发{rec['bytes_sent']:3d} | {detail}")
        print(f"       seen={rec['inserts_seen']} 反馈覆盖水位={state.inserts_feedback_queued} "
              f"编码器已确认={rec['inserts_acknowledged']} "
              f"ICI实发={rec['ici_bytes']}B 节确认实发={rec['section_ack_bytes']}B "
              f"流{s2}={r2.state}")
        return rec

    # 1) 暂停编码器流，排空请求流：引用流进入 waiting。
    engine.set_encoder_paused(state, True)
    tick(100)
    assert r2.state == "waiting" and state.inserts_seen == 0

    # 2) 恢复编码器流，指令跨拍：先到 enc_total-1 字节（第 1 条插入完整）。
    engine.set_encoder_paused(state, False)
    tick(enc_total - 1)
    assert state.inserts_seen == 1, "第 2 条插入还是半截，不应计入"

    # 3) 关键拍：2B 额度 = 指令尾 1B（第 2 条插入收齐）+ 提前 ICI 1B。
    rec = tick(2, "（关键拍：插入刚收齐，1B 给反馈）")
    assert state.inserts_seen == 2
    assert rec["ici_bytes"] == 1, "本拍那 1B 反馈应是提前 ICI"
    print(f"\n关键拍核对：插入全部收齐 seen=2；本拍解码器流实发 ICI {rec['ici_bytes']}B，"
          f"编码器已确认插入 acked={rec['inserts_acknowledged']}")

    # 4) 下一拍之前加入同字段请求，查看新头块大小。
    s3 = engine.add_request(state, "/warm-3", WARM)
    r3 = state.streams[s3]
    print(f"下一拍前加入同字段请求 流{s3}：新头块 {len(r3.header_block)}B，"
          f"RIC={r3.ric}，编码器指令 {len(r3.encoder_bytes)}B"
          f"（{'无新指令，回退自包含' if not r3.encoder_bytes else '有新指令'}）")

    # 5) budget=1 核对这 1B 用途，再推进到新头块收齐前。
    rec = tick(1, "（budget=1，核对 1B 用途）")
    used = [(d["stream"], d.get("fb_type") or d["kind"]) for d in rec["detail"]]
    print("       这 1B 用在：", used)

    rec = tick(1)
    print(f"\n新头块进度 {r3.bytes_sent}/{len(r3.header_block)}B（尚未收齐），"
          f"但编码器已确认插入 acked={rec['inserts_acknowledged']}")
    assert r3.bytes_sent < len(r3.header_block)
    assert rec["inserts_acknowledged"] >= 1, "头块收齐前就应已收到提前确认"

    # 6) 排空，做最终去重断言。
    while any(state.pending.values()):
        engine.set_budget(state, 100)
        engine.advance_tick(state)
    assert state.inserts_acknowledged == state.inserts_seen == 2, \
        "两类反馈对同一插入只累计一次"
    print(f"\n断言全部通过：两类反馈去重（acked={state.inserts_acknowledged}"
          f"=seen={state.inserts_seen}），节确认实发 {state.section_ack_bytes_sent}B、"
          f"ICI 实发 {state.ici_bytes_sent}B，头块收齐前确认已到达 ✔")


if __name__ == "__main__":
    main()
