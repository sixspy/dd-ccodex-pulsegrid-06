"""分阶段管道：入箱 → 校验 → 遥测册或隔离廊。链路帧只拨计数。"""

from __future__ import annotations

from threading import RLock

from pulsegrid.asdu.cot_book import cot_fits
from pulsegrid.asdu.decode import AsduView, decode_asdu
from pulsegrid.asdu.measurand import ENGINEERING_TYPES
from pulsegrid.asdu.type_catalog import TypeCatalog
from pulsegrid.clock.wall_clock import CLOCK_TYPE_ID, WallClock
from pulsegrid.link.apci import parse_apci
from pulsegrid.link.seq_window import PeerSlot
from pulsegrid.pipeline.hexbody import FrameSlice, HexSyntax, ca_hint, parse_hex, split_apdu
from pulsegrid.pipeline.reasons import explain
from pulsegrid.pipeline.verdict import FrameVerdict
from pulsegrid.store.sqlite_store import SqliteStore
from pulsegrid.yard.catalog import Point, YardBook, kind_accepts


def _blend_limit(point: Point, type_id: int, numeric: float | None, quality: str) -> str:
    if numeric is None or type_id not in ENGINEERING_TYPES:
        return quality
    extra = ""
    if point.low is not None and numeric < point.low:
        extra = "越下限"
    elif point.high is not None and numeric > point.high:
        extra = "越上限"
    if not extra:
        return quality
    if not quality or quality == "正常":
        return extra
    return f"{quality}、{extra}"


class Dispatcher:
    def __init__(self, store: SqliteStore, yard: YardBook, catalog: TypeCatalog, wall_clock: WallClock | None = None):
        self.store = store
        self.yard = yard
        self.catalog = catalog
        # 甲路径唯一钟面。缺省仅为离线单测兜底，正式进程由 app 装配注入。
        self.wall_clock = wall_clock or WallClock(store.conn)
        self._ingest_lock = RLock()

    def preview(self, hex_body: str, note: str, badge: str) -> dict:
        slices = self._slices(hex_body)
        slots = self._load_slots()
        verdicts = self._walk(slices, slots, badge, note)
        return {"frames": [item.to_dict() for item in verdicts]}

    def ingest(self, *, badge: str, batch_no: str, hex_body: str, note: str) -> dict:
        slices = self._slices(hex_body)
        # 两路畸形对时并发到达也必须串行过闸，谁都拨不动钟。
        with self._ingest_lock, self.store.transaction():
            slots = self._load_slots()
            verdicts = self._walk(slices, slots, badge, note)
            inbox_id = self.store.insert_inbox(batch_no, hex_body.strip(), note, len(verdicts), badge)
            ledger_rows = 0
            quarantine_rows = 0
            clock_accepted = 0
            clock_rejected = 0
            for item in verdicts:
                if item.disposition == "ledger":
                    for obj in item.objects:
                        self.store.insert_telemetry(
                            {
                                "inbox_id": inbox_id,
                                "batch_no": batch_no,
                                "frame_index": item.index,
                                "type_id": item.type_id,
                                "type_name": item.type_name,
                                "cot": item.cot,
                                "cot_name": item.cot_name,
                                "common_addr": item.common_addr,
                                "ioa": obj["ioa"],
                                "value_text": obj["value_text"],
                                "quality": obj["quality"],
                                "time_tag": obj["time_tag"],
                                "ns": item.ns if item.ns is not None else 0,
                                "nr": item.nr if item.nr is not None else 0,
                                "bay_code": obj.get("bay_code") or item.bay_code,
                            }
                        )
                        ledger_rows += 1
                elif item.disposition == "quarantine":
                    self.store.insert_quarantine(
                        {
                            "inbox_id": inbox_id,
                            "batch_no": batch_no,
                            "frame_index": item.index,
                            "reason_code": item.reason_code,
                            "reason_text": item.reason_text,
                            "hex_slice": item.hex_slice,
                            "type_id": item.type_id,
                            "common_addr": item.common_addr,
                            "ioa": item.ioa,
                        }
                    )
                    quarantine_rows += 1
                    if item.reason_code == "CLOCK_SYNC_REJECT":
                        self.wall_clock.reject(
                            batch_no=batch_no,
                            frame_index=item.index,
                            hex_slice=item.hex_slice,
                            common_addr=item.common_addr,
                            detail=item.reason_text,
                        )
                        clock_rejected += 1
                elif item.disposition == "clock":
                    self.wall_clock.accept(
                        batch_no=batch_no,
                        frame_index=item.index,
                        hex_slice=item.hex_slice,
                        common_addr=item.common_addr,
                        verdict=item.clock_verdict,
                    )
                    clock_accepted += 1
            for slot in slots.values():
                if slot.dirty:
                    self.store.save_link(slot.to_row())
        return {
            "inbox_id": inbox_id,
            "batch_no": batch_no,
            "frame_count": len(verdicts),
            "ledger_rows": ledger_rows,
            "quarantine_rows": quarantine_rows,
            "clock_accepted": clock_accepted,
            "clock_rejected": clock_rejected,
            "wall_reading": self.wall_clock.reading(),
            "frames": [item.to_dict() for item in verdicts],
        }

    def _slices(self, hex_body: str) -> list[FrameSlice]:
        buf = parse_hex(hex_body)
        slices = split_apdu(buf)
        if not slices:
            raise HexSyntax("没有可切的字节")
        if len(slices) > 64:
            raise HexSyntax("单批帧数超过64")
        return slices

    def _load_slots(self) -> dict[int, PeerSlot]:
        return {int(row["common_addr"]): PeerSlot.from_row(row) for row in self.store.list_link_board()}

    def _slot_for(self, slots: dict[int, PeerSlot], common_addr: int) -> PeerSlot | None:
        if common_addr != 0 and not self.yard.has_ca(common_addr):
            return None
        if common_addr not in slots:
            if common_addr == 0:
                slots[0] = PeerSlot.fresh(0, "链路广播")
            else:
                k_max, w_max = self.yard.window_of(common_addr)
                slots[common_addr] = PeerSlot.fresh(
                    common_addr,
                    self.yard.peer_name(common_addr),
                    self.yard.phase_of(common_addr),
                    k_max,
                    w_max,
                )
        return slots[common_addr]

    def _walk(self, slices, slots, badge: str, note: str) -> list[FrameVerdict]:
        hinted = ca_hint(note)
        focus: int | None = None
        verdicts: list[FrameVerdict] = []
        for index, piece in enumerate(slices):
            hx = piece.raw.hex()
            if piece.garbage:
                verdicts.append(self._bad(index, hx, "BAD", "APCI_START", "出现无法对齐的字节"))
                continue
            if piece.broken:
                detail = "声明长度超出剩余缓冲" if piece.declared is not None else "长度字节缺失"
                verdicts.append(self._bad(index, hx, "BAD", "APCI_LEN", detail))
                continue
            apci = parse_apci(piece.raw)
            if apci.error:
                verdicts.append(self._bad(index, hx, "BAD", apci.error, ""))
                continue
            if apci.kind == "U":
                verdicts.append(self._on_u(index, hx, apci, slots, hinted, focus))
                continue
            if apci.kind == "S":
                verdicts.append(self._on_s(index, hx, apci, slots, hinted, focus))
                continue
            verdict, focus_ca = self._on_i(index, hx, apci, slots, badge)
            if focus_ca is not None:
                focus = focus_ca
            verdicts.append(verdict)
        return verdicts

    def _pick_ca(self, hinted: int | None, focus: int | None) -> int:
        if hinted is not None:
            return hinted
        if focus is not None:
            return focus
        return 0

    def _on_u(self, index, hx, apci, slots, hinted, focus) -> FrameVerdict:
        common = self._pick_ca(hinted, focus)
        slot = self._slot_for(slots, common)
        if slot is None:
            return self._bad(index, hx, "U", "CA_UNKNOWN", f"公共地址{common}", common_addr=common)
        slot.note_u(apci.u_name)
        return FrameVerdict(index, "U", "link", f"{apci.u_label} · {slot.peer_name}", common_addr=common, hex_slice=hx)

    def _on_s(self, index, hx, apci, slots, hinted, focus) -> FrameVerdict:
        common = self._pick_ca(hinted, focus)
        slot = self._slot_for(slots, common)
        if slot is None:
            return self._bad(index, hx, "S", "CA_UNKNOWN", f"公共地址{common}", common_addr=common, nr=apci.nr)
        slot.note_s(apci.nr or 0)
        return FrameVerdict(
            index, "S", "link", f"监视确认 N(R)={apci.nr} · {slot.peer_name}", common_addr=common, nr=apci.nr, hex_slice=hx
        )

    def _on_i(self, index, hx, apci, slots, badge) -> tuple[FrameVerdict, int | None]:
        if not apci.asdu:
            return self._bad(index, hx, "I", "ASDU_SHORT", "", ns=apci.ns, nr=apci.nr), None
        view = decode_asdu(apci.asdu, self.catalog)
        if view.error_code:
            # 甲路径第一闸：对时体（CP56）本身畸形，当场拒拨，不碰钟、不进遥测册。
            if view.type_id == CLOCK_TYPE_ID and view.error_code == "CLOCK_BAD":
                return self._reject_clock(index, hx, view, apci.ns, apci.nr, view.error_text), view.common_addr or None
            return self._from_view(index, hx, view, "quarantine", view.error_code, view.error_text, apci.ns, apci.nr), view.common_addr or None
        if view.type_id == CLOCK_TYPE_ID:
            return self._on_clock_sync(index, hx, view, apci, slots, badge)
        if not cot_fits(view.direction, view.cot):
            return self._from_view(index, hx, view, "quarantine", "COT_MISMATCH", "", apci.ns, apci.nr), view.common_addr
        shaped, clash = self._shape_objects(view)
        if clash is not None:
            code, detail, ioa, bay = clash
            verdict = self._from_view(index, hx, view, "quarantine", code, detail, apci.ns, apci.nr)
            verdict.ioa = ioa
            verdict.bay_code = bay
            verdict.objects = []
            return verdict, view.common_addr
        slot = self._slot_for(slots, view.common_addr)
        if slot is None:
            return self._from_view(index, hx, view, "quarantine", "CA_UNKNOWN", "", apci.ns, apci.nr), None
        decision = slot.accept_i(apci.ns or 0, apci.nr or 0, badge)
        if not decision.ok:
            verdict = self._from_view(index, hx, view, "quarantine", decision.reason, decision.detail, apci.ns, apci.nr)
            verdict.objects = []
            return verdict, view.common_addr
        if view.formal == 0:
            slot.u_testfr += 1
            summary = "、".join(obj["value_text"] for obj in shaped) or view.type_name
            verdict = self._from_view(index, hx, view, "link", "", "", apci.ns, apci.nr)
            verdict.summary = f"测试不入册 · {summary}"
            verdict.objects = shaped
            return verdict, view.common_addr
        verdict = self._from_view(index, hx, view, "ledger", "", "", apci.ns, apci.nr)
        verdict.objects = shaped
        verdict.summary = "、".join(obj["value_text"] for obj in shaped) or view.type_name
        if shaped:
            verdict.ioa = shaped[0]["ioa"]
            verdict.bay_code = shaped[0]["bay_code"]
        return verdict, view.common_addr

    def _reject_clock(self, index, hx, view: AsduView, ns, nr, detail: str) -> FrameVerdict:
        """畸形对时：隔离廊 + 拒拨账。序列窗口不推进，墙上钟读数原样带回。"""
        verdict = self._from_view(index, hx, view, "quarantine", "CLOCK_SYNC_REJECT", detail, ns, nr)
        verdict.wall_reading = self.wall_clock.reading()
        verdict.summary = explain("CLOCK_SYNC_REJECT", detail)
        verdict.reason_text = verdict.summary
        return verdict

    def _on_clock_sync(self, index, hx, view: AsduView, apci, slots, badge) -> tuple[FrameVerdict, int | None]:
        # 解码成功只代表结构完整；拨钟前再由墙上钟独立验一遍日历自洽。
        # 103 信息体 = 3 字节 IOA + 7 字节 CP56，APCI 已剥离，CP56 固定落在 [9:16]。
        cp56_blob = apci.asdu[9:16]
        decision = self.wall_clock.inspect(cp56_blob)
        if not decision.accepted:
            verdict = self._reject_clock(index, hx, view, apci.ns, apci.nr, decision.detail)
            return verdict, view.common_addr
        # COT、间隔归属、链路窗口仍按正式 I 帧规矩走，任何一关不过都不拨钟。
        if not cot_fits(view.direction, view.cot):
            return self._from_view(index, hx, view, "quarantine", "COT_MISMATCH", "", apci.ns, apci.nr), view.common_addr
        slot = self._slot_for(slots, view.common_addr)
        if slot is None:
            return self._from_view(index, hx, view, "quarantine", "CA_UNKNOWN", "", apci.ns, apci.nr), None
        window = slot.accept_i(apci.ns or 0, apci.nr or 0, badge)
        if not window.ok:
            verdict = self._from_view(index, hx, view, "quarantine", window.reason, window.detail, apci.ns, apci.nr)
            verdict.objects = []
            return verdict, view.common_addr
        verdict = self._from_view(index, hx, view, "clock", "CLOCK_SYNC_OK", "", apci.ns, apci.nr)
        verdict.clock_verdict = decision
        verdict.wall_reading = decision.reading
        verdict.summary = explain("CLOCK_SYNC_OK") + f" → {decision.reading}"
        return verdict, view.common_addr

    def _shape_objects(self, view: AsduView):
        shaped: list[dict] = []
        for obj in view.objects:
            ok, code, bay = self.yard.allow(view.common_addr, obj.ioa, view.direction)
            if not ok:
                return [], (code, "", obj.ioa, bay)
            point = self.yard.point_at(view.common_addr, obj.ioa)
            if point is not None and not kind_accepts(point.kind, view.type_id):
                return [], ("KIND_CLASH", f"{point.name}是{point.kind}", obj.ioa, bay)
            text = obj.value_text
            quality = obj.quality
            if point is not None:
                text = f"{point.name} {obj.value_text}"
                if obj.numeric is not None and point.unit and view.type_id in ENGINEERING_TYPES:
                    text = f"{text} {point.unit}"
                quality = _blend_limit(point, view.type_id, obj.numeric, quality)
            shaped.append(
                {
                    "ioa": obj.ioa,
                    "value_text": text,
                    "quality": quality,
                    "time_tag": obj.time_tag,
                    "bay_code": bay,
                    "raw_hex": obj.raw_hex,
                }
            )
        return shaped, None

    def _bad(self, index, hx, kind, code, detail, common_addr=None, ns=None, nr=None) -> FrameVerdict:
        return FrameVerdict(
            index=index,
            kind=kind,
            disposition="quarantine",
            summary=explain(code, detail),
            reason_code=code,
            reason_text=explain(code, detail),
            common_addr=common_addr,
            ns=ns,
            nr=nr,
            hex_slice=hx,
        )

    def _from_view(self, index, hx, view: AsduView, disposition, code, detail, ns, nr) -> FrameVerdict:
        reason = explain(code, detail) if code else ""
        ioa = view.objects[0].ioa if view.objects else None
        return FrameVerdict(
            index=index,
            kind="I",
            disposition=disposition,
            summary=reason or view.type_name,
            reason_code=code,
            reason_text=reason,
            type_id=view.type_id,
            type_name=view.type_name,
            cot=view.cot,
            cot_name=view.cot_name,
            common_addr=view.common_addr,
            ioa=ioa,
            ns=ns,
            nr=nr,
            hex_slice=hx,
        )
