"""CP24 / CP56 时标。无效位、越界、日历自相矛盾都不当成可用时间。

CP56 七字节：
    [0..1] 毫秒（含秒，0..59999）  [2] 分钟(bit0..5)+无效位(bit7)
    [3] 小时  [4] 日  [5] 月  [6] 年（相对2000）
毫秒位与日期位“对不上”分两类：
    1. 字段本身越界（毫秒>59999、小时>23、月>12 …）；
    2. 字段各自在范围内，但拼不出真实日历（2月30日、4月31日 …）。
两类都判畸形，调用方一律不得拿来拨墙上钟。
"""

from __future__ import annotations

from calendar import monthrange
from dataclasses import dataclass


@dataclass(frozen=True)
class TimeTag:
    ok: bool
    text: str
    detail: str


def _ms_parts(raw: int) -> tuple[int, int]:
    return raw // 1000, raw % 1000


def parse_cp24(blob: bytes) -> TimeTag:
    if len(blob) != 3:
        return TimeTag(False, "", "CP24长度不是3字节")
    millis = blob[0] | (blob[1] << 8)
    minute = blob[2] & 0x3F
    if blob[2] & 0x80:
        return TimeTag(False, "", "CP24无效位已置")
    if millis > 59999 or minute > 59:
        return TimeTag(False, "", "CP24毫秒或分钟越界")
    second, milli = _ms_parts(millis)
    return TimeTag(True, f"{minute:02d}:{second:02d}.{milli:03d}", "")


def cp56_fields(blob: bytes) -> dict:
    """把七字节原始 CP56 拆成裸字段，不做任何合法性判断。"""
    millis = blob[0] | (blob[1] << 8)
    return {
        "millis": millis,
        "second": millis // 1000,
        "milli": millis % 1000,
        "invalid": bool(blob[2] & 0x80),
        "minute": blob[2] & 0x3F,
        "hour": blob[3] & 0x1F,
        "day": blob[4] & 0x1F,
        "month": blob[5] & 0x0F,
        "year": 2000 + (blob[6] & 0x7F),
        "raw_year": blob[6] & 0x7F,
    }


def validate_cp56_fields(fields: dict) -> str:
    """返回空串表示字段能拼成真实时刻；否则返回畸形原因。"""
    if fields["invalid"]:
        return "CP56无效位已置"
    if fields["millis"] > 59999 or fields["minute"] > 59 or fields["hour"] > 23:
        return "CP56时分秒越界"
    month = fields["month"]
    day = fields["day"]
    if month < 1 or month > 12 or day < 1 or day > 31 or fields["raw_year"] > 99:
        return "CP56日期越界"
    last_day = monthrange(fields["year"], month)[1]
    if day > last_day:
        return f"CP56日历自相矛盾：{fields['year']}年{month}月只有{last_day}天，实收{day}日"
    return ""


def parse_cp56(blob: bytes) -> TimeTag:
    if len(blob) != 7:
        return TimeTag(False, "", "CP56长度不是7字节")
    fields = cp56_fields(blob)
    bad = validate_cp56_fields(fields)
    if bad:
        return TimeTag(False, "", bad)
    text = (
        f"{fields['year']:04d}-{fields['month']:02d}-{fields['day']:02d} "
        f"{fields['hour']:02d}:{fields['minute']:02d}:{fields['second']:02d}.{fields['milli']:03d}"
    )
    return TimeTag(True, text, "")


def pack_cp56(year: int, month: int, day: int, hour: int, minute: int, second: int, millis: int = 0, invalid: bool = False) -> bytes:
    total = second * 1000 + millis
    minute_byte = minute & 0x3F
    if invalid:
        minute_byte |= 0x80
    year_byte = (year - 2000) & 0x7F if year >= 2000 else year & 0x7F
    return bytes((total & 0xFF, (total >> 8) & 0xFF, minute_byte, hour & 0x1F, day & 0x1F, month & 0x0F, year_byte))
