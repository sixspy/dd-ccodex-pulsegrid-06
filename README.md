# PulseGrid（47）— 变电站远动调度台

**所属领域**：系统与存储
**子方向**：畸形字节流 · 电力远动
**帧机理**：IEC 60870-5-104 APCI/ASDU

调度台是一整屏：顶上当班条，左侧间隔树，中间字节入流和即时译码，底下遥测册、隔离廊、链路窗。

## 一键起

```bash
docker compose up -d --build
```

浏览器 http://127.0.0.1:15116  工牌 `grid01` / 口令 `grid01`

## 本地

```bash
pip install -r requirements.txt
set PULSEGRID_DB=data/pulsegrid.sqlite
set PYTHONPATH=backend
uvicorn pulsegrid.app:app --host 0.0.0.0 --port 15111
pytest -q
python scripts/count_loc.py
```

## pulsegrid-06 时钟同步畸形禁拨墙上钟（甲路径）

**口径（选定后不许改口）**：畸形对时到达时墙上钟严禁改写，正式遥测时间戳零增变动。
不设隔离廊草稿的人工确认/晋升通道，畸形包一律当场拒拨——甲乙两路不混用。

- 校时体走 CP56 双重校验：字段越界（毫秒>59999、时分日月年越界、无效位）与日历自相矛盾
  （如 2 月 30 日、4 月 31 日）都判畸形，见 `asdu/cp56.py`。
- 类型 103（C_CS_NA_1）在管道里走专门分支：畸形帧裁决 `quarantine/CLOCK_SYNC_REJECT`，
  进隔离廊与拒拨账，序列窗口不推进，墙上钟读数原样带回；只有字段全部合法的对时才能拨钟。
- 墙上基准钟 `clock/wall_clock.py` 持久化在 `wall_clock` 表，基线固定、重启不丢；
  校时账 `clock_journal` 与拒拨明细 `clock_reject_log` 留痕每包的处置前/后钟面。
- 齐套看板 `/api/ledger/clock-board` 三面同源：解析面校时账、墙上钟读数、拒收明细，
  前端「墙上钟齐套看板」面板可见，杜绝假绿。
- 并发安全：入册路径加进程锁，两路畸形对时并发到达也串行过闸，谁都拨不动钟。
- 压测：连续投喂畸形校时进程不崩，单次拒拨耗时中位压在 5ms 预算内（存储层 WAL 提交）。
- 验收测试：`tests/test_cut06_clock_malformed.py`，覆盖三面口径、争用、200 轮压测、重启持久化。

