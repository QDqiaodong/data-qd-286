"""滚动重排排名分片演示：整理、回收、重开与继续翻页。

运行：python3 -B demo_repack.py

场景与验收一致：a.db 有 alto:100、ash:90；b.db 有 bell:99、birch:90；
目标 x.db 收 a.db/alto 与 b.db/bell，y.db 收 a.db/ash 与 b.db/birch。
卷上只多预留一个最大分片（2 行）的位置：N=4、M=2，峰值预算 6 个实物行位。
"""
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import (RankCatalog, RankingUnavailable, read_fragment, seal)


def count_physical_row_slots(root):
    """Count rows in files using the scores/fragment_rows conventions.

    Hard-linked aliases (same device/inode) count once; the catalog database
    and SQLite metadata are excluded because capacity counts data rows.
    """
    total = 0
    seen_inodes = set()
    detail = []
    for path in Path(root).rglob('*.db'):
        try:
            stat = path.stat()
        except OSError:
            continue
        inode = (stat.st_dev, stat.st_ino)
        if inode in seen_inodes:
            continue
        seen_inodes.add(inode)
        try:
            db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if 'fragment_rows' in tables:
                rows = db.execute('SELECT COUNT(*) FROM fragment_rows').fetchone()[0]
            elif 'scores' in tables:
                rows = db.execute('SELECT COUNT(*) FROM scores').fetchone()[0]
            else:
                db.close()
                continue
            db.close()
        except sqlite3.DatabaseError:
            continue
        total += rows
        detail.append(f'{path.name}={rows}')
    return total, detail


class FailOnceRecorder:
    """Read callback that simulates one file being temporarily unreadable."""

    def __init__(self, broken=(), fail_first=None):
        self.calls = []
        self.broken = set(broken)
        self.fail_first = fail_first
        self._first_done = False
        self.served = {}

    def __call__(self, fragment, after, limit):
        name = Path(fragment.path).name
        self.calls.append((name, after, limit))
        if name in self.broken:
            raise RankingUnavailable(name)
        if self.fail_first == name and not self._first_done:
            self._first_done = True
            raise RankingUnavailable(name)
        rows = read_fragment(fragment, after, limit)
        self.served[name] = rows
        return rows


def main():
    with TemporaryDirectory(prefix='repack-demo-') as temp:
        root = Path(temp)
        a = seal(root / 'a.db', [('alto', 100), ('ash', 90)])
        b = seal(root / 'b.db', [('bell', 99), ('birch', 90)])
        catalog = RankCatalog.create(root / 'catalog.db', [a, b])
        checkpoint = catalog.rank_checkpoint()
        print('原榜摘要 checkpoint =', checkpoint[:16], '...')

        # 漏掉尾行 birch 的计划必须被拒绝，且不产生任何文件变化。
        try:
            catalog.begin_repack([
                (root / 'x.db', [('a.db', 'alto'), ('b.db', 'bell')]),
                (root / 'y.db', [('a.db', 'ash')]),
            ])
        except ValueError as error:
            print('漏尾行计划被拒绝:', str(error)[:70])

        catalog.begin_repack([
            (root / 'x.db', [('a.db', 'alto'), ('b.db', 'bell')]),
            (root / 'y.db', [('a.db', 'ash'), ('b.db', 'birch')]),
        ])
        print('正确计划已登记：x.db <- alto,bell；y.db <- ash,birch')

        # 运维先把原片全部移走：搬运第一步必须指出缺失原片，且没有退役授权。
        (root / 'a.db').rename(root / 'a.moved')
        (root / 'b.db').rename(root / 'b.moved')
        try:
            catalog.repack_step()
        except RankingUnavailable as error:
            print('源片缺失时搬运失败，阻塞分片 =', error.shard)
        print('失败步骤后退役授权条数 =',
              catalog._db.execute('SELECT COUNT(*) FROM repack_retire').fetchone()[0])
        (root / 'a.moved').rename(root / 'a.db')
        (root / 'b.moved').rename(root / 'b.db')
        print('原片放回，继续滚动搬运。')

        peak = 0
        first_retire = None
        step = 0
        while True:
            step += 1
            result = catalog.repack_step()
            slots, detail = count_physical_row_slots(root)
            peak = max(peak, slots)
            print(f'  step {step:02d}: 行位副本={slots:2d} [{", ".join(detail)}] '
                  f'retire={[p.name for p in result.retire]} done={result.done}')
            if result.retire and first_retire is None:
                first_retire = result.retire[0]
                break  # 保留第一块退役原片，演示读切换
            for old in result.retire:
                old.unlink()
            if result.done:
                break
        print('实际行位峰值 =', peak, '（预算 N+M = 4+2 = 6）')
        print('第一块退役许可文件（保留不删）=', first_retire.name)

        # 读者定位到该原片排名最高的行 alto。
        reader = catalog.open_cursor()
        all_copies = {'a.db', 'cell-s0-t0.db'}
        broken_all = FailOnceRecorder(broken=all_copies)
        try:
            catalog.next_page(reader, 1, read=broken_all)
        except RankingUnavailable as error:
            print('全部副本故障：页面未交付、读者未推进，报错分片 =', error.shard,
                  '；真实尝试顺序 =', [name for name, _, _ in broken_all.calls])

        # 只让第一次尝试的文件 a.db 不可用：重试由另一份已核验副本提供。
        switch = FailOnceRecorder(fail_first='a.db')
        page = catalog.next_page(reader, 1, read=switch)
        print('切换后读出的行 =', page.rows)
        print('  本页读请求 =', [(name, limit) for name, _, limit in switch.calls],
              '；备用副本返回 =', switch.served.get('cell-s0-t0.db'))
        assert len({name for name, _, _ in switch.calls}) == len(switch.calls)

        # 回收第一块退役文件，关闭并重开目录，读者从已交付行之后继续。
        first_retire.unlink()
        catalog.close()
        catalog = RankCatalog(root / 'catalog.db')
        following = catalog.next_page(reader, 1)
        print('重开后读者继续 =', following.rows)
        rest = []
        while True:
            page = catalog.next_page(reader, 2)
            rest.extend(page.rows)
            if page.done:
                break
        print('该读者翻到末尾的剩余行 =', rest)

        # 持续回收直到计划完成（本演示在第一块退役处暂停过，继续驱动）。
        while True:
            result = catalog.repack_step()
            slots, _ = count_physical_row_slots(root)
            peak = max(peak, slots)
            for old in result.retire:
                old.unlink()
            if result.done:
                print('整理完成，目标描述符 =', [f.path.name for f in result.fragments])
                for fragment in result.fragments:
                    print('  最终内容', fragment.path.name,
                          read_fragment(fragment, None, 100))
                break

        # 另开读者核对完整排名与同分顺序；摘要必须不变。
        fresh = catalog.open_cursor()
        board = []
        while True:
            page = catalog.next_page(fresh, 2)
            board.extend(page.rows)
            if page.done:
                break
        print('另开读者的完整排名 =', board)
        print('整理前后原榜摘要一致 =', catalog.rank_checkpoint() == checkpoint)
        catalog.close()
        print('DEMO REPACK OK')


if __name__ == '__main__':
    main()
