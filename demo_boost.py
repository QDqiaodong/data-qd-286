"""附加分发布、读取与配额内精确查询的最小演示：python3 -B demo_boost.py"""
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import (BoostQueryIncomplete, RankCatalog, read_boost_points,
                     read_boost_prefix, seal)


def main():
    with TemporaryDirectory() as temp:
        root = Path(temp)
        # 1. 建榜：两个逻辑来源，origin 沿用封存分片的文件名。
        east = seal(root / 'east.db', [('early', 110), ('tail', 1)])
        west = seal(root / 'west.db',
                    [('anchor', 100), ('runner', 112), ('low', 10)])
        catalog = RankCatalog.create(root / 'catalog.db', [east, west])

        # 2. 发布 fresh 附加分；描述符绑定本目录的封存摘要。
        east_boost = catalog.seal_boost(
            root / 'east-fresh.db', 'fresh', 'east.db', [('early', 19)])
        west_boost = catalog.seal_boost(
            root / 'west-fresh.db', 'fresh', 'west.db',
            [('low', 31), ('anchor', 30)])
        print('描述符:', east_boost.signal, east_boost.origin,
              'maximum =', east_boost.maximum, 'checkpoint =',
              east_boost.checkpoint[:12], '...')

        # 3. 直接读取：点查保序、漏列返回 0；顺序读按 (-boost, item) 分页。
        print('点查 west:', read_boost_points(west_boost, ['anchor', 'runner', 'low']))
        entries, done = read_boost_prefix(west_boost, None, 2)
        print('顺序读首页:', entries, 'done =', done)

        # 4. 配额 4 精确查询第一名：东分区即使离线，其上界 110+19=129
        #    也压不过 west/anchor 的 100+30=130。
        try:
            top = catalog.boosted_top(
                ['east.db', 'west.db'], [east_boost, west_boost],
                1, 4)
        except BoostQueryIncomplete as error:
            # 证据不足（配额或分区不可用）时不返回部分榜；按 reason 处理后重试。
            print('查询未完成:', error.reason, error.signal, error.origin)
            raise
        print('配额 4 查询第一名:', top)
        assert top == (('west.db', 'anchor', 100, 130),)

        # 5. 配额 1 不足以取证 -> BoostQueryIncomplete(reason='budget')；
        #    增大配额后用同一组描述符重试即可。
        try:
            catalog.boosted_top(['west.db'], [west_boost], 1, 1)
        except BoostQueryIncomplete as error:
            print('配额 1 被拒绝:', error.reason, error.signal, error.origin)
            assert error.reason == 'budget' and error.signal is None
        retried = catalog.boosted_top(['west.db'], [west_boost], 1, 8)
        print('加配额重试:', retried)
        assert retried == (('west.db', 'anchor', 100, 130),)
        catalog.close()
    print('DEMO BOOST OK')


if __name__ == '__main__':
    main()
