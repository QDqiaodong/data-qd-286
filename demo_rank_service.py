"""RankService 不间断换代演示：python3 -B demo_rank_service.py

在本地 loopback 上用真实进程与 socket 走一遍验收流程：
旧视图挂载 east.db + west.db，候选视图只挂载身份相同的 west.db；
第一次 rotate 因读者 B 仍需要 east.db 被拒绝；B 翻完 east 后重试接管成功；
A 保持半帧 "NE" 跨换代，接管后补发后缀得到 west 两页；
移走候选视图的 west.db 得到 unavailable，放回后重试恢复。
"""
import json
import os
import socket
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import RankCatalog, seal
from rank_service import RankService


def wait_until(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


class Client:
    def __init__(self, address):
        self.sock = socket.create_connection(address, timeout=10)
        self.sock.settimeout(10)
        self.stream = self.sock.makefile('rb')

    def send(self, data):
        if isinstance(data, str):
            data = data.encode('ascii')
        self.sock.sendall(data)

    def json(self):
        return json.loads(self.stream.readline().decode('utf-8'))

    def close(self):
        self.stream.close()
        self.sock.close()


def main():
    with TemporaryDirectory(prefix='rank-service-demo-') as temp:
        root = Path(temp)
        old_view = root / 'old_view'
        cand_view = root / 'cand_view'
        old_view.mkdir()
        cand_view.mkdir()

        east = seal(old_view / 'east.db', [('lead', 100)])
        west = seal(old_view / 'west.db', [('next', 90), ('tail', 80)])
        catalog = RankCatalog.create(root / 'catalog.db', [east, west])
        catalog.close()
        # 候选视图只挂载身份相同的 west.db（同一密封文件的硬链接）。
        os.link(old_view / 'west.db', cand_view / 'west.db')

        service = RankService(root / 'catalog.db', old_view, page_size=1)
        old_pid = service.status().pid
        print(f'服务已启动: address={service.address} 旧工作进程 PID={old_pid}')

        try:
            a = Client(service.address)
            b = Client(service.address)
            a.send('OPEN\n')
            b.send('OPEN\n')
            print('A OPEN ->', a.json())
            print('B OPEN ->', b.json())

            a.send('NEXT\n')
            a_first = a.json()
            print('A 读完 east.db/lead ->', a_first['rows'])

            # A 只写入半条命令前缀，用可观察状态等待它进入 partial_bytes。
            a.send(b'NE')
            wait_until(lambda: service.status().partial_bytes == 2)
            print('A 保持半帧 "NE"，partial_bytes =',
                  service.status().partial_bytes)

            # 第一次换代：B 仍在榜首，需要候选视图缺失的 east.db。
            rejected = service.rotate(cand_view)
            print(f'第一次 rotate: switched={rejected.switched} '
                  f'shard={rejected.shard} pid={rejected.pid} '
                  f'(status.pid={service.status().pid})')

            # B 在原连接继续翻页，由旧进程交付 east.db/lead。
            b.send('NEXT\n')
            b_east = b.json()
            print('B 原连接 NEXT（旧进程）->', b_east['rows'],
                  'pid=', b_east['pid'])

            # 两个读者都已越过 east.db，同一候选视图预检全部通过。
            switched = service.rotate(cand_view)
            new_pid = switched.pid
            print(f'第二次 rotate: switched={switched.switched} '
                  f'pid={new_pid} shard={switched.shard}')
            assert_pid_gone(old_pid)
            print(f'旧进程 PID={old_pid} 已退出并被回收；新进程 PID={new_pid} 在服务')

            # A 补发半帧后缀与下一条 NEXT：两条都由新进程在原连接执行。
            a.send(b'XT\nNEXT\n')
            page_next = a.json()
            page_tail = a.json()
            print('A 接管后两页 ->', page_next['rows'],
                  'done=', page_next['done'], '|',
                  page_tail['rows'], 'done=', page_tail['done'],
                  'pid=', page_next['pid'])
            a.send('NEXT\n')
            print('A 再翻一页（空末页）->', a.json())

            # 临时移走候选视图的 west.db。
            west_path = cand_view / 'west.db'
            away = cand_view / 'west.db.away'
            west_path.rename(away)
            b.send('NEXT\n')
            blocked = b.json()
            print('移走 west.db 后 B NEXT ->', blocked)

            # 放回同一文件（身份不变），B 重试同一页成功。
            away.rename(west_path)
            b.send('NEXT\n')
            recovered = b.json()
            print('放回 west.db 后 B 重试 ->', recovered['rows'],
                  'done=', recovered['done'])

            print('\n[中文验收摘要]')
            print(f'第一次拒绝分片={rejected.shard}，旧 PID={old_pid}；'
                  f'原连接接管后新 PID={new_pid}')
            print('A 实际收到两页: '
                  f'{page_next["rows"][0]} done={page_next["done"]}；'
                  f'{page_tail["rows"][0]} done={page_tail["done"]}')
            print(f'恢复分片后 B 重试所得行: {recovered["rows"][0]}')

            a.close()
            b.close()
        finally:
            service.close()
        print('demo 完成，服务与工作进程均已回收。')


def assert_pid_gone(pid, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    raise RuntimeError(f'old worker pid {pid} still alive')


if __name__ == '__main__':
    main()
