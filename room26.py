"""Optional original OpenMausBot rooms, approval-mode & multi-thread manager. Zero hard coupling."""
import json
import time
from threading import Thread
from queue import Queue, Empty


def summarize_rooms(groups):
    rows = []
    for g in groups or []:
        msgs = [m for m in (g.get('messages') or []) if m.get('kind') == 'text']
        last_text = str(msgs[-1].get('text') or '') if msgs else ''
        rows.append({
            'id': str(g.get('id') or ''),
            'name': str(g.get('name') or ''),
            'member_count': len(g.get('memberIds') or []),
            'message_count': len(msgs),
            'last_text': last_text[:120],
        })
    return rows


def summarize_threads(bot):
    bot = bot or {}
    rows = []
    for t in bot.get('tasks') or []:
        rows.append({
            'thread_id': str(t.get('threadId') or t.get('id') or ''),
            'title': str(t.get('title') or '主對話'),
            'active': (t.get('threadId') or t.get('id')) == bot.get('threadId'),
        })
    return rows


class RoomSession:
    """Isolated OpenMausBot room/approval/thread session, independent of all other modules."""
    def __init__(self, call, events, uid, tid, worker_id):
        self.call = call
        self.events = events
        self.identity = (uid, tid)
        self.worker_id = worker_id
        self.base = '/api/bots/' + uid
        self.trace = []

    def snapshot(self):
        st, _, raw = self.call('/api/bots?messages=100', method='GET')
        if st != 200:
            raise ValueError('snapshot')
        data = json.loads(raw)
        bot = next(b for b in data.get('bots', []) if b['id'] == self.identity[0])
        return {
            'approval_mode': str(bot.get('approvalMode') or 'full'),
            'rooms': summarize_rooms(data.get('groups', [])),
            'threads': summarize_threads(bot),
            'active_thread': str(bot.get('threadId') or self.identity[1]),
        }

    def perform(self, action, group_id='', room_name='魚缸大廳26', mode='ask', branch_title='獨立分支26'):
        if action == 'read':
            return self.snapshot()

        if action == 'create_room':
            st, _, raw = self.call('/api/groups', {'name': room_name, 'memberIds': [self.identity[0], self.worker_id]}, method='POST')
            if st != 201:
                raise ValueError(f'create room http {st}: {raw.decode("utf8", "ignore")[:120]}')
            g = json.loads(raw)['group']
            self.trace.append({'action': 'create_room', 'group_id': g['id'], 'name': g['name']})
            snap = self.snapshot()
            snap['created_group_id'] = g['id']
            return snap

        if action == 'post_room':
            if not group_id:
                raise ValueError('group_id required')
            st, _, _ = self.call(self.base + '/messages', {'threadId': self.identity[1], 'text': f'F40_ROOM_POST:{group_id}'}, method='POST')
            if st != 202:
                raise ValueError('send post_room')
            ev = self.events.get(timeout=10)
            if ev.get('status') != 'F40_ROOM_POST' or ev.get('tool') != 'agents_post_to_room' or ev.get('tool_ok') is not True:
                raise ValueError('post_to_room failed: ' + repr(ev))
            settled = self.events.get(timeout=10)
            if settled.get('status') != 'settled':
                raise ValueError('unfinished')
            self.trace.append({'action': 'post_room', 'group_id': group_id, 'event': ev})
            snap = self.snapshot()
            for _ in range(15):
                r = next((x for x in snap['rooms'] if x['id'] == group_id), None)
                if r and 'ROOM26_POST' in r['last_text']:
                    break
                time.sleep(0.1)
                snap = self.snapshot()
            return snap

        if action == 'set_mode':
            st, _, raw = self.call(self.base, {'approvalMode': mode}, method='PATCH')
            if st != 200:
                raise ValueError(f'patch mode http {st}: {raw.decode("utf8", "ignore")[:120]}')
            self.trace.append({'action': 'set_mode', 'mode': mode})
            return self.snapshot()

        if action == 'new_branch':
            st, _, raw = self.call(self.base + '/tasks', {'title': branch_title}, method='POST')
            if st not in (200, 201):
                raise ValueError(f'new task http {st}: {raw.decode("utf8", "ignore")[:120]}')
            data = json.loads(raw)
            task = data.get('task') or {}
            branch_tid = str(task.get('threadId') or task.get('id') or (data.get('bot') or {}).get('threadId') or '')
            if not branch_tid or branch_tid == self.identity[1]:
                raise ValueError('branch thread not created')
            st2, _, _ = self.call(self.base + '/messages', {'threadId': branch_tid, 'text': 'F40_BRANCH'}, method='POST')
            if st2 != 202:
                raise ValueError('send branch message')
            ev = self.events.get(timeout=10)
            if ev.get('status') != 'F40_BRANCH' or ev.get('isolated') is not True:
                raise ValueError('branch isolation failed: ' + repr(ev))
            settled = self.events.get(timeout=10)
            if settled.get('status') != 'settled':
                raise ValueError('unfinished branch')
            self.trace.append({'action': 'new_branch', 'thread_id': branch_tid, 'event': ev})
            snap = self.snapshot()
            snap['branch_thread_id'] = branch_tid
            return snap

        raise ValueError('invalid action')


