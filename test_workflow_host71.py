import unittest
from pathlib import Path
from tempfile import mkdtemp
from team_gov67 import TeamGovStore
from workflow_host71 import WorkflowHost


class HostTests(unittest.TestCase):
    def setUp(self):
        root = Path(mkdtemp())
        self.paths = {w:root/(w+'.db') for w in ('east','west')}
        for w,path in self.paths.items():
            team=TeamGovStore(path)
            team.register_bot(bot_id='owner',name='Owner')
            team.register_bot(bot_id='other',name=w)
            team.register_engine(instance_id='local',name='Local',models=[w])
        self.contexts = {1:('east','owner'),2:('west','owner'),3:('east','other')}
        self.host=WorkflowHost(self.paths,self.contexts.get)

    def save(self,ctx):
        self.host.save(ctx,name='flow',defaults={},steps=[
            dict(id='q',type='prompt',text='Ready?'),
            dict(id='a',type='tool',tool='list_bots',save_as='peers'),
            dict(id='b',type='tool',tool='list_models',save_as='models'),
            dict(id='c',type='emit',text='{peers} {models}')])

    def test_restart_and_scope(self):
        self.save(1)
        self.save(2)
        run='run_workflow'
        pending=self.host.call(1,run,dict(name='flow'))
        args=dict(resume=pending['resume'],response='ok')
        host=WorkflowHost(self.paths,self.contexts.get)
        for ctx in (2,3):
            with self.assertRaises(ValueError):
                host.call(ctx,run,args)
        self.assertEqual(host.call(1,run,args)['outputs'],['["east"] ["east"]'])
        with self.assertRaises(ValueError):
            host.call(1,run,args)

    def test_identity_and_revocation(self):
        for bad in [None,('east','unknown'),('missing','owner'),['east','owner']]:
            self.contexts[4]=bad
            with self.assertRaises(PermissionError):
                self.save(4)
        self.save(1)
        r=self.host.call(1,'run_workflow',dict(name='flow'))
        self.contexts.pop(1)
        with self.assertRaises(PermissionError):
            self.host.call(1,'run_workflow',dict(resume=r['resume'],response='ok'))
        self.contexts[1]=('east','owner')
        TeamGovStore(self.paths['east']).propose_bot_deletion(caller_bot='other',bot_id='owner',reason='test',is_person=True)
        with self.assertRaises(PermissionError):
            self.host.call(1,'run_workflow',dict(resume=r['resume'],response='ok'))

    def test_rebind(self):
        for paths in [dict(east=self.paths['east'],west=self.paths['east']),dict(west=self.paths['east'])]:
            with self.assertRaises(ValueError):
                WorkflowHost(paths,self.contexts.get)

    def test_edit_and_spoof(self):
        self.save(1)
        for key in ('caller_bot','workspace','path','team_store'):
            with self.assertRaises(ValueError):
                self.host.call(1,'run_workflow',{'name':'flow',key:'other'})
        with self.assertRaises(ValueError):
            self.host.call(1,'create_bot',{})
        edit=dict(name='flow',action='set_when',step='q',when=False)
        self.host.call(1,'workflow_edit',edit)
        self.assertEqual(self.host.call(1,'run_workflow',dict(name='flow'))['status'],'completed')

    def test_revoked_after_resolution(self):
        self.save(1)
        flow, bot = self.host._resolve(1)
        TeamGovStore(self.paths['east']).propose_bot_deletion(caller_bot='other',bot_id=bot,reason='test',is_person=True)
        with self.assertRaises(PermissionError):
            flow.run_workflow(bot,'flow',{})

    def test_rejected_map(self):
        import sqlite3
        from contextlib import closing
        first = self.paths['east'].with_name('aaa.db')
        TeamGovStore(first)
        with self.assertRaises(ValueError):
            WorkflowHost(dict(typo=first, wrong=self.paths['west']), self.contexts.get)
        with closing(sqlite3.connect(first)) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='workflow71_workspace'").fetchone())
        WorkflowHost(dict(correct=first, west=self.paths['west']), self.contexts.get)

    def test_write_failure(self):
        import sqlite3
        from contextlib import closing
        first, last = [self.paths['east'].with_name(n+'.db') for n in ('aaa','zzz')]
        TeamGovStore(first)
        TeamGovStore(last)
        with closing(sqlite3.connect(last)) as db:
            db.executescript("""
                CREATE TABLE workflow71_workspace(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
                CREATE TRIGGER stop BEFORE INSERT ON workflow71_workspace
                BEGIN SELECT RAISE(ABORT,'blocked'); END;
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            WorkflowHost(dict(typo=first, last=last), self.contexts.get)
        with closing(sqlite3.connect(first)) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='workflow71_workspace'").fetchone())
        WorkflowHost(dict(correct=first), self.contexts.get)

    def test_pair(self):
        self.save(1)
        r=self.host.call(1,'run_workflow',dict(name='flow'))
        args=dict(resume=r['resume'],response='ok')
        original=self.host._stores['east']
        self.host._stores['east']=(self.host._stores['west'][0],original[1])
        with self.assertRaises(PermissionError):
            self.host.call(1,'run_workflow',args)
        self.host._stores['east']=original
        self.assertEqual(self.host.call(1,'run_workflow',args)['outputs'],['["east"] ["east"]'])

    def test_wrong_store(self):
        self.host._stores['west']=self.host._stores['east']
        with self.assertRaises(PermissionError):
            self.save(2)
