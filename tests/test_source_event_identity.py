"""Source-link deduplication, independent of model predictions and snapshot IDs."""
from dataclasses import replace
from unittest import TestCase
from unittest.mock import MagicMock
from uuid import uuid4

from mooby.worker.source_identity import canonical_post_url, source_event_id
from mooby.worker.event_persistence import prepare_publication, persist_draft_event, publication_signature
from test_automatic_publication import AutomaticPublicationTests, TEST_EMBEDDING, NOW


class SourceEventIdentityTests(TestCase):
    def draft(self):
        fixture = AutomaticPublicationTests(); fixture.setUp()
        return replace(fixture.process().draft_event,
                       canonical_url='https://x.com/CommuterLine/status/2125027545754325450')

    def test_aliases_tracking_and_author_rename_identify_same_post(self):
        links = ['https://x.com/CommuterLine/status/123?s=20',
                 'https://twitter.com/OtherName/status/123#fragment',
                 'https://mobile.twitter.com/user/status/123/photo/1',
                 'https://x.com/i/web/status/123', 'https://x.com/i/status/123']
        self.assertEqual(len({source_event_id(link) for link in links}),1)
        self.assertNotEqual(source_event_id(links[0]),source_event_id('https://x.com/user/status/124'))
        self.assertNotEqual(source_event_id('https://example.com/?p=1'),
                            source_event_id('https://example.com/?p=2'))
        for url in ('http://x.com/user/status/123','https://x.com/user',
                    'https://secret@x.com/user/status/123'):
            with self.assertRaises(ValueError):canonical_post_url(url)

    def test_new_snapshot_and_pipeline_keep_same_url_identity(self):
        original=self.draft()
        conn=MagicMock();conn.execute.return_value.fetchone.return_value=None
        one=prepare_publication(conn,original)
        two=prepare_publication(conn,replace(original,source_snapshot_id=uuid4(),
            raw_content_id=uuid4(),pipeline_version='changed',source_digest='f'*64))
        self.assertEqual(one.draft.event_id,two.draft.event_id)
        self.assertEqual(one.freshness_anchor,original.source_published_at)

    def existing(self,draft):
        conn=MagicMock()
        conn.execute.return_value.fetchone.return_value=dict(event_id=uuid4(),event_version=3,
            signature=publication_signature(draft),freshness_anchor=NOW,
            verification_status='verified',publication_status='published')
        return conn

    def test_repeat_reuses_historical_id_and_attaches_only_provenance(self):
        draft=self.draft(); conn=self.existing(draft)
        plan=prepare_publication(conn,draft)
        self.assertFalse(plan.create_version)
        self.assertEqual(plan.version,3)
        persist_draft_event(conn,draft=draft,run_id=uuid4(),embedding=TEST_EMBEDDING,plan=plan)
        inserts=[call.args for call in conn.execute.call_args_list if 'INSERT INTO' in call.args[0]]
        self.assertEqual(len(inserts),2)
        self.assertTrue(all('nlp.event_versions' not in sql for sql,_ in inserts))
        for sql,params in inserts:self.assertEqual(sql.count('%s'),len(params))

    def test_changed_text_appends_version_without_resetting_freshness(self):
        draft=self.draft(); conn=self.existing(draft)
        changed=replace(draft,raw_text=draft.raw_text+' Update pemulihan.')
        plan=prepare_publication(conn,changed)
        self.assertTrue(plan.create_version)
        self.assertEqual(plan.version,4)
        self.assertEqual(plan.freshness_anchor,NOW)
        persist_draft_event(conn,draft=changed,run_id=uuid4(),embedding=TEST_EMBEDDING,plan=plan)
        for call in conn.execute.call_args_list:
            if 'INSERT INTO' in call.args[0]:
                self.assertEqual(call.args[0].count('%s'),len(call.args[1]))

    def test_repeat_does_not_promote_withdrawn_event(self):
        draft=self.draft();conn=self.existing(draft)
        conn.execute.return_value.fetchone.return_value['publication_status']='withdrawn'
        plan=prepare_publication(conn,replace(draft,severity='severe'))
        self.assertFalse(plan.create_version)
