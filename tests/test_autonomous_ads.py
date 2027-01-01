"""Offline unit and integration tests. No network, token or seller account needed."""
import asyncio
import importlib.util
import json
import os
import pathlib
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

import autonomous_ads as policy


def row(q, views=20, clicks=1, atbs=0, orders=0):
    return dict(norm_query=q, views=views, clicks=clicks, atbs=atbs, orders=orders)


class PolicyTests(unittest.TestCase):
    def test_exact_allowed_targets(self):
        data = '[{"campaign_id":1,"nm_id":2,"profile":"winter_boy_denim"}]'
        self.assertEqual(policy.parse_targets(data), {(1, 2): "winter_boy_denim"})
        for bad in ("[]", "{}", "bad", '[{"campaign_id":true,"nm_id":2,"profile":"winter_boy_denim"}]',
                    '[{"campaign_id":1,"nm_id":2,"profile":"all"}]',
                    '[' + data[1:-1] + ',' + data[1:-1] + ']'):
            with self.subTest(bad=bad), self.assertRaises(policy.PolicyError):
                policy.parse_targets(bad)

    def test_regression_denim(self):
        rows = [row('синий подарочный набор'), row('шапка синяя зимняя для мальчика'),
                row('шапка бини детская для мальчика'), row('шапка зимняя для мальчика без завязок'),
                row('шапка для мальчика', views=568), row('подарок мальчику', atbs=1),
                row('шапка для девочки', orders=1), row('шапка зимняя для мальчика 1'),
                row('шапка для мальчика осень зима'), row('подарочный набор шапка и снуд'),
                row('шапка для девочки', views=3)]
        # Duplicate rows are rejected rather than trusting one row's zero orders.
        with self.assertRaises(policy.PolicyError):
            policy.plan(rows, [], 'winter_boy_denim')
        out = policy.plan(rows[:-1], [], 'winter_boy_denim')
        self.assertEqual([x['phrase'] for x in out['candidates']], ['синий подарочный набор'])
        self.assertEqual({x['phrase'] for x in out['review']}, {'шапка для мальчика', 'подарок мальчику', 'шапка для девочки'})

    def test_regression_graphite(self):
        rows = [row(q) for q in ['подарки на новый год 2027 детям подросткам',
                                 'детская новогодняя шапка для мальчика',
                                 'наборы на новый год для девочек подростков',
                                 'набор на новый год для подростков', 'черная шапка и снуд для девочки']]
        rows.extend([row('новогодние подарки на 2027 год подросткам', atbs=1),
                     row('шапка для юноши'), row('шапка женская зимняя для мальчика 10 лет'),
                     row('шапки мальчики демисезон'), row('шапка для мальчика зима 10 лет', orders=8),
                     row('шапка 2027')])
        out = policy.plan(rows, [], 'demi_boy_graphite')
        self.assertEqual(len(out['candidates']), 5)
        self.assertEqual([x['phrase'] for x in out['review']], ['новогодние подарки на 2027 год подросткам'])

    def test_missing_and_invalid_metrics_never_write(self):
        for value in (None, float('nan'), float('inf'), -1, True, '0', 0.5):
            with self.subTest(value=value):
                out = policy.plan([row('синий подарочный набор', orders=value)], [], 'winter_boy_denim')
                self.assertEqual(out['candidates'], [])

    def test_skip_existing(self):
        self.assertEqual(policy.plan([row('подарок')], ['подарок'], 'winter_boy_denim')['candidates'], [])

    def test_archive_full_exact_without_count_limit(self):
        self.assertEqual(policy.archived_to_remove("cannot exclude archived presets: 'foo', 'bar'", ['foo','bar','keep'], ['new']), ['foo','bar'])
        for error in (None, "cannot exclude archived presets: 'foo',", "cannot exclude archived presets: 'foo' blah",
                      "cannot exclude archived presets: 'foo', 'foo'", "cannot exclude archived presets: 'new'",
                      "cannot exclude archived presets: 'unknown'"):
            with self.subTest(error=error), self.assertRaises(policy.PolicyError):
                policy.archived_to_remove(error, ['foo','bar','baz','qux'], ['new'])

    def test_preserve_list(self):
        self.assertEqual(policy.desired_minus(['a','b','c'], ['x'], ['b']), ['a','c','x'])
        with self.assertRaises(policy.PolicyError):
            policy.desired_minus(['a'], [], ['a'])
        with self.assertRaises(policy.PolicyError):
            policy.desired_minus([str(i) for i in range(1000)], ['too many'])


class StubMCP:
    def __init__(self, **kw): pass
    def tool(self, *args, **kw): return lambda f: f
    def custom_route(self, *args, **kw): return lambda f: f
    def streamable_http_app(self, **kw): return types.SimpleNamespace(router=types.SimpleNamespace())


class ServerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        modules = {
            'httpx2': types.ModuleType('httpx2'),
            'mcp.server.mcpserver': types.SimpleNamespace(MCPServer=StubMCP),
            'mcp.server.transport_security': types.SimpleNamespace(TransportSecuritySettings=lambda **kw: None),
        }
        env = {'WB_API_TOKEN': 'fake-test-token', 'MCP_SECRET': 'z'*32, 'DB_PATH': self.temp.name+'/test.db',
               'ENABLE_SYNC':'false','ENABLE_ADS_WRITE':'true','ENABLE_AUTONOMOUS_AD_MINUS':'true',
               'WB_AUTONOMOUS_ADS_TARGETS':json.dumps([{'campaign_id':1,'nm_id':2,'profile':'winter_boy_denim'}])}
        with patch.dict(sys.modules, modules), patch.dict(os.environ, env):
            spec = importlib.util.spec_from_file_location('server_offline_test', pathlib.Path(__file__).parents[1]/'server.py')
            self.server = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(self.server)
        self.addCleanup(lambda: self.server._db_conn.close() if self.server._db_conn else None)
        self.current=['already', 'archive']
        self.rows=[row('синий подарочный набор')]
        self.writes=[]
        self.error=None
        self.fail_read=False
        self.fail_write_without_change=False
        async def fake_request(service, method, path, **kwargs):
            if path == '/api/advert/v3/adverts':
                return {'adverts':[{'advertId':1,'status':9,'settings':{'placements':['search'],'paymentType':'cpm'},'nms':[{'nmId':2}]}]}
            if path == '/adv/v0/normquery/stats':
                return {'stats':[{'advert_id':1,'nm_id':2,'stats':self.rows}]}
            if path == '/adv/v0/normquery/get-minus':
                if self.fail_read: raise self.server.WBError('read failed')
                return {'items':[{'advert_id':1,'nm_id':2,'norm_queries':list(self.current)}]}
            if path == '/adv/v0/normquery/set-minus':
                self.writes.append(kwargs['body'])
                if self.error:
                    e, self.error = self.error, None
                    raise e
                if not self.fail_write_without_change:
                    self.current=list(kwargs['body']['norm_queries'])
                return {}
            raise AssertionError('unexpected API call: '+path)
        self.server.wb_request=fake_request

    async def test_preview_disabled_and_wrong_target(self):
        s=self.server
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2))['status'],'preview')
        self.assertEqual(self.writes,[])
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,3,True))['status'],'blocked')
        s.ENABLE_AUTONOMOUS_AD_MINUS=False
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'blocked')
        self.assertEqual(self.writes,[])

    async def test_apply_and_readback(self):
        s=self.server
        out=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(out['status'],'verified')
        self.assertEqual(out['added'],['синий подарочный набор'])
        self.assertEqual(self.current,['already','archive','синий подарочный набор'])
        self.assertEqual(len(self.writes),1)
        self.assertEqual((await s.get_autonomous_ad_cleanup_log())['runs'][0]['state'],'verified')
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'no_changes')
        self.rows.append(row('подарок мальчику'))
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'verified')
        self.assertEqual(len(self.writes),2)
        log=(await s.get_autonomous_ad_cleanup_log())['runs']
        self.assertEqual([x['state'] for x in log],['verified','verified'])
        self.assertEqual(log[0]['details']['result']['added'],['подарок мальчику'])
        self.assertIsNone((await s.get_autonomous_ad_policy())['max_attempts_per_day'])

    async def test_archived_retry(self):
        s=self.server
        self.error=s.WBError('400',status_code=400,detail="cannot exclude archived presets: 'archive'")
        out=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(out['status'],'verified')
        self.assertEqual(out['removed'],['archive'])
        self.assertEqual(len(self.writes),2)
        self.assertEqual(self.current,['already','синий подарочный набор'])

    async def test_eleven_archived_retry_preserves_other_minus(self):
        s=self.server
        archived=[f'archive-{i}' for i in range(11)]
        self.current=['keep-one', *archived, 'keep-two']
        self.error=s.WBError('400',status_code=400,detail="cannot exclude archived presets: "+", ".join(repr(x) for x in archived))
        out=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(out['status'],'verified')
        self.assertEqual(len(self.writes),2)
        self.assertEqual(self.current,['keep-one','keep-two','синий подарочный набор'])
        self.assertEqual(set(out['removed']),set(archived))
        self.assertEqual(out['archived_reported'],archived)
        self.assertEqual(out['archived_count'],11)
        self.assertEqual((await s.get_autonomous_ad_cleanup_log())['runs'][0]['details']['archived_reported'],archived)
        self.assertIsNone((await s.get_autonomous_ad_policy())['max_archived_per_run'])

    async def test_archive_retry_stops_if_list_changed(self):
        s=self.server
        original=s.wb_request
        self.error=s.WBError('400',status_code=400,detail="cannot exclude archived presets: 'archive'")
        async def changed(*args, **kwargs):
            try:
                return await original(*args, **kwargs)
            except s.WBError:
                self.current.append('concurrent-minus')
                raise
        s.wb_request=changed
        out=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertNotEqual(out['status'],'verified')
        self.assertEqual(len(self.writes),1)
        self.assertEqual(self.current,['already','archive','concurrent-minus'])

    async def test_archive_unknown_diagnostic_and_compact_log(self):
        s=self.server
        self.error=s.WBError('400',status_code=400,detail="cannot exclude archived presets: 'unknown'")
        out=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(out['status'],'unchanged')
        self.assertEqual(len(self.writes),1)
        entry=(await s.get_autonomous_ad_cleanup_log())['runs'][0]['details']
        self.assertEqual(entry['archive_error_detail'],"cannot exclude archived presets: 'unknown'")
        self.assertNotIn('base_minus',entry)
        self.assertEqual(entry['base_minus_count'],2)
        full=(await s.get_autonomous_ad_cleanup_log(include_full=True))['runs'][0]['details']
        self.assertEqual(full['base_minus'],['already','archive'])

    async def test_502_no_blind_retry(self):
        s=self.server
        self.error=s.WBError('502',status_code=502)
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'unchanged')
        self.assertEqual(len(self.writes),1)
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'blocked')
        self.assertEqual(len(self.writes),1)

    async def test_http_success_without_change_not_verified(self):
        s=self.server
        self.fail_write_without_change=True
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'unchanged')
        self.assertEqual(len(self.writes),1)
        self.fail_write_without_change=False
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'blocked')
        self.assertEqual(len(self.writes),1)

    async def test_repeat_after_definite_400(self):
        s=self.server
        self.error=s.WBError('400',status_code=400)
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'unchanged')
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'verified')
        self.assertEqual(len(self.writes),2)

    async def test_legacy_graphite_archive_rejection_survives_upgrade(self):
        s=self.server
        day=s._today().isoformat()
        details={'archive_error_detail':"cannot exclude archived presets: 'archive'",
                 'archived_removed':[], 'result':{'status':'unchanged'}}
        s._db_write("INSERT INTO autonomous_ad_runs VALUES (?,?,?,?,?,?,?)",
                    [(day,1,2,s._now_iso(),s._now_iso(),'unchanged',json.dumps(details))])
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'verified')
        self.assertEqual([r['state'] for r in (await s.get_autonomous_ad_cleanup_log())['runs']],['verified','unchanged'])

    async def test_claim_concurrent_and_across_days(self):
        s=self.server
        day=s._today().isoformat()
        claims=await asyncio.gather(*(asyncio.to_thread(s._claim_auto_run,day,1,2,{}) for _ in range(8)))
        self.assertEqual(sum(claims),1)
        self.assertFalse(s._claim_auto_run('2099-01-01',1,2,{}))
        await s._record_auto_run(day,1,2,'unknown',{})
        self.assertFalse(s._claim_auto_run('2099-01-01',1,2,{}))

    async def test_archive_repair_502_blocks_future_writes(self):
        s=self.server
        original=s.wb_request
        self.error=s.WBError('400',status_code=400,detail="cannot exclude archived presets: 'archive'")
        async def fail_repair(*args, **kwargs):
            if args[2]=='/adv/v0/normquery/set-minus' and len(self.writes)==1:
                self.writes.append(kwargs['body'])
                raise s.WBError('502',status_code=502)
            return await original(*args, **kwargs)
        s.wb_request=fail_repair
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'unchanged')
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'blocked')
        self.assertEqual(len(self.writes),2)

    async def test_stale_snapshot_after_claim_not_sent(self):
        s=self.server
        orig=s._claim_auto_run
        def claim(*args):
            res=orig(*args)
            self.current.append('other-writer')
            return res
        s._claim_auto_run=claim
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'blocked')
        self.assertEqual(self.writes,[])
        self.assertEqual((await s.get_autonomous_ad_cleanup_log())['runs'][0]['state'],'not_sent')
        s._claim_auto_run=orig
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'verified')
        self.assertIn('other-writer',self.current)

    async def test_missing_or_changed_manual_snapshot(self):
        s=self.server
        pre=await s.prepare_ad_minus(1,2,['manual'],[])
        self.assertIn('confirmation_code',pre)
        self.current.append('other-writer')
        out=await s.apply_change(pre['confirmation_code'])
        self.assertIn('error',out)
        self.assertEqual(self.writes,[])
        pre=await s.prepare_ad_minus(1,2,['manual'],[])
        out=await s.apply_change(pre['confirmation_code'])
        self.assertEqual(out['status'],'выполнено')
        self.assertEqual(self.current,['already','archive','other-writer','manual'])

    async def test_mutating_get_blocked(self):
        s=self.server
        for path in ('/adv/v0/start','/adv/v0/pause','/adv/v0/stop','/adv/v0/delete','/adv//v0/./start','/adv/v0/%73tart'):
            self.assertIn('error',await s.wb_api_read('advert',path))
        self.assertEqual(self.writes,[])

    async def test_maximum_additions_and_no_data(self):
        s=self.server
        self.rows=[row('подарок номер '+str(i), views=i+1) for i in range(11)]
        preview=await s.autonomous_ad_minus_cleanup(1,2,False)
        self.assertEqual(preview['status'],'preview')
        self.assertEqual(len(preview['candidates']),11)
        self.assertEqual(preview['deferred_candidates'],[])
        self.assertEqual(preview['candidate_count_total'],11)
        self.assertEqual(self.writes,[])
        out=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(out['status'],'verified')
        self.assertEqual(len(out['added']),11)
        self.assertEqual(len(self.writes),1)
        self.rows.append(row('подарок новый'))
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'verified')
        self.rows=[row('подарок', orders=None)]
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))['status'],'no_changes')
        self.assertEqual(len(self.writes),2)

    async def test_capacity_still_enforced_without_daily_count_cap(self):
        s=self.server
        self.current=["old-"+str(i) for i in range(999)]
        self.rows=[row("подарок 1",views=7),row("подарок 2",views=20)]
        p=await s.autonomous_ad_minus_cleanup(1,2,False)
        self.assertEqual([x["phrase"] for x in p["candidates"]],["подарок 2"])
        self.assertEqual(len(p["deferred_candidates"]),1)
        self.current.append("old-999")
        p=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(p["status"],"blocked")
        self.assertEqual(self.writes,[])

    async def test_owner_disabled_and_protected_price_not_consumed(self):
        s=self.server
        code,_=s._db_pending_add("price_change", {"nmID":2,"price":2000})
        self.assertIn("error", await s.owner_apply_prepared(code))
        s.ENABLE_OWNER_AUTONOMY=True
        self.assertEqual((await s.owner_apply_prepared(code))["state"], "forbidden")
        self.assertEqual(s._db_pending_take(code)[0], "ok")
        self.assertEqual(self.writes, [])

    async def test_owner_review_bad_rating_complaint_and_duplicate(self):
        s=self.server
        s.ENABLE_OWNER_AUTONOMY=True
        s.ENABLE_FEEDBACK_WRITE=True
        fb={"id":"review","productValuation":3,"text":"Хорошая шапка","answer":None,"pros":"","cons":""}
        writes=[]
        async def fake(service,method,path,**kwargs):
            if method=="GET": return {"data":dict(fb)}
            writes.append(kwargs["body"])
            fb["answer"]={"text":kwargs["body"]["text"]}
            return {}
        s.wb_request=fake
        async def send():
            pre=await s.prepare_feedback_answer("review","Здравствуйте! Спасибо за отзыв.")
            return await s.owner_apply_prepared(pre["confirmation_code"])
        self.assertEqual((await send())["status"],"blocked")
        fb["productValuation"]=5
        fb["text"]="Хорошая шапка, но снуд колючий"
        self.assertEqual((await send())["status"],"blocked")
        fb["text"]="Хорошая шапка"
        self.assertTrue((await send())["owner_verified"])
        self.assertEqual((await send())["status"],"blocked")
        self.assertEqual(len(writes),1)

    async def test_owner_question_unanswered_and_verified(self):
        s=self.server
        s.ENABLE_OWNER_AUTONOMY=True
        s.ENABLE_FEEDBACK_WRITE=True
        q={"id":"q","text":"Какой размер?","answer":None}
        writes=[]
        async def fake(service,method,path,**kwargs):
            if method=="GET": return {"data":dict(q)}
            writes.append(kwargs["body"])
            q["answer"]=kwargs["body"]["answer"]
            return {}
        s.wb_request=fake
        pre=await s.prepare_question_answer("q","Здравствуйте! Размер указан в карточке.")
        result=await s.owner_apply_prepared(pre["confirmation_code"])
        self.assertTrue(result["owner_verified"])
        self.assertEqual(len(writes),1)

    async def test_owner_ad_bid_bounds_and_daily_guard(self):
        s=self.server
        s.ENABLE_OWNER_AUTONOMY=True
        a={"advertId":1,"status":9,"settings":{"placements":["search"],"paymentType":"cpm"},
           "nms":[{"nmId":2,"bids":[{"type":"search","value":20000}]}]}
        writes=[]
        async def fake(service,method,path,**kwargs):
            if method=="GET": return {"adverts":[a]}
            writes.append(kwargs["body"])
            a["nms"][0]["bids"][0]["value"]=kwargs["body"]["bids"][0]["nm_bids"][0]["bid_kopecks"]
            return {}
        s.wb_request=fake
        code,_=s._db_pending_add("ad_bid",{"advert_id":1,"nm_id":2,"placement":"search","bid_kopecks":999999})
        self.assertEqual((await s.owner_apply_prepared(code))["status"],"blocked")
        pre=await s.prepare_ad_bid(1,2,210,"search")
        self.assertTrue((await s.owner_apply_prepared(pre["confirmation_code"]))["owner_verified"])
        pre=await s.prepare_ad_bid(1,2,220,"search")
        self.assertEqual((await s.owner_apply_prepared(pre["confirmation_code"]))["status"],"blocked")
        self.assertEqual(len(writes),1)

    async def test_owner_generic_minus_fresh_zero_and_shared_limit(self):
        s=self.server
        s.ENABLE_OWNER_AUTONOMY=True
        s.AUTONOMOUS_ADS_TARGETS="[]"
        self.rows=[row("подарок на новый год",atbs=1),row("подарок другу")]
        pre=await s.prepare_ad_minus(1,2,["подарок на новый год"])
        self.assertEqual((await s.owner_apply_prepared(pre["confirmation_code"]))["status"],"blocked")
        pre=await s.prepare_ad_minus(1,2,["подарок другу"])
        self.assertTrue((await s.owner_apply_prepared(pre["confirmation_code"]))["owner_verified"])
        self.assertEqual(len(self.writes),1)

    async def test_owner_policy_no_finance_cards_prices(self):
        s=self.server
        s.ENABLE_OWNER_AUTONOMY=True
        p=await s.get_owner_action_policy()
        self.assertNotIn("price_change",p["allowed_actions"])
        self.assertNotIn("card_changes",p["allowed_actions"])
        self.assertEqual(p["finance"],"read_only")
        self.assertEqual(p["withdrawals"],"unavailable")

    async def test_v3_pages_and_combined(self):
        s=self.server
        calls=[]
        async def fake(service,method,path,**kw):
            self.assertEqual(path,"/api/advert/v3/adverts")
            calls.append(kw["params"])
            return {"adverts":[{"advertId":len(calls),"status":9,"settings":{"paymentType":"cpm","placements":["combined"]},
                "nms":[{"nmId":8,"bids":[{"type":"combined","value":23100}]}]}],
                "next":"abc" if len(calls)==1 else ""}
        s.wb_request=fake
        out=await s.get_ad_campaigns()
        self.assertEqual(len(out["campaigns"]),2)
        self.assertEqual(calls[1]["next"],"abc")
        self.assertEqual(out["campaigns"][0]["items"][0]["bid_search_rub"],231)
        await s._get_adverts(ids=[3])
        self.assertEqual(calls[-1],{"advertIds":"3"})
        with self.assertRaises(s.WBError):
            await s._get_adverts(ids=[1])

    async def test_v4_cache_sync_and_live_agree(self):
        s=self.server
        orig=s.wb_request
        day=s._today().isoformat()
        async def fake(service,method,path,**kw):
            if path!="/api/advert/v4/fullstats":
                return await orig(service,method,path,**kw)
            self.assertEqual(kw["params"]["advertIds"],"1")
            return {"rows":[dict(advertId=1,nmId=2,date=day,placement=p,conversionType=t,currency="RUB",
                                 views=30, clicks=3, sum=12.25, atbs=1, orders=1, shks=1, sumPrice=250)
                    for p,t in [("search","direct"),("recommendations","direct"),
                                ("search","multicard"),("search","associated")]]}
        s.wb_request=fake
        live=(await s.get_ad_stats(day,day,[1]))["total"]
        self.assertEqual((live["views"],live["spend_rub"],live["orders"],live["orders_sum_rub"]),(60,24.5,4,1000))
        s._stats_next=0
        self.assertEqual((await s.sync_ads(1))["rows"],1)
        db=(await s._ad_stats_from_db(day,day,[1],None,False))["total"]
        self.assertEqual(db,live)

    async def test_multiple_archive_batches_and_archived_candidate(self):
        s=self.server
        self.rows.append(row("набор брату"))
        self.current.append("ещё архив")
        original=s.wb_request
        errors=["'archive', 'набор брату'", "'ещё архив'"]
        async def fake(*args,**kw):
            if args[2].endswith("set-minus") and errors:
                self.error=s.WBError("400",status_code=400,detail="cannot exclude archived presets: "+errors.pop(0))
            return await original(*args,**kw)
        s.wb_request=fake
        r=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(r["status"],"verified")
        self.assertEqual(len(self.writes),3)
        self.assertEqual(r["archived_skipped"],["набор брату"])
        self.assertEqual(self.current,["already","синий подарочный набор"])

    async def test_no_archive_only_deletion(self):
        s=self.server
        self.error=s.WBError("400",status_code=400,detail="cannot exclude archived presets: 'archive', 'синий подарочный набор'")
        r=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(r["status"],"unchanged")
        self.assertEqual(r["archived_removed"],[])
        self.assertEqual(len(self.writes),1)

    async def test_repeated_archive_stops(self):
        s=self.server
        original=s.wb_request
        async def fake(*args,**kw):
            if args[2].endswith("set-minus"):
                self.error=s.WBError("400",status_code=400,detail="cannot exclude archived presets: 'archive'")
            return await original(*args,**kw)
        s.wb_request=fake
        r=await s.autonomous_ad_minus_cleanup(1,2,True)
        self.assertEqual(r["status"],"unchanged")
        self.assertEqual(len(self.writes),2)

    async def test_selective_same_day_archive_repair(self):
        s=self.server
        s.ENABLE_OWNER_AUTONOMY=True
        self.error=s.WBError("400",status_code=400,detail="cannot exclude archived presets: 'archive'")
        for phrase in ("набор брату", "шапка с бубоном"):
            self.rows.append(row(phrase))
            pre=await s.prepare_ad_minus(1,2,[phrase])
            result=await s.owner_apply_prepared(pre["confirmation_code"])
            self.assertTrue(result["owner_verified"])
        self.assertEqual(self.current,["already","набор брату","шапка с бубоном"])
        self.assertEqual(len((await s.get_owner_action_log())["runs"]),2)
        self.assertEqual(len((await s.get_autonomous_ad_cleanup_log())["runs"]),2)

    async def test_edit_restore_conflict_no_autonomous_enrollment(self):
        s=self.server
        s.ENABLE_OWNER_AUTONOMY=True
        pre=await s.prepare_ad_cleanup_rules(1,2,keep=["Синий подарочный набор"])
        stale=await s.prepare_ad_cleanup_rules(1,2,disabled=["sets"])
        self.assertEqual(pre["preview"]["dry_run"]["candidates"],[])
        self.assertEqual((await s.owner_apply_prepared(pre["confirmation_code"]))["state"],"forbidden")
        self.assertEqual((await s.apply_change(pre["confirmation_code"]))["revision"],1)
        self.assertIn("error",await s.apply_change(stale["confirmation_code"]))
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True,expected_revision=0))["status"],"blocked")
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2))["status"],"no_changes")
        pre=await s.prepare_ad_cleanup_rules(1,2,restore_revision=0)
        self.assertEqual((await s.apply_change(pre["confirmation_code"]))["revision"],2)
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2))["status"],"preview")
        self.assertEqual(len((await s.get_ad_cleanup_rule_history(1,2))["versions"]),3)
        self.assertEqual(self.writes,[])

    async def test_add_and_disable_new_campaign(self):
        s=self.server
        s.AUTONOMOUS_ADS_TARGETS="[]"
        self.assertIn("error",await s.prepare_ad_cleanup_rules(1,3,"winter_boy_denim"))
        pre=await s.prepare_ad_cleanup_rules(1,2,"custom",disabled=["black","season"])
        self.assertEqual((await s.get_autonomous_ad_policy())["targets"],[])
        await s.apply_change(pre["confirmation_code"])
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2))["status"],"preview")
        pre=await s.prepare_ad_cleanup_rules(1,2,enabled=False)
        await s.apply_change(pre["confirmation_code"])
        self.assertEqual((await s.autonomous_ad_minus_cleanup(1,2,True))["status"],"blocked")
        self.assertEqual(self.writes,[])

    def test_scheduled_rules(self):
        yes=["наборы для мальчиков 14 лет","набор брату","шапка новогодняя","шапка на новый год",
             "шапка с бубоном","шапка с помпоном без завязок","шапка и снуд осень","капор"]
        no=["шапка 2027","шапка без большого помпона","шапка без бубона","шапка бини",
            "набор шапка снуд","детская шапка осень зима","шапка без завязок"]
        out=policy.plan([row(x) for x in yes+no],[],"winter_boy_denim")
        self.assertEqual([x["phrase"] for x in out["candidates"]],yes)
        self.assertEqual(policy.plan([row("шапка",atbs=1)],[],"custom",{"exclude":["шапка"]})["candidates"],[])
        with self.assertRaises(policy.PolicyError):
            policy.validate_rules("demi_boy_graphite",{"exclude":["Шапка для юноши"]})
        self.assertEqual(len(policy.parse_targets(json.dumps([{"campaign_id":i,"nm_id":1,"profile":"custom"}
                                                               for i in range(1,55)]))),54)


if __name__ == '__main__':
    unittest.main()
