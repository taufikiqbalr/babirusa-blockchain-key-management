import importlib.util, tempfile, unittest
from pathlib import Path
HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('extract_endpoints',HERE/'extract_endpoints.py');ep=importlib.util.module_from_spec(spec);spec.loader.exec_module(ep)
class EndpointTests(unittest.TestCase):
 def test_missing_finality_penalized(self):self.assertEqual(ep.latency({'issued_ms':10,'global_ms':None}),8000)
 def test_late_finality_capped(self):self.assertEqual(ep.latency({'issued_ms':10,'global_ms':9010}),8000)
 def test_reversed_finality_rejected(self):
  with self.assertRaises(ValueError):ep.latency({'issued_ms':10,'global_ms':1})
 def test_standard_linear_percentile(self):self.assertEqual(ep.percentile([0.,10.,20.],.95),19.)
 def test_revocation_subset_and_missing(self):
  records=[dict(operation_id=str(i),issued_ms=0.,kind=kind,global_ms=val,local_ms=1.,regional_ms=2.) for i,(kind,val) in enumerate([('register',10.),('revoke',20.),('revoke',None)])]
  got=ep.metrics(dict(records=records,metrics=dict(offered=3)))
  self.assertEqual(got['revocations_offered'],2);self.assertEqual(got['revocation_mean_ms'],4010);self.assertEqual(got['revocation_completed'],1)
 def test_stored_endpoint_disagreement_rejected(self):
  r=dict(operation_id='x',issued_ms=0.,kind='revoke',global_ms=20.,local_ms=1.,regional_ms=2.)
  with self.assertRaises(ValueError):ep.metrics(dict(records=[r],metrics=dict(offered=1,revocation_H8_ms=0.)))
spec=importlib.util.spec_from_file_location('release_runner',HERE/'release_runner.py');rr=importlib.util.module_from_spec(spec);spec.loader.exec_module(rr)
class ReleaseTests(unittest.TestCase):
 def test_manifest_path_cannot_escape(self):
  with tempfile.TemporaryDirectory() as d:
   b=rr.Bundle.__new__(rr.Bundle);b.root=Path(d);b.manifest={'files':{'bad':{'relative':'../outside'}}}
   with self.assertRaises(ValueError):b.path('bad')
 def test_native_job_needs_no_archived_raw(self):
  with tempfile.TemporaryDirectory() as d:
   b=rr.Bundle.__new__(rr.Bundle);b.root=Path(d)
   a={'index':0,'block':0};run={'assignment':a,'raw':'raw','sha256':'unused'}
   b.manifest={'campaigns':{'demo':{'default_service_job':0,'runs':[run],'plan':'plan'}},'files':{'raw':{'relative':'missing.json'},'plan':{'relative':'plan.json'}}}
   rr.save(b.root/'plan.json',{'blocks':[{'seed':1}]})
   self.assertIsNone(b.selected('demo',None,require_raw=False)[2])
   with self.assertRaises(ValueError):b.selected('demo',None,require_raw=True)
 def test_original_result_never_overwritten(self):
  with tempfile.TemporaryDirectory() as d:
   p=Path(d)/'result.json';rr.save(p,{'x':1})
   with self.assertRaises(ValueError):rr.save(p,{'x':2})
   self.assertEqual(rr.read(p),{'x':1})
 def test_gzip_journal_roundtrip(self):
  with tempfile.TemporaryDirectory() as d:
   p=Path(d)/'result.json.gz';rr.save(p,{'outcome':[1,2,3]});self.assertEqual(rr.read(p),{'outcome':[1,2,3]})
if __name__=='__main__':unittest.main()
