"""Local validation of lifecycle guards; never needs Docker or Kubernetes."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec=importlib.util.spec_from_file_location('kind_suite',Path(__file__).with_name('suite.py'))
suite=importlib.util.module_from_spec(spec)
spec.loader.exec_module(suite)

class SafetyTests(unittest.TestCase):
    def test_all_required_scenarios_registered(self):
        self.assertEqual(set(suite.scenarios(None)),{f'E2E-{i:02d}' for i in range(1,23)})

    def test_kubectl_always_has_explicit_private_context(self):
        h=suite.Harness.__new__(suite.Harness)
        h.private=Path('/test-private')
        with patch.object(suite,'run') as call:
            h.k('target','get','pods')
        args=call.call_args.args[0]
        self.assertEqual(args[:3],['kubectl','--kubeconfig',Path('/test-private/target.yaml')])
        self.assertNotIn('config use-context',str(args))

    def test_fixture_is_published_only_after_copy_completes(self):
        from unittest.mock import MagicMock
        h=suite.Harness.__new__(suite.Harness)
        h.directory=Path('/test-run')
        h.k=MagicMock()
        h.install_fixture()
        commands=[call.args for call in h.k.call_args_list]
        self.assertEqual(commands[0][1:3],('cp','--no-preserve'))
        self.assertEqual(commands[0][-1],'cd-test/fault:/tmp/fixture-upload')
        self.assertEqual(commands[1][-3:],('mv','/tmp/fixture-upload','/tmp/fixture'))
        self.assertEqual(commands[2][-2:],('touch','/tmp/fixture-ready'))
        h.k.reset_mock()
        h.k.side_effect=RuntimeError('copy interrupted')
        with self.assertRaises(RuntimeError):
            h.install_fixture()
        self.assertEqual(h.k.call_count,1)

    def test_cleanup_refuses_unowned_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            active=Path(tmp)/'active.json'
            active.write_text(json.dumps({'owner':'other','clusters':{'monitor':'minikube','target':'user-production'}}))
            with patch.object(suite,'ACTIVE',active),patch.object(suite,'run') as command:
                with self.assertRaises(RuntimeError):
                    suite.down()
                command.assert_not_called()

    def test_cleanup_only_deletes_recorded_clusters_and_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory=Path(tmp)/'run'
            private=directory/'private';private.mkdir(parents=True)
            (private/'secret.yaml').write_text('sensitive-test-data')
            active=Path(tmp)/'active.json'
            names={'monitor':'cd-snoop-e2e-owned-monitor','target':'cd-snoop-e2e-owned-target'}
            active.write_text(json.dumps({'owner':suite.OWNER,'directory':str(directory),'clusters':names}))
            with patch.object(suite,'ACTIVE',active),patch.object(suite,'run') as command:
                command.return_value.returncode=0
                suite.down()
                actual=[c.args[0] for c in command.call_args_list]
                self.assertEqual(actual,[[suite.KIND,'delete','cluster','--name',n,'--kubeconfig',directory/'private'/(side+'.yaml')] for side,n in names.items()])
                self.assertFalse(private.exists())
                self.assertFalse(active.exists())

    def test_fixture_pod_not_privileged_or_host_networked(self):
        emitter=suite.Harness.emitter('source','argocd')
        self.assertFalse(emitter['spec'].get('hostNetwork',False))
        self.assertFalse(emitter['spec']['automountServiceAccountToken'])
        self.assertEqual(emitter['spec']['securityContext']['runAsUser'],10001)


class LifecycleTests(unittest.TestCase):
    def exercise_failure(self, keep):
        from unittest.mock import MagicMock
        fake=MagicMock()
        with patch.object(suite.sys,'argv',['suite.py','e2e']),patch.object(suite,'up'),patch.object(suite,'Harness',return_value=fake),patch.object(suite,'run'),patch.object(suite,'tests',side_effect=RuntimeError('injected test failure')),patch.object(suite,'down') as cleanup,patch.object(suite.ACTIVE.__class__,'exists',return_value=True),patch.object(suite.signal,'signal'),patch.dict(suite.os.environ,{'KIND_KEEP_ON_FAILURE':'1' if keep else '0'}):
            with self.assertRaises(RuntimeError):
                suite.main()
            fake.close.assert_called_once()
            fake.admin.assert_called_with('/reset')
            if keep:
                cleanup.assert_not_called()
            else:
                cleanup.assert_called_once()

    def test_failure_resets_faults_closes_forward_and_deletes_clusters(self):
        self.exercise_failure(False)

    def test_preserving_failed_clusters_requires_explicit_opt_in(self):
        self.exercise_failure(True)

if __name__=='__main__':
    unittest.main()
