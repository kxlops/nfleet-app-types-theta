"""What an operator sees first of an Edge Node (App Type Standard v2, telemetry.view): the
headline, the columns of the type's table, the sections, the one income with its check, and the
staking wallet as a shared account. The view keeps compute income, the node's stake and the
staking wallet's credits apart."""
from pathlib import Path
import unittest
import yaml

TYPE = Path(__file__).resolve().parents[1]


class DashboardTests(unittest.TestCase):
    def setUp(self):
        self.manifest = yaml.safe_load((TYPE / 'manifest.yaml').read_text())
        self.telemetry = self.manifest['telemetry']
        self.view = self.telemetry['view']
        self.metrics = {m['name']: m for m in self.telemetry['metrics']}
        self.events = {e['name']: e for e in self.telemetry['events']}
        self.sections = {s['id']: s for s in self.view['sections']}
        (self.income,) = self.telemetry['income']
        (self.account,) = self.telemetry['accounts']

    def fields(self, event):
        return {f['name']: f for f in self.events[event]['fields']}

    def shown(self, names, limit):
        """A list of figures the view shows: declared metrics, no payload, each once, at most limit."""
        self.assertLessEqual(len(names), limit)
        self.assertEqual(len(names), len(set(names)), names)
        for name in names:
            self.assertIn(name, self.metrics)
            self.assertNotEqual(self.metrics[name].get('form'), 'payload', name)

    def test_the_headline_is_health_then_stake_and_the_table_adds_the_money(self):
        headline, columns = self.view['headline'], self.view['columns']
        self.shown(headline, 6)
        self.shown(columns, 8)
        # The first thing read is whether the node is connected and in step with the chain.
        self.assertEqual(headline[:2], ['peer_count', 'blocks_behind'])
        self.assertLessEqual({'staking_status', 'staked_tfuelwei'}, set(headline))
        # The work slots are drawn by nfleet for every type: the headline does not place them again.
        self.assertFalse([n for n in headline if self.metrics[n].get('standard')])
        # The table with one row per node has everything of the headline, and what a node holds.
        self.assertLessEqual(set(headline), set(columns))
        self.assertLessEqual({'pending_tfuelwei', 'node_wallet_tfuelwei'}, set(columns))

    def test_figures_of_the_type_page_have_a_defined_roll_up_and_the_node_keeps_its_diagnostics(self):
        # A reading without `across` is shown per app only: on the type page it would be an empty
        # figure. Every reading of the headline and the table says how it is rolled up.
        for name in set(self.view['headline']) | set(self.view['columns']):
            if self.metrics[name]['nature'] == 'reading':
                self.assertIn('across', self.metrics[name], name + ' would have no figure on the type page')
        for name in ('staked_tfuelwei', 'withdrawn_tfuelwei', 'pending_tfuelwei'):
            self.assertEqual(self.metrics[name]['across'], 'sum', name)
        # The node wallet is the app's identity: counted once however many rows name it.
        self.assertEqual(self.metrics['node_wallet_tfuelwei']['across'], 'once_per_identity')
        # A state is a count of apps per value, marked when it is not an expected one.
        self.assertEqual(self.metrics['staking_status']['nature'], 'state')
        self.assertEqual(self.metrics['staking_status']['expected'], ['Elite Edge Node', 'No active stake'])
        # One node's scan of a shared wallet is not the wallet's coverage: it is no headline
        # figure and no column; the node's own scan is a section of its own.
        scan = {'receipt_status', 'receipt_coverage_start_time', 'receipt_coverage_end_time'}
        self.assertFalse(scan & (set(self.view['headline']) | set(self.view['columns'])))
        for name in scan:
            self.assertEqual(self.metrics[name]['section'], 'credits', name)
            self.assertIn(name, self.sections['credits']['figures'])
        for name in ('receipt_coverage_start_time', 'receipt_coverage_end_time', 'stake_observed_at'):
            self.assertEqual(self.metrics[name]['form'], 'time', name + ' is shown in local time')

    def test_sections_place_every_metric_and_list_each_event_once(self):
        self.assertEqual(len(self.sections), len(self.view['sections']))  # ids are not repeated
        for section in self.view['sections']:
            with self.subTest(section=section['id']):
                self.assertTrue(section['title'])
                self.shown(section.get('figures', []), 6)
                self.assertIn(section.get('tab', 'overview'), ('overview', 'earnings'))
                for name in section.get('figures', []):
                    self.assertEqual(self.metrics[name]['section'], section['id'], name)
                for name in section.get('events', []):
                    self.assertIn(name, self.events)
        # Every declared metric says which section it belongs to on the Metrics tab.
        for name, metric in self.metrics.items():
            self.assertIn(metric.get('section'), self.sections, name)
        listed = [name for section in self.view['sections'] for name in section.get('events', [])]
        self.assertEqual(len(listed), len(set(listed)), 'an event is in one section at most')
        # What concerns money is on the Earnings tab; the node's state on Overview.
        self.assertEqual([s['id'] for s in self.view['sections'] if s.get('tab') == 'earnings'],
                         ['wallet', 'payouts', 'holds', 'credits'])
        # The node wallet's table has one row per identity: it needs the identity's label.
        self.assertTrue(self.telemetry['identity']['label'])
        self.shown(self.sections['wallet']['identities'], 8)
        self.assertEqual(self.sections['wallet']['identities'], ['node_wallet_tfuelwei', 'pending_tfuelwei'])

    def test_compute_income_is_what_theta_lists_as_each_jobs_reward_with_its_check(self):
        self.assertEqual(self.income['id'], 'compute')
        self.assertIn('compute', self.income['label'].lower())
        # Earned is the sum of the job events' declared amount, Theta's own wei.
        earned = self.events[self.income['event']]
        self.assertEqual((earned['name'], earned['amount'], earned['deduplicate']), ('job_completed', 'reward_tfuelwei', True))
        # The check: earned = the rise of pending + what was paid out, to the encoder's 3 decimals.
        self.assertEqual((self.income['pending'], self.income['paid_by'], self.income['tolerance']),
                         ('pending_tfuelwei', 'payout', '0.004'))
        self.assertEqual(self.metrics['pending_tfuelwei']['nature'], 'reading')
        paid = self.events['payout']
        # One unit for the income: the three amounts are wei of TFUEL.
        for spec in (self.fields('job_completed')[earned['amount']], self.metrics['pending_tfuelwei'],
                     self.fields('payout')[paid['amount']]):
            self.assertEqual((spec['word'], spec['scale']), ('TFUEL', 18), spec['name'])
        # The parts of pending are the two workers'; the encoder's is the number in TFUEL it sends.
        self.assertEqual({n for n, m in self.metrics.items() if m.get('part_of') == 'pending_tfuelwei'},
                         {'encoder_pending_tfuel', 'renderer_pending_tfuelwei'})
        self.assertNotIn('scale', self.metrics['encoder_pending_tfuel'])
        self.assertEqual(self.metrics['encoder_pending_tfuel']['word'], 'TFUEL')

    def test_compute_earnings_and_shared_receipts_are_visibly_distinct(self):
        self.assertIn('node', self.metrics['node_wallet_tfuelwei']['label'].lower())
        self.assertIn('compute', self.metrics['pending_tfuelwei']['label'].lower())
        # A shared account: one history per wallet, each credit once, never the node's earnings.
        self.assertEqual(self.account['label'], 'Staking wallet')
        self.assertEqual(self.account['credit'], {'event': 'staking_wallet_receipt', 'account': 'payment_wallet'})
        self.assertIn('staking wallet', self.events['staking_wallet_receipt']['label'].lower())
        # The credits are no income of the node: nothing is earned from them, and no share of a
        # credit is worked out for it.
        self.assertNotEqual(self.income['event'], 'staking_wallet_receipt')
        self.assertNotIn('from_account', self.income)
        self.assertNotIn('total', self.income)
        self.assertIn("the wallet's, not this node's earnings", self.sections['credits']['note'])
        self.assertIn("the wallet's", self.metrics['reward_scope']['description'])
        # The node's own sum and count of the credits are a check on the record, not a headline.
        for name in ('wallet_receipts_tfuelwei_total', 'wallet_receipts_total'):
            self.assertEqual(self.metrics[name]['nature'], 'total', name)
            self.assertNotIn(name, self.view['headline'] + self.view['columns'])

    def test_the_staking_wallet_is_an_account_shared_with_every_type_that_watches_it(self):
        # kind is what a Guardian staked from the same wallet declares too: one account, shown once.
        self.assertEqual((self.account['id'], self.account['kind']), ('staking_wallet', 'theta-mainnet-account'))
        watched = self.metrics[self.account['watched']]
        self.assertEqual((watched['name'], watched['form']), ('staking_wallets_watched', 'payload'))
        credit = self.fields(self.account['credit']['event'])
        self.assertEqual(credit[self.account['credit']['account']]['form'], 'text')
        self.assertEqual(self.events['staking_wallet_receipt']['amount'], 'payment_tfuelwei')

    def test_manifest_v2_version_and_strict_contract_keys(self):
        self.assertEqual(self.manifest['schema_version'], 2)
        self.assertEqual(self.manifest['version'], '1.6.1')
        self.assertEqual(self.manifest['requires_nfleet'], '0.2.0')
        self.assertEqual(self.manifest['tools']['convert']['contract'], 'archive-converter-v1')
        self.assertNotIn('profiles_dir', self.manifest['tools']['convert'])
        self.assertNotIn('schema_version', self.manifest['backup'])
        self.assertNotIn('control', self.manifest['deployment'])
        self.assertNotIn('startup', self.manifest['deployment'])
        for m in self.telemetry['metrics']:
            self.assertNotIn('was', m)
        for ev in self.telemetry['events']:
            self.assertNotIn('once_per_job', ev)
            for f in ev.get('fields', []):
                self.assertNotIn('was', f)
        self.assertEqual(
            {e['name'] for e in self.telemetry['events'] if e.get('deduplicate')},
            {'job_completed', 'payout', 'staking_wallet_receipt', 'checkpoint_vote'},
        )
        # What a node contributed is shown by figures it does report, side by side.
        self.shown(self.account['compare'], 8)
        self.assertEqual(self.account['compare'], ['staked_tfuelwei', 'checkpoint_votes_total'])
        self.assertIn('{value}', self.account['link'])

    def test_earnings_note_says_what_compute_earned_leaves_out(self):
        # edgenode 1.2.2 (10 Nov 2026) was the first to read a render's reward: the renders
        # before it are stored with reward 0, and the income that shows the figure says so.
        note = self.income['note']
        self.assertIn('10 Nov 2026', note)
        self.assertIn('1.2.2', note)
        self.assertIn('reward 0', note)
        self.assertIn('0.067 TFUEL a render', note)
        # The one note is shown on a node's page and on the type's: it claims no figure of the fleet.
        self.assertNotIn('707', note)
        self.assertNotIn('47 TFUEL', note)
        self.assertNotIn('across all nodes', note)

    def test_job_counters_are_the_nodes_own_list_and_fill_the_work_slots(self):
        # The counters start with the jobs Theta listed before the node was watched: they are
        # running totals of the node's own list, and what was done in a period is their rise.
        for name in ('jobs_total', 'encoder_jobs_total', 'renderer_jobs_total'):
            self.assertEqual(self.metrics[name]['nature'], 'total', name)
            self.assertIn("node's own list", self.metrics[name]['description'], name)
        self.assertIn('when the node was first watched', self.metrics['jobs_total']['description'])
        self.assertEqual(self.metrics['jobs_total']['standard'], 'work.completed_total')
        self.assertEqual(self.metrics['failed_jobs_total']['standard'], 'work.failed_total')
        self.assertEqual(self.metrics['active_jobs']['standard'], 'work.active')
        # Work by kind: the two workers' totals are the parts of the whole.
        self.assertEqual({n for n, m in self.metrics.items() if m.get('part_of') == 'jobs_total'},
                         {'encoder_jobs_total', 'renderer_jobs_total'})

    def test_peers_roll_up_to_the_lowest_and_no_note_points_below_the_page(self):
        self.assertEqual(self.metrics['peer_count']['across'], 'lowest')
        self.assertEqual(self.metrics['blocks_behind']['across'], 'highest')
        # A note is shown on every page its section or income is on; "below" is true on none for certain.
        for section in self.view['sections']:
            self.assertNotIn('below', section.get('note', '').lower(), section['id'])
        self.assertNotIn('below', self.income['note'].lower())

    def test_what_an_events_list_shows_is_declared_on_the_event_not_as_a_metric(self):
        # edgenode 1.4.x declared an event's columns as metrics, and one no panel named was a tile
        # that always showed a dash (payment_scope and payout_tx_lookup on 1.4.1). A field is now
        # the event's own: no metric has the name of one.
        for event in ('payout', 'staking_wallet_receipt'):
            self.assertFalse(set(self.fields(event)) & set(self.metrics), event)
        self.assertFalse([n for n in self.metrics if n.startswith(('payment_', 'payout_'))])
        self.assertEqual(list(self.fields('payout')),
                         ['payout_tfuelwei', 'payout_worker', 'payout_summary', 'payout_tx', 'payout_tx_lookup'])
        self.assertEqual(list(self.fields('staking_wallet_receipt')), ['payment_tfuelwei', 'payment_wallet', 'payment_tx'])
        # payment_scope is sent with a credit and is no column of its list.
        self.assertNotIn('payment_scope', self.fields('staking_wallet_receipt'))
        self.assertEqual(self.sections['payouts']['events'], ['payout'])
        self.assertEqual(self.sections['payouts'].get('tab'), 'earnings')
        # An event's amount is one of its own number fields.
        for name, event in self.events.items():
            if 'amount' in event:
                self.assertEqual(self.fields(name)[event['amount']].get('form', 'number'), 'number', name)


if __name__ == '__main__':
    unittest.main()
