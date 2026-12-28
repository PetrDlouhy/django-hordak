import logging
import threading
import unittest
from unittest.mock import patch

from django.db import DEFAULT_DB_ALIAS, connection, connections
from django.db import transaction as db_transaction
from django.test import TestCase, TransactionTestCase, override_settings
from django.test.utils import CaptureQueriesContext
from moneyed.classes import Money

from hordak.models import Account, Leg, RunningTotal, Transaction
from hordak.tests.utils import DataProvider
from hordak.utilities.currency import Balance


class RunningTotalCheckpointTests(DataProvider, TestCase):
    def test_checkpoint_plus_delta_matches_full_sum(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(50, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-50, "EUR")
            )
        account1.update_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=account1, amount=Money(25, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=account2, amount=Money(-25, "EUR")
            )
        self.assertEqual(account1.simple_balance(), Balance([Money(75, "EUR")]))
        self.assertEqual(account1.simple_balance(), account1._simple_balance_full_sum())

    def test_no_running_total_row_change_on_leg_insert(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-10, "EUR")
            )
        account1.update_running_totals()
        before = list(
            account1.running_totals.values_list("id", "includes_leg_id", "balance")
        )
        n_before = account1.running_totals.count()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=account1, amount=Money(5, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=account2, amount=Money(-5, "EUR")
            )
        self.assertEqual(account1.running_totals.count(), n_before)
        after = list(
            account1.running_totals.values_list("id", "includes_leg_id", "balance")
        )
        self.assertEqual(before, after)

    def test_invalidate_on_leg_update(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            leg = Leg.objects.create(
                transaction=txn, account=account1, amount=Money(40, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-40, "EUR")
            )
        account1.update_running_totals()
        self.assertTrue(account1.running_totals.exists())
        with db_transaction.atomic():
            leg.amount = Money(70, "EUR")
            leg.save()
            other = Leg.objects.get(account=account2, transaction=leg.transaction)
            other.amount = Money(-70, "EUR")
            other.save()
        self.assertFalse(account1.running_totals.exists())
        self.assertEqual(account1.simple_balance(), Balance(70, "EUR"))

    def test_invalidate_on_leg_delete(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(30, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-30, "EUR")
            )
        account1.update_running_totals()
        self.assertTrue(account1.running_totals.exists())
        Transaction.objects.filter(legs__account=account1).delete()
        self.assertFalse(account1.running_totals.exists())
        self.assertEqual(account1.simple_balance(), Balance(0, "EUR"))

    def test_latest_checkpoint_used_when_multiple_exist(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-10, "EUR")
            )
        account1.update_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=account1, amount=Money(5, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=account2, amount=Money(-5, "EUR")
            )
        account1.update_running_totals(keep_history=True)
        stale = (
            account1.running_totals.filter(currency="EUR")
            .order_by("includes_leg_id")
            .first()
        )
        RunningTotal.objects.filter(pk=stale.pk).update(balance=Money(999, "EUR"))
        self.assertEqual(account1.simple_balance(), Balance([Money(15, "EUR")]))

    def test_simple_balance_avoids_distinct_amount_currency_scan(self):
        account1 = self.account(type=Account.TYPES.income, currencies=["EUR"])
        account2 = self.account(type=Account.TYPES.income, currencies=["EUR"])
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-10, "EUR")
            )
        account1.rebuild_running_totals()
        account1.currencies = ["EUR", "USD"]
        account1.save()
        account2.currencies = ["EUR", "USD"]
        account2.save()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(20, "USD")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-20, "USD")
            )

        with CaptureQueriesContext(connection) as queries:
            balance = account1.simple_balance()

        self.assertEqual(balance, Balance([Money(10, "EUR"), Money(20, "USD")]))
        self.assertFalse(
            any(
                "SELECT DISTINCT" in query["sql"].upper()
                and "AMOUNT_CURRENCY" in query["sql"].upper()
                for query in queries.captured_queries
            )
        )

    def test_no_checkpoint_falls_back_to_full_sum(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(33, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-33, "EUR")
            )
        expected = account1.simple_balance()
        RunningTotal.objects.filter(account=account1).delete()
        self.assertEqual(account1.simple_balance(), expected)

    def test_bulk_create_balance_correct(self):
        account1 = self.account(type=Account.TYPES.income, currencies=["EUR"])
        account2 = self.account(type=Account.TYPES.income, currencies=["EUR"])
        txn = Transaction.objects.create()
        legs = [
            Leg(transaction=txn, account=account1, amount=Money(3, "EUR")),
            Leg(transaction=txn, account=account2, amount=Money(-3, "EUR")),
        ]
        Leg.objects.bulk_create(legs)
        account1.update_running_totals()
        self.assertEqual(account1.simple_balance(), Balance([Money(3, "EUR")]))

    def test_sign_asset_checkpoint_and_delta(self):
        bank = self.account(type=Account.TYPES.asset)
        income = self.account(type=Account.TYPES.income)
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(transaction=txn, account=bank, amount=Money(100, "EUR"))
            Leg.objects.create(
                transaction=txn, account=income, amount=Money(-100, "EUR")
            )
        bank.update_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(transaction=txn2, account=bank, amount=Money(20, "EUR"))
            Leg.objects.create(
                transaction=txn2, account=income, amount=Money(-20, "EUR")
            )
        self.assertEqual(bank.simple_balance(), bank._simple_balance_full_sum())

    def test_raw_balance_correct_with_checkpoint(self):
        bank = self.account(type=Account.TYPES.asset)
        income = self.account(type=Account.TYPES.income)
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(transaction=txn, account=bank, amount=Money(100, "EUR"))
            Leg.objects.create(
                transaction=txn, account=income, amount=Money(-100, "EUR")
            )
        bank.update_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(transaction=txn2, account=bank, amount=Money(20, "EUR"))
            Leg.objects.create(
                transaction=txn2, account=income, amount=Money(-20, "EUR")
            )
        self.assertEqual(
            bank.simple_balance(raw=True),
            bank._simple_balance_full_sum(raw=True),
        )

    def test_append_running_totals_uses_leg_cutoff_for_full_sum(self):
        account = self.account()

        with patch.object(
            account, "_running_total_current_leg_id", return_value=42
        ), patch.object(
            account,
            "_running_total_full_signed_balance",
            return_value=Balance([Money(10, "EUR")]),
        ) as full_balance_mock:
            account._append_running_totals_from_full_sum()

        full_balance_mock.assert_called_once_with(as_of_leg_id=42)
        self.assertEqual(
            account.running_totals.get(currency="EUR").includes_leg_id,
            42,
        )


class AdvanceCheckpointTests(DataProvider, TestCase):
    def test_advance_creates_new_checkpoint_from_delta(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(50, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-50, "EUR")
            )
        account1.rebuild_running_totals()
        old_rt = account1.running_totals.get(currency="EUR")

        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=account1, amount=Money(30, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=account2, amount=Money(-30, "EUR")
            )

        account1.advance_checkpoint()
        new_rt = (
            account1.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
        )
        self.assertGreater(new_rt.includes_leg_id, old_rt.includes_leg_id)
        self.assertEqual(new_rt.balance, Money(80, "EUR"))
        self.assertEqual(account1.simple_balance(), Balance([Money(80, "EUR")]))

    def test_advance_preserves_history(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-10, "EUR")
            )
        account1.rebuild_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=account1, amount=Money(5, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=account2, amount=Money(-5, "EUR")
            )
        account1.advance_checkpoint()
        self.assertEqual(account1.running_totals.filter(currency="EUR").count(), 2)

    def test_advance_noop_when_already_current(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-10, "EUR")
            )
        account1.rebuild_running_totals()
        count_before = account1.running_totals.count()
        account1.advance_checkpoint()
        self.assertEqual(account1.running_totals.count(), count_before)

    def test_advance_falls_back_to_full_sum_when_no_checkpoint(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(25, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-25, "EUR")
            )
        self.assertEqual(account1.running_totals.count(), 0)
        account1.advance_checkpoint()
        self.assertEqual(account1.running_totals.count(), 1)
        rt = account1.running_totals.get()
        self.assertEqual(rt.balance, Money(25, "EUR"))

    def test_advance_handles_multi_currency(self):
        account1 = self.account(currencies=["EUR", "USD"])
        account2 = self.account(currencies=["EUR", "USD"])
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(20, "USD")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-20, "USD")
            )
        account1.rebuild_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=account1, amount=Money(5, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=account2, amount=Money(-5, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=account1, amount=Money(7, "USD")
            )
            Leg.objects.create(
                transaction=txn2, account=account2, amount=Money(-7, "USD")
            )
        account1.advance_checkpoint()
        self.assertEqual(
            account1.simple_balance(),
            Balance([Money(15, "EUR"), Money(27, "USD")]),
        )

    def test_advance_handles_new_currency_since_last_checkpoint(self):
        account1 = self.account(currencies=["EUR", "USD"])
        account2 = self.account(currencies=["EUR", "USD"])
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-10, "EUR")
            )
        account1.rebuild_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=account1, amount=Money(20, "USD")
            )
            Leg.objects.create(
                transaction=txn2, account=account2, amount=Money(-20, "USD")
            )
        account1.advance_checkpoint()
        self.assertEqual(
            account1.simple_balance(),
            Balance([Money(10, "EUR"), Money(20, "USD")]),
        )

    def test_advance_noop_when_no_legs(self):
        account1 = self.account()
        account1.advance_checkpoint()
        self.assertEqual(account1.running_totals.count(), 0)

    def test_advance_matches_full_sum_for_asset_account(self):
        bank = self.account(type=Account.TYPES.asset)
        income = self.account(type=Account.TYPES.income)
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(transaction=txn, account=bank, amount=Money(100, "EUR"))
            Leg.objects.create(
                transaction=txn, account=income, amount=Money(-100, "EUR")
            )
        bank.rebuild_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(transaction=txn2, account=bank, amount=Money(20, "EUR"))
            Leg.objects.create(
                transaction=txn2, account=income, amount=Money(-20, "EUR")
            )
        bank.advance_checkpoint()
        self.assertEqual(bank.simple_balance(), bank._simple_balance_full_sum())


class AutoAdvanceCheckpointTests(DataProvider, TestCase):
    def _create_legs(self, account1, account2, count):
        """Create `count` legs on account1 (and mirror on account2)."""
        for _ in range(count):
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(1, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-1, "EUR")
            )

    @override_settings(HORDAK_CHECKPOINT_THRESHOLD=10)
    def test_auto_advance_triggers_at_threshold(self):
        from hordak import defaults

        defaults.CHECKPOINT_THRESHOLD = 10

        account1 = self.account()
        account2 = self.account()
        self._create_legs(account1, account2, 1)
        account1.rebuild_running_totals()
        initial_rt = account1.running_totals.get(currency="EUR")
        initial_includes = initial_rt.includes_leg_id

        # Each round creates 2 globally-sequenced leg IDs (one per account),
        # so account1's gap grows by 2 per round. 4 rounds → gap=8, below 10.
        self._create_legs(account1, account2, 4)
        latest_rt = (
            account1.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
        )
        self.assertEqual(latest_rt.includes_leg_id, initial_includes)

        # 5th round → gap=10, meets threshold → auto-advance fires.
        self._create_legs(account1, account2, 1)
        latest_rt = (
            account1.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
        )
        self.assertGreater(latest_rt.includes_leg_id, initial_includes)
        self.assertEqual(account1.simple_balance(), account1._simple_balance_full_sum())

    @override_settings(HORDAK_CHECKPOINT_THRESHOLD=0)
    def test_auto_advance_disabled_when_threshold_zero(self):
        from hordak import defaults

        defaults.CHECKPOINT_THRESHOLD = 0

        account1 = self.account()
        account2 = self.account()
        account1.rebuild_running_totals()
        initial_count = account1.running_totals.count()

        self._create_legs(account1, account2, 10)
        self.assertEqual(account1.running_totals.count(), initial_count)

    @override_settings(HORDAK_CHECKPOINT_THRESHOLD=3)
    def test_auto_advance_no_checkpoint_means_no_trigger(self):
        """Auto-advance should not trigger when there is no existing checkpoint."""
        from hordak import defaults

        defaults.CHECKPOINT_THRESHOLD = 3

        account1 = self.account()
        account2 = self.account()
        RunningTotal.objects.filter(account=account1).delete()

        self._create_legs(account1, account2, 5)
        self.assertEqual(account1.running_totals.count(), 0)

    @override_settings(HORDAK_CHECKPOINT_THRESHOLD=5)
    def test_auto_advance_on_bulk_create(self):
        """bulk_create should also trigger auto-advance when threshold exceeded."""
        from hordak import defaults

        defaults.CHECKPOINT_THRESHOLD = 5

        account1 = self.account()
        account2 = self.account()
        self._create_legs(account1, account2, 1)
        account1.rebuild_running_totals()
        initial_rt = account1.running_totals.get(currency="EUR")
        initial_includes = initial_rt.includes_leg_id

        txn = Transaction.objects.create()
        legs = [
            Leg(transaction=txn, account=account1, amount=Money(1, "EUR")),
            Leg(transaction=txn, account=account2, amount=Money(-1, "EUR")),
        ]
        Leg.objects.bulk_create(legs)
        # Gap is only 2, below threshold
        latest_rt = (
            account1.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
        )
        self.assertEqual(latest_rt.includes_leg_id, initial_includes)

        # Now bulk_create enough to exceed threshold (need gap >= 5 total)
        legs2 = []
        for _ in range(3):
            txn = Transaction.objects.create()
            legs2.append(Leg(transaction=txn, account=account1, amount=Money(1, "EUR")))
            legs2.append(
                Leg(transaction=txn, account=account2, amount=Money(-1, "EUR"))
            )
        Leg.objects.bulk_create(legs2)
        latest_rt = (
            account1.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
        )
        self.assertGreater(latest_rt.includes_leg_id, initial_includes)
        self.assertEqual(account1.simple_balance(), account1._simple_balance_full_sum())


class SignCorrectnessTests(DataProvider, TestCase):
    """Verify checkpoint + delta gives identical results to full sum for every account type."""

    def _make_pair_and_transact(self, type1, type2, amount):
        a1 = self.account(type=type1)
        a2 = self.account(type=type2)
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(transaction=txn, account=a1, amount=Money(amount, "EUR"))
            Leg.objects.create(
                transaction=txn, account=a2, amount=Money(-amount, "EUR")
            )
        a1.rebuild_running_totals()
        a2.rebuild_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=a1, amount=Money(amount / 2, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=a2, amount=Money(-amount / 2, "EUR")
            )
        return a1, a2

    def test_expense_checkpoint_plus_delta(self):
        expense, income = self._make_pair_and_transact(
            Account.TYPES.expense, Account.TYPES.income, 100
        )
        self.assertEqual(expense.simple_balance(), expense._simple_balance_full_sum())
        self.assertEqual(income.simple_balance(), income._simple_balance_full_sum())

    def test_liability_checkpoint_plus_delta(self):
        liability, asset = self._make_pair_and_transact(
            Account.TYPES.liability, Account.TYPES.asset, 100
        )
        self.assertEqual(
            liability.simple_balance(), liability._simple_balance_full_sum()
        )
        self.assertEqual(asset.simple_balance(), asset._simple_balance_full_sum())

    def test_equity_checkpoint_plus_delta(self):
        equity, asset = self._make_pair_and_transact(
            Account.TYPES.equity, Account.TYPES.asset, 100
        )
        self.assertEqual(equity.simple_balance(), equity._simple_balance_full_sum())
        self.assertEqual(asset.simple_balance(), asset._simple_balance_full_sum())

    def test_advance_checkpoint_expense_account(self):
        expense = self.account(type=Account.TYPES.expense)
        income = self.account(type=Account.TYPES.income)
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=expense, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=income, amount=Money(-100, "EUR")
            )
        expense.rebuild_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=expense, amount=Money(30, "EUR")
            )
            Leg.objects.create(
                transaction=txn2, account=income, amount=Money(-30, "EUR")
            )
        expense.advance_checkpoint()
        self.assertEqual(expense.simple_balance(), expense._simple_balance_full_sum())

    def test_advance_checkpoint_liability_account(self):
        liability = self.account(type=Account.TYPES.liability)
        asset = self.account(type=Account.TYPES.asset)
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=liability, amount=Money(-200, "EUR")
            )
            Leg.objects.create(transaction=txn, account=asset, amount=Money(200, "EUR"))
        liability.rebuild_running_totals()
        with db_transaction.atomic():
            txn2 = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn2, account=liability, amount=Money(-50, "EUR")
            )
            Leg.objects.create(transaction=txn2, account=asset, amount=Money(50, "EUR"))
        liability.advance_checkpoint()
        self.assertEqual(
            liability.simple_balance(), liability._simple_balance_full_sum()
        )


class CheckRunningTotalsTests(DataProvider, TestCase):
    def test_check_reports_effective_balance(self):
        account1 = self.account(type=Account.TYPES.income)
        account2 = self.account(type=Account.TYPES.income)
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-10, "EUR")
            )
        account1.rebuild_running_totals()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(5, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-5, "EUR")
            )
        account1.running_totals.update(balance=Money(999, "EUR"))

        faulty = account1._check_running_totals()

        self.assertEqual(faulty, [("EUR", Money(1004, "EUR"), Money(15, "EUR"))])

    def test_check_detects_corrupted_checkpoint(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-100, "EUR")
            )
        account1.rebuild_running_totals()
        rt = account1.running_totals.get(currency="EUR")
        RunningTotal.objects.filter(pk=rt.pk).update(balance=Money(999, "EUR"))

        faulty = account1._check_running_totals()
        self.assertEqual(len(faulty), 1)
        currency, rt_value, correct_value = faulty[0]
        self.assertEqual(currency, "EUR")
        self.assertEqual(rt_value, Money(999, "EUR"))
        self.assertEqual(correct_value, Money(100, "EUR"))

    def test_check_returns_empty_when_correct(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(50, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-50, "EUR")
            )
        account1.rebuild_running_totals()
        self.assertEqual(account1._check_running_totals(), [])

    def test_check_ignores_missing_running_total(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(75, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-75, "EUR")
            )
        faulty = account1._check_running_totals()
        self.assertEqual(faulty, [])

    def test_check_logs_warning_on_corruption(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-100, "EUR")
            )
        account1.rebuild_running_totals()
        rt = account1.running_totals.get(currency="EUR")
        RunningTotal.objects.filter(pk=rt.pk).update(balance=Money(999, "EUR"))

        with self.assertLogs("hordak.models.core", level=logging.WARNING) as cm:
            account1._check_running_totals()
        self.assertTrue(any("Running totals difference" in msg for msg in cm.output))

    def test_check_no_warning_on_missing_total(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(50, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-50, "EUR")
            )
        faulty = account1._check_running_totals()
        self.assertEqual(faulty, [])

    def test_update_running_totals_check_only(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-100, "EUR")
            )
        account1.rebuild_running_totals()
        rt = account1.running_totals.get(currency="EUR")
        RunningTotal.objects.filter(pk=rt.pk).update(balance=Money(999, "EUR"))

        faulty = account1.update_running_totals(check_only=True)
        self.assertEqual(len(faulty), 1)
        # check_only=True should NOT fix the running total
        rt.refresh_from_db()
        self.assertEqual(rt.balance, Money(999, "EUR"))

    def test_update_running_totals_fixes_corruption(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account2, amount=Money(-100, "EUR")
            )
        account1.rebuild_running_totals()
        rt = account1.running_totals.get(currency="EUR")
        RunningTotal.objects.filter(pk=rt.pk).update(balance=Money(999, "EUR"))

        account1.update_running_totals(check_only=False)
        new_rt = (
            account1.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
        )
        self.assertEqual(new_rt.balance, Money(100, "EUR"))


class BulkCheckRunningTotalsTests(DataProvider, TestCase):
    """AccountQuerySet.check_running_totals() against the per-account check."""

    def transfer(self, from_account, to_account, amount):
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(transaction=txn, account=from_account, amount=amount)
            Leg.objects.create(transaction=txn, account=to_account, amount=-amount)

    def assertSameAsPerAccountCheck(self, expected_faulty_accounts):
        per_account = [
            (account, faulty)
            for account in Account.objects.all()
            for faulty in [account.check_running_totals()]
            if faulty
        ]
        bulk = Account.objects.check_running_totals()
        self.assertEqual(bulk, per_account)
        self.assertEqual([account for account, _ in bulk], expected_faulty_accounts)
        return bulk

    def test_correct_totals(self):
        account1 = self.account()
        account2 = self.account()
        self.transfer(account1, account2, Money(10, "EUR"))
        account1.rebuild_running_totals()
        account2.rebuild_running_totals()
        self.transfer(account1, account2, Money(5, "EUR"))

        self.assertSameAsPerAccountCheck([])

    def test_faulty_total_with_delta_legs_and_both_signs(self):
        income = self.account(type=Account.TYPES.income)
        asset = self.account(type=Account.TYPES.asset)
        self.transfer(income, asset, Money(10, "EUR"))
        income.rebuild_running_totals()
        asset.rebuild_running_totals()
        self.transfer(income, asset, Money(5, "EUR"))
        income.running_totals.update(balance=Money(999, "EUR"))
        asset.running_totals.update(balance=Money(7, "EUR"))

        bulk = self.assertSameAsPerAccountCheck([income, asset])
        self.assertEqual(
            bulk,
            [
                (income, [("EUR", Money(1004, "EUR"), Money(15, "EUR"))]),
                (asset, [("EUR", Money(12, "EUR"), Money(15, "EUR"))]),
            ],
        )

    def test_only_the_faulty_currency_is_reported(self):
        account1 = self.account(currencies=["EUR", "USD"])
        account2 = self.account(currencies=["EUR", "USD"])
        self.transfer(account1, account2, Money(10, "EUR"))
        self.transfer(account1, account2, Money(20, "USD"))
        account1.rebuild_running_totals()
        account1.running_totals.filter(currency="USD").update(balance=Money(21, "USD"))

        bulk = self.assertSameAsPerAccountCheck([account1])
        self.assertEqual(
            bulk, [(account1, [("USD", Money(21, "USD"), Money(20, "USD"))])]
        )

    def test_checkpoint_of_a_currency_without_legs(self):
        account1 = self.account(currencies=["EUR", "USD"])
        account2 = self.account()
        self.transfer(account1, account2, Money(10, "EUR"))
        account1.rebuild_running_totals()
        account1.running_totals.filter(currency="USD").update(balance=Money(3, "USD"))

        bulk = self.assertSameAsPerAccountCheck([account1])
        self.assertEqual(
            bulk, [(account1, [("USD", Money(3, "USD"), Money(0, "USD"))])]
        )

    def test_checkpoint_beyond_the_last_leg_is_not_read(self):
        account1 = self.account()
        account2 = self.account()
        self.transfer(account1, account2, Money(10, "EUR"))
        account1.rebuild_running_totals()
        RunningTotal.objects.create(
            account=account1,
            currency="EUR",
            balance=Money(999, "EUR"),
            includes_leg_id=Leg.objects.order_by("-id").first().id + 100,
        )

        self.assertSameAsPerAccountCheck([])

    def test_faulty_checkpoint_behind_one_beyond_the_last_leg(self):
        account1 = self.account()
        account2 = self.account()
        self.transfer(account1, account2, Money(10, "EUR"))
        account1.rebuild_running_totals()
        account1.running_totals.update(balance=Money(11, "EUR"))
        RunningTotal.objects.create(
            account=account1,
            currency="EUR",
            balance=Money(10, "EUR"),
            includes_leg_id=Leg.objects.order_by("-id").first().id + 100,
        )

        self.assertSameAsPerAccountCheck([account1])

    def test_checkpoint_newer_than_the_older_faulty_one_wins(self):
        account1 = self.account()
        account2 = self.account()
        self.transfer(account1, account2, Money(10, "EUR"))
        account1.rebuild_running_totals()
        account1.running_totals.update(balance=Money(11, "EUR"))
        self.transfer(account1, account2, Money(5, "EUR"))
        account1.rebuild_running_totals(keep_history=True)

        self.assertSameAsPerAccountCheck([])

    def test_account_without_legs(self):
        account1 = self.account()
        account2 = self.account()
        RunningTotal.objects.create(
            account=account1,
            currency="EUR",
            balance=Money(5, "EUR"),
            includes_leg_id=0,
        )
        RunningTotal.objects.create(
            account=account2,
            currency="EUR",
            balance=Money(5, "EUR"),
            includes_leg_id=1,
        )

        self.assertSameAsPerAccountCheck([account1])

    def test_correct_checkpoints_sharing_the_newest_leg_id(self):
        account1 = self.account()
        account2 = self.account()
        self.transfer(account1, account2, Money(10, "EUR"))
        account1.rebuild_running_totals()
        account1.rebuild_running_totals(keep_history=True)

        self.assertEqual(account1.running_totals.filter(currency="EUR").count(), 2)
        self.assertSameAsPerAccountCheck([])

    def test_only_accounts_of_the_queryset_are_reported(self):
        account1 = self.account()
        account2 = self.account()
        self.transfer(account1, account2, Money(10, "EUR"))
        account1.rebuild_running_totals()
        account2.rebuild_running_totals()
        RunningTotal.objects.update(balance=Money(1, "EUR"))

        bulk = Account.objects.filter(pk=account2.pk).check_running_totals()

        self.assertEqual(bulk, [(account2, account2.check_running_totals())])

    def test_query_count_does_not_grow_with_accounts(self):
        def check_queries(account_pairs):
            for _ in range(account_pairs):
                account1 = self.account()
                account2 = self.account()
                self.transfer(account1, account2, Money(10, "EUR"))
                account1.rebuild_running_totals()
                account2.rebuild_running_totals()
            with CaptureQueriesContext(connection) as queries:
                self.assertEqual(Account.objects.check_running_totals(), [])
            return len(queries)

        self.assertEqual(check_queries(1), check_queries(5))


class LatestCheckpointsTests(DataProvider, TestCase):
    def _checkpoint(self, account, currency, includes_leg_id):
        return RunningTotal.objects.create(
            account=account,
            currency=currency,
            balance=Money(includes_leg_id, currency),
            includes_leg_id=includes_leg_id,
        )

    def test_read_does_not_grow_with_checkpoint_history(self):
        account = self.account(currencies=["EUR", "USD"])
        RunningTotal.objects.bulk_create(
            RunningTotal(
                account=account,
                currency=currency,
                balance=Money(leg_id, currency),
                includes_leg_id=leg_id,
            )
            for currency in ("EUR", "USD")
            for leg_id in range(1, 31)
        )

        for as_of_leg_id in (None, 30):
            with self.subTest(as_of_leg_id=as_of_leg_id):
                with patch.object(
                    RunningTotal, "from_db", wraps=RunningTotal.from_db
                ) as from_db, CaptureQueriesContext(connection) as queries:
                    checkpoints = account._running_total_latest_checkpoints(
                        as_of_leg_id=as_of_leg_id
                    )

                self.assertEqual(
                    {
                        currency: running_total.includes_leg_id
                        for currency, running_total in checkpoints.items()
                    },
                    {"EUR": 30, "USD": 30},
                )
                # Checkpoints are appended forever: the read must fetch one row
                # per currency, not the account's whole history (60 rows here).
                self.assertEqual(from_db.call_count, 2)
                self.assertEqual(len(queries), 3)

    def test_simple_balance_reads_one_checkpoint_per_currency(self):
        account = self.account(currencies=["EUR", "USD"])
        other = self.account(currencies=["EUR", "USD"])

        def transfer(amount, currency):
            with db_transaction.atomic():
                txn = Transaction.objects.create()
                Leg.objects.create(
                    transaction=txn, account=account, amount=Money(amount, currency)
                )
                Leg.objects.create(
                    transaction=txn, account=other, amount=Money(-amount, currency)
                )

        for amount in range(1, 21):
            transfer(amount, "EUR")
            transfer(amount * 2, "USD")
            account.advance_checkpoint()
        transfer(7, "EUR")
        transfer(9, "USD")
        self.assertGreaterEqual(account.running_totals.count(), 40)

        with patch.object(
            RunningTotal, "from_db", wraps=RunningTotal.from_db
        ) as from_db:
            balance = account.simple_balance()

        self.assertEqual(balance, account._simple_balance_full_sum())
        self.assertEqual(
            sorted((str(m.currency), m.amount) for m in balance.monies()),
            sorted(
                (str(m.currency), m.amount)
                for m in (
                    Balance([Money(217, "EUR"), Money(429, "USD")]) * account.sign
                ).monies()
            ),
        )
        self.assertEqual(from_db.call_count, 2)

    def test_returns_the_newest_checkpoint_of_each_currency(self):
        account = self.account(currencies=["EUR", "USD"])
        other = self.account(currencies=["EUR", "GBP"])
        self._checkpoint(account, "EUR", 10)
        newest_eur = self._checkpoint(account, "EUR", 30)
        self._checkpoint(account, "EUR", 20)
        newest_usd = self._checkpoint(account, "USD", 20)
        self._checkpoint(account, "USD", 5)
        self._checkpoint(other, "EUR", 40)
        self._checkpoint(other, "GBP", 40)

        self.assertEqual(
            account._running_total_latest_checkpoints(),
            {"EUR": newest_eur, "USD": newest_usd},
        )

    def test_returns_a_currency_the_account_no_longer_lists(self):
        account = self.account(currencies=["EUR"])
        eur = self._checkpoint(account, "EUR", 10)
        usd = self._checkpoint(account, "USD", 10)

        self.assertEqual(
            account._running_total_latest_checkpoints(), {"EUR": eur, "USD": usd}
        )

    def test_as_of_leg_id_returns_the_newest_checkpoint_up_to_it(self):
        account = self.account()
        older = self._checkpoint(account, "EUR", 10)
        newer = self._checkpoint(account, "EUR", 20)

        self.assertEqual(
            account._running_total_latest_checkpoints(as_of_leg_id=15),
            {"EUR": older},
        )
        self.assertEqual(
            account._running_total_latest_checkpoints(as_of_leg_id=20),
            {"EUR": newer},
        )

    def test_as_of_leg_id_applies_to_each_currency(self):
        account = self.account(currencies=["EUR", "USD"])
        self._checkpoint(account, "EUR", 20)
        usd = self._checkpoint(account, "USD", 10)
        self._checkpoint(account, "USD", 20)

        self.assertEqual(
            account._running_total_latest_checkpoints(as_of_leg_id=15), {"USD": usd}
        )

    def test_as_of_leg_id_older_than_every_checkpoint_returns_nothing(self):
        account = self.account()
        self._checkpoint(account, "EUR", 10)

        self.assertEqual(account._running_total_latest_checkpoints(as_of_leg_id=9), {})

    def test_no_checkpoints_returns_nothing(self):
        account = self.account()

        self.assertEqual(account._running_total_latest_checkpoints(), {})


class SafeCutoffBackendTests(DataProvider, TestCase):
    def test_non_postgresql_backends_fall_back_to_the_unguarded_cutoff(self):
        account = self.account()
        other = self.account()
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account, amount=Money(5, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=other, amount=Money(-5, "EUR")
            )

        with patch.object(
            type(connections[DEFAULT_DB_ALIAS]), "vendor", "mysql"
        ), CaptureQueriesContext(connection) as queries, self.assertLogs(
            "hordak.models.core", level="WARNING"
        ) as logs:
            cutoff = account._running_total_safe_cutoff()

        self.assertEqual(cutoff, account._running_total_current_leg_id())
        self.assertFalse(any("pg_locks" in q["sql"] for q in queries.captured_queries))
        self.assertIn("unguarded on mysql", logs.output[0])


@unittest.skipUnless(
    connection.vendor == "postgresql",
    "the in-flight-writer guard exists only on PostgreSQL; other backends fall back to the unguarded cutoff",
)
class UncommittedLegCutoffTests(DataProvider, TransactionTestCase):
    """A checkpoint must never claim to include a leg it could not see.

    A transaction holding *lower* leg ids can commit after a checkpoint is
    written; because every checkpoint builds on the previous balance, the
    omitted legs would be excluded from every later balance permanently, as
    a constant offset. select_for_update() does not protect against this
    (deferred foreign keys mean inserters take no account lock until
    commit) and bulk_create sends no signals. Observed twice in production
    as a constant offset on one hot account, created by a nightly batch
    job's insert bursts.
    """

    def _post(self, account_from, account_to, amount):
        with db_transaction.atomic():
            txn = Transaction.objects.create()
            Leg.objects.create(
                transaction=txn, account=account_from, amount=Money(amount, "EUR")
            )
            Leg.objects.create(
                transaction=txn, account=account_to, amount=Money(-amount, "EUR")
            )

    def _bulk_post(self, account_from, account_to, amount):
        txn = Transaction.objects.create()
        Leg.objects.bulk_create(
            [
                Leg(transaction=txn, account=account_from, amount=Money(amount, "EUR")),
                Leg(transaction=txn, account=account_to, amount=Money(-amount, "EUR")),
            ]
        )

    def _run(self, *workers):
        threads = [threading.Thread(target=worker) for worker in workers]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertFalse(
            any(thread.is_alive() for thread in threads),
            "workers did not finish -- likely deadlocked",
        )

    def _straggler(self, account_from, account_to, inserted, release):
        def worker():
            try:
                with db_transaction.atomic():
                    self._bulk_post(account_from, account_to, 5)
                    inserted.set()
                    release.wait(timeout=30)
            finally:
                inserted.set()
                connection.close()

        return worker

    @override_settings(HORDAK_CHECKPOINT_THRESHOLD=2)
    def test_advance_does_not_skip_an_uncommitted_bulk_create(self):
        account = self.account()
        offset = self.account()
        self._post(account, offset, 10)
        account.rebuild_running_totals()

        inserted = threading.Event()
        advanced = threading.Event()

        def advancer():
            try:
                inserted.wait(timeout=30)
                for _ in range(4):
                    self._post(account, offset, 1)
            finally:
                advanced.set()
                connection.close()

        self._run(self._straggler(account, offset, inserted, advanced), advancer)

        self.assertEqual(account.check_running_totals(), [])
        expected = (10 + 5 + 4) * account.sign
        self.assertEqual(account.simple_balance(), Balance([Money(expected, "EUR")]))

    @override_settings(HORDAK_CHECKPOINT_THRESHOLD=0)
    def test_rebuild_does_not_skip_an_uncommitted_bulk_create(self):
        account = self.account()
        offset = self.account()
        self._post(account, offset, 10)
        account.rebuild_running_totals()

        inserted = threading.Event()
        committed = threading.Event()
        rebuilt = threading.Event()

        def higher_committer():
            try:
                inserted.wait(timeout=30)
                self._post(account, offset, 1)
            finally:
                committed.set()
                connection.close()

        def rebuilder():
            try:
                committed.wait(timeout=30)
                account.rebuild_running_totals()
            finally:
                rebuilt.set()
                connection.close()

        self._run(
            self._straggler(account, offset, inserted, rebuilt),
            higher_committer,
            rebuilder,
        )

        self.assertEqual(account.check_running_totals(), [])
        expected = (10 + 5 + 1) * account.sign
        self.assertEqual(account.simple_balance(), Balance([Money(expected, "EUR")]))

    def test_rebuild_skips_and_reports_while_a_leg_writer_is_active(self):
        account = self.account()
        offset = self.account()
        self._post(account, offset, 10)

        inserted = threading.Event()
        release = threading.Event()
        worker = self._straggler(account, offset, inserted, release)
        thread = threading.Thread(target=worker)
        thread.start()
        self.assertTrue(inserted.wait(timeout=30))
        try:
            ran = account.rebuild_running_totals()
        finally:
            release.set()
            thread.join(timeout=30)
        self.assertFalse(thread.is_alive())

        self.assertFalse(ran)
        self.assertEqual(account.running_totals.count(), 0)
        self.assertTrue(account.rebuild_running_totals())
        self.assertEqual(account.running_totals.count(), 1)
