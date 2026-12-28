from django.core import mail
from django.core.management import CommandError, call_command
from django.db import transaction as db_transaction
from django.db.models import Max
from django.test import override_settings
from django.test.testcases import TestCase
from django.test.testcases import TransactionTestCase as DbTransactionTestCase
from django.utils.translation import activate, get_language, to_locale
from moneyed.classes import Money

from hordak.models import Account, Leg, RunningTotal, Transaction
from hordak.tests.utils import DataProvider
from hordak.utilities.currency import Balance


class CreateChartOfAccountsTestCase(TestCase):
    def test_simple(self):
        call_command("create_chart_of_accounts", *["--currency", "USD"])
        self.assertGreater(Account.objects.count(), 10)
        account = Account.objects.all()[0]
        self.assertEqual(account.currencies, ["USD"])

    def test_multi_currency(self):
        call_command("create_chart_of_accounts", *["--currency", "USD", "EUR"])
        self.assertGreater(Account.objects.count(), 10)
        account = Account.objects.all()[0]
        self.assertEqual(account.currencies, ["USD", "EUR"])


@override_settings(ADMINS=[("Admin", "foo@bar.cz")])
class RecalculateRunningTotalsTestCase(DataProvider, DbTransactionTestCase):
    def setUp(self):
        super().setUp()
        self._orig_locale = to_locale(get_language())
        activate("en-US")

    def tearDown(self):
        activate(self._orig_locale)
        super().tearDown()

    def test_simple(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-100, "EUR")
            )

        RunningTotal.objects.all().delete()

        call_command("recalculate_running_totals")
        account1.refresh_from_db()
        account2.refresh_from_db()
        rt1 = (
            account1.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
        )
        rt2 = (
            account2.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
        )
        self.assertEqual(rt1.balance, Money(100, "EUR"))
        self.assertEqual(rt2.balance, Money(-100, "EUR"))
        max1 = Leg.objects.filter(account=account1).aggregate(m=Max("id"))["m"]
        max2 = Leg.objects.filter(account=account2).aggregate(m=Max("id"))["m"]
        self.assertEqual(rt1.includes_leg_id, max1)
        self.assertEqual(rt2.includes_leg_id, max2)

    def test_multi_currency(self):
        account1 = self.account(currencies=["EUR", "USD"])
        account2 = self.account(currencies=["EUR", "USD"])
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-100, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(100, "USD")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-100, "USD")
            )

        RunningTotal.objects.all().delete()

        call_command("recalculate_running_totals")
        account1.refresh_from_db()
        account2.refresh_from_db()
        self.assertEqual(
            account1.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
            .balance,
            Money(100, "EUR"),
        )
        self.assertEqual(
            account2.running_totals.filter(currency="EUR")
            .order_by("-includes_leg_id")
            .first()
            .balance,
            Money(-100, "EUR"),
        )
        self.assertEqual(
            account1.running_totals.filter(currency="USD")
            .order_by("-includes_leg_id")
            .first()
            .balance,
            Money(100, "USD"),
        )
        self.assertEqual(
            account2.running_totals.filter(currency="USD")
            .order_by("-includes_leg_id")
            .first()
            .balance,
            Money(-100, "USD"),
        )

    def test_check_mismatch(self):
        """
        The check option should return a non-zero exit code if the running totals
        are incorrect.
        """
        account1 = self.account()
        account2 = self.account()
        account1.update_running_totals()
        account2.update_running_totals()
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-100, "EUR")
            )

        running_total = account1.running_totals.order_by("-includes_leg_id").first()
        running_total.balance = Money(200, "EUR")
        running_total.save()

        with self.assertRaises(CommandError) as raised:
            call_command("recalculate_running_totals", *["--check"])
        ret_val = str(raised.exception)
        self.assertIn("Running totals are INCORRECT", ret_val)
        self.assertIn("Account Account 1 has faulty running total for EUR", ret_val)
        self.assertRegex(ret_val, r"100")
        self.assertIn("effective", ret_val)

    def test_check_reports_effective_balance(self):
        account1 = self.account(type=Account.TYPES.income)
        account2 = self.account(type=Account.TYPES.income)
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-10, "EUR")
            )
        account1.rebuild_running_totals()
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(5, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-5, "EUR")
            )
        account1.running_totals.update(balance=Money(999, "EUR"))

        with self.assertRaises(CommandError) as raised:
            call_command("recalculate_running_totals", "--check")
        ret_val = str(raised.exception)

        self.assertIn("Account Account 1 has faulty running total for EUR", ret_val)
        self.assertIn("effective", ret_val)
        self.assertIn("should be", ret_val)

    def test_check_mismatch_message_lists_every_faulty_currency(self):
        account1 = self.account(currencies=["EUR", "USD"])
        account2 = self.account(type=Account.TYPES.asset, currencies=["EUR", "USD"])
        account3 = self.account(currencies=["EUR", "USD"])
        for currency in ("EUR", "USD"):
            with db_transaction.atomic():
                transaction = Transaction.objects.create()
                Leg.objects.create(
                    transaction=transaction,
                    account=account1,
                    amount=Money(100, currency),
                )
                Leg.objects.create(
                    transaction=transaction,
                    account=account2,
                    amount=Money(-100, currency),
                )
        call_command("recalculate_running_totals")
        account1.running_totals.filter(currency="USD").update(balance=Money(90, "USD"))
        account2.running_totals.update(balance=Money(1, "EUR"))
        account2.running_totals.filter(currency="USD").update(balance=Money(1, "USD"))
        account3.running_totals.create(
            currency="EUR", balance=Money(5, "EUR"), includes_leg_id=0
        )

        with self.assertRaises(CommandError) as raised:
            call_command("recalculate_running_totals", "--check")

        old_command_lines = [
            f"Account {account.name} has faulty running total for {currency} "
            f"(effective {effective_value}, should be {correct_value})"
            for account in Account.objects.filter(pk__in=Leg.objects.values("account"))
            for currency, effective_value, correct_value in (
                account.check_running_totals()
            )
        ]
        self.assertEqual(
            str(raised.exception),
            "Running totals are INCORRECT: \n\n" + "\n".join(old_command_lines),
        )
        self.assertEqual(
            [line.split(" (")[0] for line in old_command_lines],
            [
                "Account Account 1 has faulty running total for USD",
                "Account Account 2 has faulty running total for EUR",
                "Account Account 2 has faulty running total for USD",
            ],
        )

    def test_rebuild_does_not_report_incorrect(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-100, "EUR")
            )

        ret_val = call_command("recalculate_running_totals")

        self.assertNotIn("INCORRECT", ret_val)
        self.assertIn("Rebuilt running total checkpoints for 2 accounts.", ret_val)

    def test_mail_admins(self):
        """
        The mail-admins option should send an email if the running totals are
        incorrect.
        """
        account1 = self.account()
        account2 = self.account()
        account1.update_running_totals()
        account2.update_running_totals()
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(100, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-100, "EUR")
            )

        running_total = account1.running_totals.order_by("-includes_leg_id").first()
        running_total.balance = Money(200, "EUR")
        running_total.save()

        with self.assertRaises(CommandError) as raised:
            call_command("recalculate_running_totals", *["--check", "--mail-admins"])
        ret_val = str(raised.exception)
        self.assertIn("Running totals are INCORRECT", ret_val)
        self.assertIn("Account Account 1 has faulty running total for EUR", ret_val)
        self.assertEqual(len(mail.outbox), 1)
        self.assertEqual(
            mail.outbox[0].subject, "[Django] Running totals are incorrect"
        )
        self.assertIn(
            "Running totals are incorrect for some accounts", mail.outbox[0].body
        )
        self.assertIn(
            "Account Account 1 has faulty running total for EUR", mail.outbox[0].body
        )

    def test_keep_history_appends_checkpoints(self):
        account1 = self.account()
        account2 = self.account()
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(10, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-10, "EUR")
            )
        RunningTotal.objects.all().delete()
        call_command("recalculate_running_totals")
        self.assertEqual(account1.running_totals.filter(currency="EUR").count(), 1)
        with db_transaction.atomic():
            transaction = Transaction.objects.create()
            Leg.objects.create(
                transaction=transaction, account=account1, amount=Money(5, "EUR")
            )
            Leg.objects.create(
                transaction=transaction, account=account2, amount=Money(-5, "EUR")
            )
        call_command("recalculate_running_totals", "--keep-history")
        self.assertEqual(account1.running_totals.filter(currency="EUR").count(), 2)
        self.assertEqual(account1.simple_balance(), Balance([Money(15, "EUR")]))
