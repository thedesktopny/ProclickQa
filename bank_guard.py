"""No sending money (Dec 31 2026) - the CMS side of it, on its own.

For customers who asked for it, the agents' extension blocks the send-money buttons on bank websites until the
customer presses 1. The list and the decision live in the vault; the CMS says which customer the agent is working
on, which phones belong to that customer, and gives managers the switch on the customer's page.
Nothing else uses this file: if it fails to load, the CMS runs without it."""
import os

from flask import jsonify, request


def setup(s):
    """s = server.py itself."""
    app = s.app

    def work_account():
        """The customer this agent has open now, or worked on in the last 2 hours."""
        import cms_db
        emp = int((s._who() or {}).get('employee_id') or 0)
        if not emp:
            return 0
        conn = cms_db._connect(); cu = conn.cursor()
        try:
            cu.execute("""SELECT TOP 1 AccountId FROM AccountWork
                          WHERE EmployeeId = %s AND StartTime >= DATEADD(hour, -12, GETDATE())
                            AND (EndTime IS NULL OR EndTime >= DATEADD(hour, -2, GETDATE()))
                          ORDER BY CASE WHEN EndTime IS NULL THEN 0 ELSE 1 END, StartTime DESC""", (emp,))
            r = cu.fetchone()
            return int(r[0] or 0) if r else 0
        finally:
            conn.close()

    def ask(path, body):
        return s._vault_call('POST', path, dict(body, agent=(s._who() or {}).get('name')), timeout=50)

    def applies():
        """While testing, only managers and admins are blocked. BANK_SCOPE=all (Azure) = agents too."""
        return (os.getenv('BANK_SCOPE') or 'managers').strip().lower() == 'all' or s._is_mgr()

    def host():
        return str(((request.get_json(silent=True) or {}) if request.method == 'POST' else request.args).get('host') or '')[:200]

    @app.route('/api/bank/state', methods=['GET'])
    @s.portal_or_manager
    def bank_state():
        try:
            st = ask('/api/cms/bank/state', {'host': host(), 'work_account': work_account()})
            return jsonify(dict(st, on=bool(st.get('on')) and applies()))
        except Exception as e:
            return jsonify({'error': str(e)[:200]}), 400

    @app.route('/api/bank/ask', methods=['POST'])
    @s.portal_or_manager
    def bank_ask():
        try:
            st = ask('/api/cms/bank/state', {'host': host(), 'work_account': work_account()})
            aid = int(st.get('account_id') or 0)
            if not st.get('on') or not applies():
                return jsonify({'allowed': True, 'account_id': aid, 'minutes': 15})
            main, allowed = s._lock_numbers(aid)
            return jsonify(ask('/api/cms/bank/ask', {
                'host': host(), 'work_account': aid, 'extension': s._my_extension(), 'phones': s._account_phones(aid), 'main': main,
                'allowed': allowed, 'manager': s._is_mgr(), 'override': (request.get_json(silent=True) or {}).get('override') is True}))
        except Exception as e:
            return jsonify({'error': str(e)[:200]}), 400

    @app.route('/api/bank/log', methods=['POST'])
    @s.portal_or_manager
    def bank_log():
        d = request.get_json(silent=True) or {}
        try:
            return jsonify(ask('/api/cms/bank/log', {'host': host(), 'work_account': work_account(), 'what': str(d.get('what') or '')[:30],
                                                     'label': str(d.get('label') or '')[:80], 'path': str(d.get('path') or '')[:120]}))
        except Exception as e:
            return jsonify({'error': str(e)[:200]}), 400

    @app.route('/api/customers/<int:account_id>/bank-guard', methods=['GET'])
    @s.portal_or_manager
    def bank_switch_read(account_id):
        try:
            return jsonify(dict(s._vault_call('GET', '/api/cms/bank/switch', params={'account_id': account_id}, timeout=8), manager=s._is_mgr(),
                                testing=(os.getenv('BANK_SCOPE') or 'managers').strip().lower() != 'all'))
        except Exception as e:
            return jsonify({'error': str(e)[:200]}), 400

    @app.route('/api/customers/<int:account_id>/bank-guard', methods=['POST'])
    @s.portal_manager_only
    def bank_switch_set(account_id):
        try:
            return jsonify(dict(ask('/api/cms/bank/switch', {'account_id': account_id, 'on': (request.get_json(silent=True) or {}).get('on') is True}), manager=True,
                                testing=(os.getenv('BANK_SCOPE') or 'managers').strip().lower() != 'all'))
        except Exception as e:
            return jsonify({'error': str(e)[:200]}), 400
