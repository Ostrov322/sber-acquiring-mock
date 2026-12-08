"""Neutral HTML templates for hosted payment page, 3DS challenge, and inspector dashboard."""

from __future__ import annotations

import html

from .cards import PUBLIC_TEST_CARDS
from .models import STATE_NAMES, OrderState, OrderStatusCode

_BASE_CSS = """
:root {
  --bg: #0b0d12;
  --card: #131722;
  --border: #252b3b;
  --text: #eef1f7;
  --muted: #8b95ad;
  --accent: #3b82f6;
  --success: #10b981;
  --warn: #f59e0b;
  --danger: #ef4444;
}
* { box-sizing: border-box; }
body {
  margin: 0;
  font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
  background: var(--bg);
  color: var(--text);
  line-height: 1.5;
}
a { color: #60a5fa; }
.wrap { max-width: 680px; margin: 40px auto; padding: 0 16px; }
.card {
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 24px;
}
h1, h2 { margin: 0 0 8px; font-weight: 600; }
.muted { color: var(--muted); font-size: 13px; }
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
label { display: block; font-size: 12px; color: var(--muted); margin-bottom: 4px; }
input {
  width: 100%; padding: 9px 11px; border-radius: 8px; border: 1px solid var(--border);
  background: #0d1018; color: var(--text); font-size: 14px;
}
.field { margin-bottom: 14px; }
.btn {
  display: inline-flex; align-items: center; justify-content: center; gap: 6px;
  border-radius: 8px; border: 1px solid var(--border); padding: 9px 14px;
  font-size: 13px; font-weight: 500; cursor: pointer; background: #1c2231; color: var(--text);
}
.btn-primary { background: var(--accent); border-color: var(--accent); color: #fff; }
.btn-danger { background: rgba(239, 68, 68, 0.14); border-color: rgba(239, 68, 68, 0.4); color: #fca5a5; }
.btn:hover { opacity: 0.92; }
.chips { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 10px; }
.chip {
  font-size: 12px; padding: 6px 9px; border-radius: 7px; border: 1px solid var(--border);
  background: #0d1018; color: var(--text); cursor: pointer; text-align: left;
}
.chip:hover { border-color: var(--accent); }
.alert {
  padding: 10px 12px; border-radius: 8px; font-size: 13px; margin-bottom: 14px;
  background: rgba(239, 68, 68, 0.12); border: 1px solid rgba(239, 68, 68, 0.35); color: #fca5a5;
}
.summary {
  display: flex; justify-content: space-between; align-items: baseline;
  border-bottom: 1px solid var(--border); padding-bottom: 14px; margin-bottom: 18px;
}
.amount { font-size: 22px; font-weight: 700; font-variant-numeric: tabular-nums; }
.disclaimer { margin-top: 16px; font-size: 12px; color: var(--muted); text-align: center; }
"""


def _format_amount_rub(minor_units: int, currency: str) -> str:
    label = "RUB" if currency in ("643", "810", "RUB") else html.escape(currency)
    return f"{minor_units / 100:,.2f} {label}".replace(",", " ")


def render_payment_page(order: OrderState, error: str | None = None) -> str:
    chips_html = []
    for card in PUBLIC_TEST_CARDS.values():
        mm_yy = f"{card.expiry_yyyymm[4:]}/{card.expiry_yyyymm[2:4]}"
        chips_html.append(
            f'<button type="button" class="chip" onclick="fillCard(\'{card.pan}\', \'{mm_yy}\', \'{card.cvc}\')">'
            f'<strong>{html.escape(card.payment_system)}</strong> · {html.escape(card.pan[-4:])}<br>'
            f'<span class="muted">{html.escape(card.label)}</span></button>'
        )

    error_box = f'<div class="alert">{html.escape(error)}</div>' if error else ""
    resume_box = ""
    if order.status == OrderStatusCode.ACS_PENDING:
        resume_box = (
            '<div class="alert" style="background:rgba(59,130,246,0.12);border-color:rgba(59,130,246,0.35);color:#bfdbfe;">'
            '3-D Secure challenge is already in progress for this order. '
            f'<a href="/pp/3ds?orderId={html.escape(order.order_id)}"><strong>Resume 3-D Secure Verification &rarr;</strong></a>'
            "</div>"
        )
    state_name = html.escape(STATE_NAMES.get(order.status, "CREATED"))

    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Local Acquiring Sandbox — Checkout</title>
  <style>{_BASE_CSS}</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="summary">
        <div>
          <h1>Sandbox Checkout</h1>
          <div class="muted">Order #{html.escape(order.order_number)} · Status: {state_name}</div>
          {f'<div class="muted">{html.escape(order.description)}</div>' if order.description else ''}
        </div>
        <div class="amount">{_format_amount_rub(order.amount, order.currency)}</div>
      </div>
      {error_box}
      {resume_box}
      <form method="post" action="/pp/submit">
        <input type="hidden" name="orderId" value="{html.escape(order.order_id)}" />
        <div class="field">
          <label for="pan">Card Number (PAN)</label>
          <input id="pan" name="pan" autocomplete="off" placeholder="2202 2050 0001 2424" required />
        </div>
        <div class="row">
          <div class="field">
            <label for="expiration">Expiry (MM/YY or YYYYMM)</label>
            <input id="expiration" name="expiration" autocomplete="off" placeholder="05/35" required />
          </div>
          <div class="field">
            <label for="cvc">CVC / CVV</label>
            <input id="cvc" name="cvc" autocomplete="off" placeholder="669" required />
          </div>
        </div>
        <div class="field">
          <label for="cardholder">Cardholder Name (optional)</label>
          <input id="cardholder" name="cardholder" autocomplete="off" placeholder="TEST CARDHOLDER" />
        </div>
        <div style="display:flex; gap:10px; flex-wrap:wrap; margin-top:8px;">
          <button type="submit" name="action" value="pay" class="btn btn-primary">Pay {_format_amount_rub(order.amount, order.currency)}</button>
          <button type="submit" name="action" value="decline" formnovalidate class="btn btn-danger">Simulate Decline</button>
        </div>
      </form>
      <div style="margin-top:22px; padding-top:16px; border-top:1px solid var(--border);">
        <div class="muted" style="margin-bottom:6px;">Public Gateway Test Cards (click to autofill):</div>
        <div class="chips">{''.join(chips_html)}</div>
      </div>
    </div>
    <p class="disclaimer">
      Unofficial clean-room local acquiring sandbox for development &amp; CI. Never enter real card numbers.
    </p>
  </div>
  <script>
    function fillCard(pan, exp, cvc) {{
      document.getElementById('pan').value = pan;
      document.getElementById('expiration').value = exp;
      document.getElementById('cvc').value = cvc;
    }}
  </script>
</body>
</html>"""


def render_3ds_page(order: OrderState, error: str | None = None) -> str:
    error_box = f'<div class="alert">{html.escape(error)}</div>' if error else ""
    expected_code = html.escape(order.pending_3ds_code or "111111")
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Local Acquiring Sandbox — 3-D Secure Challenge</title>
  <style>{_BASE_CSS}</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="summary">
        <div>
          <h1>3-D Secure Verification</h1>
          <div class="muted">Card {html.escape(order.masked_pan or '****')} · Order #{html.escape(order.order_number)}</div>
        </div>
        <div class="amount">{_format_amount_rub(order.amount, order.currency)}</div>
      </div>
      {error_box}
      <p class="muted" style="margin-top:0;">Enter the simulated ACS OTP code (default public test code: <strong>{expected_code}</strong>).</p>
      <form method="post" action="/pp/3ds/submit">
        <input type="hidden" name="orderId" value="{html.escape(order.order_id)}" />
        <div class="field">
          <label for="otp">One-Time Password</label>
          <input id="otp" name="otp" value="{expected_code}" autocomplete="off" required />
        </div>
        <div style="display:flex; gap:10px; flex-wrap:wrap;">
          <button type="submit" name="action" value="confirm" class="btn btn-primary">Confirm 3DS</button>
          <button type="submit" name="action" value="cancel" formnovalidate class="btn btn-danger">Cancel Auth</button>
        </div>
      </form>
    </div>
    <p class="disclaimer">Unofficial clean-room local acquiring sandbox for development &amp; CI.</p>
  </div>
</body>
</html>"""


def render_inspector_page() -> str:
    return """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>sber-acquiring-mock — Gateway Inspector</title>
  <style>
    :root {
      --bg: #090b10; --card: #111520; --border: #222938;
      --text: #edf1f7; --muted: #8b95ad; --accent: #3b82f6;
      --ok: #10b981; --warn: #f59e0b; --err: #ef4444;
    }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); font-size: 14px; }
    header { display: flex; justify-content: space-between; align-items: center; padding: 14px 22px; border-bottom: 1px solid var(--border); background: var(--card); }
    .wrap { max-width: 1200px; margin: 22px auto; padding: 0 18px; display: grid; gap: 18px; }
    .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; }
    .stat, .panel { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px 16px; }
    .stat-label { font-size: 12px; color: var(--muted); }
    .stat-val { font-size: 22px; font-weight: 700; margin-top: 4px; font-variant-numeric: tabular-nums; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { text-align: left; padding: 9px 10px; border-top: 1px solid var(--border); vertical-align: top; }
    th { border-top: none; color: var(--muted); font-weight: 500; font-size: 12px; }
    .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; border: 1px solid var(--border); }
    .b-ok { color: #34d399; border-color: rgba(16,185,129,0.4); background: rgba(16,185,129,0.1); }
    .b-warn { color: #fbbf24; border-color: rgba(245,158,11,0.4); background: rgba(245,158,11,0.1); }
    .b-err { color: #f87171; border-color: rgba(239,68,68,0.4); background: rgba(239,68,68,0.1); }
    .btn { padding: 5px 10px; border-radius: 6px; border: 1px solid var(--border); background: #1a2130; color: var(--text); cursor: pointer; font-size: 12px; }
    .btn:hover { border-color: var(--accent); }
    .btn-danger { border-color: rgba(239,68,68,0.4); color: #fca5a5; }
    code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }
    a { color: #60a5fa; text-decoration: none; }
    a:hover { text-decoration: underline; }
    .actions { display: flex; gap: 6px; flex-wrap: wrap; }
  </style>
</head>
<body>
  <header>
    <div>
      <strong>sber-acquiring-mock</strong>
      <span style="color:var(--muted); margin-left:8px; font-size:12px;">Clean-room local acquiring gateway inspector</span>
    </div>
    <div class="actions">
      <button class="btn" onclick="refresh()">Refresh</button>
      <button class="btn btn-danger" onclick="resetAll()">Reset State</button>
    </div>
  </header>

  <main class="wrap">
    <section class="stats" id="stats"></section>

    <section class="panel">
      <h2 style="margin:0 0 10px; font-size:15px;">Orders</h2>
      <div style="overflow-x:auto;">
        <table>
          <thead><tr><th>Order</th><th>Merchant</th><th>State</th><th>Amounts (minor)</th><th>Card / Binding</th><th>Operations</th><th>Actions</th></tr></thead>
          <tbody id="orders-body"></tbody>
        </table>
      </div>
    </section>

    <section class="panel">
      <h2 style="margin:0 0 10px; font-size:15px;">Card Bindings</h2>
      <div style="overflow-x:auto;">
        <table>
          <thead><tr><th>Binding ID</th><th>Merchant / Client</th><th>Card</th><th>Status</th></tr></thead>
          <tbody id="bindings-body"></tbody>
        </table>
      </div>
    </section>

    <section class="panel">
      <h2 style="margin:0 0 10px; font-size:15px;">Webhook Callback Deliveries</h2>
      <div style="overflow-x:auto;">
        <table>
          <thead><tr><th>Operation</th><th>Target URL</th><th>Status</th><th>Attempts / Checksum</th><th>Action</th></tr></thead>
          <tbody id="callbacks-body"></tbody>
        </table>
      </div>
    </section>
  </main>

  <script>
    function esc(v) {
      return String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    }
    function badgeClass(state) {
      if (state === 'DEPOSITED' || state === 'APPROVED' || state === 'ACTIVE') return 'b-ok';
      if (state === 'DECLINED' || state === 'REVERSED' || state === 'INACTIVE') return 'b-err';
      return 'b-warn';
    }
    async function post(url) {
      await fetch(url, { method: 'POST' });
      await refresh();
    }
    async function resetAll() {
      if (!confirm('Clear all orders, bindings, and callback deliveries?')) return;
      await post('/_mock/reset');
    }
    async function refresh() {
      const [stateRes, cbRes] = await Promise.all([fetch('/_mock/state'), fetch('/_mock/callbacks')]);
      const state = await stateRes.json();
      const cbs = await cbRes.json();
      const orders = state.orders || [];
      const bindings = state.bindings || [];
      const deliveries = cbs.deliveries || [];

      const deposited = orders.reduce((acc, o) => acc + (o.depositedAmount || 0), 0);
      document.getElementById('stats').innerHTML = [
        ['Orders', orders.length],
        ['Deposited Total', (deposited / 100).toFixed(2)],
        ['Active Bindings', bindings.filter(b => b.active).length],
        ['Callback Deliveries', deliveries.length],
      ].map(([l, v]) => `<div class="stat"><div class="stat-label">${esc(l)}</div><div class="stat-val">${esc(v)}</div></div>`).join('');

      document.getElementById('orders-body').innerHTML = orders.length ? orders.map(o => `
        <tr>
          <td><div><strong>${esc(o.orderNumber)}</strong></div><div><code>${esc(o.orderId)}</code></div></td>
          <td>${esc(o.merchant)}<br><span style="color:var(--muted);font-size:12px;">${o.twoStage ? '2-stage' : '1-stage'}</span></td>
          <td><span class="badge ${badgeClass(o.paymentState)}">${esc(o.paymentState)} (${o.orderStatus})</span></td>
          <td>amt: ${o.amount}<br>app: ${o.approvedAmount} · dep: ${o.depositedAmount} · ref: ${o.refundedAmount}</td>
          <td>${o.maskedPan ? `<code>${esc(o.maskedPan)}</code>` : '-'}<br>${o.bindingId ? `<code>${esc(o.bindingId.slice(0, 8))}…</code>` : ''}</td>
          <td>${(o.operations || []).map(op => `<div>${esc(op.operation)} (${op.amount})</div>`).join('')}</td>
          <td class="actions">
            <a class="btn" href="/pp/pay?orderId=${encodeURIComponent(o.orderId)}" target="_blank">Pay Form</a>
            ${(o.orderStatus === 0 || o.orderStatus === 5) ? `
              <button class="btn" onclick="post('/_mock/orders/${encodeURIComponent(o.orderId)}/pay')">Force Pay</button>
              <button class="btn btn-danger" onclick="post('/_mock/orders/${encodeURIComponent(o.orderId)}/decline')">Decline</button>
            ` : ''}
          </td>
        </tr>
      `).join('') : '<tr><td colspan="7" style="color:var(--muted);">No orders yet. Call register.do or registerPreAuth.do to begin.</td></tr>';

      document.getElementById('bindings-body').innerHTML = bindings.length ? bindings.map(b => `
        <tr>
          <td><code>${esc(b.bindingId)}</code></td>
          <td>${esc(b.merchant)} / <code>${esc(b.clientId)}</code></td>
          <td><code>${esc(b.maskedPan)}</code> (${esc(b.paymentSystem)})</td>
          <td><span class="badge ${badgeClass(b.active ? 'ACTIVE' : 'INACTIVE')}">${b.active ? 'ACTIVE' : 'INACTIVE'}</span></td>
        </tr>
      `).join('') : '<tr><td colspan="4" style="color:var(--muted);">No bindings created yet.</td></tr>';

      document.getElementById('callbacks-body').innerHTML = deliveries.length ? deliveries.map(d => `
        <tr>
          <td><strong>${esc(d.operation)}</strong> (status=${d.status})<br><code>${esc(d.orderId)}</code></td>
          <td><code>${esc(d.targetUrl)}</code><br><span style="color:var(--muted);font-size:11px;">${esc(d.format)}</span></td>
          <td><span class="badge ${d.success ? 'b-ok' : 'b-err'}">${d.success ? 'OK' : 'FAILED'} (${esc(d.httpStatus ?? d.error)})</span></td>
          <td>attempts: ${d.attempts}<br>${d.checksum ? `<code>${esc(d.checksum.slice(0, 16))}…</code>` : '-'}</td>
          <td><button class="btn" onclick="post('/_mock/callbacks/${encodeURIComponent(d.deliveryId)}/resend')">Resend</button></td>
        </tr>
      `).join('') : '<tr><td colspan="5" style="color:var(--muted);">No webhook deliveries recorded yet.</td></tr>';
    }
    refresh();
  </script>
</body>
</html>"""
